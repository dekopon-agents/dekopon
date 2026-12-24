use std::num::NonZeroU32;

use dekopon_agent::{
    arrival::{Fact, UnreadMail, Words},
    prompt::ScriptRuntime as _,
};

use super::*;
use crate::store::{Delivery, MailAddress, MailStore, MailText, StoreFailed};

const READ: &str = "mail.read";
const LIST: &str = "mail.list";

pub(super) struct Landed {
    who: RunsAs,
}

impl Arrival for Landed {
    fn lands(&self) -> Lands {
        Lands::RidesWith(self.who.clone())
    }

    fn words(self) -> Words {
        Words::Fact(Fact::MailLanded)
    }
}

pub(super) struct Reader {
    address: MailAddress,
    rider: Box<InboundMessage>,
}

#[derive(Clone)]
pub(super) struct TurnMail {
    store: Arc<MailStore>,
    address: MailAddress,
}

impl TurnMail {
    pub(super) fn of(runner: &SessionRunner, route: &BoundRoute, leg: &BrokerLeg) -> Option<Self> {
        let principal = &leg.participant()?.principal;
        leg.is_granted(READ).then(|| Self {
            store: Arc::clone(&runner.mail),
            address: MailAddress {
                agent: route.agent.clone(),
                principal: principal.clone(),
            },
        })
    }

    pub(super) async fn opening(
        &self,
        gate: &SessionGate,
        cancellation: &SessionCancellation,
        message: &InboundMessage,
    ) -> Option<String> {
        // Listening starts before the listing, so mail landing between them is shown twice, not missed.
        gate.hears_mail(cancellation, message, &self.address);
        notice(self.open_mailbox().await?)
    }

    pub(super) async fn open_mailbox(&self) -> Option<UnreadMail> {
        let mail = self.clone();
        match offload(move || mail.store.opened(&mail.address)).await {
            // The store reports its own failure, and a turn is worth more than its notice.
            Ok(unread) => unread.ok().flatten(),
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "gateway_mail_opening_task_failed",
                    class: dekopon_core::TaskOutcome::from(error).category()
                );
                None
            }
        }
    }

    pub(super) fn landed(&self) -> Option<String> {
        notice(self.store.unread(&self.address).ok().flatten()?)
    }
}

fn notice(unread: UnreadMail) -> Option<String> {
    Words::Fact(Fact::Unread(unread)).at_arrival()
}

pub(super) fn may_count(leg: &BrokerLeg) -> bool {
    leg.is_granted(LIST) && leg.has_command_word("mail")
}

pub(super) async fn count(
    runner: &SessionRunner,
    runtime: ShellRuntime<Arc<BrokerLeg>>,
) -> Option<String> {
    let span = tracing::Span::current();
    let counted = runner
        .thread_owner
        .run(
            &runner.shell_threads,
            crate::threads::Work::Turn,
            move || span.in_scope(|| unread_count(&runtime)),
        )
        .await;
    match counted {
        Ok(unread) => companion(Opening::MailWaiting { unread: unread? }),
        Err(error) => {
            dekopon_core::warn_event!(
                event: "gateway_mail_count_task_failed",
                class: error.category(),
                error: &error
            );
            None
        }
    }
}

fn unread_count(runtime: &ShellRuntime<Arc<BrokerLeg>>) -> Option<NonZeroU32> {
    let result = runtime.run_script("mail list --count", None);
    if result.exit_code != dekopon_process::ExitCode::SUCCESS || result.truncated {
        tracing::info!(
            event = "gateway_mail_count_failed",
            exit_code = result.exit_code.get(),
            truncated = result.truncated,
            "gateway.mail.count.failed"
        );
        return None;
    }
    match result.output.trim().parse() {
        Ok(unread) => NonZeroU32::new(unread),
        Err(error) => {
            tracing::info!(
                event = "gateway_mail_count_failed",
                exit_code = result.exit_code.get(),
                error = %error,
                "gateway.mail.count.failed"
            );
            None
        }
    }
}

#[derive(Clone)]
pub(crate) struct MailRoom {
    pub(crate) store: Arc<MailStore>,
    gate: SessionGate,
}

impl MailRoom {
    pub(crate) fn of(runner: &SessionRunner) -> Self {
        Self {
            store: Arc::clone(&runner.mail),
            gate: runner.gate.clone(),
        }
    }

    pub(crate) fn send(
        &self,
        from: &MailAddress,
        to: &MailAddress,
        text: &MailText,
    ) -> Result<Delivery, StoreFailed> {
        let delivery = self.store.put(from, to, text)?;
        match delivery {
            Delivery::Stored(_) => self.gate.mail_landed(to),
            Delivery::NoReader | Delivery::Full => {}
        }
        Ok(delivery)
    }
}

impl SessionGate {
    fn hears_mail(
        &self,
        cancellation: &SessionCancellation,
        message: &InboundMessage,
        address: &MailAddress,
    ) {
        let mut entries = self.in_flight.lock();
        if let Some(Holder::Session(mailbox)) = entries.get_mut(&admission_key(message))
            && let Some(running) = mailbox.turn(cancellation)
        {
            running.reader = Some(Reader {
                address: address.clone(),
                rider: Box::new(InboundMessage {
                    text: String::new(),
                    assets: Vec::new(),
                    earlier: Vec::new(),
                    waiting: None,
                    originals: Vec::new(),
                    constituents: Vec::new(),
                    receive_span: tracing::Span::none(),
                    tracking: Tracking::default(),
                    ..message.clone()
                }),
            });
        }
    }

    fn mail_landed(&self, to: &MailAddress) {
        for holder in self.in_flight.lock().values_mut() {
            match holder {
                Holder::Session(mailbox) => mailbox.mail_landed(to),
                Holder::Probe => {}
            }
        }
    }
}

impl Mailbox {
    fn mail_landed(&mut self, to: &MailAddress) {
        let riders: Vec<_> = self
            .active
            .iter()
            .filter_map(|turn| {
                let reader = turn
                    .reader
                    .as_ref()
                    .filter(|reader| reader.address == *to)?;
                let told = self
                    .line
                    .iter()
                    .any(|part| part.plan.voice == Voice::Mail && turn.matches(&part.message));
                (!told).then(|| {
                    let who = turn.lead.clone();
                    (Landed { who }, reader.rider.clone(), (*turn.route).clone())
                })
            })
            .collect();
        for (landed, rider, route) in riders {
            if self.ride(rider, landed, route, None).is_err() {
                // The turn is ending or its line is full; the next turn's opening lists the mail.
                tracing::debug!(
                    event = "gateway_mail_notice_waits",
                    "gateway.mail.notice.waits"
                );
            }
        }
    }
}

#[cfg(test)]
impl MailRoom {
    pub(crate) fn idle() -> Self {
        Self::over(MailStore::at_boot(None).expect("mail tables in memory"))
    }

    pub(crate) fn over(store: MailStore) -> Self {
        Self {
            store: Arc::new(store),
            gate: SessionGate::new(1),
        }
    }
}
