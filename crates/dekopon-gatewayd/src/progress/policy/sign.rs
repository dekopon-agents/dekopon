use std::convert::Infallible;

use super::*;
use crate::{routes::BoundRoute, transport::InboundMessage};

pub(crate) struct SignInputs {
    target: LivenessTarget,
    reply: ReplyTarget,
    transport: String,
    conversation: ConversationKind,
    detail: ProgressDetail,
    liveness: Arc<ResolvedLiveness>,
}

impl SignInputs {
    pub(crate) fn of(route: &BoundRoute, message: &InboundMessage) -> Option<Self> {
        Some(Self {
            target: message.liveness.clone()?,
            reply: message.reply.clone(),
            transport: message.transport.clone(),
            conversation: message.conversation.kind,
            detail: route.progress_detail,
            liveness: route
                .indicators
                .get(&message.conversation.kind)
                .cloned()
                .unwrap_or_default(),
        })
    }
}

enum Over {
    HandedOver(oneshot::Sender<Box<Live>>),
    Cleared(oneshot::Sender<Infallible>),
}

pub(crate) struct WaitingSign(oneshot::Sender<Over>);

pub(crate) struct Shown {
    inputs: Box<SignInputs>,
    over: oneshot::Receiver<Over>,
}

impl WaitingSign {
    pub(crate) fn raise(inputs: Box<SignInputs>) -> (Self, Shown) {
        let (sign, over) = oneshot::channel();
        (Self(sign), Shown { inputs, over })
    }

    async fn hand_over(self) -> Option<Box<Live>> {
        let (give, shown) = oneshot::channel();
        // A sign that is no longer shown has nothing to hand over.
        self.0.send(Over::HandedOver(give)).ok()?;
        dekopon_concurrency::wait("progress.sign", shown).await.ok()
    }

    pub(crate) async fn clear(self) {
        let (done, cleared) = oneshot::channel();
        if self.0.send(Over::Cleared(done)).is_ok() {
            // Nothing is ever sent: the closed channel says that the sign is down.
            drop(dekopon_concurrency::wait("progress.sign", cleared).await);
        }
    }
}

impl Shown {
    pub(crate) async fn show(mut self, driver: Arc<dyn ChatDriver>) {
        let settings = self.inputs.liveness.settings;
        let counters = Arc::new(ProgressCounters {
            session_renewal: session_status_renewal(driver.as_ref(), &settings),
            ..ProgressCounters::default()
        });
        let (_no_text, text) = watch::channel(StreamedText::default());
        let mut live = Box::new(Live::new(
            ProgressInputs {
                driver,
                target: Some(self.inputs.target),
                reply: self.inputs.reply,
                transport: self.inputs.transport,
                conversation: self.inputs.conversation,
                detail: self.inputs.detail,
                settings,
                keep_alive: self.inputs.liveness.keep_alive.clone(),
                liveness: self.inputs.liveness,
                cancellation: SessionCancellation::new(),
                max_duration: None,
                visibility: Visibility::Normal,
                answer: AnswerPlace::Progress,
                sign: None,
            },
            Arc::default(),
            counters,
            text,
            Instant::now(),
        ));
        live.open_indicators().await;
        live.render(Line::Status, true).await;
        let over = tokio::select! {
            biased;
            over = &mut self.over => over,
            never = live.keep_indicators() => match never {},
        };
        match over {
            Ok(Over::HandedOver(turn)) => {
                if let Err(mut unclaimed) = turn.send(live) {
                    unclaimed.cleanup().await;
                }
            }
            Ok(Over::Cleared(done)) => {
                live.cleanup().await;
                drop(done);
            }
            Err(_dropped) => live.cleanup().await,
        }
    }
}

impl Live {
    async fn keep_indicators(&mut self) -> Infallible {
        loop {
            tokio::select! {
                () = self.status_renewal.fired() => self.show_working().await,
                () = self.typing.due() => self.renew_typing().await,
            }
        }
    }

    pub(super) async fn take_over(&mut self, sign: WaitingSign) {
        let Some(mut shown) = sign.hand_over().await else {
            return;
        };
        // A sign on another message, or with other settings, is not one this turn would clear.
        if shown.target != self.target || shown.settings != self.settings {
            shown.cleanup().await;
            return;
        }
        self.message = shown.message.take();
        self.edits = shown.edits;
        self.reaction = std::mem::replace(&mut shown.reaction, Reaction::Idle);
        self.indicator_active = shown.indicator_active;
        self.status_attempted = shown.status_attempted;
        self.status_active = shown.status_active;
    }
}
