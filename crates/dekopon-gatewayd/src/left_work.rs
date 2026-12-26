use std::{future::poll_fn, sync::Arc};

use dekopon_agent::IdSequence;
use dekopon_broker_protocol::{
    Attestation, ChildUsage, ClientError, Conversation, InvocationOutcome, InvocationRequest,
    InvokeAssets, LeftWork as Declared, Streams, UpcallExit, WorkLogin, WorkPhase, WorkSink,
};
use dekopon_concurrency::Mutex;
use dekopon_core::{
    AgentId, CapabilityId, InvocationId, SecretDrn, SecretUseProposal, Subject, TransportId,
};
use futures_util::StreamExt as _;
use serde_json::Value;
use tokio::{task::JoinSet, time::timeout};
use tracing::{Instrument as _, instrument::WithSubscriber as _};

use crate::{config::ResolvedBroker, session::SessionCancellation, transport::same_conversation};

const MAX_HELD: usize = 1024;
const MAX_CANCELS_AT_ONCE: usize = 4;

#[derive(Clone)]
struct Owner {
    transport: TransportId,
    conversation: Conversation,
    subject: Subject,
    agent: AgentId,
}

impl PartialEq for Owner {
    fn eq(&self, other: &Self) -> bool {
        self.transport == other.transport
            && self.subject == other.subject
            && self.agent == other.agent
            && same_conversation(&self.conversation, &other.conversation)
    }
}

impl Owner {
    fn of(claim: &Attestation) -> Option<Self> {
        let scope = claim.scope.as_ref()?;
        Some(Self {
            transport: scope.transport.clone(),
            conversation: scope.conversation.clone(),
            subject: claim.subjects.name().clone(),
            agent: claim.agent.clone(),
        })
    }
}

#[derive(Clone, PartialEq)]
struct Work {
    capability: CapabilityId,
    input: Value,
    login: Option<SecretDrn>,
}

enum Phase {
    Running,
    Cancelling(InvocationId),
    // Over, but the cancel still on its way would end whatever took the name next.
    Ended(InvocationId),
}

struct Held {
    work: Work,
    owner: Owner,
    phase: Phase,
    secret_use: Option<SecretUseProposal>,
}

struct Cancel {
    id: InvocationId,
    secret_use: Option<SecretUseProposal>,
}

// Outlives the turns. Work has the one owner who started it until it is over, even while a cancel
// is running, so nobody else's Stop can reach it by naming it again.
pub(crate) struct LeftWork {
    held: Mutex<Vec<Held>>,
    cancels: Mutex<JoinSet<()>>,
}

impl Default for LeftWork {
    fn default() -> Self {
        Self {
            held: Mutex::new("work.held", Vec::new()),
            cancels: Mutex::new("work.cancels", JoinSet::new()),
        }
    }
}

impl LeftWork {
    fn start(&self, work: &Work, owner: &Owner, secret_use: Option<SecretUseProposal>) -> bool {
        let mut held = self.held.lock();
        if let Some(known) = held.iter_mut().find(|known| known.work == *work) {
            let own = known.owner == *owner;
            if own {
                known.secret_use = secret_use;
                known.phase = Phase::Running;
            }
            return own;
        }
        // Outside work has no deadline, so however old an entry is, its job may still be running.
        if held.len() >= MAX_HELD {
            dekopon_core::warn_event!(
                event: "gateway_left_work_not_remembered",
                class: "full",
                capability = %work.capability,
                held = held.len()
            );
            return false;
        }
        held.push(Held {
            work: work.clone(),
            owner: owner.clone(),
            phase: Phase::Running,
            secret_use,
        });
        true
    }

    fn is_held_by(&self, work: &Work, owner: &Owner) -> bool {
        self.held
            .lock()
            .iter()
            .any(|known| known.work == *work && known.owner == *owner)
    }

    fn over(&self, work: &Work, owner: &Owner) {
        self.held.lock().retain_mut(|known| {
            if known.work != *work || known.owner != *owner {
                return true;
            }
            match &known.phase {
                Phase::Running => false,
                Phase::Cancelling(by) => {
                    known.phase = Phase::Ended(by.clone());
                    true
                }
                Phase::Ended(_) => true,
            }
        });
    }

    fn begin_cancel(&self, work: &Work, owner: &Owner, ids: &IdSequence) -> Option<Cancel> {
        let mut held = self.held.lock();
        let known = held
            .iter_mut()
            .find(|known| known.work == *work && known.owner == *owner)?;
        match known.phase {
            Phase::Running => {
                let id = ids.next_invocation();
                known.phase = Phase::Cancelling(id.clone());
                Some(Cancel {
                    id,
                    secret_use: known.secret_use.clone(),
                })
            }
            Phase::Cancelling(_) | Phase::Ended(_) => None,
        }
    }

    // A cancel answers only for the start it was sent to end; a newer start cleared its mark.
    fn cancelled(&self, by: &InvocationId) {
        self.held.lock().retain(|known| match &known.phase {
            Phase::Cancelling(id) | Phase::Ended(id) => id != by,
            Phase::Running => true,
        });
    }

    fn cancel_failed(&self, by: &InvocationId) {
        self.held.lock().retain_mut(|known| match &known.phase {
            Phase::Cancelling(id) => {
                if id == by {
                    known.phase = Phase::Running;
                }
                true
            }
            Phase::Ended(id) => id != by,
            Phase::Running => true,
        });
    }

    pub(crate) async fn drain(&self) {
        while let Some(result) = poll_fn(|cx| self.cancels.lock().poll_join_next(cx)).await {
            observe(result);
        }
    }
}

fn observe(result: Result<(), tokio::task::JoinError>) {
    if let Err(error) = result {
        dekopon_core::error_event!(
            event: "gateway_left_work_task_failed",
            class: dekopon_core::TaskOutcome::from_join_error(error).category()
        );
    }
}

struct Ending {
    claim: Attestation,
    work: Work,
    owner: Owner,
}

enum State {
    Running(Vec<Ending>),
    Stopped,
}

// What one turn or job started, or waits on, outside Dekopon.
pub(crate) struct WorkScope {
    left: Arc<LeftWork>,
    owner: Option<Owner>,
    broker: ResolvedBroker,
    identifiers: IdSequence,
    runtime: tokio::runtime::Handle,
    state: Mutex<State>,
}

impl WorkScope {
    pub(crate) fn new(
        left: Arc<LeftWork>,
        claim: Option<&Attestation>,
        broker: ResolvedBroker,
        identifiers: IdSequence,
        runtime: tokio::runtime::Handle,
    ) -> Arc<Self> {
        Arc::new(Self {
            left,
            owner: claim.and_then(Owner::of),
            broker,
            identifiers,
            runtime,
            state: Mutex::new("work.state", State::Running(Vec::new())),
        })
    }

    pub(crate) fn sink(self: &Arc<Self>) -> WorkSink {
        let scope = Arc::clone(self);
        WorkSink::new(move |claim, declared, login| scope.declare(claim, declared, login))
    }

    fn declare(&self, claim: &Attestation, declared: Declared, login: Option<WorkLogin>) {
        let Some(owner) = Owner::of(claim) else {
            return;
        };
        // A participant's script runs in someone else's turn; the turn's owner stops only their own.
        let own = self.owner.as_ref() == Some(&owner);
        let Declared {
            phase,
            capability,
            input,
        } = declared;
        let (login, secret_use) = match login {
            Some(WorkLogin::Named(proposal)) => (proposal.secret().cloned(), Some(proposal)),
            Some(WorkLogin::Default(secret)) => (Some(secret), None),
            None => (None, None),
        };
        let work = Work {
            capability,
            input,
            login,
        };
        let held = match phase {
            WorkPhase::Started => self.left.start(&work, &owner, secret_use),
            WorkPhase::Waiting => self.left.is_held_by(&work, &owner),
            WorkPhase::Ended => {
                self.left.over(&work, &owner);
                false
            }
        };
        let stoppable = own && held;
        tracing::info!(
            event = "gateway_left_work_declared",
            phase = phase.as_str(),
            capability = %work.capability,
            stoppable,
            "gateway.left_work.declared"
        );
        if stoppable {
            self.attach(Ending {
                claim: claim.clone(),
                work,
                owner,
            });
        }
    }

    fn attach(&self, ending: Ending) {
        {
            let mut state = self.state.lock();
            match &mut *state {
                State::Running(endings) => {
                    endings.retain(|known| known.work != ending.work);
                    if endings.len() >= MAX_HELD {
                        endings.retain(|known| self.left.is_held_by(&known.work, &known.owner));
                    }
                    endings.push(ending);
                    return;
                }
                State::Stopped => {}
            }
        }
        self.cancel(vec![ending]);
    }

    pub(crate) fn stop(&self) {
        match std::mem::replace(&mut *self.state.lock(), State::Stopped) {
            State::Running(endings) => self.cancel(endings),
            State::Stopped => {}
        }
    }

    fn cancel(&self, endings: Vec<Ending>) {
        let endings: Vec<_> = endings
            .into_iter()
            .filter_map(|ending| {
                self.left
                    .begin_cancel(&ending.work, &ending.owner, &self.identifiers)
                    .map(|request| (request, ending))
            })
            .collect();
        if endings.is_empty() {
            return;
        }
        let left = Arc::clone(&self.left);
        let broker = self.broker.clone();
        let identifiers = self.identifiers.clone();
        let cancels = async move {
            futures_util::stream::iter(endings)
                .for_each_concurrent(MAX_CANCELS_AT_ONCE, |(request, ending)| {
                    cancel(&left, &broker, &identifiers, request, ending)
                })
                .await;
        };
        let mut tasks = self.left.cancels.lock();
        while let Some(result) = tasks.try_join_next() {
            observe(result);
        }
        tasks.spawn_on(cancels.with_current_subscriber(), &self.runtime);
    }
}

async fn cancel(
    left: &LeftWork,
    broker: &ResolvedBroker,
    identifiers: &IdSequence,
    Cancel { id, secret_use }: Cancel,
    Ending { claim, work, .. }: Ending,
) {
    let span = tracing::info_span!(
        parent: None,
        "gateway.left_work.cancel",
        invocation = %id,
        capability = %work.capability,
        outcome = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
    );
    // A local parent would hold the stopped turn's span open until this ends.
    let parent = identifiers.trace_parent();
    if let Err(error) = dekopon_telemetry::parent_remote(
        &span,
        dekopon_telemetry::TraceContextParts {
            trace_id: parent.trace_id(),
            span_id: parent.parent_id(),
            flags: parent.flags(),
        },
    ) {
        tracing::debug!(
            event = "gateway_left_work_trace_parent_ignored",
            error = %error,
            "gateway.left_work.trace.parent.ignored"
        );
    }
    let invoke = async {
        // A capability that prints to a closed stdout fails, so this reads and drops the output.
        let (mut output, stdout) =
            tokio::net::UnixStream::pair().map_err(|source| ClientError::Connect { source })?;
        let stdout = stdout
            .into_std()
            .map_err(|source| ClientError::Connect { source })?;
        let request = InvocationRequest {
            id: id.clone(),
            capability: work.capability,
            trace_parent: identifiers.trace_parent(),
            memory: None,
            secret_use,
            input: work.input,
        };
        let assets = InvokeAssets {
            streams: Some(Streams {
                stdin: None,
                stdout: stdout.into(),
            }),
            ..InvokeAssets::default()
        };
        let client = broker.leg_client()?;
        let reply = client.invoke(Some(claim), request, assets, async |_| UpcallExit {
            status: 1,
            stderr: "A stop cannot run scripts.".to_owned(),
            usage: ChildUsage::default(),
        });
        let mut discard = tokio::io::sink();
        let (reply, read) = tokio::join!(reply, tokio::io::copy(&mut output, &mut discard));
        if let Err(error) = read {
            tracing::debug!(
                event = "gateway_left_work_output_unread",
                error = %error,
                "gateway.left_work.output.unread"
            );
        }
        Ok::<_, ClientError>(reply?.result)
    };
    let result = timeout(broker.frame.io_timeout, invoke)
        .instrument(span.clone())
        .await;
    let (outcome, reason, error) = match result {
        Ok(Ok(result)) => match result.outcome {
            InvocationOutcome::Succeeded => {
                span.record("outcome", "succeeded");
                span.in_scope(|| {
                    tracing::info!(
                        event = "gateway_left_work_cancelled",
                        "gateway.left_work.cancelled"
                    );
                });
                left.cancelled(&id);
                return;
            }
            InvocationOutcome::Denied => ("denied", result.error, None),
            InvocationOutcome::Failed => (
                "failed",
                match result.exit_status {
                    Some(status) => Some(format!("exit status {status}")),
                    None => result.error,
                },
                None,
            ),
        },
        Ok(Err(error)) => ("broker", None, Some(dekopon_core::cause_chain(&error))),
        Err(_elapsed) => ("timeout", None, None),
    };
    span.record("outcome", outcome);
    span.record("otel.status_code", "error");
    span.in_scope(|| {
        dekopon_core::warn_event!(
            event: "gateway_left_work_cancel_failed",
            class: outcome,
            reason,
            error
        );
    });
    // It may still run, so a later turn that waits on it can still end it.
    left.cancel_failed(&id);
}

// Dropped at the end of the turn, which also covers a Stop that lands while the reply is delivered.
pub(crate) struct TurnWork {
    scope: Arc<WorkScope>,
    cancellation: SessionCancellation,
}

impl TurnWork {
    pub(crate) const fn new(scope: Arc<WorkScope>, cancellation: SessionCancellation) -> Self {
        Self {
            scope,
            cancellation,
        }
    }

    pub(crate) fn sink(&self) -> WorkSink {
        self.scope.sink()
    }

    pub(crate) fn settle(&self) {
        if self.cancellation.cancelled_by_owner() {
            self.scope.stop();
        }
    }
}

impl Drop for TurnWork {
    fn drop(&mut self) {
        self.settle();
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use dekopon_broker_protocol::{
        ChatScopeClaim, ChatTransportKind, Conversation, ConversationKind, FrameLimits, Trigger,
    };
    use dekopon_core::AttestedSubject;
    use serde_json::json;

    use super::*;

    fn claim(number: &str) -> Attestation {
        Attestation::for_chat(
            AttestedSubject::one(Subject::telephone(number).unwrap()).unwrap(),
            "reviewer".parse().unwrap(),
            ChatScopeClaim {
                transport: "dev".parse().unwrap(),
                kind: ChatTransportKind::Local,
                conversation: Conversation {
                    kind: ConversationKind::DirectMessage,
                    container: None,
                    id: "dev".to_owned(),
                    thread: None,
                },
                trigger: Trigger::Message,
                delivery: None,
                participant: None,
                github: None,
                level: None,
            },
        )
    }

    fn started(job: usize) -> Declared {
        Declared {
            phase: WorkPhase::Started,
            capability: "farm.cancel".parse().unwrap(),
            input: json!({"job": job}),
        }
    }

    fn scope(left: &Arc<LeftWork>, owner: &Attestation) -> Arc<WorkScope> {
        WorkScope::new(
            Arc::clone(left),
            Some(owner),
            ResolvedBroker {
                socket_path: PathBuf::from("/nonexistent/broker.sock"),
                server_uid: crate::current_uid(),
                frame: FrameLimits::default(),
                connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
            },
            IdSequence::for_session(),
            tokio::runtime::Handle::current(),
        )
    }

    fn attached(scope: &WorkScope) -> usize {
        match &*scope.state.lock() {
            State::Running(endings) => endings.len(),
            State::Stopped => 0,
        }
    }

    #[tokio::test]
    async fn another_persons_work_in_the_turn_is_held_but_not_the_turns_to_stop() {
        let left = Arc::default();
        let (owner, guest) = (claim("16030000001"), claim("16030000002"));
        let turn = scope(&left, &owner);
        turn.declare(&guest, started(1), None);
        assert_eq!(attached(&turn), 0);
        assert_eq!(left.held.lock().len(), 1);

        let guests = scope(&left, &guest);
        guests.declare(
            &guest,
            Declared {
                phase: WorkPhase::Waiting,
                ..started(1)
            },
            None,
        );
        assert_eq!(attached(&guests), 1);
    }

    #[tokio::test]
    async fn work_keeps_its_first_owner_while_a_cancel_runs_and_after_it_fails() {
        let left: Arc<LeftWork> = Arc::default();
        let (ann, ben) = (claim("16030000001"), claim("16030000002"));
        let (anns, bens) = (Owner::of(&ann).unwrap(), Owner::of(&ben).unwrap());
        let Declared {
            capability, input, ..
        } = started(1);
        let work = Work {
            capability,
            input,
            login: None,
        };
        let ids = IdSequence::for_session();
        let refused = |owner: &Owner| {
            !left.start(&work, owner, None)
                && !left.is_held_by(&work, owner)
                && left.begin_cancel(&work, owner, &ids).is_none()
        };

        assert!(left.start(&work, &bens, None));
        assert!(refused(&anns));
        let first = left.begin_cancel(&work, &bens, &ids).unwrap().id;
        assert!(refused(&anns));
        assert!(
            left.begin_cancel(&work, &bens, &ids).is_none(),
            "one is enough"
        );
        left.cancel_failed(&first);
        assert!(refused(&anns));

        let second = left.begin_cancel(&work, &bens, &ids).unwrap().id;
        assert!(left.start(&work, &bens, None), "started again by its owner");
        left.cancelled(&second);
        assert!(refused(&anns), "the cancel answered for the earlier start");

        let last = left.begin_cancel(&work, &bens, &ids).unwrap().id;
        left.cancelled(&last);
        assert!(!left.is_held_by(&work, &bens));
        assert!(left.start(&work, &anns, None));
        left.over(&work, &anns);
        assert!(left.start(&work, &bens, None));

        for answer in [LeftWork::cancelled, LeftWork::cancel_failed] {
            let by = left.begin_cancel(&work, &bens, &ids).unwrap().id;
            left.over(&work, &bens);
            assert!(refused(&anns), "the cancel has not answered");
            answer(&left, &by);
            assert!(left.held.lock().is_empty(), "its owner said it is over");
            assert!(left.start(&work, &bens, None));
        }
    }

    #[tokio::test]
    async fn only_the_owner_declares_work_ended() {
        let left = Arc::default();
        let (ann, ben) = (claim("16030000001"), claim("16030000002"));
        let (anns, bens) = (scope(&left, &ann), scope(&left, &ben));
        let declared = |phase| Declared {
            phase,
            ..started(1)
        };
        anns.declare(&ann, declared(WorkPhase::Started), None);
        bens.declare(&ben, declared(WorkPhase::Ended), None);
        bens.declare(&ben, declared(WorkPhase::Started), None);
        assert_eq!(attached(&bens), 0, "the work is still another person's");
        let later = scope(&left, &ann);
        later.declare(&ann, declared(WorkPhase::Waiting), None);
        assert_eq!(attached(&later), 1);

        anns.declare(&ann, declared(WorkPhase::Ended), None);
        bens.declare(&ben, declared(WorkPhase::Started), None);
        assert_eq!(attached(&bens), 1);
    }

    #[test]
    fn the_owners_stop_counts_on_a_turn_someone_else_is_already_stopping() {
        let via = dekopon_agent::CancelVia::Button;
        let turn = SessionCancellation::new();
        assert!(!turn.cancelled_by_owner());
        assert!(turn.cancel(dekopon_agent::CancelSource::User { via }));
        assert!(!turn.cancelled_by_owner());
        assert!(!turn.cancel_for_owner(via), "it was stopping already");
        assert!(turn.cancelled_by_owner());
    }

    #[test]
    fn a_thread_reply_is_in_the_conversation_the_first_message_opened() {
        let owner = |kind, thread: Option<&str>| {
            let mut claim = claim("16030000001");
            let scope = claim.scope.as_mut().unwrap();
            scope.conversation.kind = kind;
            scope.conversation.thread = thread.map(str::to_owned);
            Owner::of(&claim).unwrap()
        };
        let reply = owner(ConversationKind::Thread, Some("1"));
        assert!(owner(ConversationKind::Channel, Some("1")) == reply);
        assert!(owner(ConversationKind::Channel, Some("2")) != reply);
        assert!(owner(ConversationKind::DirectMessage, Some("1")) != reply);
        assert!(owner(ConversationKind::Channel, None) != owner(ConversationKind::Thread, None));
    }

    #[tokio::test]
    async fn a_full_ledger_takes_new_work_only_once_some_is_over() {
        let left: Arc<LeftWork> = Arc::default();
        let owner = claim("16030000001");
        let turn = scope(&left, &owner);
        let ended = |job| Declared {
            phase: WorkPhase::Ended,
            ..started(job)
        };
        let remembers = |job| {
            turn.declare(&owner, started(job), None);
            let held = left.held.lock();
            assert_eq!(held[0].work.input, json!({"job": 0}), "the oldest stays");
            held.iter()
                .any(|known| known.work.input == json!({"job": job}))
        };
        assert!((0..MAX_HELD).all(remembers));
        assert!(!remembers(MAX_HELD));
        assert!(remembers(1), "its owner starts it again");

        turn.declare(&owner, ended(1), None);
        assert!(remembers(MAX_HELD), "the owner declared one ended");

        let Declared {
            capability, input, ..
        } = started(2);
        let work = Work {
            capability,
            input,
            login: None,
        };
        let owns = Owner::of(&owner).unwrap();
        let ids = IdSequence::for_session();
        let failing = left.begin_cancel(&work, &owns, &ids).unwrap().id;
        assert!(!remembers(MAX_HELD + 1), "the cancel has not answered");
        left.cancel_failed(&failing);
        assert!(!remembers(MAX_HELD + 1), "the job may still run");
        let landing = left.begin_cancel(&work, &owns, &ids).unwrap().id;
        left.cancelled(&landing);
        assert!(remembers(MAX_HELD + 1), "a cancel succeeded");

        let state = turn.state.lock();
        let State::Running(endings) = &*state else {
            panic!("the turn runs");
        };
        assert_eq!(endings.len(), MAX_HELD);
        assert!(
            endings
                .iter()
                .any(|known| known.work.input == json!({"job": 0})),
            "the turn's Stop still reaches its oldest job"
        );
    }
}
