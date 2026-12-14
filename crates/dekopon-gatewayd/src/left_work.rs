use std::{collections::VecDeque, future::poll_fn, sync::Arc};

use dekopon_agent::{CancelSource, IdSequence};
use dekopon_broker_protocol::{
    Attestation, ClientError, InvocationOutcome, InvocationRequest, InvokeAssets,
    LeftWork as Declared, Streams, UpcallExit, WorkPhase, WorkSink,
};
use dekopon_core::{AgentId, CapabilityId, Subject, TransportId};
use futures_util::StreamExt as _;
use parking_lot::Mutex;
use serde_json::Value;
use tokio::{task::JoinSet, time::timeout};
use tracing::{Instrument as _, instrument::WithSubscriber as _};

use crate::{config::ResolvedBroker, session::SessionCancellation};

const MAX_HELD: usize = 1024;
const MAX_CANCELS_AT_ONCE: usize = 4;

#[derive(Clone, Eq, PartialEq)]
struct Owner {
    transport: TransportId,
    conversation: String,
    subject: Subject,
    agent: AgentId,
}

impl Owner {
    fn of(claim: &Attestation) -> Option<Self> {
        let scope = claim.scope.as_ref()?;
        Some(Self {
            transport: scope.transport.clone(),
            conversation: scope.conversation.key(),
            subject: claim.subjects.name().clone(),
            agent: claim.agent.clone(),
        })
    }
}

#[derive(Clone, PartialEq)]
struct Work {
    owner: Owner,
    capability: CapabilityId,
    input: Value,
}

// Outlives the turns: a later turn waiting on work may end it only if this says who started it.
#[derive(Default)]
pub(crate) struct LeftWork {
    held: Mutex<VecDeque<Work>>,
    cancels: Mutex<JoinSet<()>>,
}

impl LeftWork {
    fn hold(&self, work: &Work) {
        let mut held = self.held.lock();
        if held.contains(work) {
            return;
        }
        if held.len() >= MAX_HELD
            && let Some(oldest) = held.pop_front()
        {
            tracing::warn!(
                event = "gateway_left_work_forgotten",
                capability = %oldest.capability,
                "gateway.left_work.forgotten"
            );
        }
        held.push_back(work.clone());
    }

    fn holds(&self, work: &Work) -> bool {
        self.held.lock().contains(work)
    }

    fn release(&self, work: &Work) -> bool {
        let mut held = self.held.lock();
        let found = held.iter().position(|known| known == work);
        found.and_then(|index| held.remove(index)).is_some()
    }

    pub(crate) async fn drain(&self) {
        while let Some(result) = poll_fn(|cx| self.cancels.lock().poll_join_next(cx)).await {
            observe(result);
        }
    }
}

fn observe(result: Result<(), tokio::task::JoinError>) {
    if let Err(error) = result {
        let failure = dekopon_core::TaskOutcome::from_join_error(error);
        tracing::error!(
            event = "gateway_left_work_task_failed",
            failure = failure.category(),
            error = %failure,
            "gateway.left_work.task.failed"
        );
    }
}

struct Ending {
    claim: Attestation,
    work: Work,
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
            state: Mutex::new(State::Running(Vec::new())),
        })
    }

    pub(crate) fn sink(self: &Arc<Self>) -> WorkSink {
        let scope = Arc::clone(self);
        WorkSink::new(move |claim, declared| scope.declare(claim, declared))
    }

    fn declare(&self, claim: &Attestation, declared: Declared) {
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
        let work = Work {
            owner,
            capability,
            input,
        };
        let held = match phase {
            WorkPhase::Started => {
                self.left.hold(&work);
                true
            }
            WorkPhase::Waiting => self.left.holds(&work),
            WorkPhase::Ended => {
                self.left.release(&work);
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
                        endings.remove(0);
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

    fn cancel(&self, mut endings: Vec<Ending>) {
        endings.retain(|ending| self.left.release(&ending.work));
        if endings.is_empty() {
            return;
        }
        let left = Arc::clone(&self.left);
        let broker = self.broker.clone();
        let identifiers = self.identifiers.clone();
        let cancels = async move {
            futures_util::stream::iter(endings)
                .for_each_concurrent(MAX_CANCELS_AT_ONCE, |ending| {
                    cancel(&left, &broker, &identifiers, ending)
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
    Ending { claim, work }: Ending,
) {
    let id = identifiers.next_invocation();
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
            id,
            capability: work.capability.clone(),
            trace_parent: identifiers.trace_parent(),
            secret_use: None,
            input: work.input.clone(),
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
        });
        let mut discard = tokio::io::sink();
        let (reply, _discarded) = tokio::join!(reply, tokio::io::copy(&mut output, &mut discard));
        Ok::<_, ClientError>(reply?.result)
    };
    let result = timeout(broker.frame.io_timeout, invoke)
        .instrument(span.clone())
        .await;
    let (outcome, reason) = match result {
        Ok(Ok(result)) => match result.outcome {
            InvocationOutcome::Succeeded => {
                span.record("outcome", "succeeded");
                span.in_scope(|| {
                    tracing::info!(
                        event = "gateway_left_work_cancelled",
                        "gateway.left_work.cancelled"
                    );
                });
                return;
            }
            InvocationOutcome::Denied => ("denied", result.error),
            InvocationOutcome::Failed => (
                "failed",
                match result.exit_status {
                    Some(status) => Some(format!("exit status {status}")),
                    None => result.error,
                },
            ),
        },
        Ok(Err(error)) => (
            "broker",
            Some(dekopon_core::error_chain(&error).to_string()),
        ),
        Err(_elapsed) => ("timeout", None),
    };
    span.record("outcome", outcome);
    span.record("otel.status_code", "error");
    span.in_scope(|| {
        tracing::warn!(
            event = "gateway_left_work_cancel_failed",
            outcome,
            reason,
            "gateway.left_work.cancel.failed"
        );
    });
    // It may still run, so a later turn that waits on it can still end it.
    left.hold(&work);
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
        match self.cancellation.source() {
            Some(CancelSource::User { .. }) => self.scope.stop(),
            Some(CancelSource::Operator | CancelSource::Budget { .. }) | None => {}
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
        turn.declare(&guest, started(1));
        assert_eq!(attached(&turn), 0);
        assert_eq!(left.held.lock().len(), 1);

        let guests = scope(&left, &guest);
        guests.declare(
            &guest,
            Declared {
                phase: WorkPhase::Waiting,
                ..started(1)
            },
        );
        assert_eq!(attached(&guests), 1);
    }

    #[tokio::test]
    async fn the_ledger_keeps_the_newest_work() {
        let left = Arc::default();
        let owner = claim("16030000001");
        let turn = scope(&left, &owner);
        for job in 0..=MAX_HELD {
            turn.declare(&owner, started(job));
            turn.declare(&owner, started(job));
        }
        assert_eq!(attached(&turn), MAX_HELD);
        let held = left.held.lock();
        assert_eq!(held.len(), MAX_HELD);
        assert_eq!(held[0].input, json!({"job": 1}));
        assert_eq!(held[MAX_HELD - 1].input, json!({"job": MAX_HELD}));
    }
}
