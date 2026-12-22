use std::{collections::HashMap, sync::Arc};

use dekopon_agent::{CallStart, CallWatch, IdSequence, ProgressSink};
use dekopon_broker_protocol::{Attestation, SendGate, WorkSink, gateway_control::Scope};
use dekopon_core::{InvocationId, PrincipalId};
use dekopon_process::TreeContext;
use dekopon_sync::Mutex;

use crate::{
    routes::{BoundRoute, RoutingTable},
    transport::MessageId,
};

pub(crate) struct LiveCalls {
    calls: Mutex<HashMap<InvocationId, Vec<Arc<ParentCall>>>>,
}

impl Default for LiveCalls {
    fn default() -> Self {
        Self {
            calls: Mutex::new("calls.live", HashMap::new()),
        }
    }
}

impl LiveCalls {
    pub(crate) fn parent(&self, scope: &Scope) -> Option<Arc<ParentCall>> {
        self.calls
            .lock()
            .get(&scope.invocation)?
            .iter()
            .find(|call| call.answers(scope))
            .cloned()
    }
}

pub(crate) struct Origin {
    pub(crate) identifiers: IdSequence,
    pub(crate) route: BoundRoute,
    pub(crate) routes: Arc<RoutingTable>,
    pub(crate) progress: Option<Arc<dyn ProgressSink>>,
}

pub(crate) struct ParentCall {
    pub(crate) claim: Option<Attestation>,
    pub(crate) principal: Option<PrincipalId>,
    pub(crate) gate: Option<SendGate>,
    pub(crate) work: Option<WorkSink>,
    pub(crate) tree: TreeContext,
    pub(crate) origin: Arc<Origin>,
}

impl ParentCall {
    fn answers(&self, scope: &Scope) -> bool {
        let Scope {
            principal,
            subject,
            agent,
            transport,
            transport_kind: _,
            conversation,
            invocation: _,
        } = scope;
        self.principal.as_ref() == Some(principal)
            && self.claim.as_ref().is_some_and(|claim| {
                claim.subjects.name() == subject
                    && &claim.agent == agent
                    && claim.scope.as_ref().is_some_and(|chat| {
                        &chat.transport == transport && &chat.conversation == conversation
                    })
            })
    }
}

pub(crate) struct Watch {
    calls: Arc<LiveCalls>,
    origin: Arc<Origin>,
}

impl Watch {
    pub(crate) fn new(calls: Arc<LiveCalls>, origin: Arc<Origin>) -> Arc<Self> {
        Arc::new(Self { calls, origin })
    }
}

impl CallWatch for Watch {
    fn begin(&self, call: CallStart<'_>) -> Box<dyn Send> {
        let invocation = call.invocation.clone();
        let entry = Arc::new(ParentCall {
            claim: call.claim.cloned(),
            principal: call.principal.cloned(),
            gate: call.gate.cloned(),
            work: call.work.cloned(),
            tree: call.tree.clone(),
            origin: Arc::clone(&self.origin),
        });
        self.calls
            .calls
            .lock()
            .entry(invocation.clone())
            .or_default()
            .push(Arc::clone(&entry));
        Box::new(Registered {
            calls: Arc::clone(&self.calls),
            invocation,
            entry,
        })
    }
}

struct Registered {
    calls: Arc<LiveCalls>,
    invocation: InvocationId,
    entry: Arc<ParentCall>,
}

impl Drop for Registered {
    fn drop(&mut self) {
        let mut calls = self.calls.calls.lock();
        if let Some(entries) = calls.get_mut(&self.invocation) {
            entries.retain(|entry| !Arc::ptr_eq(entry, &self.entry));
            if entries.is_empty() {
                calls.remove(&self.invocation);
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct TurnCalls {
    live: Arc<LiveCalls>,
    routes: Arc<RoutingTable>,
}

impl TurnCalls {
    pub(crate) const fn new(live: Arc<LiveCalls>, routes: Arc<RoutingTable>) -> Self {
        Self { live, routes }
    }

    pub(crate) fn watch(
        &self,
        message: &MessageId,
        identifiers: &IdSequence,
        route: &BoundRoute,
        progress: &Arc<dyn ProgressSink>,
    ) -> Option<Arc<dyn CallWatch>> {
        match message {
            MessageId::Follow(..) => None,
            MessageId::Native(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Github(_)
            | MessageId::Wake { .. }
            | MessageId::Job { .. } => Some(self.bound(identifiers, route, Some(progress))),
        }
    }

    pub(crate) fn bound(
        &self,
        identifiers: &IdSequence,
        route: &BoundRoute,
        progress: Option<&Arc<dyn ProgressSink>>,
    ) -> Arc<dyn CallWatch> {
        Watch::new(
            Arc::clone(&self.live),
            Arc::new(Origin {
                identifiers: identifiers.clone(),
                route: route.clone(),
                routes: Arc::clone(&self.routes),
                progress: progress.cloned(),
            }),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, time::Duration};

    use dekopon_agent::BrokerLeg;
    use dekopon_broker_protocol::{
        BrokerClient, BrokerRequest, ChatTransportKind, CommandRunOutcome, ConversationLevel,
        FrameLimits, ResponseEnvelope, SendDecision,
    };
    use dekopon_process::{CallBudget, CancelSignal, Limits, ShellThreads};
    use dekopon_test_support::{BrokerFixture, next_broker_reply};

    use super::*;
    use crate::children::tests::{claim, direct, route, routes, scope_of};

    struct Quiet;

    impl ProgressSink for Quiet {
        fn emit(&self, _event: dekopon_agent::ProgressEvent) {}
    }

    fn progress() -> Arc<dyn ProgressSink> {
        Arc::new(Quiet)
    }

    struct Observed {
        live: Arc<LiveCalls>,
        parent: Arc<ParentCall>,
        claim: Attestation,
        tree: TreeContext,
        nested: dekopon_process::CancelHandle,
    }

    async fn observe_one_call() -> Observed {
        let directory = crate::tests::temporary();
        let live = Arc::new(LiveCalls::default());
        let seen = Arc::new(parking_lot::Mutex::new(None));
        let claim = claim(
            "writer",
            ChatTransportKind::Local,
            direct("second"),
            Some(ConversationLevel::Thread),
        );
        let mut replies = VecDeque::from([
            (
                ResponseEnvelope::chat_capabilities(
                    Vec::new(),
                    vec!["probe".to_owned()],
                    std::collections::BTreeMap::new(),
                    None,
                    Some("speaker".parse().unwrap()),
                ),
                Vec::new(),
            ),
            (
                ResponseEnvelope::command_run(CommandRunOutcome::Rendered {
                    stdout: "probed\n".to_owned(),
                    stderr: String::new(),
                    status: 0,
                }),
                Vec::new(),
            ),
        ]);
        let broker = BrokerFixture::scripted(directory.path(), {
            let live = Arc::clone(&live);
            let seen = Arc::clone(&seen);
            let claim = claim.clone();
            move |request, _| {
                if let BrokerRequest::Run { invocation, .. } = &request.request {
                    *seen.lock() = live.parent(&scope_of(&claim, "speaker", invocation));
                }
                next_broker_reply(request, &mut replies)
            }
        });
        let routes = routes().await;
        let route = route(&routes, "writer");
        let identifiers = IdSequence::for_session();
        let watch = TurnCalls::new(Arc::clone(&live), routes)
            .watch(
                &MessageId::Native("m1".to_owned()),
                &identifiers,
                &route,
                &progress(),
            )
            .unwrap();
        let leg = BrokerLeg::connect(
            BrokerClient::new(
                broker.socket(),
                crate::current_uid(),
                FrameLimits::default(),
            )
            .unwrap(),
            Some(claim.clone()),
        )
        .await
        .unwrap()
        .with_identifiers(identifiers)
        .with_participant("bob")
        .with_send_gate(SendGate::new(
            Arc::new(dekopon_sync::AsyncRwLock::backpressure("room.writes", ())),
            || SendDecision::Admit,
        ))
        .with_call_watch(watch);
        let threads = ShellThreads::new(4, tokio::runtime::Handle::current());
        let (nested, nested_signal) = CancelSignal::pair();
        let tree = TreeContext::new(
            Limits {
                timeout: Duration::from_secs(60),
                ..Limits::default()
            },
            CallBudget::new(4),
            threads.clone(),
        )
        .with_parent_cancel(nested_signal);
        let outcome = tokio::task::spawn_blocking({
            let tree = tree.clone();
            move || {
                dekopon_shell::Interpreter::new(*tree.limits(), threads)
                    .run_with_tree("probe", &leg, &tree)
            }
        })
        .await
        .unwrap();
        assert_eq!(outcome.output, "probed");
        let parent = seen
            .lock()
            .take()
            .expect("the call was live while the broker ran it");
        Observed {
            live,
            parent,
            claim,
            tree,
            nested,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_live_call_carries_the_legs_current_claim_and_principal_until_it_ends() {
        let Observed {
            live,
            parent,
            mut claim,
            ..
        } = observe_one_call().await;

        if let Some(scope) = claim.scope.as_mut() {
            scope.participant = Some("bob".to_owned());
        }
        assert!(parent.claim.as_ref() == Some(&claim));
        assert_eq!(
            parent.principal.as_ref().map(PrincipalId::as_str),
            Some("speaker")
        );
        assert!(parent.gate.is_some());
        assert!(parent.origin.progress.is_some());
        assert!(live.calls.lock().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_live_call_keeps_the_calling_tree_whose_wait_ends_on_a_nested_signal() {
        let Observed {
            parent,
            tree,
            nested,
            ..
        } = observe_one_call().await;

        tree.calls().charge().unwrap();
        assert_eq!(parent.tree.calls().used(), tree.calls().used());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), parent.tree.cancelled())
                .await
                .is_err()
        );
        nested.cancel();
        tokio::time::timeout(Duration::from_secs(5), parent.tree.cancelled())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn calls_sharing_an_id_are_each_found_by_their_scope_and_end_only_themselves() {
        let routes = routes().await;
        let live = Arc::new(LiveCalls::default());
        let watch = TurnCalls::new(Arc::clone(&live), Arc::clone(&routes))
            .watch(
                &MessageId::Native("m1".to_owned()),
                &IdSequence::for_session(),
                &route(&routes, "writer"),
                &progress(),
            )
            .unwrap();
        let tree = TreeContext::new(
            Limits::default(),
            CallBudget::new(1),
            ShellThreads::new(1, tokio::runtime::Handle::current()),
        );
        let invocation: InvocationId = "shared-trace-5".parse().unwrap();
        let begin = |conversation: &str| {
            let claim = claim(
                "writer",
                ChatTransportKind::Local,
                direct(conversation),
                None,
            );
            let registered = watch.begin(CallStart {
                invocation: &invocation,
                tree: &tree,
                claim: Some(&claim),
                principal: Some(&"alice".parse().unwrap()),
                gate: None,
                work: None,
            });
            (scope_of(&claim, "alice", &invocation), registered)
        };
        let found = |scope: &Scope| {
            live.parent(scope).and_then(|call| {
                call.claim
                    .as_ref()
                    .and_then(|claim| claim.scope.as_ref())
                    .map(|chat| chat.conversation.id.clone())
            })
        };

        let (first, first_registered) = begin("first-thread");
        let (second, second_registered) = begin("second-thread");
        assert_eq!(found(&first).as_deref(), Some("first-thread"));
        assert_eq!(found(&second).as_deref(), Some("second-thread"));
        drop(second_registered);
        assert_eq!(found(&first).as_deref(), Some("first-thread"));
        assert_eq!(found(&second), None);
        drop(first_registered);
        assert!(live.calls.lock().is_empty());
    }

    #[tokio::test]
    async fn a_follow_triggered_turn_attaches_no_call_watch() {
        let routes = routes().await;
        let route = route(&routes, "writer");
        let calls = TurnCalls::new(Arc::new(LiveCalls::default()), routes);
        let identifiers = IdSequence::for_session();
        let progress = progress();

        assert!(
            calls
                .watch(
                    &MessageId::Follow("m1".to_owned(), 7),
                    &identifiers,
                    &route,
                    &progress
                )
                .is_none()
        );
        assert!(
            calls
                .watch(
                    &MessageId::Native("m1".to_owned()),
                    &identifiers,
                    &route,
                    &progress
                )
                .is_some()
        );
    }
}
