use std::{collections::HashMap, sync::Arc};

use dekopon_agent::{CallStart, CallWatch, IdSequence, ProgressSink};
use dekopon_broker_protocol::{Attestation, gateway_control::Scope};
use dekopon_concurrency::Mutex;
use dekopon_core::{InvocationId, PrincipalId};
use dekopon_process::{JobId, SubagentId, TreeContext};

use crate::{
    children::{HelperId, Histories},
    config::ModelConfig,
    progress::Tally,
    routes::{BoundRoute, RoutingTable},
};

pub(crate) struct LiveCalls {
    pub(crate) histories: Histories,
    calls: Mutex<HashMap<InvocationId, Vec<Arc<ParentCall>>>>,
}

impl Default for LiveCalls {
    fn default() -> Self {
        Self {
            histories: Histories::default(),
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

#[derive(Clone, Copy)]
pub(crate) enum Caller {
    Turn,
    Job(JobId),
    Subagent(Parent),
}

#[derive(Clone, Copy)]
pub(crate) enum Parent {
    Free(SubagentId),
    Blocked(Option<JobId>),
}

impl Caller {
    pub(crate) const fn job(self) -> Option<JobId> {
        match self {
            Self::Turn => None,
            Self::Job(id) => Some(id),
            Self::Subagent(Parent::Free(id)) => Some(id.job()),
            Self::Subagent(Parent::Blocked(job)) => job,
        }
    }

    pub(crate) const fn subagent(self) -> Option<SubagentId> {
        match self {
            Self::Subagent(Parent::Free(id)) => Some(id),
            Self::Turn | Self::Job(_) | Self::Subagent(Parent::Blocked(_)) => None,
        }
    }

    // A subagent cannot start jobs, so its own spawn blocks it, as a turn's does.
    pub(crate) fn child(self, number: impl FnOnce(JobId) -> Option<SubagentId>) -> Option<Self> {
        Some(Self::Subagent(match self {
            Self::Job(id) => Parent::Free(number(id)?),
            Self::Turn | Self::Subagent(_) => Parent::Blocked(self.job()),
        }))
    }
}

#[derive(Clone)]
pub(crate) struct Origin {
    pub(crate) notes: Arc<Mutex<dekopon_agent::prompt::ScriptNotes>>,
    pub(crate) invitation: Option<u64>,
    pub(crate) parent: Option<HelperId>,
    pub(crate) caller: Caller,
    pub(crate) identifiers: IdSequence,
    pub(crate) route: BoundRoute,
    pub(crate) routes: Arc<RoutingTable>,
    pub(crate) progress: Option<Arc<dyn ProgressSink>>,
    pub(crate) tally: Arc<Tally>,
}

pub(crate) struct ParentCall {
    pub(crate) claim: Option<Attestation>,
    pub(crate) principal: Option<PrincipalId>,
    pub(crate) tree: TreeContext,
    pub(crate) origin: Arc<Origin>,
    pub(crate) model: Arc<ModelConfig>,
}

impl ParentCall {
    fn answers(&self, scope: &Scope) -> bool {
        let Scope {
            principal,
            subject,
            agent,
            transport,
            transport_kind,
            conversation,
            invocation: _,
            provider: _,
        } = scope;
        self.principal.as_ref() == Some(principal)
            && self.claim.as_ref().is_some_and(|claim| {
                claim.subjects.name() == subject
                    && &claim.agent == agent
                    && claim.scope.as_ref().is_some_and(|chat| {
                        &chat.transport == transport
                            && &chat.kind == transport_kind
                            && &chat.conversation == conversation
                    })
            })
    }
}

#[derive(Clone)]
enum Running {
    Configured,
    Turn(tokio::sync::watch::Receiver<Arc<ModelConfig>>),
    Selected(Arc<ModelConfig>),
}

pub(crate) struct Watch {
    calls: Arc<LiveCalls>,
    origin: Arc<Origin>,
    running: Running,
}

impl Watch {
    pub(crate) fn child(
        calls: Arc<LiveCalls>,
        origin: Arc<Origin>,
        model: Arc<ModelConfig>,
    ) -> Arc<Self> {
        Arc::new(Self {
            calls,
            origin,
            running: Running::Selected(model),
        })
    }
}

impl CallWatch for Watch {
    fn begin(&self, call: CallStart<'_>) -> Box<dyn Send> {
        let invocation = call.invocation.clone();
        let model = match &self.running {
            Running::Configured => Arc::clone(&self.origin.route.model),
            Running::Turn(model) => Arc::clone(&model.borrow()),
            Running::Selected(model) => Arc::clone(model),
        };
        let entry = Arc::new(ParentCall {
            model,
            claim: call.claim.cloned(),
            principal: call.principal.cloned(),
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
    pub(crate) authority: Option<Arc<crate::children::Authority>>,
    pub(crate) notes: Arc<Mutex<dekopon_agent::prompt::ScriptNotes>>,
    pub(crate) invitation: Option<u64>,
    pub(crate) live: Arc<LiveCalls>,
    routes: Arc<RoutingTable>,
    running: Running,
    caller: Caller,
    tally: Arc<Tally>,
}

impl TurnCalls {
    pub(crate) fn new(live: Arc<LiveCalls>, routes: Arc<RoutingTable>) -> Self {
        Self {
            live,
            routes,
            notes: Arc::new(Mutex::new("turn.notes", Default::default())),
            invitation: None,
            authority: None,
            running: Running::Configured,
            caller: Caller::Turn,
            tally: Arc::default(),
        }
    }

    pub(crate) fn recheck(&mut self, leg: &dekopon_agent::BrokerLeg) {
        self.authority = crate::children::Authority::of(leg, self.invitation).map(Arc::new);
        if let Some(claim) = leg.attestation() {
            self.live
                .histories
                .recheck(claim, self.authority.as_deref());
        }
    }

    pub(crate) fn permits(
        &self,
        helpers: &[Arc<dekopon_agent::prompt::HelperRun>],
        private: impl Iterator<Item = u64>,
    ) -> bool {
        self.authority.as_ref().is_some_and(|auth| {
            self.live
                .histories
                .permits(auth, &self.routes, helpers, private)
        })
    }

    pub(crate) fn tally(&self) -> Arc<Tally> {
        Arc::clone(&self.tally)
    }

    pub(crate) fn select(&mut self, model: &Arc<ModelConfig>) {
        self.running = Running::Selected(Arc::clone(model));
    }

    pub(crate) fn track(
        &mut self,
        model: &Arc<ModelConfig>,
    ) -> tokio::sync::watch::Sender<Arc<ModelConfig>> {
        let (sender, current) = tokio::sync::watch::channel(Arc::clone(model));
        self.running = Running::Turn(current);
        sender
    }

    pub(crate) fn freeze_for_job(&mut self, id: JobId) {
        self.caller = Caller::Job(id);
        let private = self.notes.lock().private.clone();
        self.notes = Arc::new(Mutex::new(
            "job.notes",
            dekopon_agent::prompt::ScriptNotes {
                private,
                ..Default::default()
            },
        ));
        if let Running::Turn(current) = &self.running {
            let model = Arc::clone(&current.borrow());
            self.running = Running::Selected(model);
        }
    }

    pub(crate) fn bound(
        &self,
        identifiers: &IdSequence,
        route: &BoundRoute,
        progress: Option<&Arc<dyn ProgressSink>>,
    ) -> Arc<dyn CallWatch> {
        Arc::new(Watch {
            calls: Arc::clone(&self.live),
            running: self.running.clone(),
            origin: Arc::new(Origin {
                caller: self.caller,
                notes: Arc::clone(&self.notes),
                invitation: self.invitation,
                parent: None,
                identifiers: identifiers.clone(),
                route: route.clone(),
                routes: Arc::clone(&self.routes),
                progress: progress.cloned(),
                tally: Arc::clone(&self.tally),
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, time::Duration};

    use dekopon_agent::BrokerLeg;
    use dekopon_broker_protocol::{
        BrokerClient, BrokerRequest, ChatTransportKind, ConversationLevel, FrameLimits,
        ResponseEnvelope,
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
                    Some("speaker".parse().unwrap()),
                ),
                Vec::new(),
            ),
            (crate::tests::rendered("probed\n", "", 0), Vec::new()),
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
        let watch = TurnCalls::new(Arc::clone(&live), routes).bound(
            &identifiers,
            &route,
            Some(&progress()),
        );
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
        .with_call_watch(watch);
        dekopon_test_support::supply_worker();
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
        let watch = TurnCalls::new(Arc::clone(&live), Arc::clone(&routes)).bound(
            &IdSequence::for_session(),
            &route(&routes, "writer"),
            Some(&progress()),
        );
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
}
