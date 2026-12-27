use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use dekopon_agent::{
    BrokerLeg,
    arrival::{Arrival as _, Shown, Speaker},
    meta::EffectiveCapabilityView,
    prompt::{HelperRequest, HelperRun, PromptError, PromptOutcome},
    receipt::{ReadReceipt, Sent},
};
use dekopon_broker_protocol::Attestation;
use dekopon_concurrency::Mutex;
use dekopon_core::{CapabilityId, Effort, PrincipalId};
use dekopon_model::model::ModelMessage;
use dekopon_shell::CapabilityInvoker as _;

use super::{AnswerBy, ChildRefusal, ParentCall, Refused, Subagent, Task, failed, prompt};
use crate::metering::measure;
use dekopon_model::error::InferenceError;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, serde::Serialize)]
pub(crate) struct HelperId(pub(crate) u64);

impl fmt::Display for HelperId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "s{}", self.0)
    }
}

pub(crate) enum Assignment {
    Start(Task, String),
    Continue(Arc<Spawn>, String, Option<Sent>),
}

#[derive(Clone)]
pub(crate) struct Spawn {
    pub(crate) model: Arc<crate::config::ModelConfig>,
    pub(crate) body: Arc<str>,
    id: HelperId,
    pub(super) effort: Option<Effort>,
    pub(super) cache_key: String,
}

impl Spawn {
    fn bytes(&self) -> usize {
        self.body.len() + self.model.name().len() + self.cache_key.len()
    }
}

#[derive(PartialEq, serde::Serialize)]
struct Rights {
    capabilities: Vec<EffectiveCapabilityView>,
    space: Option<Vec<CapabilityId>>,
}

impl Rights {
    fn of(leg: &BrokerLeg) -> Self {
        Self {
            capabilities: leg.effective_capabilities(),
            space: leg.space_grants().map(<[_]>::to_vec),
        }
    }
}

pub(super) struct Attempt {
    pub(super) prompt: String,
    pub(super) receipt: Option<ReadReceipt>,
    pub(super) spawn: Arc<Spawn>,
    pub(super) checkpoint: Option<HelperRequest>,
    runs: Vec<Run>,
    started: Instant,
    job: Option<u64>,
}

#[derive(serde::Serialize)]
struct Run {
    end: usize,
    cause: Cause,
    elapsed_ms: u128,
    job: Option<u64>,
}

#[derive(serde::Serialize)]
enum Cause {
    Answer,
    Partial(String),
    Failed(String),
    Deadline(String),
    Budget(String),
    Stopped,
}

impl Cause {
    fn of(outcome: &Result<PromptOutcome, PromptError>) -> Self {
        match outcome {
            Ok(answer) => answer
                .limit
                .as_ref()
                .map_or(Self::Answer, |limit| Self::Partial(limit.to_string())),
            Err(PromptError::Cancelled | PromptError::Model(InferenceError::Cancelled)) => {
                Self::Stopped
            }
            Err(
                error @ (PromptError::OutOfTime { .. }
                | PromptError::Model(InferenceError::DeadlineExceeded)),
            ) => Self::Deadline(error.to_string()),
            Err(
                error @ (PromptError::OutOfTokens(_)
                | PromptError::Model(InferenceError::OverBudget(_))),
            ) => Self::Budget(error.to_string()),
            Err(error) => Self::Failed(error.to_string()),
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Answer => "answered",
            Self::Partial(_) => "partial answer",
            Self::Failed(_) => "failed",
            Self::Deadline(_) => "deadline",
            Self::Budget(_) => "token budget",
            Self::Stopped => "stopped",
        }
    }

    fn detail(&self) -> Option<&str> {
        match self {
            Self::Partial(reason)
            | Self::Failed(reason)
            | Self::Deadline(reason)
            | Self::Budget(reason) => Some(reason),
            Self::Answer | Self::Stopped => None,
        }
    }
}

pub(super) struct Pending {
    id: HelperId,
    child: Arc<Subagent>,
    saved: Result<(Box<Saved>, usize), Unavailable>,
}

struct Saved {
    request: HelperRequest,
    runs: Vec<Run>,
    pending: Vec<String>,
    ended: Instant,
}

#[derive(PartialEq, serde::Serialize)]
pub(crate) struct Authority {
    claim: Attestation,
    principal: PrincipalId,
    rights: Rights,
    invitation: Option<u64>,
}

impl Authority {
    pub(crate) fn of(leg: &BrokerLeg, invitation: Option<u64>) -> Option<Self> {
        let mut claim = leg.attestation()?.clone();
        claim.invocation = None;
        let scope = claim.scope.as_mut()?;
        scope.trigger = dekopon_broker_protocol::Trigger::Message;
        scope.delivery = None;
        scope.participant = None;
        scope.github = None;
        Some(Self {
            claim,
            principal: leg.participant()?.principal.clone(),
            rights: Rights::of(leg),
            invitation,
        })
    }

    fn still_allowed_by(&self, current: &Self) -> bool {
        self.claim == current.claim
            && self.principal == current.principal
            && self.invitation == current.invitation
            && self
                .rights
                .capabilities
                .iter()
                .all(|grant| current.rights.capabilities.contains(grant))
            && self.rights.space.as_ref().is_none_or(|required| {
                current
                    .rights
                    .space
                    .as_ref()
                    .is_some_and(|grants| required.iter().all(|grant| grants.contains(grant)))
            })
    }

    fn same_chat(&self, claim: &Attestation) -> bool {
        self.claim.agent == claim.agent
            && self
                .claim
                .scope
                .as_ref()
                .zip(claim.scope.as_ref())
                .is_some_and(|(a, b)| {
                    a.kind == b.kind
                        && a.transport == b.transport
                        && a.conversation == b.conversation
                })
    }

    fn owns(&self, parent: &ParentCall) -> bool {
        parent.principal.as_ref() == Some(&self.principal)
            && self.invitation == parent.origin.invitation
            && parent.claim.as_ref().is_some_and(|claim| {
                self.same_chat(claim)
                    && self.claim.subjects == claim.subjects
                    && self
                        .claim
                        .scope
                        .as_ref()
                        .zip(claim.scope.as_ref())
                        .is_some_and(|(a, b)| a.level == b.level)
            })
    }
}

enum Phase {
    Live {
        child: Weak<Subagent>,
        answers: AnswerBy,
        run: Arc<HelperRun>,
    },
    Ended(Box<Saved>),
}

struct Record {
    owner: Arc<Authority>,
    parent: Option<HelperId>,
    spawn: Arc<Spawn>,
    phase: Phase,
    updated: Instant,
    charge: Charge,
}

impl Record {
    fn owned(&self, parent: &ParentCall) -> bool {
        self.parent == parent.origin.parent
            && self.owner.owns(parent)
            && self.same_model(&parent.origin.routes)
    }

    fn same_model(&self, routes: &crate::routes::RoutingTable) -> bool {
        routes.models.get(self.spawn.model.name()) == Some(&self.spawn.model)
    }

    fn fresh(&self, now: Instant) -> bool {
        match &self.phase {
            Phase::Live { child, .. } => child.strong_count() > 0,
            Phase::Ended(saved) => {
                now.saturating_duration_since(saved.ended) < Duration::from_secs(24 * 3600)
            }
        }
    }
}

type Records = HashMap<HelperId, Record>;

struct Delivery {
    run: Weak<HelperRun>,
    owner: Arc<Authority>,
    model: Arc<crate::config::ModelConfig>,
}

#[derive(Default)]
struct Store {
    records: Records,
    deliveries: HashMap<(HelperId, usize), Delivery>,
}

pub(crate) struct Histories {
    store: Mutex<Store>,
    pub(crate) retained: Arc<AtomicUsize>,
}

impl Default for Histories {
    fn default() -> Self {
        Self {
            store: Mutex::new("children.histories", Store::default()),
            retained: Arc::default(),
        }
    }
}

pub(crate) enum Destination {
    Live(Arc<Spawn>),
    Ended(Arc<Spawn>),
}

impl Assignment {
    pub(super) fn id(&self) -> Result<HelperId, ChildRefusal> {
        match self {
            Self::Start(..) => Ok(HelperId(getrandom::u64().map_err(failed)?.max(1))),
            Self::Continue(spawn, ..) => Ok(spawn.id),
        }
    }
}

impl Histories {
    pub(crate) fn permits(
        &self,
        owner: &Authority,
        routes: &crate::routes::RoutingTable,
        helpers: &[Arc<HelperRun>],
        mut private: impl Iterator<Item = u64>,
    ) -> bool {
        let store = self.store.lock();
        helpers.iter().all(|run| {
            store
                .deliveries
                .get(&(HelperId(run.id), run.number))
                .is_some_and(|delivery| {
                    delivery.run.ptr_eq(&Arc::downgrade(run))
                        && delivery.owner.still_allowed_by(owner)
                        && routes.models.get(delivery.model.name()) == Some(&delivery.model)
                })
        }) && private.all(|id| {
            store.records.get(&HelperId(id)).is_some_and(|record| {
                record.parent.is_none()
                    && record.owner.as_ref() == owner
                    && record.same_model(routes)
                    && record.fresh(Instant::now())
            })
        })
    }

    pub(crate) fn recheck(&self, claim: &Attestation, owner: Option<&Authority>) {
        let now = Instant::now();
        let unaffected =
            |prior: &Authority| !prior.same_chat(claim) || prior.claim.subjects != claim.subjects;
        let mut store = self.store.lock();
        store.records.retain(|_, record| {
            record.fresh(now) && (unaffected(&record.owner) || owner == Some(&record.owner))
        });
        store.deliveries.retain(|_, delivery| {
            delivery.run.strong_count() > 0
                && (unaffected(&delivery.owner)
                    || owner.is_some_and(|current| delivery.owner.still_allowed_by(current)))
        });
    }

    pub(crate) fn forget(&self, claim: &Attestation) {
        let mut store = self.store.lock();
        store
            .records
            .retain(|_, record| !record.owner.same_chat(claim));
        store
            .deliveries
            .retain(|_, delivery| !delivery.owner.same_chat(claim));
    }

    pub(crate) fn lookup(&self, id: HelperId, parent: &ParentCall) -> Option<Destination> {
        let mut store = self.store.lock();
        let records = &mut store.records;
        records.retain(|_, record| record.fresh(Instant::now()));
        let record = records.get(&id).filter(|record| record.owned(parent))?;
        let spawn = Arc::clone(&record.spawn);
        Some(match record.phase {
            Phase::Live { .. } => Destination::Live(spawn),
            Phase::Ended(_) => Destination::Ended(spawn),
        })
    }

    pub(crate) fn deliver(
        &self,
        spawn: &Arc<Spawn>,
        current: &Authority,
        mut message: crate::session::FromParent,
        sent: Option<&Sent>,
    ) -> Result<usize, Refused> {
        let mut store = self.store.lock();
        let records = &mut store.records;
        let record = records
            .get(&spawn.id)
            .filter(|r| Arc::ptr_eq(&r.spawn, spawn))
            .ok_or(Refused::Finished)?;
        if record.owner.as_ref() != current {
            records.remove(&spawn.id);
            return Err(Refused::Finished);
        }
        match &record.phase {
            Phase::Live {
                child,
                answers,
                run,
            } => {
                let child = child.upgrade().ok_or(Refused::Finished)?;
                message.answers = *answers;
                let lands = message.lands();
                let text = message.words().at_arrival().ok_or(Refused::Finished)?;
                child.arrive(&lands, &Shown::new(text), sent)?;
                child.answered();
                Ok(run.number)
            }
            Phase::Ended(_) => Err(Refused::Finished),
        }
    }

    pub(super) fn open(
        &self,
        assignment: Assignment,
        id: HelperId,
        parent: &ParentCall,
        leg: &BrokerLeg,
        running: (&Arc<Subagent>, AnswerBy),
    ) -> Result<Attempt, ChildRefusal> {
        let (child, answers) = running;
        let owner =
            Authority::of(leg, parent.origin.invitation).ok_or(ChildRefusal::Unavailable)?;
        if !owner.owns(parent) || parent.tree.is_cancelled() {
            return Err(ChildRefusal::Unavailable);
        }
        let started = Instant::now();
        let job = parent.origin.caller.job().map(|job| job.get());
        let mut store = self.store.lock();
        let records = &mut store.records;
        records.retain(|_, record| record.fresh(started));
        let (attempt, charge) = match assignment {
            Assignment::Start(task, body) => {
                if records.contains_key(&id) {
                    return Err(ChildRefusal::Unavailable);
                }
                let spawn = Arc::new(Spawn {
                    model: parent
                        .origin
                        .routes
                        .models
                        .get(&child.model)
                        .cloned()
                        .ok_or(ChildRefusal::UnknownModel)?,
                    id,
                    body: body.into(),
                    effort: task.effort,
                    cache_key: crate::cache_key::for_subagent().map_err(failed)?,
                });
                let bytes = spawn.bytes() + measure(&owner).map_err(failed)?;
                (
                    Attempt {
                        spawn,
                        prompt: prompt(task, answers),
                        receipt: None,
                        checkpoint: None,
                        runs: Vec::new(),
                        started,
                        job,
                    },
                    reserve(records, &self.retained, bytes).map_err(failed)?,
                )
            }
            Assignment::Continue(spawn, direction, sent) => {
                let Some(record) = records
                    .get(&id)
                    .filter(|r| r.owned(parent) && Arc::ptr_eq(&r.spawn, &spawn))
                else {
                    return Err(ChildRefusal::Unavailable);
                };
                if &owner != record.owner.as_ref()
                    || !leg.is_granted(dekopon_broker_protocol::gateway_control::MESSAGE_CAPABILITY)
                {
                    records.remove(&id);
                    return Err(ChildRefusal::AccessChanged);
                }
                let record = records.remove(&id).ok_or(ChildRefusal::Unavailable)?;
                let saved = match record.phase {
                    Phase::Ended(saved) => saved,
                    Phase::Live { .. } => return Err(ChildRefusal::Unavailable),
                };
                let Saved {
                    mut request,
                    runs,
                    pending,
                    ..
                } = *saved;
                for text in pending {
                    request.append_unread(text);
                }
                (
                    Attempt {
                        spawn: Arc::new((*spawn).clone()),
                        prompt: Speaker::ParentAgent(answers).render(&direction),
                        receipt: sent
                            .map(|sent| ReadReceipt::accepted(sent, tracing::Span::current())),
                        checkpoint: Some(request),
                        runs,
                        started,
                        job,
                    },
                    record.charge,
                )
            }
        };
        let number = attempt.runs.len() + 1;
        let owner = Arc::new(owner);
        let run = Arc::new(HelperRun {
            id: id.0,
            number,
            unavailable: Default::default(),
        });
        records.insert(
            id,
            Record {
                owner: Arc::clone(&owner),
                parent: parent.origin.parent,
                spawn: Arc::clone(&attempt.spawn),
                phase: Phase::Live {
                    child: Arc::downgrade(child),
                    answers,
                    run: Arc::clone(&run),
                },
                updated: started,
                charge,
            },
        );
        if parent.origin.parent.is_none() {
            store
                .deliveries
                .retain(|_, delivery| delivery.run.strong_count() > 0);
            store.deliveries.insert(
                (id, number),
                Delivery {
                    run: Arc::downgrade(&run),
                    owner,
                    model: Arc::clone(&attempt.spawn.model),
                },
            );
        }
        parent.origin.notes.lock().helpers.push(run);
        Ok(attempt)
    }
}

impl Attempt {
    pub(super) fn finish(
        mut self,
        leg: &BrokerLeg,
        child: Arc<Subagent>,
        outcome: &Result<PromptOutcome, PromptError>,
    ) -> Pending {
        let id = self.spawn.id;
        let (pending, deadline) = child.unread();
        let saved = (|| {
            if leg.has_uncertain_call() {
                return Err(Unavailable::Uncertain);
            }
            let request = self.checkpoint.take().ok_or(Unavailable::Incomplete)?;
            self.runs.push(Run {
                end: request.messages().len(),
                cause: deadline.map_or_else(
                    || Cause::of(outcome),
                    |allowed| Cause::Deadline(format!("deadline after {} s", allowed.as_secs())),
                ),
                elapsed_ms: self.started.elapsed().as_millis(),
                job: self.job,
            });
            let bytes = check_exchanges(request.messages())?
                + measure(&(&request, &self.runs, &pending))?
                + self.spawn.bytes();
            Ok((
                Box::new(Saved {
                    request,
                    runs: self.runs,
                    pending,
                    ended: Instant::now(),
                }),
                bytes,
            ))
        })();
        Pending { id, child, saved }
    }
}

impl Histories {
    pub(super) fn publish(&self, pending: Pending) -> Result<HelperId, Unavailable> {
        let Pending { id, child, saved } = pending;
        let mut store = self.store.lock();
        let records = &mut store.records;
        let run = match &records.get(&id).ok_or(Unavailable::Incomplete)?.phase {
            Phase::Live {
                child: running,
                run,
                ..
            } if running.ptr_eq(&Arc::downgrade(&child)) => Arc::clone(run),
            Phase::Live { .. } | Phase::Ended(_) => return Err(Unavailable::Incomplete),
        };
        let mut record = records.remove(&id).ok_or(Unavailable::Incomplete)?;
        let (saved, charge) = saved
            .and_then(|(saved, bytes)| {
                let bytes = bytes + measure(record.owner.as_ref())?;
                drop(record.charge);
                Ok((saved, reserve(records, &self.retained, bytes)?))
            })
            .inspect_err(|error| {
                run.unavailable.get_or_init(|| error.to_string());
            })?;
        record.charge = charge;
        record.updated = saved.ended;
        record.phase = Phase::Ended(saved);
        records.insert(id, record);
        Ok(id)
    }
}

fn reserve(
    records: &mut Records,
    total: &Arc<AtomicUsize>,
    bytes: usize,
) -> Result<Charge, Unavailable> {
    loop {
        match Charge::reserve(total, bytes) {
            Err(Unavailable::Full) => {
                let oldest = records
                    .iter()
                    .filter_map(|(id, record)| match &record.phase {
                        Phase::Live { .. } => None,
                        Phase::Ended(saved) => Some((*id, saved.ended)),
                    })
                    .min_by_key(|(_, ended)| *ended)
                    .ok_or(Unavailable::Full)?;
                records.remove(&oldest.0);
            }
            result => return result,
        }
    }
}

mod pages;
pub(crate) use pages::{PageError, Query};

#[derive(Debug, thiserror::Error)]
pub(crate) enum Unavailable {
    #[error("a call may have taken effect")]
    Uncertain,
    #[error("the helper's history is incomplete")]
    Incomplete,
    #[error("the helper's history exceeds 4 MiB")]
    TooLarge,
    #[error("helper histories would exceed 64 MiB")]
    Full,
    #[error("the helper's history could not be measured")]
    Measure(#[from] serde_json::Error),
}

pub(super) struct Charge {
    total: Arc<AtomicUsize>,
    bytes: usize,
}

impl Charge {
    const PER_HELPER: usize = 4 * 1024 * 1024;
    const TOTAL: usize = 64 * 1024 * 1024;

    fn reserve(total: &Arc<AtomicUsize>, bytes: usize) -> Result<Self, Unavailable> {
        if bytes > Self::PER_HELPER {
            return Err(Unavailable::TooLarge);
        }
        total
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|next| *next <= Self::TOTAL)
            })
            .map_err(|_used| Unavailable::Full)?;
        Ok(Self {
            total: Arc::clone(total),
            bytes,
        })
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.total.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

fn check_exchanges(messages: &[ModelMessage]) -> Result<usize, Unavailable> {
    let mut pending: std::slice::Iter<dekopon_model::model::ModelToolCall> = [].iter();
    let mut extra = 0;
    for message in messages {
        match message {
            ModelMessage::ToolResults { tool_call_id, .. } => {
                if pending.next().map(|call| &call.id) != Some(tool_call_id) {
                    return Err(Unavailable::Incomplete);
                }
            }
            _ if pending.len() != 0 => return Err(Unavailable::Incomplete),
            ModelMessage::Assistant { turn } => {
                pending = turn.tool_calls.iter();
                extra += measure(&turn.model_key())?;
                for block in turn.opaque_reasoning()? {
                    extra += block.bytes().len();
                }
            }
            ModelMessage::Journal { .. } => return Err(Unavailable::Incomplete),
            ModelMessage::System { .. } | ModelMessage::User { .. } => {}
        }
    }
    if pending.len() != 0 {
        return Err(Unavailable::Incomplete);
    }
    Ok(extra)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn only_idle_histories_expire_and_the_oldest_is_evicted_first() {
        use crate::children::tests::{Fixture, claim, direct, task};
        let fixture = Fixture::new(false, Vec::new(), 2).await;
        let tree = fixture.tree(Duration::from_secs(60));
        let turn = fixture.register(
            &claim(
                "writer",
                dekopon_broker_protocol::ChatTransportKind::Local,
                direct("second"),
                None,
            ),
            &tree,
        );
        let parent = fixture.call(&turn);
        for text in ["first", "second"] {
            fixture
                .children
                .run(Arc::clone(&parent), "local-qwen", task(text))
                .await
                .unwrap();
        }
        let histories = &fixture.live.histories;
        let runs = parent.origin.notes.lock().helpers.clone();
        let first = HelperId(runs[0].id);
        let last = HelperId(runs[1].id);
        assert!(histories.lookup(first, &parent).is_some());
        assert!(Histories::default().lookup(first, &parent).is_none());
        {
            let mut store = histories.store.lock();
            let records = &mut store.records;
            let ended = records[&first].updated;
            assert!(records[&first].fresh(ended + Duration::from_secs(23 * 3600)));
            assert!(!records[&first].fresh(ended + Duration::from_secs(24 * 3600)));
            let total = &fixture.live.histories.retained;
            let _held: Vec<_> = (0..15)
                .map(|_| Charge::reserve(total, Charge::PER_HELPER).unwrap())
                .collect();
            let _rest =
                Charge::reserve(total, Charge::TOTAL - total.load(Ordering::Relaxed)).unwrap();
            let _new = reserve(records, total, 1).unwrap();
            assert!(!records.contains_key(&first));
            assert!(records.contains_key(&last));
        }
        crate::jobs::tests::assert_helper_delivery(&fixture, &parent).await;
    }

    #[test]
    fn pickup_reserves_whole_histories_and_releases_the_space_on_drop() {
        let total = Arc::default();
        assert!(matches!(
            Charge::reserve(&total, 4 * 1024 * 1024 + 1),
            Err(Unavailable::TooLarge)
        ));
        let mut charges: Vec<_> = (0..16)
            .map(|_| Charge::reserve(&total, 4 * 1024 * 1024).unwrap())
            .collect();
        assert!(matches!(Charge::reserve(&total, 1), Err(Unavailable::Full)));
        charges.pop();
        assert!(Charge::reserve(&total, 1).is_ok());
        drop(charges);
        assert_eq!(total.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn pickup_refuses_missing_or_misordered_results() {
        let mut batch = crate::tests::script_call("echo a");
        let mut second = crate::tests::script_call("echo b");
        second.tool_calls[0].id = "second".into();
        batch.tool_calls.extend(second.tool_calls);
        let assistant = dekopon_model::model::assistant_message(&batch);
        let a = ModelMessage::tool("script-call", "a");
        let b = ModelMessage::tool("second", "b");
        for bad in [
            vec![assistant.clone(), a.clone()],
            vec![assistant.clone(), b.clone(), a.clone()],
        ] {
            assert!(matches!(
                check_exchanges(&bad),
                Err(Unavailable::Incomplete)
            ));
        }
        check_exchanges(&[assistant, a, b]).unwrap();
    }
}
