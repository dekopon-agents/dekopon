use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use dekopon_agent::{
    BrokerLeg,
    arrival::{Arrival as _, Shown, Speaker},
    prompt::HelperRequest,
    receipt::{ReadReceipt, Sent},
};
use dekopon_broker_protocol::{ContinuityPolicy, gateway_control::MESSAGE_CAPABILITY};
use dekopon_concurrency::Mutex;
use dekopon_core::{AgentId, Effort};
use dekopon_model::model::ModelMessage;
use dekopon_shell::CapabilityInvoker as _;

use super::{AnswerBy, ChildRefusal, ParentCall, Refused, Subagent, Task, failed, prompt};
use crate::metering::measure;
use crate::{jobs::JobOwner, memory::record::GrantDigest};

mod logs;
pub(super) use logs::Ending;
pub(super) use logs::LiveLog;
pub(crate) use logs::LogError;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, serde::Serialize)]
pub(crate) struct HelperId(pub(crate) u64);

impl fmt::Display for HelperId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "s{}", self.0)
    }
}

pub(crate) enum Assignment {
    Start(Task, String),
    Continue(Arc<Spawn>, String, Option<ReadReceipt>),
}

#[derive(Clone)]
pub(crate) struct Spawn {
    pub(crate) model: Arc<crate::config::ModelConfig>,
    pub(crate) body: Arc<str>,
    pub(crate) id: HelperId,
    task: Arc<str>,
    pub(super) effort: Option<Effort>,
    pub(super) cache_key: String,
}

impl Spawn {
    fn bytes(&self) -> usize {
        self.task.len() + self.body.len() + self.model.name().len() + self.cache_key.len()
    }
}

pub(super) struct Attempt {
    pub(super) prompt: String,
    pub(super) receipt: Option<ReadReceipt>,
    pub(super) spawn: Arc<Spawn>,
    pub(super) checkpoint: Option<HelperRequest>,
}

pub(super) struct Pending {
    id: HelperId,
    child: Arc<Subagent>,
    saved: Result<(Box<Saved>, usize), Unavailable>,
}

struct Saved {
    request: HelperRequest,
    pending: Vec<Shown>,
    ended: Instant,
    ending: Ending,
}

enum Phase {
    Live {
        child: Weak<Subagent>,
        answers: AnswerBy,
    },
    Ended(Box<Saved>),
    Lost {
        ended: Instant,
        reason: String,
    },
}

struct Record {
    started: Instant,
    owner: JobOwner,
    memory: Arc<str>,
    agent: AgentId,
    parent: Option<HelperId>,
    turn: Option<Weak<HelperTurn>>,
    grant: GrantDigest,
    spawn: Arc<Spawn>,
    phase: Phase,
    charge: Charge,
}

impl Record {
    fn owned(&self, parent: &ParentCall) -> bool {
        self.parent == parent.origin.parent
            && parent.claim.as_ref().is_some_and(|claim| {
                self.agent == claim.agent
                    && JobOwner::from_claim(claim).as_ref() == Some(&self.owner)
            })
            && match (&self.turn, parent.origin.route.memory.window()) {
                (Some(turn), None) => turn.ptr_eq(&Arc::downgrade(&parent.origin.turn)),
                (None, Some(_)) => true,
                (None, None) | (Some(_), Some(_)) => false,
            }
    }

    fn accepts(&self, leg: &BrokerLeg) -> bool {
        leg.is_granted(MESSAGE_CAPABILITY) && self.continuous(required_grant(leg).as_ref())
    }

    fn continuous(&self, required: Option<&GrantDigest>) -> bool {
        required.is_none_or(|grant| self.grant == *grant)
    }

    fn fresh(&self, now: Instant) -> bool {
        if self
            .turn
            .as_ref()
            .is_some_and(|turn| turn.strong_count() == 0)
        {
            return false;
        }
        let ended = match &self.phase {
            Phase::Live { child, .. } => return child.strong_count() > 0,
            Phase::Ended(saved) => saved.ended,
            Phase::Lost { ended, .. } => *ended,
        };
        now.saturating_duration_since(ended) < Duration::from_secs(24 * 3600)
    }
}

fn required_grant(leg: &BrokerLeg) -> Option<GrantDigest> {
    match leg.continuity_policy() {
        ContinuityPolicy::Relaxed => None,
        ContinuityPolicy::Paranoid => Some(GrantDigest::of(&leg.granted())),
    }
}

type Records = HashMap<HelperId, Record>;

#[derive(Default)]
pub(crate) struct HelperTurn {
    pub(crate) foreground: crate::session::Foreground,
    pub(crate) memory: Arc<str>,
    records: OnceLock<Arc<Mutex<Records>>>,
}

impl HelperTurn {
    pub(crate) fn new(memory: &str, foreground: crate::session::Foreground) -> Self {
        Self {
            foreground,
            memory: Arc::from(memory),
            records: OnceLock::new(),
        }
    }
}

impl Drop for HelperTurn {
    fn drop(&mut self) {
        if let Some(records) = self.records.get() {
            let now = Instant::now();
            records.lock().retain(|_, record| record.fresh(now));
        }
    }
}

pub(crate) struct Histories {
    records: Arc<Mutex<Records>>,
    pub(crate) retained: Arc<AtomicUsize>,
}

impl Default for Histories {
    fn default() -> Self {
        Self {
            records: Arc::new(Mutex::new("children.histories", Records::new())),
            retained: Arc::default(),
        }
    }
}

pub(crate) enum Undelivered {
    AccessChanged,
    Mailbox(Refused),
}

enum Opening {
    Start(Task),
    Resume {
        direction: String,
        request: HelperRequest,
        receipt: Option<ReadReceipt>,
    },
}

pub(crate) enum Destination {
    Live(Arc<Spawn>),
    Ended(Arc<Spawn>),
    Changed(String),
}

impl Assignment {
    pub(super) fn identity(&self) -> Result<(HelperId, &str), ChildRefusal> {
        match self {
            Self::Start(task, _) => Ok((
                HelperId(getrandom::u64().map_err(failed)?.max(1)),
                &task.task,
            )),
            Self::Continue(spawn, ..) => Ok((spawn.id, &spawn.task)),
        }
    }
}

impl Histories {
    pub(crate) fn forget(&self, memory: &str) {
        self.records
            .lock()
            .retain(|_, record| record.memory.as_ref() != memory);
    }

    pub(crate) fn lookup(&self, id: HelperId, parent: &ParentCall) -> Option<Destination> {
        let now = Instant::now();
        let mut records = self.records.lock();
        records.retain(|_, record| record.fresh(now));
        let record = records.get(&id).filter(|record| record.owned(parent))?;
        let model = &record.spawn.model;
        if parent.origin.routes.models.get(model.name()) != Some(model) {
            return Some(Destination::Changed(model.name().to_owned()));
        }
        let spawn = Arc::clone(&record.spawn);
        Some(match record.phase {
            Phase::Live { .. } => Destination::Live(spawn),
            Phase::Ended(_) => Destination::Ended(spawn),
            Phase::Lost { .. } => return None,
        })
    }

    pub(crate) fn deliver(
        &self,
        spawn: &Arc<Spawn>,
        leg: &BrokerLeg,
        mut message: crate::session::FromParent,
        sent: Option<&Sent>,
    ) -> Result<(), Undelivered> {
        let records = self.records.lock();
        let record = records
            .get(&spawn.id)
            .filter(|r| Arc::ptr_eq(&r.spawn, spawn))
            .ok_or(Undelivered::Mailbox(Refused::Finished))?;
        if !record.accepts(leg) {
            return Err(Undelivered::AccessChanged);
        }
        match &record.phase {
            Phase::Live { child, answers } => {
                let child = child
                    .upgrade()
                    .ok_or(Undelivered::Mailbox(Refused::Finished))?;
                message.answers = *answers;
                let lands = message.lands();
                let text = message
                    .words()
                    .at_arrival()
                    .ok_or(Undelivered::Mailbox(Refused::Finished))?;
                child
                    .arrive(&lands, &Shown::new(text), sent)
                    .map_err(Undelivered::Mailbox)?;
                child.answered();
                Ok(())
            }
            Phase::Ended(_) | Phase::Lost { .. } => Err(Undelivered::Mailbox(Refused::Finished)),
        }
    }

    pub(super) fn open(
        &self,
        assignment: Assignment,
        parent: &ParentCall,
        leg: &BrokerLeg,
        child: &Arc<Subagent>,
        attach: impl FnOnce() -> AnswerBy,
    ) -> Result<Attempt, ChildRefusal> {
        let id = child.id;
        let claim = parent.claim.as_ref().ok_or(ChildRefusal::Unavailable)?;
        let owner = JobOwner::from_claim(claim).ok_or(ChildRefusal::Unavailable)?;
        let grant = GrantDigest::of(&leg.granted());
        let now = Instant::now();
        let mut records = self.records.lock();
        records.retain(|_, record| record.fresh(now));
        if parent.tree.is_cancelled() || child.remaining(now).is_none() {
            return Err(ChildRefusal::Cancelled);
        }
        let (spawn, charge, opening) = match assignment {
            Assignment::Start(task, body) => {
                if records.contains_key(&id) {
                    return Err(ChildRefusal::Unavailable);
                }
                let note = child.note.lock();
                let spawn = Arc::new(Spawn {
                    model: parent
                        .origin
                        .routes
                        .models
                        .get(&note.model)
                        .cloned()
                        .ok_or(ChildRefusal::UnknownModel)?,
                    id,
                    task: Arc::clone(&child.task),
                    body: body.into(),
                    effort: task.effort,
                    cache_key: crate::cache_key::for_subagent().map_err(failed)?,
                });
                let bytes = spawn.bytes()
                    + owner.bytes()
                    + claim.agent.as_str().len()
                    + parent.origin.turn.memory.len();
                let charge = reserve(&mut records, &self.retained, bytes).map_err(failed)?;
                (spawn, charge, Opening::Start(task))
            }
            Assignment::Continue(spawn, direction, receipt) => {
                let record = records
                    .get(&id)
                    .filter(|r| r.owned(parent))
                    .ok_or(ChildRefusal::Unavailable)?;
                match record.phase {
                    Phase::Ended(_) if Arc::ptr_eq(&record.spawn, &spawn) => {}
                    Phase::Lost { .. } => return Err(ChildRefusal::Unavailable),
                    Phase::Ended(_) | Phase::Live { .. } => return Err(ChildRefusal::Finishing),
                }
                if !record.accepts(leg) {
                    return Err(ChildRefusal::AccessChanged);
                }
                let record = records.remove(&id).ok_or(ChildRefusal::Unavailable)?;
                let saved = match record.phase {
                    Phase::Ended(saved) => saved,
                    Phase::Live { .. } | Phase::Lost { .. } => return Err(ChildRefusal::Finishing),
                };
                let Saved {
                    mut request,
                    pending,
                    ..
                } = *saved;
                for shown in pending {
                    request.append_unread(shown);
                }
                if let Some(receipt) = &receipt {
                    receipt.accept();
                }
                (
                    Arc::new((*spawn).clone()),
                    record.charge,
                    Opening::Resume {
                        direction,
                        request,
                        receipt,
                    },
                )
            }
        };
        let answers = attach();
        records.insert(
            id,
            Record {
                started: now,
                owner,
                memory: Arc::clone(&parent.origin.turn.memory),
                grant,
                agent: claim.agent.clone(),
                turn: parent.origin.route.memory.window().is_none().then(|| {
                    let turn = &parent.origin.turn;
                    turn.records.get_or_init(|| Arc::clone(&self.records));
                    Arc::downgrade(turn)
                }),
                parent: parent.origin.parent,
                spawn: Arc::clone(&spawn),
                phase: Phase::Live {
                    child: Arc::downgrade(child),
                    answers,
                },
                charge,
            },
        );
        parent
            .origin
            .notes
            .lock()
            .runs
            .record(Arc::clone(&child.note));
        if let Some(job) = &parent.tree.job_artifacts {
            job.record_subagent(Arc::clone(&child.note));
        }
        Ok(match opening {
            Opening::Start(task) => Attempt {
                spawn,
                prompt: prompt(task, answers),
                checkpoint: None,
                receipt: None,
            },
            Opening::Resume {
                direction,
                request,
                receipt,
            } => Attempt {
                spawn,
                prompt: Speaker::ParentAgent(answers).render(&direction),
                checkpoint: Some(request),
                receipt,
            },
        })
    }
}

impl Attempt {
    pub(super) fn finish(self, child: Arc<Subagent>, ending: Ending) -> Pending {
        let id = self.spawn.id;
        let pending = child.unread();
        let saved = (|| {
            let request = self.checkpoint.ok_or(Unavailable::Incomplete)?;
            let bytes = check_exchanges(request.messages())?
                + measure(&request)?
                + pending
                    .iter()
                    .map(|shown| shown.text().len())
                    .sum::<usize>()
                + self.spawn.bytes()
                + ending.detail().len();
            Ok((
                Box::new(Saved {
                    request,
                    pending,
                    ended: Instant::now(),
                    ending,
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
        let mut records = self.records.lock();
        match &records.get(&id).ok_or(Unavailable::Incomplete)?.phase {
            Phase::Live { child: running, .. } if running.ptr_eq(&Arc::downgrade(&child)) => {}
            Phase::Live { .. } | Phase::Ended(_) | Phase::Lost { .. } => {
                return Err(Unavailable::Incomplete);
            }
        };
        let mut record = records.remove(&id).ok_or(Unavailable::Incomplete)?;
        let metadata = record.owner.bytes() + record.agent.as_str().len() + record.memory.len();
        drop(record.charge);
        let saved = saved.and_then(|(saved, bytes)| {
            Ok((
                saved,
                reserve(&mut records, &self.retained, bytes + metadata)?,
            ))
        });
        match saved {
            Ok((saved, charge)) => {
                record.charge = charge;
                record.phase = Phase::Ended(saved);
            }
            Err(error) => {
                let reason = error.to_string();
                child.note.lock().unavailable = Some(reason.clone());
                record.charge = Charge::reserve(&self.retained, metadata + record.spawn.bytes())?;
                record.phase = Phase::Lost {
                    ended: Instant::now(),
                    reason,
                };
                records.insert(id, record);
                return Err(error);
            }
        }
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
                        Phase::Lost { ended, .. } => Some((*id, *ended)),
                    })
                    .min_by_key(|(_, ended)| *ended)
                    .ok_or(Unavailable::Full)?;
                records.remove(&oldest.0);
            }
            result => return result,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Unavailable {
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
        let runs = parent.origin.notes.lock().runs.snapshot();
        let first = HelperId(runs[0].id[1..].parse().unwrap());
        let last = HelperId(runs[1].id[1..].parse().unwrap());
        assert!(histories.lookup(first, &parent).is_some());
        assert!(Histories::default().lookup(first, &parent).is_none());
        {
            let mut records = histories.records.lock();
            let Phase::Ended(saved) = &records[&first].phase else {
                panic!()
            };
            let ended = saved.ended;
            assert!(records[&first].fresh(ended + Duration::from_secs(23 * 3600)));
            assert!(!records[&first].fresh(ended + Duration::from_secs(24 * 3600)));
            let total = &fixture.live.histories.retained;
            let _held: Vec<_> = (0..15)
                .map(|_| Charge::reserve(total, Charge::PER_HELPER).unwrap())
                .collect();
            let _rest =
                Charge::reserve(total, Charge::TOTAL - total.load(Ordering::Relaxed)).unwrap();
            let _new = reserve(&mut records, total, 1).unwrap();
            assert!(!records.contains_key(&first));
            assert!(records.contains_key(&last));
        }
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
