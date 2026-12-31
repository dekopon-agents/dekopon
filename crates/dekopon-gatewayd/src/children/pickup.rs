use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use dekopon_agent::{
    BrokerLeg,
    arrival::{Arrival as _, Shown, Speaker},
    prompt::{CancellationProbe as _, HelperRequest, HelperStep},
    receipt::{ReadReceipt, Sent},
};
use dekopon_broker_protocol::{ContinuityPolicy, gateway_control::MESSAGE_CAPABILITY};
use dekopon_concurrency::Mutex;
use dekopon_core::{AgentId, Effort};
use dekopon_model::model::ModelMessage;
use dekopon_shell::{CapabilityInvoker as _, JobRefusal};

use serde::{Deserialize, Serialize};

use super::{
    AnswerBy, ChildRefusal, HelperModel, ParentCall, Refused, Subagent, Task, failed, prompt,
    subagent::CancelledBy,
};
use crate::{
    asset::{Selection, SessionAssets, SharedFiles},
    calls::Caller,
    conversation::StateOwner,
    jobs::{JobOwner, Jobs, MayAsk},
    memory::record::GrantDigest,
    metering::measure,
    store::{DurableStore, StoreError, StoreFailed},
};

mod logs;
use logs::Ending;
pub(super) use logs::LiveLog;
pub(crate) use logs::LogError;

const LIFETIME: Duration = Duration::from_secs(24 * 3600);

pub(crate) use dekopon_process::SubagentHandle as HelperId;

pub(crate) enum Assignment {
    Start(Task, String, Selection),
    Continue(Pickup, String, Option<ReadReceipt>, Selection),
}

pub(crate) struct Pickup {
    previous: Arc<Spawn>,
    handoff: Option<Arc<str>>,
}

impl Pickup {
    pub(crate) fn body(&self) -> &str {
        self.handoff.as_deref().unwrap_or(&self.previous.body)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Spawn {
    pub(crate) model: String,
    configuration: [u8; 32],
    body: Arc<str>,
    pub(crate) id: HelperId,
    task: Arc<str>,
    #[serde(default)]
    run: u64,
    pub(super) effort: Option<Effort>,
    pub(super) cache_key: String,
}

fn fingerprint(model: &crate::config::ModelConfig) -> Result<[u8; 32], serde_json::Error> {
    use sha2::{Digest as _, Sha256};
    let mut digest = Sha256::new();
    digest.update(serde_json::to_vec(model)?);
    for bundle in model.ca_bundles() {
        digest.update((bundle.expose().len() as u64).to_le_bytes());
        digest.update(bundle.expose().as_bytes());
    }
    Ok(digest.finalize().into())
}

impl Spawn {
    fn new(
        child: &Subagent,
        parent: &ParentCall,
        body: Arc<str>,
        effort: Option<Effort>,
    ) -> Result<Self, ChildRefusal> {
        let note = &child.note.lock().details;
        Ok(Self {
            model: note.model.clone(),
            configuration: fingerprint(
                parent
                    .origin
                    .route
                    .mounted
                    .get(&note.model)
                    .ok_or(ChildRefusal::UnknownModel)?,
            )
            .map_err(failed)?,
            id: child.id,
            task: Arc::clone(&child.task),
            run: 0,
            body,
            effort,
            cache_key: crate::cache_key::for_subagent().map_err(failed)?,
        })
    }

    pub(crate) fn pickup(self: &Arc<Self>, model: &str) -> Result<Pickup, serde_json::Error> {
        let handoff = if model == self.model {
            None
        } else if self.effort.is_some() {
            let mut task: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(&self.body)?;
            task.remove("effort");
            Some(serde_json::to_string(&task)?.into())
        } else {
            Some(Arc::clone(&self.body))
        };
        Ok(Pickup {
            previous: Arc::clone(self),
            handoff,
        })
    }

    pub(crate) fn check_model(&self, parent: &ParentCall) -> Result<(), ModelChange> {
        let model = &self.model;
        let config = match parent.origin.helper_model(model) {
            HelperModel::Mounted(config) => config,
            HelperModel::Unmounted => return Err(ModelChange::Unmounted(model.clone())),
            HelperModel::Unknown => return Err(ModelChange::Changed(model.clone())),
        };
        let configuration = fingerprint(config).inspect_err(|error| {
            dekopon_core::warn_event!(event: "helper_model_unavailable", class: "configuration", error: error);
        });
        if !configuration.is_ok_and(|key| key == self.configuration) {
            return Err(ModelChange::Changed(model.clone()));
        }
        Ok(())
    }

    fn bytes(&self) -> usize {
        self.task.len() + self.body.len() + self.model.len() + self.cache_key.len()
    }
}

pub(super) struct Launch<'a> {
    pub(super) assets: Option<&'a Arc<SessionAssets>>,
    pub(super) jobs: &'a Jobs,
    pub(super) caller: Caller,
    pub(super) may_ask: MayAsk,
    pub(super) model: dekopon_model::model::ModelKey,
    pub(super) tally: &'a Arc<crate::progress::Tally>,
    pub(super) default_effort: Option<Effort>,
}

impl Launch<'_> {
    fn attach(
        &self,
        parent: &ParentCall,
        child: &Arc<Subagent>,
        spawn: &Spawn,
        leg: &BrokerLeg,
        one_shot: Option<dekopon_process::SubagentTurn>,
    ) -> AnswerBy {
        {
            let mut note = child.note.lock();
            note.run = spawn.run;
            note.one_shot = one_shot;
        }
        let started = child.started.get_or_init(|| {
            super::report::Started::new(
                (spawn.id, spawn.run),
                Weak::clone(&parent.origin.turn.progress),
                Arc::clone(self.tally),
                spawn.effort.or(self.default_effort),
                leg,
            )
        });
        started.trace(&tracing::Span::current(), child.id);
        let answers = self
            .jobs
            .attach(self.caller, &parent.origin.turn, child, &self.may_ask);
        parent
            .origin
            .notes
            .lock()
            .runs
            .record(Arc::clone(&child.note));
        if let Some(job) = &parent.tree.job_artifacts {
            job.record_subagent(Arc::clone(&child.note));
        }
        answers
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
    saved: Result<Box<Saved>, Unavailable>,
}

struct Saved {
    request: HelperRequest,
    pending: Vec<Shown>,
    ended: SystemTime,
}

enum Phase {
    Live {
        child: Weak<Subagent>,
        assets: Option<Weak<SessionAssets>>,
        job: Option<dekopon_process::JobId>,
    },
    Ended(Box<Saved>),
    Lost {
        ended: SystemTime,
        reason: String,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    #[serde(default, skip_serializing_if = "SharedFiles::is_empty")]
    files: SharedFiles,
    started: SystemTime,
    state: AtRestart,
    waiting: Vec<HelperId>,
    owner: JobOwner,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    earlier: Vec<Run>,
    memory: Arc<str>,
    room: Option<Arc<str>>,
    agent: AgentId,
    parent: Option<HelperId>,
    grant: GrantDigest,
    spawn: Arc<Spawn>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Run {
    subject: StateOwner,
    grant: GrantDigest,
    end: usize,
}

#[derive(Serialize, Deserialize)]
enum AtRestart {
    Running,
    Cancelled(Ending),
    Ended(Ending),
}

impl AtRestart {
    fn ending(&self) -> &Ending {
        match self {
            Self::Running => &Ending::Stopped,
            Self::Cancelled(ending) | Self::Ended(ending) => ending,
        }
    }
}

fn file_bytes(files: &SharedFiles) -> usize {
    files.values().map(crate::asset::ChatFile::bytes).sum()
}

impl Identity {
    fn bytes(&self) -> usize {
        self.owner.bytes()
            + file_bytes(&self.files)
            + self
                .earlier
                .iter()
                .map(|run| size_of::<Run>() + run.subject.bytes())
                .sum::<usize>()
            + self.agent.as_str().len()
            + self.memory.len()
            + self.room.as_deref().map_or(0, str::len)
            + self.spawn.bytes()
            + self.state.ending().detail().len()
    }
}

struct Record {
    identity: Identity,
    turn: Option<Weak<HelperTurn>>,
    phase: Phase,
    charge: Charge,
}

pub(crate) struct Viewer<'a> {
    pub(crate) owner: std::borrow::Cow<'a, JobOwner>,
    pub(crate) turn: &'a Arc<HelperTurn>,
    pub(crate) agent: &'a AgentId,
    pub(crate) memory: crate::config::MemoryPolicy,
    pub(crate) parent: Option<HelperId>,
}

impl<'a> Viewer<'a> {
    fn of(parent: &'a ParentCall) -> Option<Self> {
        let claim = parent.claim.as_ref()?;
        Some(Self {
            owner: std::borrow::Cow::Owned(JobOwner::from_claim(claim)?),
            turn: &parent.origin.turn,
            agent: &claim.agent,
            memory: parent.origin.route.memory,
            parent: parent.origin.parent,
        })
    }

    fn sees(&self, record: &Record) -> bool {
        let saved = &record.identity;
        saved.agent == *self.agent
            && saved.parent == self.parent
            && record.in_memory(self.turn, self.memory)
            && (saved.owner == *self.owner
                || (self.turn.shared
                    && record.turn.is_none()
                    && (saved.memory == self.turn.memory
                        || saved.room.as_ref() == Some(&self.turn.memory))))
    }
}

impl Record {
    fn in_memory(&self, turn: &Arc<HelperTurn>, memory: crate::config::MemoryPolicy) -> bool {
        match (&self.turn, memory.window()) {
            (Some(saved), None) => saved.ptr_eq(&Arc::downgrade(turn)),
            (None, Some(_)) => true,
            (None, None) | (Some(_), Some(_)) => false,
        }
    }

    fn check_pickup(
        &self,
        spawn: &Arc<Spawn>,
        owner: &JobOwner,
        leg: &BrokerLeg,
    ) -> Result<(), ChildRefusal> {
        if !self.accepts(leg) {
            return Err(ChildRefusal::AccessChanged);
        }
        match self.phase {
            Phase::Live { .. } if self.identity.owner.subject != owner.subject => {
                Err(ChildRefusal::RunningForOther(spawn.id))
            }
            Phase::Ended(_) if Arc::ptr_eq(&self.identity.spawn, spawn) => Ok(()),
            Phase::Lost { .. } => Err(ChildRefusal::Unavailable),
            Phase::Ended(_) | Phase::Live { .. } => Err(ChildRefusal::Finishing),
        }
    }

    fn accepts(&self, leg: &BrokerLeg) -> bool {
        leg.is_granted(MESSAGE_CAPABILITY) && self.continuous(required_grant(leg).as_ref())
    }

    fn continuous(&self, required: Option<&GrantDigest>) -> bool {
        required.is_none_or(|grant| {
            self.identity.grant == *grant
                && self.identity.earlier.iter().all(|run| run.grant == *grant)
        })
    }

    fn fresh(&self, now: SystemTime) -> bool {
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
        now.duration_since(ended).unwrap_or_default() < LIFETIME
    }
}

pub(crate) fn required_grant(leg: &BrokerLeg) -> Option<GrantDigest> {
    match leg.continuity_policy() {
        ContinuityPolicy::Relaxed => None,
        ContinuityPolicy::Paranoid => Some(GrantDigest::of(&leg.granted())),
    }
}

type Records = HashMap<HelperId, Record>;

#[derive(Default)]
pub(crate) struct HelperTurn {
    pub(crate) progress: Weak<crate::progress::ProgressAdapter>,
    pub(crate) foreground: crate::session::Foreground,
    pub(crate) memory: Arc<str>,
    pub(crate) shared: bool,
    room: OnceLock<Arc<str>>,
    records: OnceLock<Arc<Mutex<Records>>>,
    file: Weak<crate::session::TurnFile>,
}

impl HelperTurn {
    pub(crate) fn new(
        memory: &str,
        foreground: crate::session::Foreground,
        file: Weak<crate::session::TurnFile>,
    ) -> Self {
        Self {
            foreground,
            progress: Weak::new(),
            memory: Arc::from(memory),
            shared: false,
            room: OnceLock::new(),
            records: OnceLock::new(),
            file,
        }
    }

    pub(super) fn helper(&self, id: HelperId) {
        if let Some(file) = self.file.upgrade() {
            file.helper(id);
        }
    }
}

impl Drop for HelperTurn {
    fn drop(&mut self) {
        if let Some(records) = self.records.get() {
            records.lock().retain(|_, record| {
                record
                    .turn
                    .as_ref()
                    .is_none_or(|turn| turn.strong_count() > 0)
            });
        }
    }
}

#[derive(Clone)]
pub(crate) struct Histories {
    store: Option<Arc<DurableStore>>,
    records: Arc<Mutex<Records>>,
    pub(crate) retained: Arc<AtomicUsize>,
}

impl Default for Histories {
    fn default() -> Self {
        Self {
            store: None,
            records: Arc::new(Mutex::new("children.histories", Records::new())),
            retained: Arc::default(),
        }
    }
}

pub(crate) enum Undelivered {
    RunningForOther(HelperId),
    AccessChanged,
    Mailbox(Refused),
}

enum Opening {
    Start(Task, String),
    Resume {
        direction: String,
        request: HelperRequest,
        receipt: Option<ReadReceipt>,
    },
}

impl Opening {
    fn attempt(self, spawn: Arc<Spawn>, answers: AnswerBy) -> Attempt {
        match self {
            Opening::Start(task, files) => Attempt {
                spawn,
                prompt: prompt(task, answers, &files),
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
        }
    }
}

pub(crate) enum Destination {
    AccessChanged,
    Live(Arc<Spawn>, StateOwner),
    Ended(Arc<Spawn>),
}

pub(crate) enum ModelChange {
    Unmounted(String),
    Changed(String),
}

impl Assignment {
    pub(super) fn id(&self) -> Result<HelperId, ChildRefusal> {
        match self {
            Self::Start(..) => Ok(HelperId(getrandom::u64().map_err(failed)?.max(1))),
            Self::Continue(pickup, ..) => Ok(pickup.previous.id),
        }
    }

    pub(crate) fn original_task(&self) -> &str {
        match self {
            Self::Start(task, ..) => &task.task,
            Self::Continue(pickup, ..) => &pickup.previous.task,
        }
    }
}

impl Histories {
    #[cfg(test)]
    pub(crate) fn only_live_child(&self) -> Arc<Subagent> {
        let records = self.records.lock();
        assert_eq!(records.len(), 1);
        match &records.values().next().unwrap().phase {
            Phase::Live { child, .. } => child.upgrade().unwrap(),
            Phase::Ended(_) | Phase::Lost { .. } => panic!("expected a running subagent"),
        }
    }

    pub(super) fn for_turn(&self, memory: crate::config::MemoryPolicy) -> Option<Self> {
        (self.store.is_some() && memory.window().is_some()).then(|| self.clone())
    }

    pub(super) fn receive(
        &self,
        child: &Subagent,
        text: &Shown,
        accept: impl FnOnce(&mut SharedFiles) -> Result<(), Refused>,
    ) -> Result<(), Refused> {
        let mut records = self.records.lock();
        let Some(record) = records.get_mut(&child.id) else {
            return Err(Refused::Finished);
        };
        let before = file_bytes(&record.identity.files);
        accept(&mut record.identity.files)?;
        let bytes = record.charge.bytes
            + text.text().len()
            + file_bytes(&record.identity.files).saturating_sub(before);
        if child.durable.is_some()
            && self.keep(&mut records, child.id, bytes)
            && let Some(store) = &self.store
            && let Some(record) = records.get(&child.id)
            && let Err(StoreFailed) =
                store.helper_message(child.id, text.text(), &record.identity.files)
        {
            child.cancel(CancelledBy::Store);
            return Err(Refused::Finished);
        }
        Ok(())
    }

    pub(super) fn checkpoint(&self, child: &Subagent, step: HelperStep<'_>) {
        let request = encode(step);
        let mut records = self.records.lock();
        let waiting = child.waiting();
        let pending = waiting.iter().map(Shown::text).collect::<Vec<_>>();
        self.write(&mut records, child, request, &pending);
    }

    fn write(
        &self,
        records: &mut Records,
        child: &Subagent,
        request: Result<String, Unavailable>,
        pending: &[&str],
    ) {
        let id = child.id;
        let Some(record) = records.get(&id) else {
            return;
        };
        let request = match request {
            Ok(request) => request,
            Err(error) => {
                dekopon_core::warn_event!(event: "helper_history_unavailable", class: "history", error: &error);
                self.erase(id);
                return;
            }
        };
        let bytes = record.identity.bytes()
            + request.len()
            + pending.iter().map(|message| message.len()).sum::<usize>();
        if self.keep(records, id, bytes)
            && let Some(store) = &self.store
            && let Some(record) = records.get(&id)
            && let Err(StoreFailed) = store.save_helper(id, &record.identity, &request, pending)
        {
            child.cancel(CancelledBy::Store);
        }
    }

    fn resize(&self, records: &mut Records, id: HelperId, bytes: usize) -> Result<(), Unavailable> {
        if bytes > Charge::PER_HELPER {
            return Err(Unavailable::TooLarge);
        }
        let current = records
            .get(&id)
            .ok_or(Unavailable::Incomplete)?
            .charge
            .bytes;
        let mut extra = self.reserve(records, bytes.saturating_sub(current))?;
        let charge = &mut records.get_mut(&id).ok_or(Unavailable::Incomplete)?.charge;
        charge
            .total
            .fetch_sub(current.saturating_sub(bytes), Ordering::Relaxed);
        charge.bytes = bytes;
        extra.bytes = 0;
        Ok(())
    }

    fn keep(&self, records: &mut Records, id: HelperId, bytes: usize) -> bool {
        match self.resize(records, id, bytes) {
            Ok(()) => true,
            Err(error) => {
                dekopon_core::warn_event!(event: "helper_history_unavailable", class: "history", error: &error);
                self.erase(id);
                false
            }
        }
    }

    pub(crate) fn restore(store: Arc<DurableStore>, now: SystemTime) -> Result<Self, StoreError> {
        let histories = Self {
            store: Some(Arc::clone(&store)),
            ..Self::default()
        };
        store.read_helpers(now - LIFETIME, |identity, request, pending, updated| {
            histories.restore_entry(identity, request, pending, updated)
        })?;
        Ok(histories)
    }

    fn restore_entry(
        &self,
        identity: &str,
        request: &str,
        pending: &str,
        updated: u64,
    ) -> Result<bool, serde_json::Error> {
        let mut identity: Identity = serde_json::from_str(identity)?;
        let mut request: HelperRequest = serde_json::from_str(request)?;
        request.interrupted(std::mem::take(&mut identity.waiting));
        let pending = serde_json::from_str::<Vec<String>>(pending)?
            .into_iter()
            .map(Shown::new)
            .collect();
        let saved = Saved {
            request,
            pending,
            ended: UNIX_EPOCH + Duration::from_millis(updated),
        };
        let charge = saved
            .bytes()
            .and_then(|bytes| Charge::reserve(&self.retained, identity.bytes() + bytes));
        match charge {
            Ok(charge) => {
                self.records.lock().insert(
                    identity.spawn.id,
                    Record {
                        identity,
                        phase: Phase::Ended(Box::new(saved)),
                        charge,
                        turn: None,
                    },
                );
                Ok(true)
            }
            Err(error) => {
                dekopon_core::warn_event!(event: "helper_history_unavailable", class: "history", error: &error);
                Ok(false)
            }
        }
    }

    pub(crate) fn restart_state(&self, id: HelperId) -> Option<&'static str> {
        let records = self.records.lock();
        let record = records.get(&id).filter(|record| match record.phase {
            Phase::Live { .. } | Phase::Ended(_) => true,
            Phase::Lost { .. } => false,
        })?;
        Some(match record.identity.state {
            AtRestart::Running | AtRestart::Cancelled(_) => "stopped when the gateway restarted",
            AtRestart::Ended(_) => "ended",
        })
    }

    pub(crate) fn restart_note(&self, id: HelperId) -> String {
        let Some(state) = self.restart_state(id) else {
            return format!("{id} has no saved history. Check what ran before starting again.");
        };
        format!("{id} {state}. Continue with dekopon agent message {id} \"...\".")
    }

    pub(crate) fn open_room(&self, turn: &HelperTurn, room: &str) {
        let mut records = self.records.lock();
        if turn.room.set(Arc::from(room)).is_err() {
            return;
        }
        // Compared by pointer, because several turns can share a journal but each allocates its own
        // stem.
        let ids: Vec<_> = records
            .iter()
            .filter_map(|(id, record)| {
                (Arc::ptr_eq(&record.identity.memory, &turn.memory)
                    && record.identity.room.is_none())
                .then_some(*id)
            })
            .collect();
        if ids.is_empty() {
            return;
        }
        if let Some(store) = &self.store
            && let Err(StoreFailed) = store.open_helper_room(&ids, room)
        {
            return;
        }
        for id in ids {
            let Some(record) = records.get_mut(&id) else {
                continue;
            };
            record.identity.room = turn.room.get().cloned();
            let bytes = record.charge.bytes + room.len();
            if !self.keep(&mut records, id, bytes) {
                records.remove(&id);
            }
        }
    }

    pub(crate) fn forget(&self, memory: &str) {
        let mut records = self.records.lock();
        if let Some(store) = &self.store
            && let Err(StoreFailed) = store.forget_helpers(memory)
        {
            return;
        }
        records.retain(|_, record| {
            record.identity.memory.as_ref() != memory
                && record.identity.room.as_deref() != Some(memory)
        });
    }

    fn expire(&self, records: &mut Records) {
        let now = SystemTime::now();
        records.retain(|id, record| {
            if record.fresh(now) {
                return true;
            }
            if record.turn.is_none() {
                self.erase(*id);
            }
            false
        });
    }

    fn erase(&self, id: HelperId) {
        if let Some(store) = &self.store {
            match store.remove_helper(id) {
                Ok(()) | Err(StoreFailed) => {}
            }
        }
    }

    pub(crate) fn stop(
        &self,
        id: HelperId,
        viewer: &Viewer<'_>,
        required: Option<&GrantDigest>,
    ) -> Option<Result<(), JobRefusal>> {
        let records = self.records.lock();
        let record = records
            .get(&id)
            .filter(|record| viewer.sees(record) && record.fresh(SystemTime::now()))?;
        if record.identity.owner != *viewer.owner && !record.continuous(required) {
            return None;
        }
        Some(match &record.phase {
            Phase::Live { .. } if record.identity.owner.subject != viewer.owner.subject => {
                Err(JobRefusal::RunningForOther(id))
            }
            Phase::Live { child, .. } if child.upgrade().is_some_and(|child| child.stop()) => {
                Ok(())
            }
            Phase::Live { .. } | Phase::Ended(_) | Phase::Lost { .. } => {
                Err(JobRefusal::SubagentEnded(id))
            }
        })
    }

    pub(crate) fn lookup(
        &self,
        id: HelperId,
        parent: &ParentCall,
        required: Option<&GrantDigest>,
    ) -> Option<Destination> {
        let viewer = Viewer::of(parent)?;
        let records = self.records.lock();
        let record = records
            .get(&id)
            .filter(|record| viewer.sees(record) && record.fresh(SystemTime::now()))?;
        if !record.continuous(required) {
            return Some(Destination::AccessChanged);
        }
        let spawn = Arc::clone(&record.identity.spawn);
        Some(match record.phase {
            Phase::Live { .. } => Destination::Live(spawn, viewer.owner.into_owned().subject),
            Phase::Ended(_) => Destination::Ended(spawn),
            Phase::Lost { .. } => return None,
        })
    }

    pub(crate) fn deliver(
        &self,
        spawn: &Arc<Spawn>,
        leg: &BrokerLeg,
        jobs: &Jobs,
        mut message: crate::session::FromParent,
        sent: Option<&Sent>,
    ) -> Result<(), Undelivered> {
        let records = self.records.lock();
        let record = records
            .get(&spawn.id)
            .filter(|r| Arc::ptr_eq(&r.identity.spawn, spawn))
            .ok_or(Undelivered::Mailbox(Refused::Finished))?;
        if !record.accepts(leg) {
            return Err(Undelivered::AccessChanged);
        }
        if record.identity.owner.subject != message.owner {
            return Err(Undelivered::RunningForOther(spawn.id));
        }
        match &record.phase {
            Phase::Live { child, job, assets } => {
                let child = child
                    .upgrade()
                    .ok_or(Undelivered::Mailbox(Refused::Finished))?;
                let assets = assets.as_ref().and_then(Weak::upgrade);
                message.answers = jobs.answers(*job, &child);
                drop(records);
                let selection = std::mem::take(&mut message.selection);
                let lands = message.lands();
                let text = message
                    .words()
                    .at_arrival()
                    .ok_or(Undelivered::Mailbox(Refused::Finished))?;
                let text = Shown::new(text);
                self.receive(&child, &text, |files| {
                    child.enqueue(&lands, &text, sent, || {
                        if let Some(assets) = assets {
                            assets.accept(selection, files);
                        }
                    })
                })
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
        launch: Launch<'_>,
    ) -> Result<Attempt, ChildRefusal> {
        let id = child.id;
        let viewer = Viewer::of(parent).ok_or(ChildRefusal::Unavailable)?;
        let grant = GrantDigest::of(&leg.granted());
        let mut records = self.records.lock();
        self.expire(&mut records);
        if parent.tree.is_cancelled() || child.remaining(Instant::now()).is_none() {
            return Err(ChildRefusal::Cancelled);
        }
        let mut memory = Arc::clone(&parent.origin.turn.memory);
        let mut room = parent.origin.turn.room.get().cloned();
        let mut earlier = Vec::new();
        let mut files = SharedFiles::new();
        let (spawn, charge, opening) = match assignment {
            Assignment::Start(task, body, selection) => {
                if records.contains_key(&id) {
                    return Err(ChildRefusal::Unavailable);
                }
                let spawn = Arc::new(Spawn::new(child, parent, body.into(), task.effort)?);
                let bytes = spawn.bytes()
                    + file_bytes(&selection.files)
                    + viewer.owner.bytes()
                    + viewer.agent.as_str().len()
                    + memory.len()
                    + room.as_deref().map_or(0, str::len);
                let charge = self.reserve(&mut records, bytes).map_err(failed)?;
                let note = selection.note();
                if let Some(assets) = launch.assets {
                    assets.accept(selection, &mut files);
                }
                (spawn, charge, Opening::Start(task, note))
            }
            Assignment::Continue(pickup, direction, receipt, selection) => {
                let spawn = pickup.previous;
                let record = records
                    .get(&id)
                    .filter(|r| viewer.sees(r))
                    .ok_or(ChildRefusal::Unavailable)?;
                record.check_pickup(&spawn, &viewer.owner, leg)?;
                let switching = pickup.handoff.is_some();
                let mut next = match pickup.handoff {
                    Some(body) => Spawn::new(child, parent, body, None)?,
                    None => (*spawn).clone(),
                };
                next.run = spawn.run + 1;
                let record = records.remove(&id).ok_or(ChildRefusal::Unavailable)?;
                if let (Some(assets), Some(parent)) = (launch.assets, &parent.origin.assets) {
                    files = record.identity.files;
                    assets.restore_files(parent, &files);
                    assets.accept(selection, &mut files);
                }
                if record.identity.room.is_some() {
                    memory = record.identity.memory;
                    room = record.identity.room;
                } else if record.identity.memory != memory {
                    room = Some(record.identity.memory);
                }
                let saved = match record.phase {
                    Phase::Ended(saved) => saved,
                    Phase::Live { .. } | Phase::Lost { .. } => return Err(ChildRefusal::Finishing),
                };
                let Saved {
                    mut request,
                    pending,
                    ..
                } = *saved;
                if switching {
                    request.switch_model(launch.model.clone());
                }
                for shown in pending {
                    request.append_unread(shown);
                }
                earlier = record.identity.earlier;
                if record.identity.owner.subject != viewer.owner.subject
                    || (parent.origin.turn.shared && record.identity.grant != grant)
                {
                    earlier.push(Run {
                        subject: record.identity.owner.subject,
                        grant: record.identity.grant,
                        end: logs::step_count(&request),
                    });
                }
                if let Some(receipt) = &receipt {
                    receipt.accept();
                }
                (
                    Arc::new(next),
                    record.charge,
                    Opening::Resume {
                        direction,
                        request,
                        receipt,
                    },
                )
            }
        };
        let turn = parent.origin.route.memory.window().is_none().then(|| {
            let turn = &parent.origin.turn;
            turn.records.get_or_init(|| Arc::clone(&self.records));
            Arc::downgrade(turn)
        });
        let one_shot = turn.as_ref().map(|_| parent.origin.notes.lock().turn);
        let answers = launch.attach(parent, child, &spawn, leg, one_shot);
        records.insert(
            id,
            Record {
                identity: Identity {
                    files,
                    started: SystemTime::now(),
                    state: AtRestart::Running,
                    waiting: Vec::new(),
                    owner: viewer.owner.into_owned(),
                    earlier,
                    memory,
                    room,
                    grant,
                    agent: viewer.agent.clone(),
                    parent: parent.origin.parent,
                    spawn: Arc::clone(&spawn),
                },
                turn,
                phase: Phase::Live {
                    assets: launch.assets.map(Arc::downgrade),
                    child: Arc::downgrade(child),
                    job: parent.origin.caller.job(),
                },
                charge,
            },
        );
        let attempt = opening.attempt(spawn, answers);
        if child.durable.is_some() {
            match &attempt.checkpoint {
                Some(request) => self.write(
                    &mut records,
                    child,
                    encode(request.step()),
                    &[&attempt.prompt],
                ),
                None => self.write(
                    &mut records,
                    child,
                    encode(HelperRequest::opening(launch.model, &attempt.prompt).step()),
                    &[],
                ),
            }
            self.record_wait(&records, parent, child, launch.jobs);
        }
        Ok(attempt)
    }

    fn record_wait(&self, records: &Records, parent: &ParentCall, child: &Subagent, jobs: &Jobs) {
        let id = child.id;
        match parent.origin.caller {
            Caller::Turn => parent.origin.turn.helper(id),
            Caller::Job(job) if parent.origin.parent.is_none() => {
                if let Some(file) = jobs.file_for(job) {
                    file.helper(id, child.note.lock().clone());
                }
            }
            Caller::Subagent(_) | Caller::Job(_) => {
                let Some(owner) = parent.origin.parent else {
                    return;
                };
                if let Caller::Job(job) = parent.origin.caller
                    && !live_helper(records, owner)
                        .is_some_and(|helper| helper.notes.lock().job_child(job, id))
                {
                    return;
                }
                if let Some(store) = &self.store
                    && let Err(StoreFailed) = store.waiting_for_helper(owner, id)
                {
                    child.cancel(CancelledBy::Store);
                }
            }
        }
    }

    pub(crate) fn wait_for_jobs(&self, parent: HelperId, jobs: &[dekopon_process::JobId]) {
        let records = self.records.lock();
        if let Some(helper) = live_helper(&records, parent)
            && let Some(store) = &self.store
        {
            let children = helper.notes.lock().wait_for_jobs(jobs);
            for id in children {
                if let Err(StoreFailed) = store.waiting_for_helper(parent, id) {
                    helper.cancel(CancelledBy::Store);
                    break;
                }
            }
        }
    }
}

fn live_helper(records: &Records, id: HelperId) -> Option<Arc<Subagent>> {
    match &records.get(&id)?.phase {
        Phase::Live { child, .. } => child.upgrade(),
        Phase::Ended(_) | Phase::Lost { .. } => None,
    }
}

fn encode(step: HelperStep<'_>) -> Result<String, Unavailable> {
    if measure(&step)? > Charge::PER_HELPER {
        return Err(Unavailable::TooLarge);
    }
    Ok(serde_json::to_string(&step)?)
}

impl Saved {
    fn bytes(&self) -> Result<usize, Unavailable> {
        check_exchanges(self.request.messages())?;
        Ok(measure(&self.request.step())?
            + self
                .pending
                .iter()
                .map(|message| message.text().len())
                .sum::<usize>())
    }
}

impl Histories {
    pub(super) fn finish(
        &self,
        attempt: Attempt,
        child: Arc<Subagent>,
        outcome: &Result<super::PromptOutcome, super::PromptError>,
    ) -> Pending {
        let id = child.id;
        let ending = Ending::of(outcome, &child);
        let pending = child.unread();
        let saved = (|| {
            let request = attempt.checkpoint.ok_or(Unavailable::Incomplete)?;
            let saved = Box::new(Saved {
                request,
                pending,
                ended: SystemTime::now(),
            });
            let bytes = saved.bytes()?;
            let mut records = self.records.lock();
            let record = records.get_mut(&id).ok_or(Unavailable::Incomplete)?;
            record.identity.state = if child.is_cancelled() {
                AtRestart::Cancelled(ending)
            } else {
                AtRestart::Ended(ending)
            };
            let bytes = bytes + record.identity.bytes();
            self.resize(&mut records, id, bytes)?;
            if let Some(store) = &self.store
                && child.durable.is_some()
            {
                let record = records.get(&id).ok_or(Unavailable::Incomplete)?;
                let request = serde_json::to_string(&saved.request.step())?;
                let pending = saved.pending.iter().map(Shown::text).collect::<Vec<_>>();
                store
                    .save_helper(id, &record.identity, &request, &pending)
                    .map_err(|StoreFailed| Unavailable::Store)?;
            }
            Ok(saved)
        })()
        .inspect_err(|_: &Unavailable| {
            if child.durable.is_some() {
                self.erase(id);
            }
        });
        Pending { id, child, saved }
    }

    pub(super) fn publish(&self, pending: Pending) -> Result<HelperId, Unavailable> {
        let note = Arc::clone(&pending.child.note);
        self.save(pending).inspect_err(|error| {
            note.lock().details.unavailable = Some(error.to_string());
            dekopon_core::warn_event!(event: "helper_history_unavailable", class: "history", error: error);
        })
    }

    fn save(&self, pending: Pending) -> Result<HelperId, Unavailable> {
        let Pending { id, child, saved } = pending;
        let mut records = self.records.lock();
        let record = records.get_mut(&id).ok_or(Unavailable::Incomplete)?;
        match &record.phase {
            Phase::Live { child: running, .. } if running.ptr_eq(&Arc::downgrade(&child)) => {}
            Phase::Live { .. } | Phase::Ended(_) | Phase::Lost { .. } => {
                return Err(Unavailable::Incomplete);
            }
        };
        match saved {
            Ok(saved) => {
                record.phase = Phase::Ended(saved);
                Ok(id)
            }
            Err(error) => {
                let mut record = records.remove(&id).ok_or(Unavailable::Incomplete)?;
                drop(record.charge);
                record.charge = Charge::reserve(&self.retained, record.identity.bytes())?;
                record.phase = Phase::Lost {
                    ended: SystemTime::now(),
                    reason: error.to_string(),
                };
                records.insert(id, record);
                Err(error)
            }
        }
    }

    #[cfg(test)]
    pub(super) fn assert_only_lost_metadata(&self) {
        let records = self.records.lock();
        assert_eq!(records.len(), 1);
        let record = records.values().next().unwrap();
        assert!(matches!(record.phase, Phase::Lost { .. }));
        assert_eq!(
            self.retained.load(Ordering::Relaxed),
            record.identity.bytes()
        );
    }

    fn reserve(&self, records: &mut Records, bytes: usize) -> Result<Charge, Unavailable> {
        loop {
            match Charge::reserve(&self.retained, bytes) {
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
                    if let Some(record) = records.remove(&oldest.0)
                        && record.turn.is_none()
                    {
                        self.erase(oldest.0);
                    }
                }
                result => return result,
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Unavailable {
    #[error("the gateway could not save the subagent's history")]
    Store,
    #[error("the subagent's history is incomplete")]
    Incomplete,
    #[error("the subagent's history exceeds 4 MiB")]
    TooLarge,
    #[error("subagent histories would exceed 64 MiB")]
    Full,
    #[error("the subagent's history could not be measured")]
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

fn check_exchanges(messages: &[ModelMessage]) -> Result<(), Unavailable> {
    let mut pending: std::slice::Iter<dekopon_model::model::ModelToolCall> = [].iter();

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
            }
            ModelMessage::Journal { .. } => return Err(Unavailable::Incomplete),
            ModelMessage::System { .. } | ModelMessage::User { .. } => {}
        }
    }
    if pending.len() != 0 {
        return Err(Unavailable::Incomplete);
    }
    Ok(())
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
        let first = HelperId(runs[0].details.id[1..].parse().unwrap());
        let last = HelperId(runs[1].details.id[1..].parse().unwrap());
        assert!(histories.lookup(first, &parent, None).is_some());
        assert!(Histories::default().lookup(first, &parent, None).is_none());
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
            let _new = histories.reserve(&mut records, 1).unwrap();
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
