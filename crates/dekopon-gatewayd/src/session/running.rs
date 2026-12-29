use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{self, BufRead as _, Write as _},
    os::unix::fs::OpenOptionsExt as _,
    path::{Path, PathBuf},
    sync::{OnceLock, atomic::AtomicBool},
};

use dekopon_agent::memory::{Call, Item, Kept, TurnLine};
use dekopon_core::github::GithubBatch;
use dekopon_model::{
    model::{ModelKey, ModelMessage},
    replay::{ReplayCall, ReplayMessage},
    text::Text,
};
use serde::{Deserialize, Serialize};

use super::*;
use crate::{
    memory::{
        journal::records::NamedTool,
        record::{AssetRow, ChoiceLine, PinLine, TurnId as RecordTurn},
    },
    store::AnchorRow,
    transport::marks::Post,
    wake::SlackRoom,
};
use dekopon_agent::wake::WakeId;

mod recover;
pub(crate) use recover::{CutTurns, Start, tell};

const PREFIX: &str = "turn-";
const SUFFIX: &str = ".jsonl";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum PickUp {
    ByItself,
    WhenTold,
    NothingKept,
}

impl PickUp {
    pub(crate) const fn line(self) -> &'static str {
        match self {
            Self::ByItself => "A restart cut this off. I'll pick it up again in a minute.",
            Self::WhenTold => "A restart cut this off. Write \"go on\" and I'll pick it up.",
            Self::NothingKept => "A restart cut this off. Please send it again.",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub(crate) enum Origin {
    Message {
        id: String,
    },
    Press {
        id: String,
    },
    Followed {
        id: String,
        key: String,
        invitation: u64,
    },
    Event(Box<GithubBatch>),
    Subscription {
        #[serde(with = "crate::store::wake_id")]
        id: WakeId,
    },
    Wake {
        #[serde(with = "crate::store::wake_id")]
        id: WakeId,
    },
    Job {
        id: dekopon_process::JobId,
    },
    Subagent,
}

impl Origin {
    fn of(route: &BoundRoute, message: &InboundMessage) -> Self {
        match &message.message_id {
            MessageId::Native(id) | MessageId::Untagged(id) => Self::Message { id: id.clone() },
            MessageId::QuestionAnswer(answer) => Self::Press {
                id: answer.id.clone(),
            },
            MessageId::Follow(id, invitation) => Self::Followed {
                id: id.clone(),
                key: route.follow_key(&message.conversation),
                invitation: *invitation,
            },
            MessageId::Github(batch) => Self::Event(batch.clone()),
            MessageId::Wake { id, .. } if message.message_id.subscription_turn().is_some() => {
                Self::Subscription { id: *id }
            }
            MessageId::Wake { id, .. } => Self::Wake { id: *id },
            MessageId::Job { id, .. } => Self::Job { id: *id },
            MessageId::Subagent { .. } => Self::Subagent,
            MessageId::Resumed(resumed) => resumed.origin.clone(),
        }
    }

    pub(crate) fn delivery(&self) -> Option<&str> {
        match self {
            Self::Message { id } | Self::Press { id } | Self::Followed { id, .. } => Some(id),
            Self::Event(batch) => Some(batch.lead().delivery.as_str()),
            Self::Subscription { .. } | Self::Wake { .. } | Self::Job { .. } | Self::Subagent => {
                None
            }
        }
    }

    pub(crate) fn batch(&self) -> Option<&GithubBatch> {
        match self {
            Self::Event(batch) => Some(batch),
            Self::Message { .. }
            | Self::Press { .. }
            | Self::Followed { .. }
            | Self::Subscription { .. }
            | Self::Wake { .. }
            | Self::Job { .. }
            | Self::Subagent => None,
        }
    }

    pub(crate) fn invitation(&self) -> Option<(&str, u64)> {
        match self {
            Self::Followed {
                key, invitation, ..
            } => Some((key, *invitation)),
            Self::Message { .. }
            | Self::Press { .. }
            | Self::Event(_)
            | Self::Subscription { .. }
            | Self::Wake { .. }
            | Self::Job { .. }
            | Self::Subagent => None,
        }
    }
}

// What the cut turn could do about following its chat, which the turn that goes on may do too.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum MayFollow {
    #[default]
    Unasked,
    WhenAsked,
    AfterAnswer,
    Stopped,
}

impl Bid {
    const fn may_follow(self) -> MayFollow {
        match self {
            Self::Nothing => MayFollow::Unasked,
            Self::Request(_) => MayFollow::WhenAsked,
            Self::Tag(_) => MayFollow::AfterAnswer,
            Self::Stopped => MayFollow::Stopped,
        }
    }

    pub(super) const fn again(may: MayFollow, at: tokio::time::Instant) -> Self {
        match may {
            MayFollow::Unasked => Self::Nothing,
            MayFollow::WhenAsked => Self::Request(at),
            MayFollow::AfterAnswer => Self::Tag(at),
            MayFollow::Stopped => Self::Stopped,
        }
    }
}

impl SessionGate {
    pub(super) fn may_follow(
        &self,
        key: &AdmissionKey,
        cancellation: &SessionCancellation,
    ) -> MayFollow {
        match self.in_flight.lock().holders.get_mut(key) {
            Some(Holder::Session(mailbox)) => mailbox
                .turn(cancellation)
                .map_or(MayFollow::Unasked, |turn| turn.bid.may_follow()),
            Some(Holder::Probe) | None => MayFollow::Unasked,
        }
    }
}

// Every field but the first four has a default, so a release that doesn't write one is still read.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Opening {
    pub(super) anchor: AnchorRow,
    pub(super) began_ms: u64,
    pub(super) origin: Origin,
    pub(super) model: ModelKey,
    #[serde(default)]
    pub(super) room: SlackRoom,
    #[serde(default)]
    pub(super) asked: bool,
    #[serde(default)]
    pub(super) may_follow: MayFollow,
    #[serde(default)]
    pub(super) resumes: Option<String>,
    #[serde(default)]
    pub(super) liveness: Option<crate::transport::LivenessTarget>,
    #[serde(default)]
    pub(super) trigger: Option<crate::transport::slack::SlackTrigger>,
    #[serde(default)]
    pub(super) posts: Vec<Post>,
    #[serde(default)]
    pub(super) history: Option<History>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct History {
    pub(super) stem: String,
    pub(super) granted: Vec<String>,
    pub(super) cap: usize,
    // How many lines of the request come before the message that began it.
    pub(super) preceding: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) request_name: Option<String>,
    #[serde(default)]
    pub(super) relaxed: bool,
    #[serde(default)]
    pub(super) arrived: Vec<u64>,
    #[serde(default)]
    pub(super) memories: Option<String>,
    #[serde(default)]
    pub(super) shared: Option<Shared>,
    // The shared history that this thread gets if the turn asks to follow it.
    #[serde(default)]
    pub(super) opens: Option<Opens>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Shared {
    pub(super) message: RoomMessage,
    pub(super) opening: Vec<Option<(String, String)>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Opens {
    pub(super) stem: String,
    pub(super) message: RoomMessage,
    pub(super) text: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Took {
    pub(super) steer: TakenSteer,
    pub(super) shown: String,
}

// What the chat shows of the answer when the turn is cut.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum Shown {
    Nothing,
    Part(String),
    Unknown,
}

impl Shown {
    pub(super) fn answer(text: Option<String>, notice: Option<PickUp>) -> Self {
        let Some(mut text) = text else {
            return Self::Nothing;
        };
        let answer = notice
            .and_then(|line| text.strip_suffix(line.line()))
            .unwrap_or(&text)
            .trim_end();
        if answer.is_empty() {
            Self::Nothing
        } else {
            text.truncate(answer.len());
            Self::Part(text)
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub(super) enum Line {
    Turn(Box<Opening>),
    Model(ModelKey),
    Item(Item),
    RecordRead(Item),
    Instruction(Option<Kept>),
    Script(Call),
    Helper(crate::children::HelperId),
    Interrupted,
    Forgot,
    Took(Vec<Took>),
    PreviewsSent(Vec<String>),
    Posts(Vec<Post>),
    Asked,
    MayFollow(MayFollow),
    File(AssetRow),
    Jobs(Vec<dekopon_process::JobId>),
    Follow(String),
    Leave(String),
    Pin(RecordTurn, PinLine),
    Choice(RecordTurn, ChoiceLine),
    Answer(String),
    Over {
        delivered: bool,
        said: Option<String>,
    },
    Cut(Shown),
    Told(PickUp),
    Saved,
}

impl Line {
    // A chat without memory keeps none of what was written in it.
    const fn is_history(&self) -> bool {
        match self {
            Self::Turn(_)
            | Self::Posts(_)
            | Self::Asked
            | Self::MayFollow(_)
            | Self::Over { .. }
            | Self::Told(_)
            | Self::Saved => false,
            Self::Model(_)
            | Self::RecordRead(_)
            | Self::Item(_)
            | Self::Instruction(_)
            | Self::Script(_)
            | Self::Helper(_)
            | Self::Interrupted
            | Self::Forgot
            | Self::Took(_)
            | Self::PreviewsSent(_)
            | Self::Jobs(_)
            | Self::File(_)
            | Self::Follow(_)
            | Self::Leave(_)
            | Self::Pin(..)
            | Self::Choice(..)
            | Self::Answer(_)
            | Self::Cut(_) => true,
        }
    }
}

#[derive(Debug)]
pub(crate) struct Folder {
    dir: Option<PathBuf>,
    leaving: AtomicBool,
}

impl Folder {
    pub(crate) fn new(dir: Option<PathBuf>) -> Arc<Self> {
        Arc::new(Self {
            dir,
            leaving: AtomicBool::new(false),
        })
    }

    pub(crate) fn beside(store: &Path) -> Arc<Self> {
        Self::new(Some(store.with_file_name("running")))
    }

    pub(super) fn turn(self: &Arc<Self>, message: &InboundMessage) -> Arc<TurnFile> {
        Arc::new(TurnFile {
            folder: Arc::clone(self),
            asked: AtomicBool::new(Attendance::of(message) == Attendance::Person),
            resumes: message
                .message_id
                .resumed()
                .map(|resumed| Arc::clone(&resumed.file)),
            tracking: message.tracking.clone(),
            endings: Mutex::new("session.endings", Endings::default()),
            jobs: Mutex::new("turn.jobs", Vec::new()),
            opening_room: OnceLock::new(),
            state: Mutex::new("running.file", State::Waiting(None, Vec::new())),
        })
    }

    pub(crate) fn leave_files(&self) {
        self.leaving.store(true, Ordering::Release);
    }

    pub(crate) fn directory(&self) -> Option<&Path> {
        self.dir.as_deref()
    }

    fn path(&self, name: &str) -> Option<PathBuf> {
        self.dir.as_ref().map(|dir| dir.join(name))
    }
}

// The file of a cut turn, until the turn that goes on has a file of its own.
#[derive(Debug)]
pub(crate) struct CutFile {
    folder: Arc<Folder>,
    name: String,
    settled: AtomicBool,
}

impl PartialEq for CutFile {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for CutFile {}

impl CutFile {
    fn new(folder: &Arc<Folder>, name: String) -> Self {
        Self {
            folder: Arc::clone(folder),
            name,
            settled: AtomicBool::new(false),
        }
    }

    // The next start takes the turn up instead.
    pub(super) fn keep(&self) {
        self.settled.store(true, Ordering::Release);
    }

    pub(super) fn told(&self, told: PickUp) {
        if let Some(path) = self.folder.path(&self.name) {
            note(&path, &Line::Told(told));
        }
    }

    fn remove(&self) {
        if !self.settled.swap(true, Ordering::AcqRel)
            && let Some(path) = self.folder.path(&self.name)
        {
            remove(&path);
        }
    }
}

impl Drop for CutFile {
    fn drop(&mut self) {
        if !self.folder.leaving.load(Ordering::Acquire) {
            self.remove();
        }
    }
}

// What a turn that goes on from a cut one still knows about it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Resumed {
    pub(crate) origin: Origin,
    pub(crate) agent: dekopon_core::AgentId,
    pub(crate) at: SystemTime,
    pub(super) asked: bool,
    pub(super) may_follow: MayFollow,
    pub(super) file: Arc<CutFile>,
    pub(super) owes_line: bool,
    jobs: Option<String>,
    // The cut turn itself, when its chat keeps no history to find it in.
    carried: Vec<Item>,
    cut_in: CutIn,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CutIn {
    BetweenScripts,
    Script,
    // The person sees a part of it.
    Answer,
}

impl Resumed {
    pub(crate) fn note(&self, told: bool) -> String {
        let note = self.continuation(told);
        match &self.jobs {
            Some(jobs) => format!("{note}\n{jobs}"),
            None => note,
        }
    }

    fn continuation(&self, told: bool) -> String {
        let mut note = "[gateway: go on with the request above.".to_owned();
        match self.cut_in {
            CutIn::BetweenScripts => {}
            CutIn::Script => {
                note.push_str(" Check what the cut script did before you repeat any of it.");
            }
            CutIn::Answer => {
                return "[gateway: finish the answer above. What you write next is a new message below that part.]".to_owned();
            }
        }
        if told {
            note.push_str(" The person has been told you're picking it up.");
        }
        note.push(']');
        note
    }

    pub(super) fn has_quotes(&self) -> bool {
        self.carried
            .iter()
            .any(|item| matches!(item, Item::Quote(_)))
    }

    pub(super) fn carried(&self) -> Vec<ModelMessage> {
        let text = |kept: &Kept| Text::Owned(kept.text().to_owned());
        self.carried
            .iter()
            .flat_map(|item| match item {
                Item::Quote(quote) => vec![ReplayMessage::User(vec![Text::Owned(quote.render())])],
                Item::User(said) | Item::Steer(said) => vec![ReplayMessage::User(vec![text(said)])],
                Item::Assistant(said) => vec![ReplayMessage::Assistant {
                    content: Some(text(said)),
                    calls: Vec::new(),
                    reasoning: Vec::new(),
                }],
                Item::Exchange(exchange) => vec![
                    ReplayMessage::Assistant {
                        content: None,
                        calls: vec![ReplayCall {
                            id: exchange.call.id.clone(),
                            name: NamedTool::from(&exchange.call.tool).name().to_owned(),
                            arguments: text(&exchange.call.arguments),
                        }],
                        reasoning: Vec::new(),
                    },
                    ReplayMessage::Tool {
                        id: exchange.call.id.clone(),
                        text: text(&exchange.result.text),
                    },
                ],
                Item::Instruction(_) | Item::Reasoning(_) | Item::Asset(_) | Item::Step => {
                    Vec::new()
                }
            })
            .map(|message| ModelMessage::Journal { message })
            .collect()
    }

    // A followed line that nobody has asked about is still only a line.
    pub(crate) const fn is_followed_line(&self) -> bool {
        match &self.origin {
            Origin::Followed { .. } => !self.asked,
            Origin::Message { .. }
            | Origin::Press { .. }
            | Origin::Event(_)
            | Origin::Subscription { .. }
            | Origin::Wake { .. }
            | Origin::Job { .. }
            | Origin::Subagent => false,
        }
    }

    pub(crate) const fn may_ask_to_follow(&self) -> bool {
        match &self.origin {
            Origin::Message { .. } | Origin::Press { .. } | Origin::Followed { .. } => true,
            Origin::Event(_)
            | Origin::Subscription { .. }
            | Origin::Wake { .. }
            | Origin::Job { .. }
            | Origin::Subagent => false,
        }
    }

    pub(super) const fn attendance(&self) -> Attendance {
        if self.asked {
            Attendance::Person
        } else if self.is_followed_line() {
            Attendance::Followed
        } else {
            Attendance::Unattended
        }
    }

    pub(super) async fn tell(&self, driver: &Arc<dyn ChatDriver>, reply: &ReplyTarget) -> bool {
        if !self.owes_line {
            return self.asked;
        }
        let line = PickUp::ByItself;
        if !post(driver, reply, line.line()).await.accepted() {
            return false;
        }
        let file = Arc::clone(&self.file);
        in_file(move || file.told(line)).await;
        true
    }
}

pub(super) async fn in_file(work: impl FnOnce() + Send + 'static) {
    if let Err(error) = offload(work).await {
        dekopon_core::warn_event!(
            event: "gateway_turn_file_failed",
            class: dekopon_core::TaskOutcome::from(error).category()
        );
    }
}

fn failed(operation: &'static str, error: &io::Error) {
    dekopon_core::warn_event!(
        event: "gateway_turn_file_failed",
        class: operation,
        error: error,
        error.kind = ?error.kind()
    );
}

fn remove(path: &Path) {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => failed("remove", &error),
    }
}

fn encode(line: &Line, bytes: &mut Vec<u8>) -> io::Result<()> {
    serde_json::to_writer(&mut *bytes, line)?;
    bytes.push(b'\n');
    Ok(())
}

// A kill can leave half a line at the end, which must not swallow this one.
fn note(path: &Path, line: &Line) {
    let mut bytes = vec![b'\n'];
    let written = encode(line, &mut bytes).and_then(|()| {
        OpenOptions::new()
            .append(true)
            .open(path)?
            .write_all(&bytes)
    });
    if let Err(error) = written {
        failed("write", &error);
    }
}

enum State {
    Waiting(Option<Box<Opening>>, Vec<Line>),
    Open(Open),
    // The turn runs without a file: there is no folder for one, or it couldn't be made.
    Unkept,
    Ended,
}

struct Open {
    path: PathBuf,
    // `None` once a write failed: the turn goes on without its file.
    file: Option<File>,
    pick_up: PickUp,
    pending_notice: Option<(PickUp, Shown)>,
    may_follow: MayFollow,
    history: bool,
    files: BTreeSet<u64>,
    cut: bool,
}

impl Open {
    fn record_notice(&mut self) {
        match self.pending_notice.take() {
            Some((line, part @ Shown::Part(_))) => {
                self.cut = true;
                self.write(&[Line::Told(line), Line::Cut(part)]);
            }
            Some((line, Shown::Nothing | Shown::Unknown)) => self.write(&[Line::Told(line)]),
            None => {}
        }
    }

    fn write(&mut self, lines: &[Line]) {
        let Some(file) = &mut self.file else { return };
        let mut bytes = Vec::new();
        let written = lines
            .iter()
            .filter(|line| self.history || !line.is_history())
            .try_for_each(|line| encode(line, &mut bytes))
            .and_then(|()| file.write_all(&bytes));
        if let Err(error) = written {
            failed("write", &error);
            self.file = None;
        }
    }

    // A restart must see the cleaned room request and the completed refusal together.
    fn finish_refusal(&mut self, request: String, over: &Line) -> io::Result<()> {
        let mut current = io::BufReader::new(File::open(&self.path)?);
        let mut bytes = Vec::new();
        current.read_until(b'\n', &mut bytes)?;
        let mut first: Line = serde_json::from_slice(&bytes)?;
        if let Line::Turn(turn) = &mut first
            && let Some(shared) = turn
                .history
                .as_mut()
                .and_then(|history| history.shared.as_mut())
            && let Some(Some((_, prompt))) = shared.opening.last_mut()
        {
            *prompt = request;
        } else {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut next = tempfile::NamedTempFile::new_in(self.path.with_file_name("."))?;
        bytes.clear();
        encode(&first, &mut bytes)?;
        next.write_all(&bytes)?;
        io::copy(&mut current, &mut next)?;
        bytes.clear();
        encode(over, &mut bytes)?;
        next.write_all(&bytes)?;
        self.file = Some(next.persist(&self.path)?);
        Ok(())
    }

    fn arrived(&mut self, inventory: &[asset::AssetRef]) -> Vec<Line> {
        inventory
            .iter()
            .filter(|asset| self.files.insert(asset.id))
            .map(|asset| Line::File(AssetRow::of(asset)))
            .collect()
    }
}

pub(super) struct OpeningRoom {
    pub(super) helpers: Arc<crate::children::HelperTurn>,
    pub(super) histories: crate::children::Histories,
    pub(super) stem: String,
}

// The turn's own thread appends each line and nothing syncs it: a crash of the gateway keeps every
// line, and a power cut may lose the last ones.
pub(crate) struct TurnFile {
    pub(super) opening_room: OnceLock<OpeningRoom>,
    folder: Arc<Folder>,
    asked: AtomicBool,
    resumes: Option<Arc<CutFile>>,
    tracking: Tracking,
    state: Mutex<State>,
    pub(super) endings: Mutex<Endings>,
    jobs: Mutex<Vec<Arc<crate::jobs::JobFile>>>,
}

// The file of a turn that no restart will take up.
impl Default for TurnFile {
    fn default() -> Self {
        Self {
            folder: Folder::new(None),
            asked: AtomicBool::default(),
            resumes: None,
            tracking: Tracking::default(),
            state: Mutex::new("running.file", State::Ended),
            endings: Mutex::new("session.endings", Endings::default()),
            jobs: Mutex::new("turn.jobs", Vec::new()),
            opening_room: OnceLock::new(),
        }
    }
}

impl TurnFile {
    pub(crate) fn shutting_down(&self) -> bool {
        self.folder.leaving.load(Ordering::Acquire)
    }

    pub(crate) fn repeats_timeout(&self) -> bool {
        self.endings.lock().repeats_failure()
    }

    pub(crate) async fn timeout_posted(self: &Arc<Self>, said: Option<String>) {
        let missed: Vec<_> = self.endings.lock().files().cloned().collect();
        if !missed.is_empty() {
            let turn = Arc::clone(self);
            in_file(move || {
                for file in missed {
                    file.mark_failure_posted();
                }
                turn.over(true, said, None);
            })
            .await;
        }
    }

    pub(crate) fn told_jobs(&self, files: &[Arc<crate::jobs::JobFile>]) {
        if files.is_empty() {
            return;
        }
        let mut ids = Vec::new();
        for file in files {
            file.ids(&mut ids);
        }
        self.write(Line::Jobs(ids));
        self.jobs.lock().extend_from_slice(files);
    }

    pub(super) fn saved(&self) {
        for file in std::mem::take(&mut *self.jobs.lock()) {
            file.remove();
        }
    }

    pub(super) fn opens_with(&self, opening: Opening) {
        if let State::Waiting(first, _) = &mut *self.state.lock() {
            *first = Some(Box::new(opening));
        }
    }

    pub(super) fn observe(&self, line: TurnLine<'_>, inventory: &[asset::AssetRef]) {
        let line = match line {
            TurnLine::Began { model, opening } => return self.begin(model, opening, inventory),
            TurnLine::RecordRead(item) => Line::RecordRead(item.clone()),
            TurnLine::Item { item, .. } => Line::Item(item.clone()),
            TurnLine::Instruction(text) => Line::Instruction(text.cloned()),
            TurnLine::Script(call) => Line::Script(call.clone()),
            TurnLine::Interrupted => Line::Interrupted,
            TurnLine::Model(model) => Line::Model(model.clone()),
            TurnLine::Forgot => Line::Forgot,
        };
        self.files(inventory);
        self.write(line);
    }

    fn begin(&self, model: &ModelKey, items: &[Item], inventory: &[asset::AssetRef]) {
        let mut state = self.state.lock();
        let State::Waiting(first, early) = &mut *state else {
            return;
        };
        let (Some(mut opening), Some(dir)) = (first.take(), &self.folder.dir) else {
            *state = State::Unkept;
            return;
        };
        opening.model = model.clone();
        opening.asked = self.asked.load(Ordering::Acquire);
        let path = dir.join(format!(
            "{PREFIX}{:020}{SUFFIX}",
            crate::memory::journal::mint_turn_id()
        ));
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .mode(0o600)
            .open(&path);
        let file = match file {
            Ok(file) => file,
            Err(error) => {
                failed("create", &error);
                *state = State::Unkept;
                return;
            }
        };
        let mut open = Open {
            path,
            file: Some(file),
            pick_up: opening.pick_up(),
            pending_notice: None,
            may_follow: opening.may_follow,
            history: opening.history.is_some(),
            files: BTreeSet::new(),
            cut: false,
        };
        let mut lines = vec![Line::Turn(opening)];
        lines.extend(items.iter().cloned().map(Line::Item));
        lines.append(early);
        lines.extend(open.arrived(inventory));
        open.write(&lines);
        *state = State::Open(open);
        drop(state);
        if let Some(cut) = &self.resumes {
            cut.remove();
        }
    }

    pub(crate) fn files(&self, inventory: &[asset::AssetRef]) {
        if let State::Open(open) = &mut *self.state.lock() {
            let lines = open.arrived(inventory);
            if !lines.is_empty() {
                open.write(&lines);
            }
        }
    }

    pub(crate) fn helper(&self, id: crate::children::HelperId) {
        self.write(Line::Helper(id));
    }

    pub(super) fn write(&self, line: Line) {
        match &mut *self.state.lock() {
            State::Waiting(_, early) => early.push(line),
            State::Open(open) => open.write(&[line]),
            State::Unkept | State::Ended => {}
        }
    }

    pub(super) fn took(&self, took: Vec<Took>, posts: Vec<Post>) {
        let mut state = self.state.lock();
        let lines = [Line::Took(took), Line::Posts(posts)];
        match &mut *state {
            State::Waiting(_, early) => early.extend(lines),
            State::Open(open) => open.write(&lines),
            State::Unkept | State::Ended => {}
        }
    }

    pub(crate) fn follows(&self, key: &str) {
        if let Some(room) = self.opening_room.get() {
            room.histories.open_room(&room.helpers, &room.stem);
        }
        self.write(Line::Follow(key.to_owned()));
    }

    pub(crate) fn leaves(&self, key: &str) {
        self.write(Line::Leave(key.to_owned()));
    }

    pub(crate) fn pins(&self, pins: &[(RecordTurn, PinLine)]) {
        for (turn, pin) in pins {
            self.write(Line::Pin(*turn, pin.clone()));
        }
    }

    pub(super) fn chose(&self, turn: RecordTurn, choice: &ChoiceLine) {
        self.write(Line::Choice(turn, choice.clone()));
    }

    pub(super) fn answers(&self, answer: String) {
        self.write(Line::Answer(answer));
    }

    pub(super) fn person_wrote(&self) {
        if !self.asked.swap(true, Ordering::AcqRel) {
            self.write(Line::Asked);
        }
    }

    pub(super) fn may_follow(&self, may: MayFollow) {
        if let State::Open(open) = &mut *self.state.lock()
            && open.may_follow != may
        {
            open.may_follow = may;
            open.write(&[Line::MayFollow(may)]);
        }
    }

    pub(crate) async fn said_restart_line(self: &Arc<Self>, line: PickUp, text: Option<String>) {
        match &mut *self.state.lock() {
            State::Open(open) => {
                open.pending_notice = Some((line, Shown::answer(text, Some(line))))
            }
            State::Waiting(_, early) => {
                early.push(Line::Told(line));
                return;
            }
            State::Unkept | State::Ended => return,
        }
        let turn = Arc::clone(self);
        in_file(move || {
            if let State::Open(open) = &mut *turn.state.lock() {
                open.record_notice();
            }
        })
        .await;
    }

    // From here on the chat's mark may have moved past the request.
    pub(crate) fn began(&self) -> bool {
        match &*self.state.lock() {
            State::Open(_) | State::Unkept => true,
            State::Waiting(..) | State::Ended => false,
        }
    }

    // What the person reads when a restart cuts the turn, or nothing when nobody asked for it.
    pub(crate) fn restart_line(&self) -> Option<PickUp> {
        if !self.asked.load(Ordering::Acquire) {
            return None;
        }
        match &*self.state.lock() {
            State::Open(open) => Some(open.pick_up),
            // A request that its file never got is read back, or taken up from the file it came from.
            State::Waiting(..) if self.resumes.is_some() || self.tracking.leave_for_readback() => {
                None
            }
            State::Waiting(..) | State::Unkept | State::Ended => Some(PickUp::NothingKept),
        }
    }

    pub(super) fn cut(&self, shown: Shown) {
        if let State::Open(open) = &mut *self.state.lock()
            && !open.cut
        {
            open.cut = true;
            open.write(&[Line::Cut(shown)]);
        }
    }

    pub(super) fn leave(&self) {
        let mut state = self.state.lock();
        if let State::Open(open) = &mut *state {
            open.record_notice();
        }
        *state = State::Ended;
    }

    pub(super) fn over(
        &self,
        delivered: bool,
        said: Option<String>,
        refused_room_request: Option<String>,
    ) {
        if let State::Open(open) = &mut *self.state.lock()
            && !open.cut
        {
            let said = said.filter(|_| open.history);
            let over = Line::Over { delivered, said };
            if let Some(request) = refused_room_request
                && open.file.is_some()
            {
                match open.finish_refusal(request, &over) {
                    Ok(()) => return,
                    Err(error) => failed("finish refusal", &error),
                }
            }
            open.write(&[over]);
        }
    }

    pub(super) fn close(&self) {
        let state = std::mem::replace(&mut *self.state.lock(), State::Ended);
        if let State::Open(open) = state {
            remove(&open.path);
        }
    }
}

// Owned by the turn's task: a turn that ends in any way but the gateway's own end removes its file.
pub(super) struct Closing(pub(super) Arc<TurnFile>);

impl Drop for Closing {
    fn drop(&mut self) {
        let turn = &self.0;
        if turn.shutting_down() {
            if !turn.began() {
                turn.tracking.leave_for_readback();
            }
            turn.leave();
        } else {
            turn.close();
        }
    }
}

impl Opening {
    pub(super) fn of(
        route: &BoundRoute,
        message: &InboundMessage,
        may_follow: MayFollow,
        history: Option<History>,
    ) -> Option<Self> {
        let anchor = Anchor::for_job(message, route)?;
        Some(Self {
            began_ms: journal::millis(SystemTime::now()),
            origin: Origin::of(route, message),
            model: route_model_key(&route.model),
            room: anchor.room(),
            anchor: anchor.row(),
            asked: false,
            may_follow,
            resumes: message
                .message_id
                .resumed()
                .map(|resumed| resumed.file.name.clone()),
            liveness: message.liveness.clone(),
            trigger: message.trigger_instructions.clone(),
            posts: message.tracking.posts(),
            history,
        })
    }

    fn has_address(&self) -> bool {
        match &self.anchor.reply {
            ReplyTarget::Check => false,
            ReplyTarget::Slack { .. }
            | ReplyTarget::Fauxlack { .. }
            | ReplyTarget::Discord { .. }
            | ReplyTarget::Telegram { .. }
            | ReplyTarget::WhatsApp { .. }
            | ReplyTarget::GithubTrace => true,
        }
    }

    fn pick_up(&self) -> PickUp {
        if self.history.is_none() {
            return PickUp::NothingKept;
        }
        if self.resumes.is_some() || !self.has_address() {
            return PickUp::WhenTold;
        }
        match &self.origin {
            // A reminder or a finished job starts again by its own row.
            Origin::Message { .. }
            | Origin::Press { .. }
            | Origin::Followed { .. }
            | Origin::Event(_)
            | Origin::Wake { .. }
            | Origin::Job { .. } => PickUp::ByItself,
            Origin::Subscription { .. } | Origin::Subagent => PickUp::WhenTold,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leaving_a_turn_records_a_confirmed_notice_ahead_of_its_queued_writer() {
        let dir = tempfile::tempdir().unwrap();
        let turn = Arc::new(TurnFile {
            folder: Folder::new(Some(dir.path().to_owned())),
            state: Mutex::new("running.file", State::Waiting(None, Vec::new())),
            ..TurnFile::default()
        });
        let first = include_str!("../tests/cut-turn.jsonl")
            .lines()
            .next()
            .unwrap();
        let Line::Turn(opening) = serde_json::from_str(first).unwrap() else {
            panic!("expected turn opening");
        };
        let model = opening.model.clone();
        turn.opens_with(*opening);
        turn.begin(&model, &[], &[]);
        let path = fs::read_dir(dir.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let closing = Closing(Arc::clone(&turn));
        turn.folder.leave_files();

        tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(async {
                let (release, held) = tokio::sync::oneshot::channel();
                let blocker = offload(move || held.blocking_recv());
                let mut writer = std::pin::pin!(turn.said_restart_line(PickUp::WhenTold, None));
                assert!(futures_util::poll!(&mut writer).is_pending());
                drop(closing);
                let before = crate::tests::journal_lines(&path);
                release.send(()).unwrap();
                blocker.await.unwrap().unwrap();
                writer.await;
                assert_eq!(before, crate::tests::journal_lines(&path));
                assert_eq!(
                    &before[1..],
                    &[serde_json::json!({"told": PickUp::WhenTold})]
                );
            });
    }
}
