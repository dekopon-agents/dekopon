use std::time::UNIX_EPOCH;

use dekopon_agent::memory::{CapturedTurn, Exchange, Outcome as ScriptOutcome, ToolResult};

use super::*;
use crate::follow::{FollowHome, FollowTable, Inviter};

const GOES_ON_WITHIN: Duration = Duration::from_secs(60 * 60);
const KEPT_FOR: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Default)]
pub(crate) struct CutTurns {
    pub(crate) wakes: BTreeSet<WakeId>,
    pub(crate) delivered: BTreeSet<WakeId>,
    pub(crate) going_on: Vec<GoesOn>,
    pub(crate) job_rooms: BTreeMap<dekopon_process::JobId, SlackRoom>,
    pub(crate) told: Vec<Telling>,
    retiring: Vec<tokio::sync::oneshot::Receiver<Running>>,
    cut: usize,
    unread: usize,
    expired: usize,
}

impl CutTurns {
    fn defer(&mut self, mut file: CutFile) -> CutFile {
        let (retire, dropped) = tokio::sync::oneshot::channel();
        file.retire = Some(retire);
        self.retiring.push(dropped);
        file
    }

    pub(crate) fn retire_dropped(&mut self, sessions: &mut tokio::task::JoinSet<()>) {
        for dropped in self.retiring.drain(..) {
            sessions.spawn(async move {
                if let Ok(record) = dropped.await {
                    in_file(move || record.remove()).await;
                }
            });
        }
    }

    pub(crate) fn report(&self) {
        tracing::info!(
            name: "gateway.cut_turns",
            { turns.cut = self.cut,
            turns.going_on = self.going_on.len(),
            lines.unread = self.unread,
            files.expired = self.expired },
            "gateway.cut_turns"
        );
    }
}

pub(crate) struct GoesOn {
    anchor: Anchor,
    resumed: Resumed,
    request_name: Option<String>,
    trigger: Option<crate::transport::slack::SlackTrigger>,
}

impl GoesOn {
    pub(crate) const fn anchor(&self) -> &Anchor {
        &self.anchor
    }

    pub(crate) fn include_jobs(&mut self, note: String) {
        self.resumed.jobs = Some(note);
    }

    pub(crate) fn inbound(self) -> InboundMessage {
        InboundMessage {
            request_name: self.request_name,
            ..self.anchor.cut_inbound(self.resumed, self.trigger)
        }
    }
}

pub(crate) struct Telling {
    pub(crate) transport: dekopon_core::TransportId,
    reply: ReplyTarget,
    line: PickUp,
    file: CutFile,
}

pub(crate) async fn tell(driver: Arc<dyn ChatDriver>, telling: Telling) {
    let Telling {
        reply, line, file, ..
    } = telling;
    post(&driver, &reply, line.line()).await;
    in_file(move || file.remove()).await;
}

pub(crate) struct Start<'a> {
    pub(crate) histories: &'a crate::children::Histories,
    pub(crate) folder: &'a Arc<Folder>,
    pub(crate) journal: Option<&'a Journal>,
    pub(crate) follow: Option<&'a Arc<FollowTable>>,
    pub(crate) routes: &'a RoutingTable,
    pub(crate) now: SystemTime,
}

enum Follow {
    Absent,
    Active(String),
    Ended,
}

#[derive(Default)]
struct Files {
    arrived: Vec<AssetRow>,
    removed: BTreeSet<u64>,
}

struct Cut {
    opening: Opening,
    items: Vec<Item>,
    script: Option<Call>,
    helpers: Vec<crate::children::HelperId>,
    script_cut: bool,
    forgot: bool,
    reads: Vec<bool>,
    took: Vec<Took>,
    previews: slack_history::Previews,
    files: Files,
    jobs: Vec<dekopon_process::JobId>,
    follow: Follow,
    leave: Option<String>,
    pins: Vec<(RecordTurn, PinLine)>,
    choice: Option<(RecordTurn, ChoiceLine)>,
    shown: Shown,
    answer: Option<String>,
    over: Option<(bool, Option<String>)>,
    told: Option<PickUp>,
    saved: bool,
}

impl Cut {
    fn read(lines: &[Vec<u8>], unread: &mut usize) -> Option<Self> {
        let mut cut: Option<Self> = None;
        for line in lines.iter().filter(|line| !line.is_empty()) {
            match (serde_json::from_slice::<Line>(line), &mut cut) {
                (Ok(Line::Turn(opening)), None) => cut = Some(Self::of(*opening)),
                (Ok(line), Some(cut)) => cut.take(line),
                (Ok(_), None) | (Err(_), _) => *unread += 1,
            }
        }
        cut
    }

    fn of(opening: Opening) -> Self {
        Self {
            opening,
            items: Vec::new(),
            script: None,
            helpers: Vec::new(),
            script_cut: false,
            forgot: false,
            reads: Vec::new(),
            took: Vec::new(),
            previews: slack_history::Previews::default(),
            files: Files::default(),
            jobs: Vec::new(),
            follow: Follow::Absent,
            leave: None,
            pins: Vec::new(),
            choice: None,
            shown: Shown::Nothing,
            answer: None,
            over: None,
            told: None,
            saved: false,
        }
    }

    fn take(&mut self, line: Line) {
        let read = matches!(&line, Line::RecordRead(_));
        match line {
            Line::Turn(_) => {}
            Line::Model(model) => self.opening.model = model,
            Line::Item(item) | Line::RecordRead(item) => {
                if matches!(item, Item::Exchange(_)) {
                    self.reads.push(read);
                }
                if let Item::Exchange(exchange) = &item
                    && self
                        .script
                        .as_ref()
                        .is_some_and(|call| call.id == exchange.call.id)
                {
                    self.script = None;
                }
                if matches!(item, Item::Quote(_)) {
                    let at = self.items.partition_point(|item| {
                        matches!(item, Item::Instruction(_) | Item::Quote(_))
                    });
                    self.items.insert(at, item);
                } else {
                    self.items.push(item);
                }
            }
            Line::Instruction(text) => {
                if let Some(Item::Instruction(kept)) = self.items.first_mut() {
                    match text {
                        Some(text) => *kept = text,
                        None => drop(self.items.remove(0)),
                    }
                }
            }
            Line::Script(call) => {
                self.helpers.clear();
                self.script = Some(call);
            }
            Line::Helper(id) => self.helpers.push(id),
            Line::Interrupted => self.script_cut = true,
            Line::Forgot => self.forgot = true,
            Line::Took(took) => self.took.extend(took),
            Line::PreviewsSent(ids) => self.previews.restore_sent(ids),
            Line::Posts(posts) => self.opening.posts.extend(posts),
            Line::Asked => self.opening.asked = true,
            Line::MayFollow(may) => {
                self.opening.may_follow = may;
                if may == MayFollow::Stopped
                    && let Follow::Active(_) = self.follow
                {
                    self.follow = Follow::Ended;
                }
            }
            Line::File(file) => self.files.arrived.push(file),
            Line::RemovedFile(id) => {
                self.files.removed.insert(id);
            }
            Line::Jobs(ids) => self.jobs.extend(ids),
            Line::Follow(key) => self.follow = Follow::Active(key),
            Line::Leave(key) => self.leave = Some(key),
            Line::Pin(turn, pin) => self.pins.push((turn, pin)),
            Line::Choice(turn, choice) => self.choice = Some((turn, choice)),
            Line::Answer(answer) => {
                self.answer = Some(answer);
                self.shown = Shown::Unknown;
            }
            Line::Over { delivered, said } => self.over = Some((delivered, said)),
            Line::Cut(shown) => self.shown = shown,
            Line::Told(line) => self.told = Some(line),
            Line::Saved => self.saved = true,
        }
    }

    fn request_name(&self) -> Option<String> {
        let anchor = &self.opening.anchor;
        if anchor.kind != ChatTransportKind::Slack
            || anchor.conversation.kind != ConversationKind::DirectMessage
        {
            return None;
        }
        let history = self.opening.history.as_ref()?;
        if let Some(name) = &history.request_name {
            return Some(crate::gateway::stop::prefix(name));
        }
        let request = self
            .items
            .iter()
            .filter_map(|item| match item {
                Item::User(text) | Item::Steer(text) => Some(text.text()),
                Item::Instruction(_)
                | Item::Quote(_)
                | Item::Assistant(_)
                | Item::Exchange(_)
                | Item::Reasoning(_)
                | Item::Asset(_)
                | Item::Step => None,
            })
            .nth(history.preceding)?;
        // Older files kept only the attributed prompt, with gateway notes after the request.
        let words = request
            .strip_prefix("[gateway: ")
            .and_then(|line| line.strip_prefix(AUTHENTICATED_PARTICIPANT))
            .and_then(|line| line.split_once("]\n"))
            .map_or(request, |(_, words)| words);
        words.lines().next().map(crate::gateway::stop::prefix)
    }

    fn began(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(self.opening.began_ms)
    }

    fn received_at(&self) -> SystemTime {
        self.opening.received_at.unwrap_or_else(|| self.began())
    }

    fn bid(&self) -> Bid {
        let time = BidTime::Recovered {
            at: self.received_at(),
            restored: tokio::time::Instant::now(),
        };
        match self.opening.may_follow {
            MayFollow::Unasked => Bid::Nothing,
            MayFollow::WhenAsked => Bid::Request(time),
            MayFollow::AfterAnswer => Bid::Tag(time),
            MayFollow::Stopped => Bid::Stopped,
        }
    }

    fn note(&self, now: SystemTime) -> String {
        let how = match &self.shown {
            Shown::Nothing => "before you answered.",
            Shown::Part(_) => "while your answer was being posted. The person sees the part above.",
            Shown::Unknown => "while your answer above was being posted. It may not have arrived.",
        };
        let separator = match &self.shown {
            Shown::Nothing => ", ",
            Shown::Part(_) | Shown::Unknown => " ",
        };
        format!(
            "[gateway: this request began at {}. dekopon restarted at {} and cut it here{separator}{how} Nothing was run again, and your files are still there. The previous reply's attachment queue is empty after restart. Queue a retained, unsent file again if still needed. An earlier upload may have succeeded.]",
            humantime::format_rfc3339_seconds(self.began()),
            humantime::format_rfc3339_seconds(now),
        )
    }

    fn captured(
        &mut self,
        history: &History,
        now: SystemTime,
        histories: &crate::children::Histories,
    ) -> (CapturedTurn, Option<Kept>) {
        let cap = history.cap;
        let mut original = std::mem::take(&mut self.items);
        let mut script_note = None;
        if let Some(call) = self.script.take() {
            self.script_cut = true;
            let shortened = call.arguments.text().len() > cap;
            let explanation = if shortened {
                " The script's arguments were shortened, so the call is omitted."
            } else {
                ""
            };
            let mut text = format!(
                "[gateway: dekopon restarted at {} and cut this script.{explanation} Any of its commands may have taken effect. Subagents it waited for in the foreground stopped with it.]",
                humantime::format_rfc3339_seconds(now)
            );
            for id in self.helpers.drain(..) {
                text.push('\n');
                text.push_str(&histories.restart_note(id));
            }
            let text = Kept::new(&text, cap);
            if shortened {
                script_note = Some(text);
            } else {
                original.push(Item::Exchange(Exchange {
                    call,
                    result: ToolResult {
                        outcome: ScriptOutcome::Failed,
                        text,
                        receipt: None,
                    },
                }));
            }
        }
        let read = original
            .iter()
            .filter(|item| matches!(item, Item::User(_) | Item::Steer(_)))
            .count()
            .saturating_sub(history.preceding + 1);
        // A line is in the file before its mark moves, which can be before the model is shown it.
        original.extend(
            self.took
                .iter()
                .skip(read)
                .map(|took| Item::Steer(Kept::new(&took.shown, cap))),
        );
        let mut captured = CapturedTurn {
            original,
            model: self.opening.model.clone(),
        };
        if self.forgot {
            captured.withhold_reads(cap, &self.reads);
        }
        (captured, script_note)
    }

    fn steers(&self) -> Vec<TakenSteer> {
        self.took.iter().map(|took| took.steer.clone()).collect()
    }

    fn room_ids(&self) -> impl Iterator<Item = String> + '_ {
        self.took.iter().filter_map(|took| match &took.steer {
            TakenSteer::Person { room_text, .. } => room_text.as_ref().map(|(id, _)| id.clone()),
            TakenSteer::Untagged(room) => Some(room.id.clone()),
            TakenSteer::Joined | TakenSteer::Notice => None,
        })
    }

    fn ended(
        &self,
        (mut captured, script_note): (CapturedTurn, Option<Kept>),
        room: Option<Vec<Option<(String, String)>>>,
        history: &History,
        start: &Start<'_>,
    ) -> CapturedTurn {
        let cap = history.cap;
        let in_room = room.is_some();
        if let Some(opening) = room {
            self.previews.retain_authored(
                &mut captured,
                opening,
                cap,
                &mut self.steers(),
                history.memories.as_deref(),
            );
        }
        match &self.over {
            Some((true, _)) if !in_room => captured,
            Some((_, said)) => stopped_record(captured, said.as_deref(), cap),
            None => {
                let shown = match &self.shown {
                    Shown::Nothing => None,
                    Shown::Part(part) => Some(part.as_str()),
                    Shown::Unknown => self.answer.as_deref(),
                }
                .filter(|shown| !shown.is_empty());
                let mut captured = stopped_record(captured, shown, cap);
                captured.original.extend(script_note.map(Item::Steer));
                if self.script_cut {
                    for id in &self.helpers {
                        captured.original.push(Item::Steer(Kept::new(
                            &start.histories.restart_note(*id),
                            cap,
                        )));
                    }
                }
                captured
                    .original
                    .push(Item::Steer(Kept::new(&self.note(start.now), cap)));
                captured
            }
        }
    }
}

enum Saved {
    InItsChat,
    Nowhere(Vec<Item>),
}

struct Saving<'a> {
    stem: &'a str,
    audience: Audience,
    grant: GrantDigest,
    captured: &'a CapturedTurn,
    room_message: Option<RoomMessage>,
    arrivals: &'a [Vec<u64>],
    files: Files,
}

impl Start<'_> {
    pub(crate) fn recover(
        &self,
        marks: &BTreeMap<String, Arc<crate::transport::marks::Marks>>,
    ) -> Result<CutTurns, crate::GatewaydError> {
        let mut turns = CutTurns::default();
        let Some(store) = &self.folder.store else {
            return Ok(turns);
        };
        let mut found = self.read(store, &mut turns);
        // A second cut can retire the first file before read-back reaches its posts.
        for (_, _, cut) in &mut found {
            let anchor = &cut.opening.anchor;
            if let Some(chat) = marks.get(anchor.transport.as_str()) {
                for post in cut.opening.posts.drain(..) {
                    chat.hold_cut(&anchor.conversation, post);
                }
            }
        }
        for (transport, chat) in marks {
            if let Err(crate::store::StoreFailed) = chat.flush() {
                self.folder.leave_files();
                return Err(crate::GatewaydError::CatchupMarks {
                    transport: transport.clone(),
                });
            }
        }
        let taken_up: BTreeSet<_> = found
            .iter()
            .filter_map(|(_, _, cut)| cut.opening.resumes.clone())
            .collect();
        found.retain(|(file, _, _)| !taken_up.contains(&file.record.name));
        found.sort_by_key(|(_, _, cut)| cut.opening.began_ms);
        store
            .recover_follow_stops(|stops| {
                for (_, _, cut) in &mut found {
                    let anchor = &cut.opening.anchor;
                    let key = crate::routes::follow_key(
                        anchor.transport.as_str(),
                        &anchor.agent,
                        &anchor.conversation,
                    );
                    if stops.covering(&key, cut.received_at()).is_some() {
                        cut.take(Line::MayFollow(MayFollow::Stopped));
                    }
                }
                for (transport, chat) in marks {
                    chat.restore_follow_stops(|conversation, asked| {
                        let route = self.routes.follow_route(transport, conversation)?;
                        stops.covering(&route.follow_key(conversation), asked)
                    });
                }
            })
            .inspect_err(|_| self.folder.leave_files())?;
        turns.cut = found
            .iter()
            .filter(|(_, _, cut)| cut.over.is_none())
            .count();
        for (file, written, cut) in found {
            self.settle(&mut turns, file, written, cut);
        }
        Ok(turns)
    }

    fn read(
        &self,
        store: &Arc<DurableStore>,
        turns: &mut CutTurns,
    ) -> Vec<(CutFile, SystemTime, Cut)> {
        let mut found = Vec::new();
        for name in store.names("turn-*.jsonl") {
            let file = CutFile::new(self.folder, store.running(name));
            let (written, lines) = match file.record.read() {
                Ok(read) => read,
                Err(crate::store::StoreFailed) => break,
            };
            if self.since(written) > KEPT_FOR {
                turns.expired += 1;
                continue;
            }
            match Cut::read(&lines, &mut turns.unread) {
                Some(cut) => found.push((file, written, cut)),
                None => {
                    dekopon_core::warn_event!(event: "gateway_turn_file_dropped", class: "unreadable");
                }
            }
        }
        found
    }

    fn since(&self, written: SystemTime) -> Duration {
        self.now.duration_since(written).unwrap_or_default()
    }

    fn settle(&self, turns: &mut CutTurns, file: CutFile, written: SystemTime, mut cut: Cut) {
        let transport = cut.opening.anchor.transport.clone();
        let request_name = cut.request_name();
        let saved = if cut.saved {
            Saved::InItsChat
        } else {
            self.save(&mut cut)
        };
        if let Some((delivered, _)) = cut.over {
            if delivered && let Origin::Wake { id } = cut.opening.origin {
                turns.delivered.insert(id);
            }
            if delivered && let Saved::InItsChat = saved {
                for id in cut.jobs {
                    crate::jobs::JobFile::retire(&file.record.store, id);
                }
            }
            return;
        }
        let (kept, carried) = match saved {
            Saved::InItsChat => (true, Vec::new()),
            Saved::Nowhere(items) => (false, items),
        };
        if kept && !cut.saved {
            file.record.append(&Line::Saved);
        }
        let own_row = match &cut.opening.origin {
            Origin::Subscription { id } => {
                turns.wakes.insert(*id);
                false
            }
            Origin::Wake { id } => {
                turns.wakes.insert(*id);
                true
            }
            Origin::Job { id } => {
                turns.job_rooms.insert(*id, cut.opening.room);
                true
            }
            Origin::Message { .. }
            | Origin::Press { .. }
            | Origin::Followed { .. }
            | Origin::Event(_)
            | Origin::Subagent => false,
        };
        let line = match own_row {
            true if kept => PickUp::ByItself,
            true => PickUp::NothingKept,
            false if !kept && carried.is_empty() => PickUp::NothingKept,
            false => match self.goes_on(&cut, written) {
                Some((anchor, origin)) => {
                    let resumed = Resumed {
                        origin,
                        agent: anchor.agent().clone(),
                        at: self.now,
                        received_at: cut.received_at(),
                        asked: cut.opening.asked,
                        bid: cut.bid(),
                        file: Arc::new(turns.defer(file)),
                        jobs: None,
                        owes_line: cut.opening.asked && cut.told.is_none(),
                        carried,
                        cut_in: match cut.shown {
                            Shown::Part(_) => CutIn::Answer,
                            Shown::Nothing | Shown::Unknown if cut.script_cut => CutIn::Script,
                            Shown::Nothing | Shown::Unknown => CutIn::BetweenScripts,
                        },
                    };
                    turns.going_on.push(GoesOn {
                        request_name,
                        anchor,
                        resumed,
                        trigger: cut.opening.trigger,
                    });
                    return;
                }
                None if kept => PickUp::WhenTold,
                None => PickUp::NothingKept,
            },
        };
        let owed = match cut.told {
            None => true,
            Some(PickUp::ByItself) => line != PickUp::ByItself,
            Some(PickUp::WhenTold | PickUp::NothingKept) => false,
        };
        if cut.opening.asked && owed && cut.opening.has_address() {
            let file = turns.defer(file);
            turns.told.push(Telling {
                transport,
                reply: cut.opening.anchor.reply,
                line,
                file,
            });
        }
    }

    fn goes_on(&self, cut: &Cut, written: SystemTime) -> Option<(Anchor, Origin)> {
        if cut.opening.resumes.is_some() || self.since(written) >= GOES_ON_WITHIN {
            return None;
        }
        let anchor = Anchor::restored(cut.opening.anchor.clone())?
            .in_room(cut.opening.room, cut.opening.liveness.clone());
        self.routes.route_for_anchor(&anchor)?;
        let origin = match &cut.opening.origin {
            Origin::Followed { id, key, .. } => Origin::Followed {
                id: id.clone(),
                key: key.clone(),
                invitation: self.follow?.ticket(key, self.now).invitation()?,
            },
            origin @ (Origin::Message { .. } | Origin::Press { .. } | Origin::Event(_)) => {
                origin.clone()
            }
            Origin::Subscription { .. }
            | Origin::Wake { .. }
            | Origin::Job { .. }
            | Origin::Subagent => return None,
        };
        Some((anchor, origin))
    }

    fn save(&self, cut: &mut Cut) -> Saved {
        let Some(history) = cut.opening.history.clone() else {
            return Saved::Nowhere(Vec::new());
        };
        let captured = cut.captured(&history, self.now, self.histories);
        let in_room = history.shared.as_ref().map(|shared| shared.opening.clone());
        let record = cut.ended(captured.clone(), in_room, &history, self);
        if self
            .route(cut)
            .is_some_and(|route| route.memory.window().is_none())
        {
            return Saved::Nowhere(record.original);
        }
        let Some(journal) = self.journal else {
            return Saved::Nowhere(Vec::new());
        };
        let grant = GrantDigest::of(&history.granted);
        let (audience, room_message, arrivals) = match &history.shared {
            Some(shared) => {
                let mut message = shared.message.clone();
                message.others.extend(cut.room_ids());
                (
                    Audience::SlackRoom(grant.clone()),
                    Some(message),
                    Vec::new(),
                )
            }
            None => (
                if history.relaxed {
                    Audience::Relaxed
                } else {
                    Audience::Grant(grant.clone())
                },
                None,
                std::iter::repeat_with(Vec::new)
                    .take(history.preceding)
                    .chain([history.arrived.clone()])
                    .chain(cut.took.iter().map(|took| match &took.steer {
                        TakenSteer::Person { arrived, .. } => arrived.clone(),
                        TakenSteer::Untagged(_) | TakenSteer::Joined | TakenSteer::Notice => {
                            Vec::new()
                        }
                    }))
                    .collect(),
            ),
        };
        let files = std::mem::take(&mut cut.files);
        let kept = self.append(
            journal,
            cut,
            Saving {
                stem: &history.stem,
                audience,
                grant,
                captured: &record,
                room_message,
                arrivals: &arrivals,
                files,
            },
        );
        if !kept {
            return Saved::Nowhere(Vec::new());
        }
        self.follow_up(journal, cut, &history);
        if let (Some(opens), Follow::Active(_) | Follow::Ended) = (&history.opens, &cut.follow) {
            let mut message = opens.message.clone();
            message.others.extend(cut.room_ids());
            let opening = std::iter::repeat_with(|| None)
                .take(history.preceding)
                .chain([Some((opens.message.message_id.clone(), opens.text.clone()))])
                .collect();
            let mut record = cut.ended(captured, Some(opening), &history, self);
            record
                .original
                .retain(|item| !matches!(item, Item::Quote(_)));
            self.append(
                journal,
                cut,
                Saving {
                    stem: &opens.stem,
                    audience: Audience::SlackRoom(GrantDigest::of(&[])),
                    grant: GrantDigest::of(&[]),
                    captured: &record,
                    room_message: Some(message),
                    arrivals: &[],
                    files: Files::default(),
                },
            );
        }
        Saved::InItsChat
    }

    fn route(&self, cut: &Cut) -> Option<&BoundRoute> {
        let anchor = Anchor::restored(cut.opening.anchor.clone())?;
        self.routes.route_for_anchor(&anchor)
    }

    fn append(&self, journal: &Journal, cut: &Cut, saving: Saving<'_>) -> bool {
        let route = self.route(cut);
        let window = route
            .and_then(|route| route.memory.window())
            .unwrap_or(MemoryWindow {
                level: MemoryLevel::Thread,
                idle_timeout: KEPT_FOR,
                limits: Default::default(),
                forget_after: KEPT_FOR,
            });
        let prior = match journal.recall(saving.stem, &saving.audience, window, self.now) {
            Ok(prior) => prior,
            Err(RecallFailure::Corrupt(stem)) => {
                journal.reset(stem);
                journal::Recalled {
                    next_notice: None,
                    snapshot: None,
                    assets: Vec::new(),
                    next_asset_id: 1,
                    grant_boundary: false,
                }
            }
            Err(error @ RecallFailure::Io(_)) => {
                dekopon_core::warn_event!(
                    event: "gateway_cut_turn_lost",
                    class: error.label(),
                    error: &error
                );
                return false;
            }
        };
        // A row of its own runs a reminder again under the same id.
        let once = match &cut.opening.origin {
            Origin::Subscription { .. } | Origin::Wake { .. } | Origin::Job { .. } => false,
            Origin::Message { .. }
            | Origin::Press { .. }
            | Origin::Followed { .. }
            | Origin::Event(_)
            | Origin::Subagent => true,
        };
        if once
            && saving
                .room_message
                .as_ref()
                .is_some_and(|message| prior.contains_message(message))
        {
            return true;
        }
        let Files { arrived, removed } = saving.files;
        let first = if saving.room_message.is_some() {
            asset::FIRST_ROOM_ASSET_ID
        } else {
            1
        };
        let next_asset_id = arrived
            .iter()
            .map(|file| file.id)
            .chain(removed.iter().copied())
            .map(|id| id.saturating_add(1))
            .fold(first.max(prior.next_asset_id), u64::max);
        let mut seen = removed;
        let mut inventory = prior.assets;
        inventory.retain(|asset| seen.insert(asset.id));
        inventory.extend(
            arrived
                .into_iter()
                .filter(|file| seen.insert(file.id))
                .map(AssetRow::registered),
        );
        let appended = journal.append_turn(
            saving.stem,
            Vec::new(),
            None,
            Vec::new(),
            &journal::Entry {
                at: self.now,
                grant: &saving.grant,
                captured: saving.captured,
                room_message: saving.room_message,
                plan: route.and_then(|route| {
                    crate::memory::generation::plan(
                        route,
                        cut.opening.history.as_ref().and_then(|h| h.claim.as_ref()),
                    )
                }),
                attachments: route
                    .and_then(|route| route.memory_knobs.as_ref()?.summaries.as_ref())
                    .map_or_default(|summaries| summaries.attachments),
                arrivals: saving.arrivals,
                inventory: &inventory,
                next_asset_id,
            },
        );
        match appended {
            Ok(Some(_)) => true,
            Ok(None) => false,
            Err(error) => {
                error.report();
                false
            }
        }
    }

    fn follow_up(&self, journal: &Journal, cut: &Cut, history: &History) {
        for (turn, pin) in &cut.pins {
            if let Err(error) = journal.write_pin_for(&history.stem, pin.clone(), *turn) {
                side_line_lost(&error);
            }
        }
        if let Some((turn, choice)) = &cut.choice
            && let Err(error) = journal.write_choice_for(&history.stem, choice.clone(), *turn)
        {
            side_line_lost(&error);
        }
        let (Some(table), Some(anchor), Some(route)) = (
            self.follow,
            Anchor::restored(cut.opening.anchor.clone()),
            self.route(cut),
        ) else {
            return;
        };
        if let Follow::Active(key) = &cut.follow {
            let home = if history.shared.is_some() {
                FollowHome::Retained
            } else {
                FollowHome::Conversation(anchor.key())
            };
            let by = Inviter::Agent {
                expected: None,
                asked_at: cut.bid().asked_at(),
            };
            if let Ok(follow) = table.invite(key, home, route.path.clone(), by) {
                follow.write();
            }
        }
        if let (Some(key), Some((true, _))) = (&cut.leave, &cut.over)
            && let Err(error) = table.leave(key)
        {
            dekopon_core::warn_event!(
                event: "gateway_cut_turn_leave_failed",
                class: error.label()
            );
        }
    }
}

fn side_line_lost(error: &journal::JournalError) {
    dekopon_core::warn_event!(
        event: "gateway_cut_turn_pin_lost",
        class: error.label(),
        error: error
    );
}
