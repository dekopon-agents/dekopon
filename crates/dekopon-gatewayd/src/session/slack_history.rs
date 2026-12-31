use super::*;
use dekopon_agent::memory::{CapturedTurn, Item, Kept};

pub(super) fn enabled(route: &BoundRoute, message: &InboundMessage) -> bool {
    message.is_slack_room() && route.stores_memory()
}

pub(super) fn opens_private_room(
    route: &BoundRoute,
    message: &InboundMessage,
    deferred: &Deferred,
) -> bool {
    !deferred.follows.is_empty() && can_open_private_room(route, message)
}

fn can_open_private_room(route: &BoundRoute, message: &InboundMessage) -> bool {
    !message.is_slack_room() && message.slack_room_text.is_some() && route.stores_memory()
}

pub(super) fn opening_post(
    route: &BoundRoute,
    message: &InboundMessage,
    participant: Option<&SessionParticipant>,
) -> Option<(RoomMessage, String)> {
    if !can_open_private_room(route, message) {
        return None;
    }
    let text = attributed_prompt(Some(participant?), message.slack_authored()?);
    Some((source(message)?, text))
}

pub(super) fn source(message: &InboundMessage) -> Option<RoomMessage> {
    let message_id = message.message_id.room_id()?;
    Some(RoomMessage {
        author: message.subject.name().clone(),
        native_root: message
            .conversation
            .thread
            .clone()
            .unwrap_or_else(|| message_id.clone()),
        message_id,
        others: Vec::new(),
    })
}

pub(super) fn unregistered(message: &InboundMessage, cap: usize) -> String {
    use crate::transport::{INBOUND_TRUNCATION, SlackRoomText};
    let source = match message.message_id {
        MessageId::Follow(..) | MessageId::Untagged(_) => "untagged room post",
        MessageId::QuestionAnswer(_) => "room answer",
        MessageId::Native(_) if message.reaction_agent().is_some() => "room reaction",
        MessageId::Native(_) => match message.addressed {
            Some(false) => "untagged room post",
            Some(true) => "tagged room post",
            None => "room post",
        },
        MessageId::Github(_)
        | MessageId::Wake { .. }
        | MessageId::Job { .. }
        | MessageId::Subagent { .. }
        | MessageId::Resumed(_) => return String::new(),
    };
    let cap = cap.min(Shown::MAX_BYTES);
    let speaker = message.subject.name().id();
    let mut post = format!(
        "[gateway: {source} from {speaker}{}\n",
        RoomMessage::UNREGISTERED
    );
    let (text, files) = match &message.slack_room_text {
        Some(SlackRoomText::Authored(text)) => (text, message.assets.as_slice()),
        Some(SlackRoomText::WithPreview(text)) => (text, &[][..]),
        None => return String::new(),
    };
    let Some(kept) = quotes::prefix(
        text,
        cap.saturating_sub(post.len()),
        INBOUND_TRUNCATION.len(),
    ) else {
        return String::new();
    };
    post.push_str(&serde_json::json!(kept).to_string());
    if kept.len() < text.len() {
        post.push_str(INBOUND_TRUNCATION);
    }
    for file in files {
        let name = format!("\n[filename: {}]", serde_json::json!(file.name));
        if post.len() + name.len() > cap {
            break;
        }
        post.push_str(&name);
    }
    post
}

pub(super) async fn record_refusal(
    runner: &SessionRunner,
    route: &BoundRoute,
    key: &ConversationKey,
    message: &InboundMessage,
    participant: Option<&SessionParticipant>,
) {
    if message.message_id.native_id().is_none() {
        return;
    }
    let room = Room {
        key,
        message,
        participant,
        posts: &Posts::default(),
    };
    record_message(runner, route, room, &Previews::default(), None, None).await;
}

#[derive(Clone, Copy)]
pub(super) struct Room<'a> {
    pub(super) key: &'a ConversationKey,
    pub(super) message: &'a InboundMessage,
    pub(super) participant: Option<&'a SessionParticipant>,
    pub(super) posts: &'a Posts,
}

#[derive(Clone, Default)]
pub(super) struct Posts {
    pub(super) before_the_lead: Vec<(String, String)>,
    pub(super) after_the_lead: Vec<(String, String)>,
}

impl Posts {
    pub(super) fn ids(&self) -> Vec<String> {
        self.before_the_lead
            .iter()
            .chain(&self.after_the_lead)
            .map(|(id, _)| id.clone())
            .collect()
    }

    fn around(
        &self,
        (lead, text): (&str, String),
        memories: Option<&str>,
        previews: &Previews,
        cap: usize,
    ) -> Vec<Item> {
        let keep = |(id, text): &(String, String)| previews.keep(id, text.clone(), cap);
        let mut said = self
            .before_the_lead
            .iter()
            .map(keep)
            .chain([previews.keep(lead, text, cap)])
            .chain(memories.map(|memories| Kept::new(memories, cap)))
            .chain(self.after_the_lead.iter().map(keep));
        said.next()
            .map(Item::User)
            .into_iter()
            .chain(said.map(Item::Steer))
            .collect()
    }
}

#[derive(Default)]
pub(super) struct Previews {
    staged: Vec<String>,
    sent: BTreeSet<String>,
}

impl Previews {
    pub(super) fn for_post(message: &InboundMessage, prompt: &str) -> Self {
        let mut previews = Self::default();
        if let Some(id) = message.message_id.native_id()
            && message
                .slack_room_text
                .as_ref()
                .is_some_and(|room| room.preview_visible(prompt))
        {
            previews.stage(id);
        }
        previews
    }

    pub(super) fn stage(&mut self, id: &str) {
        self.staged.push(id.to_owned());
    }

    pub(super) fn sent(&mut self) -> Vec<String> {
        self.staged.retain(|id| self.sent.insert(id.clone()));
        std::mem::take(&mut self.staged)
    }

    pub(super) fn restore_sent(&mut self, ids: Vec<String>) {
        self.sent.extend(ids);
    }

    pub(super) fn any_sent(&self) -> bool {
        !self.sent.is_empty()
    }

    fn keep(&self, id: &str, mut text: String, cap: usize) -> Kept {
        if self.sent.contains(id) {
            text.insert_str(0, "[gateway: Slack supplied a link preview]\n");
        }
        Kept::new(&text, cap)
    }

    pub(super) fn retain_authored(
        &self,
        captured: &mut CapturedTurn,
        opening: Vec<Option<(String, String)>>,
        cap: usize,
        steers: &mut [TakenSteer],
        memories: Option<&str>,
    ) {
        let asked = opening.iter().flatten().count();
        let mut opening = opening.into_iter();
        let mut steers = steers.iter_mut();
        let mut led = false;
        captured.original.retain_mut(|item| {
            match item {
                Item::User(_) => {
                    let Some(Some((id, text))) = opening.next() else {
                        return false;
                    };
                    *item = Item::User(self.keep(&id, text, cap));
                    led = true;
                }
                Item::Steer(_) => {
                    if let Some(lead) = opening.next() {
                        let Some((id, text)) = lead else {
                            return false;
                        };
                        let kept = self.keep(&id, text, cap);
                        *item = if led {
                            Item::Steer(kept)
                        } else {
                            Item::User(kept)
                        };
                        led = true;
                        return true;
                    }
                    let (id, text) = match steers.next() {
                        Some(TakenSteer::Notice) => return true,
                        Some(TakenSteer::Untagged(room)) => {
                            (std::mem::take(&mut room.id), std::mem::take(&mut room.text))
                        }
                        Some(TakenSteer::Person { room_text, .. }) => {
                            let Some(kept) = room_text.take() else {
                                return false;
                            };
                            kept
                        }
                        Some(TakenSteer::Joined) | None => return false,
                    };
                    *item = Item::Steer(self.keep(&id, text, cap));
                }
                Item::Asset(_) => return false,
                Item::Instruction(_)
                | Item::Quote(_)
                | Item::Assistant(_)
                | Item::Exchange(_)
                | Item::Reasoning(_)
                | Item::Step => {}
            }
            true
        });
        if let Some(memories) = memories {
            let after = captured
                .original
                .iter()
                .enumerate()
                .filter(|(_, item)| matches!(item, Item::User(_) | Item::Steer(_)))
                .take(asked)
                .last()
                .map_or(0, |(index, _)| index + 1);
            captured
                .original
                .insert(after, Item::Steer(Kept::new(memories, cap)));
        }
    }
}

pub(super) async fn keep_reply(
    runner: &SessionRunner,
    route: &BoundRoute,
    room: Room<'_>,
    deferred: &mut Deferred,
    previews: &Previews,
    reply: Option<&str>,
) {
    if opens_private_room(route, room.message, deferred) && room.participant.is_some() {
        record_message(runner, route, room, previews, Some(deferred), reply).await;
        return;
    }
    if reply.is_none() && room.message.message_id.is_reoffered() {
        return;
    }
    match deferred.record.as_mut() {
        Some(PostReply {
            room_message: Some(_),
            captured,
            ..
        }) => {
            captured
                .original
                .extend(reply.map(|reply| Item::Assistant(Kept::new(reply, capture_cap(route)))));
        }
        Some(_) => {}
        None if enabled(route, room.message) && room.participant.is_some() => {
            // The drain resets a corrupt journal; resetting it later would delete this record.
            if let (Some(corrupt), Some(journal)) =
                (deferred.corrupt.take(), runner.journal.clone())
                && let Err(error) = offload(move || journal.reset(corrupt)).await
            {
                dekopon_core::warn_event!(
                    event: "gateway_journal_reset_failed",
                    class: dekopon_core::TaskOutcome::from(error).category()
                );
            }
            record_message(runner, route, room, previews, Some(deferred), reply).await;
        }
        None => {}
    }
}

pub(super) fn capture_cap(route: &BoundRoute) -> usize {
    route
        .memory_knobs
        .as_ref()
        .map_or(crate::transport::MAX_INBOUND_TEXT_BYTES, |knobs| {
            knobs.capture_max_item_bytes as usize
        })
}

async fn record_message(
    runner: &SessionRunner,
    route: &BoundRoute,
    room: Room<'_>,
    previews: &Previews,
    deferred: Option<&mut Deferred>,
    delivered_reply: Option<&str>,
) {
    let Room {
        key,
        message,
        participant,
        posts,
    } = room;
    let (Some(window), Some(source)) = (route.memory.window(), source(message)) else {
        return;
    };
    let source = RoomMessage {
        others: posts.ids(),
        ..source
    };
    let cap = capture_cap(route);
    let text = match participant {
        Some(participant) => {
            let Some(authored) = message.slack_authored() else {
                return;
            };
            attributed_prompt(Some(participant), authored)
        }
        None => unregistered(message, cap),
    };
    let key = key.slack_room(route.session_thread(&message.conversation));
    let (turn, memories, files) = match deferred {
        Some(deferred) => (
            deferred.opening.take(),
            deferred.memories.as_deref(),
            std::mem::take(&mut deferred.opening_files),
        ),
        None => (None, None, Vec::new()),
    };
    let mut captured = turn.unwrap_or_else(|| CapturedTurn {
        model: route_model_key(&route.model),
        original: posts.around((&source.message_id, text), memories, previews, cap),
    });
    captured
        .original
        .extend(delivered_reply.map(|reply| Item::Assistant(Kept::new(reply, cap))));
    let room = (!files.is_empty()).then(|| {
        runner.conversations.begin_in(
            &key,
            Some(&key),
            &[],
            ContinuityPolicy::Paranoid,
            window,
            Seed::Journal,
            Instant::now(),
        )
    });
    let record = Record {
        stem: key.journal_stem(),
        opening: room.as_ref().map(|seed| OpeningFiles {
            access: seed.assets.clone(),
            files,
            cap,
        }),
        audience: Audience::SlackRoom(GrantDigest::of(&[])),
        grant: GrantDigest::of(&[]),
        captured,
        room_message: Some(source),
    };
    append(runner, window, record).await;
}

pub(super) struct OpeningFiles {
    access: AssetAccess,
    files: Vec<asset::AssetRef>,
    cap: usize,
}

impl OpeningFiles {
    fn register(
        self,
        store: &AssetStore,
        prior: &mut journal::Recalled,
        captured: &mut CapturedTurn,
    ) {
        use dekopon_agent::memory::Tool;
        use dekopon_model::model::history::refetch_notice;

        let now = Instant::now();
        store.restore(
            &self.access,
            std::mem::take(&mut prior.assets),
            prior.next_asset_id,
            now,
        );
        let (original, pending): (Vec<_>, Vec<_>) = self
            .files
            .into_iter()
            .map(|file| {
                (
                    file.id,
                    asset::PendingAsset {
                        name: file.name,
                        mime: file.mime,
                        size: file.size,
                        source: file.source,
                    },
                )
            })
            .unzip();
        let registered = store.assets_for_access(&self.access, pending, now);
        prior.assets = registered.inventory;
        prior.next_asset_id = self.access.next_asset_id();
        let notices: HashMap<_, _> = original
            .into_iter()
            .map(refetch_notice)
            .zip(registered.arrived)
            .collect();
        for item in &mut captured.original {
            if let Item::Exchange(exchange) = item
                && exchange.call.tool == Tool::FetchChatAsset
                && let Some(&id) = notices.get(exchange.result.text.text())
            {
                exchange.call.arguments =
                    Kept::new(&serde_json::json!({"id": id}).to_string(), usize::MAX);
                exchange.result.text = Kept::new(&refetch_notice(id), self.cap);
            }
        }
    }
}

pub(super) struct Record {
    pub(super) opening: Option<OpeningFiles>,
    pub(super) stem: String,
    pub(super) audience: Audience,
    pub(super) grant: GrantDigest,
    pub(super) captured: CapturedTurn,
    pub(super) room_message: Option<RoomMessage>,
}

pub(super) async fn append(runner: &SessionRunner, window: MemoryWindow, record: Record) {
    let Some(journal) = runner.journal.clone() else {
        return;
    };
    let summaries = runner.summaries.clone();
    let store = Arc::clone(&runner.assets);
    enum Failure {
        Recall(journal::RecallFailure),
        Append(journal::AppendError),
        Retention,
    }
    let result = offload(move || {
        let Record {
            opening,
            stem,
            audience,
            grant,
            mut captured,
            room_message,
        } = record;
        let at = SystemTime::now();
        let mut prior = journal
            .recall(&stem, &audience, window, at)
            .map_err(Failure::Recall)?;
        let first_asset_id = match &room_message {
            Some(source) if prior.contains_message(source) => return Ok(()),
            Some(_) => asset::FIRST_ROOM_ASSET_ID,
            None => 1,
        };
        if let Some(files) = opening {
            files.register(&store, &mut prior, &mut captured);
        }
        journal
            .append_turn(
                &stem,
                Vec::new(),
                prior.next_notice,
                Vec::new(),
                &journal::Entry {
                    at,
                    grant: &grant,
                    captured: &captured,
                    room_message,
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &[],
                    inventory: &prior.assets,
                    next_asset_id: prior.next_asset_id.max(first_asset_id),
                },
            )
            .map_err(Failure::Append)?
            .ok_or(Failure::Retention)?;
        crate::memory::generation::maintain(&journal, summaries.as_ref(), &stem, None, 1);
        Ok(())
    })
    .await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(Failure::Append(error))) => error.report(),
        Ok(Err(Failure::Recall(error))) => dekopon_core::warn_event!(
            event: "gateway_room_message_write_failed",
            class: error.label(),
            error: &error
        ),
        Ok(Err(Failure::Retention)) => {
            dekopon_core::warn_event!(event: "gateway_room_message_write_failed", class: "retention");
        }
        Err(error) => dekopon_core::warn_event!(
            event: "gateway_room_message_write_failed",
            class: dekopon_core::TaskOutcome::from(error).category()
        ),
    }
}

// Resolving a move's source reads Slack more than a recall does; it happens once per marker.
const LINEAGE_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) struct Moves<'a> {
    journal: Arc<Journal>,
    history: &'a dyn crate::transport::ChatHistory,
    pooled: Conversation,
    destination: &'a ConversationKey,
    mark: String,
    after: SystemTime,
    before: String,
    scan: crate::transport::MoveScan,
}

pub(super) async fn scan_moves<'a>(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
    driver: &'a dyn ChatDriver,
    destination: &'a ConversationKey,
) -> Option<Moves<'a>> {
    message.slack_authored()?;
    let before = message.message_id.native_id()?;
    let journal = runner.journal.clone()?;
    let history = driver.history()?;
    let pooled = Conversation {
        thread: None,
        ..message.conversation.clone()
    };
    let mark = destination.slack_room(None).journal_stem();
    let after = horizon(route.memory.window()?);
    let read = {
        let (journal, mark) = (Arc::clone(&journal), mark.clone());
        offload(move || journal.moved_through(&mark)).await
    };
    let through = match read {
        Ok(Ok(through)) => through,
        Ok(Err(error)) => {
            journal_failed(&error);
            return None;
        }
        Err(source) => {
            lineage_failed(dekopon_core::TaskOutcome::from(source).category());
            return None;
        }
    };
    if through.as_deref().is_some_and(|through| through >= before) {
        return None;
    }
    let scan = match crate::transport::deadline::within(
        CHAT_HISTORY_TIMEOUT,
        history.group_moves(&pooled, after, through.as_deref(), before),
    )
    .await
    {
        Ok(Ok(scan)) => scan,
        Ok(Err(error)) => {
            history_failed(&error);
            return None;
        }
        Err(_elapsed) => {
            lineage_failed("timeout");
            return None;
        }
    };
    Some(Moves {
        journal,
        history,
        pooled,
        destination,
        mark,
        after,
        before: before.to_owned(),
        scan,
    })
}

pub(super) async fn carry_moves(
    recall: &Recall<'_>,
    window: MemoryWindow,
    ids: &IdSequence,
    moves: Moves<'_>,
) {
    let mut scan = moves.scan;
    if scan.capped {
        tracing::info!(
            name: "gateway.room.lineage.capped",
            "gateway.room.lineage.capped"
        );
    }
    scan.markers.sort_by(|left, right| left.at.cmp(&right.at));
    scan.markers.dedup_by(|left, right| left.at == right.at);
    let lineage = Lineage {
        recall,
        window,
        ids,
        history: moves.history,
        pooled: &moves.pooled,
        destination: moves.destination,
        after: moves.after,
    };
    let mut carried = Some(moves.before);
    for marker in &scan.markers {
        if !lineage.carry(marker).await {
            carried = scan
                .markers
                .iter()
                .take_while(|done| done.at < marker.at)
                .last()
                .map(|done| done.at.clone());
            break;
        }
    }
    if let Some(carried) = carried {
        match offload(move || moves.journal.carried_through(&moves.mark, &carried)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => journal_failed(&error),
            Err(source) => lineage_failed(dekopon_core::TaskOutcome::from(source).category()),
        }
    }
}

fn lineage_failed(reason: &str) {
    dekopon_core::warn_event!(event: "gateway_room_lineage_failed", class: reason);
}

fn history_failed(error: &TransportError) {
    dekopon_core::warn_event!(
        event: "gateway_room_lineage_failed",
        class: &*transport_reason(error),
        error: error
    );
}

fn journal_failed(error: &journal::JournalError) {
    let kind = match error {
        journal::JournalError::Io { kind } => Some(*kind),
        journal::JournalError::Corrupt(_) => None,
    };
    dekopon_core::warn_event!(
        event: "gateway_room_lineage_failed",
        class: error.label(),
        error: error,
        error.kind = kind.map(tracing::field::debug)
    );
}

struct Lineage<'a> {
    recall: &'a Recall<'a>,
    window: MemoryWindow,
    ids: &'a IdSequence,
    history: &'a dyn crate::transport::ChatHistory,
    pooled: &'a dekopon_broker_protocol::Conversation,
    destination: &'a ConversationKey,
    after: SystemTime,
}

impl Lineage<'_> {
    async fn carry(&self, marker: &crate::transport::MoveMarker) -> bool {
        let Some(moved_us) = marker_micros(&marker.at) else {
            return unconfirmed(marker, "marker-ts");
        };
        let deadline = tokio::time::Instant::now() + LINEAGE_TIMEOUT;
        let moved = match self
            .history
            .moved_from(self.pooled, marker, self.after, deadline)
            .await
        {
            Ok(crate::transport::MoveLookup::Moved(moved)) => moved,
            Ok(crate::transport::MoveLookup::Unconfirmed(reason)) => {
                return unconfirmed(marker, &reason);
            }
            Err(error) => {
                history_failed(&error);
                return false;
            }
        };
        let route = self.recall.route;
        let source = ConversationKey::of(
            &route.agent,
            &route.transport,
            &dekopon_broker_protocol::Conversation {
                id: moved.source.clone(),
                ..self.pooled.clone()
            },
            None,
        );
        let pairs = match self.window.level {
            MemoryLevel::Channel => vec![(
                source.slack_room(None).journal_stem(),
                self.destination.slack_room(None).journal_stem(),
            )],
            MemoryLevel::Thread => moved
                .roots
                .iter()
                .map(|root| {
                    (
                        source.slack_room(Some(root)).journal_stem(),
                        self.destination.slack_room(Some(root)).journal_stem(),
                    )
                })
                .collect(),
        };
        let Some(records) = self.copy_records(pairs, moved.messages, moved_us).await else {
            return false;
        };
        let pool = match marker.history {
            crate::transport::MoveHistory::Partial => Some("partial"),
            crate::transport::MoveHistory::All => {
                let threads = match self.window.level {
                    MemoryLevel::Channel => Vec::new(),
                    MemoryLevel::Thread => moved.roots.into_iter().collect(),
                };
                self.carry_pool(moved.source, moved_us, threads).await
            }
        };
        tracing::info!(
            name: "gateway.room.lineage",
            { moved.ts = %marker.at,
            lineage.outcome = if pool.is_some() { "carried" } else { "retry" },
            lineage.records.copied = records.copied,
            lineage.records.skipped = records.skipped,
            lineage.pool = pool.unwrap_or("retry"),
            lineage.capped = moved.capped },
            "gateway.room.lineage"
        );
        pool.is_some()
    }

    async fn copy_records(
        &self,
        pairs: Vec<(String, String)>,
        messages: std::collections::HashSet<String>,
        moved_us: u64,
    ) -> Option<journal::records::Adopted> {
        let runner = self.recall.runner;
        let Some(journal) = runner.journal.clone() else {
            return Some(journal::records::Adopted::default());
        };
        let summaries = runner.summaries.clone();
        // A stem copied before a later one fails stays copied, so its summaries queue either way.
        let copied = offload(move || {
            let mut overflowed = Vec::new();
            let mut requeue = |replacement| {
                if let Some(summaries) = &summaries {
                    summaries.replace(replacement, &mut overflowed);
                }
            };
            let copied = (|| {
                let (mut total, mut corrupt) = (journal::records::Adopted::default(), 0_usize);
                for (from, into) in pairs {
                    let adopted = journal.adopt(
                        &from,
                        &into,
                        |header| {
                            header.at_ms < moved_us / 1000
                                && header.room_message.as_ref().is_some_and(|room| {
                                    room.posts().all(|post| messages.contains(post))
                                })
                        },
                        &mut requeue,
                    );
                    let adopted = match adopted {
                        Ok(adopted) => adopted,
                        Err(journal::JournalError::Corrupt(_)) => {
                            corrupt += 1;
                            continue;
                        }
                        Err(error) => return Err(error),
                    };
                    total.copied += adopted.copied;
                    total.skipped += adopted.skipped;
                }
                Ok((total, corrupt))
            })();
            if let Some(summaries) = &summaries {
                summaries.overflow_all(overflowed);
            }
            copied
        })
        .await;
        let copied = match copied {
            Ok(copied) => copied,
            Err(source) => {
                lineage_failed(dekopon_core::TaskOutcome::from(source).category());
                return None;
            }
        };
        match copied {
            Ok((adopted, corrupt)) => {
                if corrupt > 0 {
                    dekopon_core::warn_event!(
                        event: "gateway_room_lineage_records_dropped",
                        class: "corrupt",
                        lineage.stems = corrupt
                    );
                }
                Some(adopted)
            }
            Err(error) => {
                journal_failed(&error);
                None
            }
        }
    }

    async fn carry_pool(
        &self,
        source: String,
        moved_us: u64,
        threads: Vec<String>,
    ) -> Option<&'static str> {
        let recall = self.recall;
        let claim = match chat_claim(recall.route, recall.message) {
            Ok(claim) => claim,
            Err(error) => {
                return pool_failed(error.category(), "the turn has no chat claim", false);
            }
        };
        let carried = match recall.runner.broker.leg_client() {
            Ok(client) => {
                client
                    .carry_workspace(claim, self.ids.trace_parent(), source, moved_us, threads)
                    .await
            }
            Err(error) => Err(error),
        };
        match carried {
            Ok(()) => Some("carried"),
            Err(ClientError::Remote { code, message })
                if code == dekopon_broker_protocol::ERROR_STORAGE_QUOTA =>
            {
                dekopon_core::warn_event!(
                    event: "gateway_room_lineage_pool_stopped",
                    class: "storage-quota",
                    detail = %message
                );
                Some("quota")
            }
            Err(ClientError::Remote { code, message }) => {
                let retry = [
                    dekopon_broker_protocol::ERROR_CAPACITY_EXHAUSTED,
                    dekopon_broker_protocol::ERROR_STORAGE_IO,
                ]
                .contains(&code.as_str());
                pool_failed(&code, &message, retry)
            }
            Err(error) => pool_failed("broker-client", &error.to_string(), true),
        }
    }
}

fn unconfirmed(marker: &crate::transport::MoveMarker, reason: &str) -> bool {
    tracing::info!(
        name: "gateway.room.lineage",
        { moved.ts = %marker.at,
        lineage.outcome = "unconfirmed",
        lineage.reason = reason },
        "gateway.room.lineage"
    );
    true
}

fn pool_failed(reason: &str, detail: &str, retry: bool) -> Option<&'static str> {
    dekopon_core::warn_event!(
        event: "gateway_room_lineage_pool_failed",
        class: reason,
        lineage.retry = retry,
        detail
    );
    (!retry).then_some("failed")
}

fn transport_reason(error: &TransportError) -> std::borrow::Cow<'_, str> {
    if let TransportError::Service { code } = error {
        code.logged()
    } else {
        std::borrow::Cow::Borrowed(error.category())
    }
}

fn marker_micros(ts: &str) -> Option<u64> {
    let (seconds, micros) = ts.split_once('.')?;
    if micros.len() != 6 || !micros.bytes().all(|digit| digit.is_ascii_digit()) {
        return None;
    }
    seconds
        .parse::<u64>()
        .ok()?
        .checked_mul(1_000_000)?
        .checked_add(micros.parse().ok()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_request_reports_only_new_preview_ids() {
        let mut previews = Previews::default();
        previews.stage("1");
        previews.stage("1");
        assert_eq!(previews.sent(), ["1"]);
        previews.stage("1");
        previews.stage("2");
        assert_eq!(previews.sent(), ["2"]);
        assert!(previews.sent().is_empty());
    }

    #[test]
    fn every_capture_cut_keeps_a_complete_room_quote_or_no_words() {
        let words = "09:20\n\"west\"\\\u{1}🛳 and the rest of the ship's log";
        let mut post = crate::tests::group_turn("u3", "1");
        post.slack_room_text = Some(crate::transport::SlackRoomText::Authored(words.into()));
        post.assets.clear();
        let header = "[gateway: room post from u3, not registered here]\n";
        let warning = "\n[message truncated by the gateway]";
        let whole = format!("{header}{}", serde_json::json!(words));
        for cap in 0..whole.len() {
            let shown = unregistered(&post, cap);
            assert!(shown.len() <= cap);
            if cap < header.len() + 2 + warning.len() {
                assert!(shown.is_empty());
            } else {
                let body = shown
                    .strip_prefix(header)
                    .unwrap()
                    .strip_suffix(warning)
                    .unwrap();
                let retained: String = serde_json::from_str(body).unwrap();
                let next = words
                    .strip_prefix(&retained)
                    .unwrap()
                    .chars()
                    .next()
                    .unwrap();
                assert!(shown.len() + serde_json::json!(next).to_string().len() - 2 > cap);
            }
        }
        assert_eq!(unregistered(&post, whole.len()), whole);
    }

    #[test]
    fn posts_are_kept_in_the_order_they_were_heard_around_the_lead() {
        let kept = |text: &str| Kept::new(text, 1_024);
        let post = |text: &str| (text.to_owned(), text.to_owned());
        let posts = Posts {
            before_the_lead: vec![post("1"), post("2")],
            after_the_lead: vec![post("4")],
        };
        assert_eq!(
            posts.around(
                ("3", "3".to_owned()),
                Some("listing"),
                &Previews::default(),
                1_024
            ),
            [
                Item::User(kept("1")),
                Item::Steer(kept("2")),
                Item::Steer(kept("3")),
                Item::Steer(kept("listing")),
                Item::Steer(kept("4")),
            ]
        );
        assert_eq!(posts.ids(), ["1", "2", "4"]);
    }

    #[test]
    fn a_listing_follows_the_message_it_was_shown_with() {
        let kept = |text: &str| Kept::new(text, 1_024);
        let mut captured = CapturedTurn {
            model: dekopon_model::model::ModelKey::new(
                dekopon_model::model::Backend::Codex,
                "model",
            ),
            original: vec![
                Item::User(kept("framed")),
                Item::Steer(kept("framed")),
                Item::Step,
                Item::Steer(kept("[notice]")),
            ],
        };
        Previews::default().retain_authored(
            &mut captured,
            vec![
                Some(("1".to_owned(), "overheard".to_owned())),
                Some(("2".to_owned(), "asked".to_owned())),
            ],
            1_024,
            &mut [TakenSteer::Notice],
            Some("listing"),
        );
        assert_eq!(
            captured.original,
            [
                Item::User(kept("overheard")),
                Item::Steer(kept("asked")),
                Item::Steer(kept("listing")),
                Item::Step,
                Item::Steer(kept("[notice]")),
            ]
        );
    }
}
