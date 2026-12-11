use super::*;
use dekopon_agent::memory::{CapturedTurn, Item, Kept};

pub(super) fn enabled(route: &BoundRoute, message: &InboundMessage) -> bool {
    (message.is_slack_group_dm() || independent_follow_thread(route, message))
        && journal_recall(route)
}

fn journal_recall(route: &BoundRoute) -> bool {
    matches!(
        route.memory,
        MemoryPolicy::Persistent(MemoryWindow {
            recall: RecallSource::Journal,
            ..
        })
    )
}

fn opens_private_room(route: &BoundRoute, message: &InboundMessage, deferred: &Deferred) -> bool {
    !deferred.follows.is_empty()
        && !message.is_slack_group_dm()
        && !independent_follow_thread(route, message)
        && message.slack_room_text.is_some()
        && journal_recall(route)
}

pub(super) fn room_thread<'a>(route: &BoundRoute, message: &'a InboundMessage) -> Option<&'a str> {
    let pooled = message.is_slack_group_dm()
        && matches!(
            route.memory,
            MemoryPolicy::Persistent(MemoryWindow {
                level: MemoryLevel::Channel,
                ..
            })
        );
    message.conversation.thread.as_deref().filter(|_| !pooled)
}

pub(super) fn source(message: &InboundMessage) -> Option<RoomMessage> {
    let id = message.message_id.native_id()?;
    Some(RoomMessage {
        author: message.subject.name().clone(),
        message_id: id.to_owned(),
        native_root: message
            .conversation
            .thread
            .as_deref()
            .unwrap_or(id)
            .to_owned(),
    })
}

const UNREGISTERED_ROOM_MESSAGE: &str = "[ message from unregistered user, ignore ]";

pub(super) async fn record_refusal(
    runner: &SessionRunner,
    route: &BoundRoute,
    key: &ConversationKey,
    message: &InboundMessage,
    principal: Option<&PrincipalId>,
) {
    let room = Room {
        key,
        message,
        principal,
    };
    record_message(runner, route, room, "", None).await;
}

#[derive(Clone, Copy)]
pub(super) struct Room<'a> {
    pub(super) key: &'a ConversationKey,
    pub(super) message: &'a InboundMessage,
    pub(super) principal: Option<&'a PrincipalId>,
}

pub(super) fn retain_authored(
    captured: &mut CapturedTurn,
    text: Kept,
    mut steers: impl Iterator<Item = Option<Kept>>,
) {
    let mut text = Some(text);
    captured.original.retain_mut(|item| {
        match item {
            Item::User(_) => {
                let Some(authored) = text.take() else {
                    return false;
                };
                *item = Item::User(authored);
            }
            Item::Steer(_) => {
                let Some(Some(authored)) = steers.next() else {
                    return false;
                };
                *item = Item::Steer(authored);
            }
            Item::Asset(_) => return false,
            Item::Instruction(_)
            | Item::Assistant(_)
            | Item::Exchange(_)
            | Item::Reasoning(_)
            | Item::Step => {}
        }
        true
    });
    retain_completed_work(captured);
}

pub(super) async fn keep_reply(
    runner: &SessionRunner,
    route: &BoundRoute,
    room: Room<'_>,
    deferred: &mut Deferred,
    reply: Option<String>,
) {
    if opens_private_room(route, room.message, deferred) && room.principal.is_some() {
        // A follow this turn started makes the thread a room, whose journal never saw this turn.
        record_message(runner, route, room, "", reply.as_deref()).await;
        return;
    }
    let Some(reply) = reply else {
        return;
    };
    match deferred.record.as_mut() {
        Some(PostReply {
            keep: journal::Keep::Journal(Some(_)),
            captured,
            ..
        }) => {
            captured
                .original
                .push(Item::Assistant(Kept::new(&reply, capture_cap(route))));
        }
        Some(_) => {}
        None if enabled(route, room.message) && room.principal.is_some() => {
            // The drain resets a corrupt journal; resetting it later would delete this record.
            if let (Some(corrupt), Some(journal)) =
                (deferred.corrupt.take(), runner.journal.clone())
                && offload(move || journal.reset(corrupt)).await.is_err()
            {
                tracing::warn!(
                    event = "gateway_journal_reset_failed",
                    "gateway.journal.reset.failed"
                );
            }
            record_message(runner, route, room, "", Some(&reply)).await;
        }
        None => {}
    }
}

fn capture_cap(route: &BoundRoute) -> usize {
    route
        .memory_knobs
        .as_ref()
        .map_or(crate::transport::MAX_INBOUND_TEXT_BYTES, |knobs| {
            knobs.capture_max_item_bytes.get() as usize
        })
}

pub(super) async fn record_context(
    runner: &SessionRunner,
    route: &BoundRoute,
    key: &ConversationKey,
    message: &InboundMessage,
    principal: Option<&PrincipalId>,
) -> bool {
    let room = Room {
        key,
        message,
        principal,
    };
    record_message(
        runner,
        route,
        room,
        "[gateway: this queued Slack message was kept as context; it did not start a turn]\n",
        None,
    )
    .await
}

async fn record_message(
    runner: &SessionRunner,
    route: &BoundRoute,
    room: Room<'_>,
    prefix: &str,
    delivered_reply: Option<&str>,
) -> bool {
    let Room {
        key,
        message,
        principal,
    } = room;
    let (Some(journal), Some(window), Some(source), Some(model)) = (
        runner.journal.clone(),
        route.memory.window(),
        source(message),
        route_model_key(route),
    ) else {
        return false;
    };
    let text = match principal {
        Some(principal) => {
            let Some(authored) = &message.slack_room_text else {
                return false;
            };
            format!("{prefix}{}", attributed_prompt(Some(principal), authored))
        }
        None => UNREGISTERED_ROOM_MESSAGE.to_owned(),
    };
    let stem = key.slack_room(room_thread(route, message)).journal_stem();
    let cap = capture_cap(route);
    let mut original = vec![Item::User(Kept::new(&text, cap))];
    original.extend(delivered_reply.map(|reply| Item::Assistant(Kept::new(reply, cap))));
    let result = offload(move || {
        let at = SystemTime::now();
        let prior = journal
            .recall(&stem, &Audience::SlackRoom, window, at)
            .map_err(|err| err.label())?;
        if prior.snapshot.is_some_and(|snapshot| {
            snapshot.records.iter().any(|row| {
                row.header.room_message.as_ref().is_some_and(|stored| {
                    stored.message_id == source.message_id && stored.author == source.author
                })
            })
        }) {
            return Ok(());
        }
        journal
            .append(
                &stem,
                &journal::Entry {
                    at,
                    grant: &GrantDigest::of(&[]),
                    captured: &CapturedTurn { model, original },
                    keep: journal::Keep::Journal(Some(source)),
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &[],
                    inventory: &[],
                    next_asset_id: 1,
                },
            )
            .map_err(|err| err.label())?
            .ok_or("retention")?;
        Ok::<_, &'static str>(())
    })
    .await;
    if matches!(result, Ok(Ok(()))) {
        true
    } else {
        tracing::warn!(
            event = "gateway_room_message_write_failed",
            ?result,
            "gateway.room.message.write.failed"
        );
        false
    }
}

pub(super) async fn visible_at_move(
    recall: &Recall<'_>,
    window: Option<MemoryWindow>,
    snapshot: Option<&journal::records::Snapshot>,
) -> Option<(String, String)> {
    let window = window?;
    let history = recall.driver.history()?;
    let known = snapshot
        .into_iter()
        .flat_map(|s| &s.records)
        .filter_map(|r| {
            r.header
                .room_message
                .as_ref()
                .map(|room| room.native_root.clone())
        })
        .collect();
    let deadline = tokio::time::Instant::now() + PLATFORM_RECALL_TIMEOUT;
    let before = recall.message.message_id.native_id()?;
    let pooled;
    let conversation = match window.level {
        MemoryLevel::Thread => &recall.message.conversation,
        MemoryLevel::Channel => {
            pooled = dekopon_broker_protocol::Conversation {
                thread: None,
                ..recall.message.conversation.clone()
            };
            &pooled
        }
    };
    let cutoff = recall
        .sealed_at
        .map_or(horizon(window), |seal| horizon(window).max(seal));
    let moved = match tokio::time::timeout_at(
        deadline,
        history.shared_at_group_move(
            conversation,
            cutoff,
            before,
            &known,
            window.limits.max_turns.min(PLATFORM_RECALL_MAX_MESSAGES),
        ),
    )
    .await
    {
        Ok(Ok(result)) => result?,
        Ok(Err(error)) => {
            tracing::warn!(
                event = "gateway_recall_failed",
                reason = error.category(),
                "gateway.recall.failed"
            );
            return None;
        }
        Err(_) => {
            tracing::warn!(
                event = "gateway_recall_failed",
                reason = "timeout",
                "gateway.recall.failed"
            );
            return None;
        }
    };
    let names = recall.names(&moved.messages, deadline).await;
    let header = "[gateway: earlier messages visible in this Slack group when membership changed]";
    let mut bytes = header.len();
    let mut lines = Vec::new();
    let mut over_budget = 0;
    for msg in &moved.messages {
        let line = if msg.from_bot {
            format!("[Dekopon] {}", msg.text)
        } else if let Some(principal) = names.principals.get(&msg.subject) {
            attributed_prompt(Some(principal), &msg.text)
        } else if names.unregistered.contains(&msg.subject) {
            UNREGISTERED_ROOM_MESSAGE.to_owned()
        } else {
            continue;
        };
        bytes += line.len() + 1;
        if bytes > window.limits.max_bytes / 2 {
            over_budget += 1;
        } else {
            lines.push(line);
        }
    }
    tracing::info!(
        event = "gateway_room_moved",
        moved.ts = %moved.at,
        moved.members.existing = moved.existing_members,
        moved.members.new = moved.new_members,
        moved.rows.seen = moved.messages.len() + moved.dropped,
        moved.rows.injected = lines.len(),
        moved.rows.dropped.limit = moved.dropped,
        moved.rows.dropped.budget = over_budget,
        moved.capped = moved.capped,
        "gateway.room.moved"
    );
    if lines.is_empty() {
        return None;
    }
    let mut block = format!("{header}\n{}", lines.join("\n"));
    let left_out = moved.dropped + over_budget;
    if left_out > 0 {
        block.push_str(&format!(
            "\n[gateway: newest of these messages left out: {left_out}]"
        ));
    }
    Some((moved.at, block))
}

// Resolving a move's source reads Slack more than a recall does; it happens once per marker.
const LINEAGE_TIMEOUT: Duration = Duration::from_secs(10);

// A marker that fails for a reason that may pass is left for the next turn's scan.
pub(super) async fn carry_moves(recall: &Recall<'_>, window: MemoryWindow, ids: &IdSequence) {
    let (Some(journal), Some(history), Some(before)) = (
        recall.runner.journal.clone(),
        recall.driver.history(),
        recall.message.message_id.native_id(),
    ) else {
        return;
    };
    let pooled = dekopon_broker_protocol::Conversation {
        thread: None,
        ..recall.message.conversation.clone()
    };
    let destination =
        ConversationKey::of(&recall.route.agent, &recall.route.transport, &pooled, None);
    let mark = destination.slack_room(None).journal_stem();
    let after = recall
        .sealed_at
        .map_or(horizon(window), |seal| horizon(window).max(seal));
    let read = {
        let (journal, mark) = (Arc::clone(&journal), mark.clone());
        offload(move || journal.moved_through(&mark)).await
    };
    let through = match read {
        Ok(Ok(through)) => through,
        Ok(Err(error)) => return journal_failed(&error),
        Err(source) => return lineage_failed(dekopon_core::TaskOutcome::from(source).category()),
    };
    if through.as_deref().is_some_and(|through| through >= before) {
        return;
    }
    let mut scan = match tokio::time::timeout(
        PLATFORM_RECALL_TIMEOUT,
        history.group_moves(&pooled, after, through.as_deref(), before),
    )
    .await
    {
        Ok(Ok(scan)) => scan,
        Ok(Err(error)) => return lineage_failed(transport_reason(&error)),
        Err(_elapsed) => return lineage_failed("timeout"),
    };
    if scan.capped {
        tracing::info!(
            event = "gateway_room_lineage_capped",
            "gateway.room.lineage.capped"
        );
    }
    scan.markers.sort_by(|left, right| left.at.cmp(&right.at));
    scan.markers.dedup_by(|left, right| left.at == right.at);
    let mut carried = Some(before.to_owned());
    for marker in &scan.markers {
        let lineage = Lineage {
            recall,
            window,
            ids,
            history,
            pooled: &pooled,
            destination: &destination,
            after,
        };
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
        match offload(move || journal.carried_through(&mark, &carried)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => journal_failed(&error),
            Err(source) => lineage_failed(dekopon_core::TaskOutcome::from(source).category()),
        }
    }
}

fn lineage_failed(reason: &str) {
    tracing::warn!(
        event = "gateway_room_lineage_failed",
        reason,
        "gateway.room.lineage.failed"
    );
}

fn journal_failed(error: &journal::JournalError) {
    let kind = match error {
        journal::JournalError::Io { kind } => Some(*kind),
        journal::JournalError::Corrupt => None,
    };
    tracing::warn!(
        event = "gateway_room_lineage_failed",
        reason = error.label(),
        error.kind = kind.map(tracing::field::debug),
        "gateway.room.lineage.failed"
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
                lineage_failed(transport_reason(&error));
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
            event = "gateway_room_lineage",
            moved.ts = %marker.at,
            lineage.outcome = if pool.is_some() { "carried" } else { "retry" },
            lineage.records.copied = records.copied,
            lineage.records.skipped = records.skipped,
            lineage.pool = pool.unwrap_or("retry"),
            lineage.capped = moved.capped,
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
        let forget_after = self.window.forget_after;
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
                    // A record keeps milliseconds, so one completed in the marker's millisecond stays.
                    let adopted = journal.adopt(
                        &from,
                        &into,
                        forget_after,
                        |header| {
                            header.at_ms < moved_us / 1000
                                && header
                                    .room_message
                                    .as_ref()
                                    .is_some_and(|room| messages.contains(&room.message_id))
                        },
                        &mut requeue,
                    );
                    let adopted = match adopted {
                        Ok(adopted) => adopted,
                        Err(journal::JournalError::Corrupt) => {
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
                    tracing::warn!(
                        event = "gateway_room_lineage_records_dropped",
                        reason = "corrupt",
                        lineage.stems = corrupt,
                        "gateway.room.lineage.records.dropped"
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
                tracing::warn!(event = "gateway_room_lineage_pool_stopped", "{message}");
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
        event = "gateway_room_lineage",
        moved.ts = %marker.at,
        lineage.outcome = "unconfirmed",
        lineage.reason = reason,
        "gateway.room.lineage"
    );
    true
}

fn pool_failed(reason: &str, detail: &str, retry: bool) -> Option<&'static str> {
    tracing::warn!(
        event = "gateway_room_lineage_pool_failed",
        reason,
        lineage.retry = retry,
        "{detail}"
    );
    (!retry).then_some("failed")
}

fn transport_reason(error: &TransportError) -> &str {
    if let TransportError::Service { code } = error {
        code
    } else {
        error.category()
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
