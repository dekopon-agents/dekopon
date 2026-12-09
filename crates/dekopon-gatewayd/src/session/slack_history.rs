use super::*;

pub(super) fn enabled(route: &BoundRoute, message: &InboundMessage) -> bool {
    (message.is_slack_group_dm() || independent_follow_thread(route, message))
        && matches!(
            route.memory,
            MemoryPolicy::Persistent(MemoryWindow {
                recall: RecallSource::Journal,
                ..
            })
        )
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

pub(super) async fn keep_reply(
    runner: &SessionRunner,
    route: &BoundRoute,
    room: Room<'_>,
    deferred: &mut Deferred,
    reply: Option<String>,
) {
    let Some(reply) = reply else {
        return;
    };
    match deferred.record.as_mut() {
        Some(PostReply {
            keep: journal::Keep::SlackRoom {
                delivered_reply, ..
            },
            ..
        }) => {
            *delivered_reply = Some(dekopon_agent::memory::Kept::new(&reply, capture_cap(route)));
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
    use dekopon_model::model::{Backend, ModelKey};
    let (Some(journal), Some(window), Some(source)) = (
        runner.journal.clone(),
        route.memory.window(),
        source(message),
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
    let backend = match route.model.as_ref() {
        ModelConfig::ChatgptSubscription { .. } => Backend::Codex,
        ModelConfig::OpenaiCompatible { .. } => Backend::OpenAiCompatible,
        ModelConfig::Openrouter { .. } => Backend::OpenRouter,
        ModelConfig::Anthropic { .. } => return false, // proxy-only models cannot serve a chat route
    };
    let model = ModelKey::new(backend, route.model.vendor_model());
    let stem = key.slack_room(room_thread(route, message)).journal_stem();
    let cap = capture_cap(route);
    let delivered_reply = delivered_reply.map(|reply| dekopon_agent::memory::Kept::new(reply, cap));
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
                    captured: &dekopon_agent::memory::CapturedTurn {
                        model,
                        original: Vec::new(),
                    },
                    keep: journal::Keep::SlackRoom {
                        message: source,
                        text: dekopon_agent::memory::Kept::new(&text, cap),
                        steers: Vec::new(),
                        delivered_reply,
                    },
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
    let Ok(Ok(through)) = read else {
        tracing::warn!(
            event = "gateway_room_lineage_failed",
            reason = "journal",
            "gateway.room.lineage.failed"
        );
        return;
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
        Ok(Err(error)) => return lineage_failed(error.category()),
        Err(_) => return lineage_failed("timeout"),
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
        let written = offload(move || journal.carried_through(&mark, &carried)).await;
        if !matches!(written, Ok(Ok(()))) {
            lineage_failed("journal");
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
        let moved = match tokio::time::timeout(
            LINEAGE_TIMEOUT,
            self.history.moved_from(self.pooled, marker, self.after),
        )
        .await
        {
            Ok(Ok(Some(moved))) => moved,
            Ok(Ok(None)) => return unconfirmed(marker),
            Ok(Err(TransportError::Service { code })) if code != "ratelimited" => {
                return unconfirmed(marker);
            }
            Ok(Err(error)) => {
                lineage_failed(error.category());
                return false;
            }
            Err(_) => {
                lineage_failed("timeout");
                return false;
            }
        };
        let Some(moved_ms) = marker_millis(&marker.at) else {
            return unconfirmed(marker);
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
        let records = self.copy_records(pairs, moved.messages, moved_ms).await;
        let pool = match marker.history {
            crate::transport::MoveHistory::Partial => "partial",
            crate::transport::MoveHistory::All => {
                let threads = match self.window.level {
                    MemoryLevel::Channel => Vec::new(),
                    MemoryLevel::Thread => moved
                        .roots
                        .iter()
                        .rev()
                        .take(dekopon_broker_protocol::MAX_CARRIED_THREADS)
                        .cloned()
                        .collect(),
                };
                self.carry_pool(moved.source, moved_ms, threads).await
            }
        };
        tracing::info!(
            event = "gateway_room_lineage",
            moved.ts = %marker.at,
            lineage.outcome = "carried",
            lineage.records.copied = records.copied,
            lineage.records.skipped = records.skipped,
            lineage.pool = pool,
            lineage.capped = moved.capped,
            "gateway.room.lineage"
        );
        true
    }

    async fn copy_records(
        &self,
        pairs: Vec<(String, String)>,
        messages: std::collections::HashSet<String>,
        moved_ms: u64,
    ) -> journal::records::Adopted {
        let runner = self.recall.runner;
        let Some(journal) = runner.journal.clone() else {
            return Default::default();
        };
        let copied = offload(move || {
            let mut total = journal::records::Adopted::default();
            for (from, into) in pairs {
                let adopted = journal.adopt(&from, &into, |header| {
                    header.at_ms <= moved_ms
                        && header
                            .room_message
                            .as_ref()
                            .is_some_and(|room| messages.contains(&room.message_id))
                })?;
                total.copied += adopted.copied;
                total.skipped += adopted.skipped;
                total.tasks.extend(adopted.tasks);
            }
            Ok::<_, journal::JournalError>(total)
        })
        .await;
        match copied {
            Ok(Ok(mut adopted)) => {
                if let Some(summaries) = &runner.summaries {
                    for task in adopted.tasks.drain(..) {
                        summaries.enqueue(task).await;
                    }
                }
                adopted
            }
            Ok(Err(error)) => {
                lineage_failed(error.label());
                Default::default()
            }
            Err(_) => {
                lineage_failed("journal-task");
                Default::default()
            }
        }
    }

    async fn carry_pool(
        &self,
        source: String,
        moved_ms: u64,
        threads: Vec<String>,
    ) -> &'static str {
        let recall = self.recall;
        let carried = async {
            let claim = chat_claim(recall.route, recall.message).map_err(|_unclaimed| None)?;
            let client = recall
                .runner
                .broker
                .leg_client()
                .map_err(|_unavailable| None)?;
            client
                .carry_workspace(claim, self.ids.trace_parent(), source, moved_ms, threads)
                .await
                .map_err(Some)
        }
        .await;
        match carried {
            Ok(()) => "carried",
            Err(Some(ClientError::Remote { code, message }))
                if code == dekopon_broker_protocol::ERROR_STORAGE_QUOTA =>
            {
                tracing::warn!(event = "gateway_room_lineage_pool_stopped", "{message}");
                "quota"
            }
            Err(_) => "failed",
        }
    }
}

fn unconfirmed(marker: &crate::transport::MoveMarker) -> bool {
    tracing::info!(
        event = "gateway_room_lineage",
        moved.ts = %marker.at,
        lineage.outcome = "unconfirmed",
        "gateway.room.lineage"
    );
    true
}

fn marker_millis(ts: &str) -> Option<u64> {
    let (seconds, micros) = ts.split_once('.')?;
    seconds
        .parse::<u64>()
        .ok()?
        .checked_mul(1000)?
        .checked_add(micros.parse::<u64>().ok()? / 1000)
}
