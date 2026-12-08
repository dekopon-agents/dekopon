use super::*;

pub(super) fn enabled(route: &BoundRoute, message: &InboundMessage) -> bool {
    (message.is_slack_group_dm() || independent_follow_thread(route, message))
        && matches!(
            route.memory,
            MemoryPolicy::Persistent(MemoryWindow {
                scope: MemoryScope::SharedConversation,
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
    let names = recall.names(&moved.messages, window.scope, deadline).await;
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
