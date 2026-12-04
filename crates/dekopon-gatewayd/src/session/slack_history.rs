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
    use dekopon_model::model::{Backend, ModelKey};
    let (Some(journal), Some(window), Some(source)) = (
        runner.journal.clone(),
        route.memory.window(),
        source(message),
    ) else {
        return;
    };
    let text = match principal {
        Some(principal) => {
            let Some(authored) = &message.slack_room_text else {
                return;
            };
            attributed_prompt(Some(principal), authored)
        }
        None => UNREGISTERED_ROOM_MESSAGE.to_owned(),
    };
    let backend = match route.model.as_ref() {
        ModelConfig::ChatgptSubscription { .. } => Backend::Codex,
        ModelConfig::OpenaiCompatible { .. } => Backend::OpenAiCompatible,
        ModelConfig::Openrouter { .. } => Backend::OpenRouter,
        ModelConfig::Anthropic { .. } => return, // proxy-only models cannot serve a chat route
    };
    let model = ModelKey::new(backend, route.model.vendor_model());
    let stem = key
        .slack_room(
            message
                .conversation
                .thread
                .as_deref()
                .filter(|_| !message.is_slack_group_dm()),
        )
        .journal_stem();
    let cap = route
        .memory_knobs
        .as_ref()
        .map_or(crate::transport::MAX_INBOUND_TEXT_BYTES, |knobs| {
            knobs.capture_max_item_bytes.get() as usize
        });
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
                        delivered_reply: None,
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
    if !matches!(result, Ok(Ok(()))) {
        tracing::warn!(
            event = "gateway_room_message_write_failed",
            ?result,
            "gateway.room.message.write.failed"
        );
    }
}
