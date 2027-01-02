use super::*;
use std::borrow::Cow;

pub(super) struct Held<'a> {
    pub(super) memory: Option<Remembered<'a>>,
    pub(super) journal_key: ConversationKey,
    pub(super) cache_key: String,
    pub(super) access: AssetAccess,
    pub(super) publication: &'a mut Option<asset::Publication>,
}

pub(super) struct Remembered<'a> {
    pub(super) window: MemoryWindow,
    pub(super) lease: crate::conversation::ConversationLease<'a>,
}

impl Held<'_> {
    pub(super) fn window(&self) -> Option<MemoryWindow> {
        self.memory.as_ref().map(|memory| memory.window)
    }

    pub(super) fn journaled(&self, runner: &SessionRunner) -> bool {
        self.memory.is_some() && runner.journal.is_some()
    }
}

pub(super) struct Replay {
    pub(super) facts: Vec<MemoryFact>,
    pub(super) seeded: Window,
    pub(super) snapshot: Option<journal::records::Snapshot>,
    pub(super) audience: Audience,
}

pub(super) fn record_history(turns: usize, bytes: u64) {
    let span = tracing::Span::current();
    span.record("conversation.turns", turns);
    span.record("conversation.bytes", bytes);
}

pub(super) struct ModelChoice {
    pub(super) config: crate::routes::MountedModel,
    pub(super) start: usize,
    pub(super) chain: Option<Arc<Failover>>,
    pub(super) native_inputs: asset::NativeInputs,
    pub(super) needs_tool_objects: bool,
}

impl ModelChoice {
    pub(super) fn of(at: At<'_>, who: &Who, held: &Held<'_>) -> Self {
        let route = at.route;
        let window = held.window();
        let memory_stem = held.journal_key.journal_stem();
        let (candidates, chain) = match &who.thread_model {
            Some(model) => (std::slice::from_ref(model), None),
            None => (route.models(), route.failover.clone()),
        };
        let start = chain.as_ref().map_or(0, |chain| {
            chain.start(&memory_stem, window.map(|window| window.idle_timeout))
        });
        let model_config = candidates.get(start).unwrap_or(&route.model).clone();
        let mut remaining_models = candidates.iter().skip(start);
        let native_inputs = asset::NativeInputs {
            images: remaining_models.clone().all(|model| model.accepts_images()),
            documents: remaining_models
                .clone()
                .all(|model| model.accepts_binary_documents()),
            audio: remaining_models
                .clone()
                .fold(asset::AudioFormats::ALL, |heard, model| {
                    heard.intersection(model.audio_formats())
                }),
            listener: route
                .listen_model
                .as_ref()
                .map_or(asset::AudioFormats::NONE, |model| model.audio_formats()),
        };
        let needs_tool_objects = remaining_models.any(|model| match model.as_ref() {
            ModelConfig::Anthropic { .. } | ModelConfig::Bedrock { .. } => true,
            ModelConfig::ChatgptSubscription { .. }
            | ModelConfig::OpenaiCompatible { .. }
            | ModelConfig::Openrouter { .. } => false,
        });
        Self {
            config: model_config,
            start,
            chain,
            native_inputs,
            needs_tool_objects,
        }
    }
}

pub(super) struct Recalled<'a> {
    pub(super) held: Held<'a>,
    pub(super) deferred: Deferred,
    pub(super) replay: Replay,
    pub(super) model: ModelChoice,
    pub(super) registered: asset::Registered,
    pub(super) listing: asset::Listing,
    pub(super) notice: Option<PreviousTurn>,
    pub(super) past: Option<Past>,
    pub(super) room_message: Option<(RoomMessage, Cow<'a, str>)>,
    pub(super) offer: quotes::Offer,
    pub(super) agent_config: Option<AgentConfigView>,
}

#[expect(
    clippy::too_many_lines,
    reason = "Preserve the order of quote checks, room moves, recall and asset registration"
)]
pub(super) async fn recall<'a>(
    at: At<'a>,
    who: &Who,
    leg: &BrokerLeg,
    moves: Option<slack_history::Moves<'_>>,
    arriving: Vec<asset::PendingAsset>,
    publication: &'a mut Option<asset::Publication>,
) -> Result<Recalled<'a>, Over> {
    let At {
        runner,
        route,
        message,
        driver,
        cancellation,
        turn,
    } = at;
    let shared_room = who.shared_room();
    let key = &who.key;
    let agent_config = agent_config_view(
        route.agent.as_str(),
        &route.description,
        route.model_class.as_deref(),
        who.authored_instructions(route),
        &route.skills,
        route.limits,
        route.memory,
        leg,
    )
    .with_reactions(route.reactions(
        message.transport_kind,
        &message.conversation,
        runner.follow.as_ref(),
    ));
    let inspect_agent_config =
        leg.is_granted(dekopon_agent::prompt::INSPECT_AGENT_CONFIG_CAPABILITY);

    let agent_config = inspect_agent_config.then_some(agent_config);

    let mut memory_facts = Vec::new();
    let ran_again = message
        .message_id
        .wake_id()
        .map(|id| format!("[gateway: wake {id} ran again]"));
    let mut room_message = slack_history::source(message)
        .zip(message.slack_authored().map(Cow::Borrowed))
        .filter(|_| shared_room && who.principal().is_some());
    let window = if shared_room && room_message.is_none() {
        None
    } else {
        route.memory.window()
    };
    let room = room_message.as_ref().map(|_| who.room_key.clone());
    let journal_key = room.as_ref().unwrap_or(key);
    let memory_stem = journal_key.journal_stem();
    tracing::Span::current().record("gen_ai.conversation.id", memory_stem.as_str());
    let grant = GrantDigest::of(&who.granted);
    let audience = match &room {
        Some(_) => Audience::SlackRoom(grant),
        None => match leg.continuity_policy() {
            ContinuityPolicy::Relaxed => Audience::Relaxed,
            ContinuityPolicy::Paranoid => Audience::Grant(grant),
        },
    };
    let scope = if shared_room {
        quotes::Scope::Room
    } else if who.space_destination || leg.space_grants().is_some() {
        quotes::Scope::Space
    } else if who.shared_state() {
        quotes::Scope::Shared(match &audience {
            Audience::Grant(required) => Some(required),
            Audience::Relaxed | Audience::SlackRoom(_) => None,
        })
    } else {
        quotes::Scope::Personal
    };
    let offer = match quotes::prepare(
        runner,
        message,
        route,
        scope,
        &who.identifiers,
        cancellation,
    )
    .await
    {
        Ok(offer) => offer,
        Err(ended) => {
            report_failure(driver, message, !at.is_follow() && !who.is_space_wake).await;
            return Err(ended);
        }
    };
    let recall = Recall {
        runner,
        route,
        message,
    };
    if let (Some(moves), Some(_), Some(window)) = (moves, &room_message, window) {
        slack_history::carry_moves(&recall, window, &who.identifiers, moves).await;
    }
    let mut deferred = Deferred {
        spools: Arc::clone(&turn.spools),
        ..Deferred::default()
    };
    let mut recalled_journal = None;
    let mut recalled_notice = None;
    let mut past = None;
    let (seeded, cache_key, conversation_lease, asset_access) = match window {
        Some(window) => {
            let recalled = recall
                .window(
                    journal_key,
                    &audience,
                    window,
                    &mut memory_facts,
                    &mut deferred.corrupt,
                )
                .await;
            let (recalled_assets, next_asset_id) = match recalled {
                Some(recalled) => {
                    if let Some((incoming, authored)) = &mut room_message
                        && recalled.contains_message(incoming)
                    {
                        if let Some(ran_again) = ran_again {
                            *authored = Cow::Owned(ran_again);
                        } else if !matches!(message.message_id, MessageId::Job { .. }) {
                            tracing::info!(
                                name: "gateway.slack.duplicate",
                                target: SESSION_TARGET,
                                { message.id = %incoming.message_id },
                                "gateway.slack.duplicate"
                            );
                            return Err(Box::new(MessageOutcome::Declined.into()));
                        }
                    }
                    recalled_notice = recalled.next_notice;
                    recalled_journal = recalled.snapshot;
                    (recalled.assets, recalled.next_asset_id)
                }
                None => (Vec::new(), 1),
            };
            let ConversationSeed {
                past: resident,
                window: history,
                cache_key,
                assets,
                lease,
                created,
            } = runner.conversations.begin_in(
                key,
                room.as_ref(),
                &who.granted,
                leg.continuity_policy(),
                window,
                if runner.journal.is_some() {
                    Seed::Journal
                } else {
                    Seed::Owned
                },
                Instant::now(),
            );
            if created {
                let span = tracing::Span::current();
                span.record(
                    "conversation.recalled_turns",
                    recalled_journal
                        .as_ref()
                        .map_or(history.turns(), |snapshot| snapshot.records.len()),
                );
                span.record("conversation.carried_assets", recalled_assets.len());
                let store = Arc::clone(&runner.assets);
                let access = assets.clone();
                let trace = OffloadTrace::capture(Some(span));
                if let Err(error) = offload(move || {
                    trace.in_scope(|| {
                        store.restore(&access, recalled_assets, next_asset_id, Instant::now())
                    })
                })
                .await
                {
                    dekopon_core::error_event!(
                        target: SESSION_TARGET,
                        event: "gateway_turn_failed",
                        class: "asset-task",
                        failure = dekopon_core::TaskOutcome::from(error).category()
                    );
                    return Err(Box::new(Ended::failed("asset-task")));
                }
            } else if room.is_some() {
                assets.advance_asset_id(next_asset_id);
            }
            past = if runner.journal.is_some() {
                recalled_journal.as_ref().and_then(Past::recalled)
            } else {
                resident
            };
            (
                history,
                cache_key,
                Some(Remembered { window, lease }),
                assets,
            )
        }
        None => (
            Window::Owned(History::default()),
            runner.conversations.route_cache_key(route),
            None,
            AssetAccess::one_shot(key.clone(), GrantDigest::of(&who.granted).hex()),
        ),
    };
    if let Window::Owned(history) = &seeded {
        record_history(history.len(), history.bytes() as u64);
    }
    tracing::info!(
        name: "gateway.turn.cache_key",
        target: "dekopon_gatewayd::audit",
        {
            audit.event = "gateway.turn.cache_key",
            prompt.cache_key = cache_key.as_str(),
            conversation.persistent = window.is_some(),
        },
        "gateway.turn.cache_key"
    );

    let held = Held {
        memory: conversation_lease,
        journal_key: journal_key.clone(),
        cache_key,
        access: asset_access,
        publication,
    };
    let model = ModelChoice::of(at, who, &held);
    *held.publication = room
        .is_none()
        .then(|| runner.assets.publication(&held.access))
        .flatten();
    let store = Arc::clone(&runner.assets);
    let access = held.access.clone();
    let trace = OffloadTrace::capture(Some(tracing::Span::current()));
    let journaled = held.journaled(runner);
    if !journaled {
        turn.track_waits();
    }
    let listing = if journaled && !shared_room {
        asset::Listing::Arrivals
    } else {
        asset::Listing::Conversation
    };
    let registered = match offload(move || {
        trace.in_scope(|| store.register_assets(&access, arriving, Instant::now(), listing))
    })
    .await
    {
        Ok(registered) => registered,
        Err(error) => {
            dekopon_core::error_event!(
                target: SESSION_TARGET,
                event: "gateway_turn_failed",
                class: "asset-task",
                failure = dekopon_core::TaskOutcome::from(error).category()
            );
            return Err(Box::new(Ended::failed("asset-task")));
        }
    };

    Ok(Recalled {
        held,
        deferred,
        replay: Replay {
            facts: memory_facts,
            seeded,
            snapshot: recalled_journal,
            audience,
        },
        model,
        registered,
        listing,
        notice: recalled_notice,
        past,
        room_message,
        offer,
        agent_config,
    })
}
