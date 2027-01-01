use super::*;
use tokio::sync::watch;

pub(super) struct Run {
    pub(super) probe_run: Option<crate::jobs::ScopedRun>,
    pub(super) subscriber: tracing::Dispatch,
    pub(super) span: tracing::Span,
    pub(super) model: ModelRun,
    pub(super) runtime: participants::Runtime,
    pub(super) past: PastRun,
    pub(super) prompt: Prompt,
    pub(super) notes: Option<Notes>,
    pub(super) memories: Option<String>,
    pub(super) rules: Rules,
    pub(super) assets: Arc<SessionAssets>,
    pub(super) attachments: Arc<ReplyAttachments>,
    pub(super) progress: Arc<crate::progress::ProgressAdapter>,
    pub(super) steers: Arc<SessionSteers>,
    pub(super) cancellation: SessionCancellation,
    pub(super) history: Option<(Arc<crate::calls::LiveCalls>, Arc<str>)>,
    pub(super) script_notes: Option<Arc<Mutex<dekopon_agent::prompt::ScriptNotes>>>,
}

pub(super) struct ModelRun {
    pub(super) choice: ModelChoice,
    pub(super) models: Arc<ModelCache>,
    pub(super) options: CompletionOptions,
    pub(super) handle: tokio::runtime::Handle,
    pub(super) cancel: watch::Receiver<bool>,
    pub(super) claim: Option<Attestation>,
    pub(super) metering: Arc<dekopon_model_token_governor::Metering>,
    pub(super) agent: dekopon_core::AgentId,
    pub(super) running: Option<watch::Sender<Arc<ModelConfig>>>,
    pub(super) admission: Option<Arc<crate::wake::store::NewsAdmission>>,
    pub(super) listen: Listen,
}

pub(super) struct Listen {
    pub(super) config: Option<crate::routes::MountedModel>,
    pub(super) options: CompletionOptions,
    pub(super) cancel: watch::Receiver<bool>,
}

pub(super) struct PastRun {
    pub(super) replay: Replay,
    pub(super) window: Option<MemoryWindow>,
    pub(super) knobs: Option<MemoryKnobs>,
    pub(super) journal: Option<Arc<Journal>>,
    pub(super) stem: String,
    pub(super) age_ms: Option<u64>,
    pub(super) summaries: Option<crate::memory::engine::Sender>,
    pub(super) attachment_targets: dekopon_agent::memory_tools::AttachmentTargets,
    pub(super) thread_reader: Option<ThreadReader>,
    pub(super) reply_to: Option<String>,
    pub(super) carried: Vec<dekopon_model::model::ModelMessage>,
    pub(super) has_quotes: bool,
    pub(super) quote_reminder: Arc<std::sync::OnceLock<quotes::Reminder>>,
    pub(super) shared_room: bool,
    pub(super) slack_group_dm: bool,
}

pub(super) struct Notes {
    pub(super) who: RunsAs,
    pub(super) shell: ShellRuntime<Arc<BrokerLeg>>,
    pub(super) personal: bool,
    pub(super) team: bool,
}

pub(super) struct Rules {
    pub(super) limits: dekopon_agent::prompt::PromptLimits,
    pub(super) skills: Arc<[dekopon_config::Skill]>,
    pub(super) receipt: Option<ReadReceipt>,
    pub(super) decline_offer: dekopon_agent::prompt::DeclineOffer,
    pub(super) silence: equip::MayStaySilent,
    pub(super) capture_cap: Option<usize>,
    pub(super) is_follow: bool,
    pub(super) card_route: bool,
    pub(super) step_words: bool,
}

struct Replayed {
    prior: Vec<dekopon_model::model::ModelMessage>,
    commit: Option<Commit>,
    choice: Option<(
        crate::memory::record::TurnId,
        crate::memory::record::ChoiceLine,
    )>,
    native_asset_bytes: usize,
}

impl PastRun {
    #[expect(
        clippy::too_many_lines,
        reason = "Keep projection and the facts that describe its omissions together"
    )]
    fn replay(
        &mut self,
        runtime: &participants::Runtime,
        model: &dekopon_model::model::ModelKey,
        needs_tool_objects: bool,
        assets: &SessionAssets,
        steers: &SessionSteers,
    ) -> Replayed {
        let Replay {
            facts: memory_facts,
            seeded,
            snapshot: recalled_journal,
            ..
        } = &mut self.replay;
        let thread_reader = self.thread_reader;
        let reply_to = &self.reply_to;
        let window = self.window;
        let knobs = &self.knobs;
        let carried = std::mem::take(&mut self.carried);
        let runner_asset_counts = self.summaries.as_ref().map(|sender| &sender.counts);
        let mut choice = None;
        let mut native_asset_bytes = 0;
        let mut remembers_root = false;
        let (prior, commit, replay_source) =
            match (seeded, recalled_journal) {
                (Window::Journal { prior }, Some(snapshot))
                    if let (Some(knobs), Some(window)) = (knobs.as_ref(), window) =>
                {
                    if knobs.journal_projection == JournalProjection::Ladder
                        && let crate::config::memory::Selection::Decider(decider) = &knobs.selection
                        && let Some(record) = crate::memory::project::decider_candidate(
                            &snapshot.records,
                            knobs.hot_turns,
                        )
                    {
                        let now_ms = journal::millis(SystemTime::now());
                        choice = crate::memory::decider::choose(
                            &runtime.asker,
                            decider,
                            record,
                            &crate::memory::project::decider_labels(record),
                            &crate::memory::decider::evidence(&snapshot.records, now_ms),
                            now_ms,
                        )
                        .map(|choice| (record.header.turn, choice));
                        if let Some((turn, line)) = &choice {
                            steers.turn.chose(*turn, line);
                        }
                    }
                    match crate::memory::project::project_with_strategy(
                        &crate::memory::project::ProjectionInput {
                            thread_reader: thread_reader
                                .map(|reader| (reply_to.as_deref(), reader)),
                            projection: knobs.journal_projection,
                            file: &snapshot.file,
                            records: &snapshot.records,
                            prior,
                            hot_turns: knobs.hot_turns,
                            max_turns: window.limits.max_turns,
                            max_bytes: window.limits.max_bytes,
                            model,
                            assets: match self.attachment_targets {
                                dekopon_agent::memory_tools::AttachmentTargets::Off => None,
                                dekopon_agent::memory_tools::AttachmentTargets::On => {
                                    Some(assets.memory_assets())
                                }
                            },
                        },
                        &runtime.tool_output,
                    )
                    .and_then(|projected| {
                        if needs_tool_objects {
                            projected.decode_tool_inputs()
                        } else {
                            Ok(projected)
                        }
                    }) {
                        Ok(projected) => {
                            self.has_quotes |= snapshot.records.iter().zip(&projected.prior).any(
                                |(head, prior)| {
                                    prior.rung.is_some() && journal::tools::has_quotes(head)
                                },
                            );
                            if let Some(root) = reply_to {
                                remembers_root = projected.remembers_root(snapshot, root);
                            }
                            native_asset_bytes = projected.assets.native_bytes as usize;
                            let ids: Vec<String> = projected
                                .prior
                                .iter()
                                .filter(|prior| prior.rung.is_some())
                                .map(|prior| prior.record.0.to_string())
                                .collect();
                            let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
                            dekopon_telemetry::with_event_string_array(
                                "memory.record.ids",
                                &ids,
                                || {
                                    let slices =
                                        crate::memory::project::file_slices(&projected.messages);
                                    tracing::info!(
                                        name: "gateway.memory.projection",
                                        target: SESSION_TARGET,
                                        { memory.generation =
                                            snapshot.records.last().map(|head| head.header.turn.0),
                                        memory.rung.native = projected.rungs.native,
                                        memory.rung.summary = projected.rungs.summary,
                                        memory.rung.metadata = projected.rungs.metadata,
                                        memory.asset.rung.native = projected.assets.rungs.native,
                                        memory.asset.rung.summary = projected.assets.rungs.summary,
                                        memory.asset.rung.metadata =
                                            projected.assets.rungs.metadata,
                                        memory.asset.native.bytes = projected.assets.native_bytes,
                                        memory.asset.omitted = projected.assets.omitted,
                                        memory.asset.native_unresident =
                                            projected.assets.native_unresident,
                                        memory.asset.native_unshowable =
                                            projected.assets.native_unshowable,
                                        memory.asset.lines = projected.assets.lines,
                                        memory.asset.enqueued =
                                            runner_asset_counts.as_ref().map_or(0, |counts| counts
                                                .asset_enqueued
                                                .load(Ordering::Relaxed)),
                                        memory.asset.deferred =
                                            runner_asset_counts.as_ref().map_or(0, |counts| counts
                                                .asset_deferred
                                                .load(Ordering::Relaxed)),
                                        memory.omitted = projected.omitted.len() as u64,
                                        memory.opaque.dropped = projected.opaque_dropped,
                                        memory.repacked = projected.repacked,
                                        memory.journal_projection =
                                            knobs.journal_projection.as_str(),
                                        memory.bytes = projected.bytes,
                                        memory.body.chunks = slices.count,
                                        memory.body.file_bytes = slices.bytes },
                                        "gateway.memory.projection"
                                    );
                                },
                            );
                            for record in &projected.omitted {
                                memory_facts.push(MemoryFact::Omitted {
                                    record: record.0.get(),
                                    reason: OmissionReason::WindowFit,
                                });
                            }
                            if snapshot.records.len() >= window.limits.max_turns.saturating_mul(2)
                                && let Some(first) = snapshot.records.first()
                            {
                                memory_facts.push(MemoryFact::WindowOmission {
                                    first_shown: first.header.id.0.get(),
                                    limits: window.limits,
                                });
                            }
                            (
                                projected.messages,
                                Some(Commit::Journal {
                                    prior: projected.prior,
                                }),
                                ReplaySource::Journal,
                            )
                        }
                        Err(error) => {
                            memory_facts.push(MemoryFact::RecallFailed {
                                reason: error.label(),
                            });
                            dekopon_core::warn_event!(
                                target: SESSION_TARGET,
                                event: "gateway_recall_failed",
                                class: error.label(),
                                error: &error,
                                source = "journal"
                            );
                            (Vec::new(), None, ReplaySource::Journal)
                        }
                    }
                }
                (Window::Journal { .. }, _) => (Vec::new(), None, ReplaySource::Journal),
                (Window::Owned(history), _) => {
                    remembers_root = history
                        .turns()
                        .iter()
                        .any(ConversationTurn::includes_thread_root);
                    let replayed = if carried.is_empty() {
                        self.has_quotes |= history.turns().iter().any(ConversationTurn::has_quotes);
                        history.replay()
                    } else {
                        carried
                    };
                    (replayed, None, ReplaySource::Conversation)
                }
            };
        if reply_to.is_some() && !remembers_root {
            memory_facts.push(if prior.is_empty() {
                MemoryFact::ThreadWithoutMemory(thread_reader)
            } else {
                MemoryFact::ThreadWithPartialMemory(thread_reader)
            });
        }
        if !prior.is_empty() || self.journal.is_some() {
            memory_facts.push(MemoryFact::Fidelity {
                source: if self.shared_room {
                    ReplaySource::RoomJournal
                } else {
                    replay_source
                },
            });
        }
        if self.shared_room && self.slack_group_dm {
            memory_facts.push(MemoryFact::SlackGroupDm);
        }

        Replayed {
            prior,
            commit,
            choice,
            native_asset_bytes,
        }
    }
}

impl Run {
    #[expect(
        clippy::too_many_lines,
        reason = "Keep model binding, the prompt and result capture inside the same thread and span"
    )]
    pub(super) fn go(self) -> Turn {
        use equip::MayStaySilent;
        let Run {
            probe_run,
            subscriber,
            span: blocking_span,
            model,
            runtime: participants_runtime,
            mut past,
            prompt,
            notes,
            memories,
            rules,
            assets,
            attachments: session_attachments,
            progress: adapter,
            steers: session_steers,
            cancellation: prompt_cancellation,
            history,
            script_notes,
        } = self;
        let ModelRun {
            choice,
            models,
            options,
            handle: model_runtime,
            cancel: model_cancel,
            claim: model_claim,
            metering,
            agent: agent_id,
            running,
            admission,
            listen,
        } = model;
        let ModelChoice {
            config: model_config,
            start,
            chain,
            needs_tool_objects,
            ..
        } = choice;
        let Listen {
            config: listen_model,
            options: listen_options,
            cancel: listen_cancel,
        } = listen;
        let Rules {
            limits,
            skills,
            receipt,
            decline_offer,
            silence,
            capture_cap,
            is_follow,
            card_route,
            step_words,
        } = rules;
        let Prompt {
            text,
            recorded,
            earlier,
            live_note,
            instructions,
            live_instruction,
            agent_config,
        } = prompt;
        let agent = agent_id.to_string();
        let progress_sink = Arc::clone(&adapter) as Arc<dyn ProgressSink>;
        let _probe_run = probe_run;
        tracing::dispatcher::with_default(&subscriber, || {
            let _entered = blocking_span.enter();
            let bind = |config: &crate::routes::MountedModel| {
                models
                    .client_bound(
                        config,
                        model_runtime.clone(),
                        model_cancel.clone(),
                        model_claim.as_ref(),
                    )
                    .map(|model| {
                        ChatProviderGovernor::wrap(
                            model,
                            &metering,
                            &agent_id,
                            config,
                            Some(Reports::Answering {
                                steers: Arc::clone(&session_steers),
                                progress: Arc::clone(&adapter),
                                news: admission.clone(),
                            }),
                        )
                    })
            };
            let model = match bind(&model_config) {
                Ok(model) => model,
                Err(error) => return Turn::unstarted(Err(error), recorded.unwrap_or(text)),
            };
            let model_key = model.model_key();

            let runtime = participants_runtime;
            let Replayed {
                mut prior,
                commit,
                choice,
                native_asset_bytes,
            } = past.replay(
                &runtime,
                &model_key,
                needs_tool_objects,
                &assets,
                &session_steers,
            );
            let PastRun {
                replay:
                    Replay {
                        facts: memory_facts,
                        snapshot: recalled_journal,
                        audience,
                        ..
                    },
                window,
                knobs,
                journal: memory_journal,
                stem: memory_stem,
                age_ms: journal_age,
                summaries: forget_summaries,
                attachment_targets,
                has_quotes,
                quote_reminder,
                shared_room,
                ..
            } = past;
            let forgetting = knobs
                .as_ref()
                .map_or(dekopon_agent::memory_tools::Forgetting::Off, |knobs| {
                    knobs.forgetting
                });
            let order: Vec<(&'static str, bool)> = memory_facts
                .iter()
                .map(|fact| (fact.label(), leads_history(fact)))
                .collect();
            let (head_facts, turn_facts): (Vec<_>, Vec<_>) =
                memory_facts.into_iter().partition(leads_history);
            let memory_notice = MemoryNotice::new(&head_facts, None);
            let turn_notice = MemoryNotice::new(&turn_facts, None)
                .filter(|notice| shared_room || !notice.repeats(&prior));
            let notices = [turn_notice.as_ref(), memory_notice.as_ref()];
            let mut kinds = Vec::new();
            for (kind, leads) in order {
                let rendered = if leads {
                    memory_notice.is_some()
                } else {
                    turn_notice.is_some()
                };
                if rendered && !kinds.contains(&kind) {
                    kinds.push(kind);
                }
            }
            if !kinds.is_empty() {
                dekopon_telemetry::with_event_string_array("memory.notice.kinds", &kinds, || {
                    tracing::info!(
                        name: "gateway.memory.notice",
                        target: "dekopon_gatewayd::audit",
                        {
                        audit.event = "gateway.memory.notice",
                        memory.record.first_shown =
                            turn_notice.as_ref().and_then(MemoryNotice::first_shown),
                        memory.records.omitted =
                            turn_notice.as_ref().map_or(0, MemoryNotice::omitted),
                        memory.notice.bytes = notices
                            .iter()
                            .flatten()
                            .map(|notice| notice.text().len() as u64)
                            .sum::<u64>(),
                        },
                        "gateway.memory.notice"
                    );
                });
            }
            let mut text = text;
            let mut team = String::new();
            if let Some(Notes {
                who,
                shell: notes,
                personal: personal_notes,
                team: team_notes,
            }) = notes
            {
                if personal_notes {
                    learned::append_personal(&mut text, &skills, &notes, &who);
                }
                if team_notes {
                    learned::append_team(&mut team, &notes, &who);
                }
            }
            let mut indexes = [team.as_str(), memories.as_deref().unwrap_or("")];
            if (!team.is_empty() || memories.is_some())
                && let Some(Commit::Journal { prior }) = &commit
                && let Some(snapshot) = &recalled_journal
                && model_claim
                    .as_ref()
                    .and_then(|claim| claim.scope.as_ref())
                    .is_some_and(|scope| scope.conversation.kind == ConversationKind::DirectMessage)
            {
                learned::omit_repeats(&mut indexes, snapshot, prior);
            }
            for index in indexes {
                text.push_str(index);
            }
            if has_quotes {
                quote_reminder.get_or_init(|| quotes::Reminder::History);
                prior.push(dekopon_model::model::ModelMessage::user(quotes::REMINDER));
            }
            let mut inputs = SessionInputs::new(&text, limits)
                .with_receipt(receipt)
                .with_earlier(&earlier)
                .with_live_note(live_note.as_deref())
                .with_native_asset_bytes(native_asset_bytes)
                .with_memory_notice(memory_notice.as_ref())
                .with_turn_notice(turn_notice)
                .with_system(instructions.as_deref())
                .with_skills(&skills)
                .with_agent(&agent)
                .with_options(&options)
                .with_assets(assets.as_ref())
                .with_reply_assets(&session_attachments)
                .with_cancellation(&prompt_cancellation)
                .with_steering(session_steers.as_ref())
                .with_observer(Some(SessionSteers::observer(&session_steers, history)))
                .with_script_notes(script_notes.as_deref())
                .with_progress(Arc::clone(&progress_sink));
            if card_route {
                inputs = inputs.with_stable_instruction_prefix(live_instruction);
            }
            if step_words {
                inputs = inputs.with_step_words();
            }
            let memory_tools = memory_journal.as_ref().map(|journal| {
                let tools = crate::memory::journal::JournalMemoryTools::new(
                    journal,
                    memory_stem,
                    Admission {
                        audience,
                        horizon_ms: journal_age.unwrap_or(0).max(window.map_or(0, |window| {
                            journal::millis(SystemTime::now()).saturating_sub(
                                u64::try_from(window.forget_after.as_millis()).unwrap_or(u64::MAX),
                            )
                        })),
                    },
                )
                .with_reminder(quote_reminder)
                .kept_in(&session_steers.turn);
                let tools = match forgetting {
                    dekopon_agent::memory_tools::Forgetting::Off => tools,
                    dekopon_agent::memory_tools::Forgetting::On => {
                        tools.with_forgetting(crate::memory::journal::tools::ForgetGrant {
                            summaries: forget_summaries,
                        })
                    }
                };
                Arc::new(match attachment_targets {
                    dekopon_agent::memory_tools::AttachmentTargets::Off => tools,
                    dekopon_agent::memory_tools::AttachmentTargets::On => {
                        tools.with_assets(assets.memory_assets())
                    }
                })
            });
            if let Some(tools) = memory_tools.as_ref() {
                let tools = Arc::clone(tools);
                inputs = inputs.with_memory_tools(tools);
            }
            let listener = listen_model.as_ref().and_then(|config| {
                models
                    .client_bound(
                        config,
                        model_runtime.clone(),
                        listen_cancel,
                        model_claim.as_ref(),
                    )
                    .map(|model| {
                        ChatProviderGovernor::wrap(
                            model,
                            &metering,
                            &agent_id,
                            config,
                            Some(Reports::Listening(Arc::clone(&adapter))),
                        )
                    })
                    .inspect_err(|error| {
                        dekopon_core::error_event!(
                            target: SESSION_TARGET,
                            event: "gateway_listen_model_bind_failed",
                            class: error.category(),
                            error: error
                        );
                    })
                    .ok()
            });
            if let Some(model) = listener.as_deref() {
                inputs = inputs.with_listener(Listener {
                    model,
                    options: &listen_options,
                });
            }
            if let Some(cap) = capture_cap {
                inputs = inputs.with_capture_cap(cap);
            }
            if let Some(recorded) = recorded.as_deref() {
                inputs = inputs.with_recorded_prompt(recorded);
            }
            // Withholding the view hides the dump, not the system prompt it shows.
            if let Some(agent_config) = agent_config.as_ref() {
                inputs = inputs.with_authorized_agent_config(agent_config);
            }
            inputs = inputs
                .with_decline_offer(decline_offer)
                .with_usage_observer(session_steers.as_ref());
            if is_follow {
                inputs = inputs.without_closing_answer();
            }

            inputs = match silence {
                MayStaySilent::No => inputs,
                MayStaySilent::Subscription => inputs.with_quiet_follow(),
                MayStaySilent::Digest => inputs.with_quiet_digest(),
                MayStaySilent::Repeat => inputs.with_quiet_repeat(),
                MayStaySilent::Subagent => inputs.with_subagent_question(),
                MayStaySilent::OptionalForAnother => inputs.with_optional_reply_for_another(),
                MayStaySilent::Optional => inputs.with_optional_reply(),
            };
            let failover = chain.as_ref().map(|chain| failover::Model {
                chain,
                running,
                current: Mutex::new(
                    "failover.current",
                    failover::Active {
                        step: start,
                        client: Arc::clone(&model),
                    },
                ),
                bind: &bind,
                cancel: &model_cancel,
                progress: &adapter,
            });
            let client = failover
                .as_ref()
                .map_or(model.as_ref(), |model| model as &dyn ChatModel);
            let (outcome, mut captured) = run_prompt_session(client, &runtime, inputs, &prior);
            if let Some(admission) = &admission
                && let Some(keys) = admission.consumed()
                && let Some(turn) = &mut captured
            {
                admission.offer.capture(keys, &mut turn.original);
            }
            let step = failover.map_or(0, |model| model.current.into_inner().step);
            let outcome = outcome.map_err(SessionError::from);
            let images = if outcome.is_ok() {
                session_attachments.take()
            } else {
                Vec::new()
            };
            Turn {
                question: runtime.asked(),
                step,
                outcome,
                captured,
                request: None,
                images,
                commit,
                pins: memory_tools.map_or_else(Vec::new, |tools| tools.take_pins()),
                choice,
                recalled: recalled_journal,
            }
        })
    }
}
