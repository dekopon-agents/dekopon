use super::run::{Listen, ModelRun, PastRun, Rules};
use super::*;

#[derive(Clone, Copy)]
pub(super) enum MayStaySilent {
    No,
    Subscription,
    Digest,
    Repeat,
    Subagent,
    Optional,
    OptionalForAnother,
}

impl MayStaySilent {
    pub(super) fn of(at: At<'_>) -> Self {
        let message = at.message;
        let is_subscription = message
            .message_id
            .wake_origin()
            .and_then(crate::wake::WakeOrigin::batch)
            .is_some();

        if is_subscription {
            Self::Subscription
        } else if at.digest() == Some(CheckState::Ready) {
            Self::Digest
        } else if at.repeating_check() {
            Self::Repeat
        } else if at.subagent_asked() {
            Self::Subagent
        } else if answer_is_optional(message) {
            if message.mentions_only_others {
                Self::OptionalForAnother
            } else {
                Self::Optional
            }
        } else {
            Self::No
        }
    }
}

pub(super) struct Equipped {
    pub(super) pending_follows: crate::follow::PendingFollows,
    pub(super) leave_request: Arc<Mutex<Option<crate::follow::LeaveTarget>>>,
    pub(super) worker: participants::Worker,
    pub(super) resident_notes: Option<Arc<Mutex<dekopon_agent::prompt::ScriptNotes>>>,
    pub(super) follows_answer: Option<FollowTicket>,
    pub(super) steers: Arc<SessionSteers>,
    pub(super) summary_plan: Option<crate::memory::record::SummaryPlan>,
    pub(super) showing: Showing,
}

pub(super) type FollowTicket = (
    Arc<crate::follow::FollowTable>,
    String,
    crate::follow::FollowHome,
    dekopon_broker_protocol::FolderPath,
);

#[expect(
    clippy::too_many_lines,
    reason = "Bind the turn services and caller before handing ownership to the run thread"
)]
pub(super) async fn equip(
    at: At<'_>,
    who: &Who,
    given: Given,
    shows: Shows,
    reach: Reach,
    at_end: &mut AtEnd<'_>,
) -> Result<(Run, Equipped), Over> {
    let At {
        runner,
        route,
        message,
        driver,
        cancellation,
        turn,
    } = at;
    let Reach {
        calls: turn_calls,
        routes,
        questions,
    } = reach;
    let Given {
        prompt,
        replay,
        model,
        thread_reader,
        mut offer,
        assets,
        joins,
    } = given;
    let Joins {
        listening,
        drain: participant_drain,
        requests: participant_requests,
        inventory,
        text_reader,
        listing,
        delivery_notice,
        stop_notice,
        missed,
        mail,
        previews: opening_previews,
        posts: room_posts,
    } = joins;
    let Shows {
        showing,
        mut leg,
        live_text,
        step_words,
        thread_assets: thread_asset_import,
    } = shows;
    let sink = showing.sink();
    let attachments = showing.attachments();
    let held = &at_end.held;
    let deferred = &mut at_end.deferred;
    let window = held.window();
    let memory_stem = held.journal_key.journal_stem();
    let mapped_participants = who.mapped_participants();
    let card_route = at.card_route();
    let shared_room = who.shared_room();
    let limits = route.limits;
    let models = Arc::clone(&runner.models);
    let shell = ShellLimits {
        max_capability_calls: limits.max_capability_calls,
        timeout: route.script_timeout,
        ..ShellLimits::default()
    };
    // Built for each request, because a cached client would keep the first conversation's cache key
    // and mislabel every later one.
    let session_options = CompletionOptions::default().with_session(
        route.agent.clone(),
        session_conversation(&message.conversation, Some(&memory_stem)),
    );
    let options = session_options
        .clone()
        .with_prompt_cache_key(held.cache_key.clone())
        .with_live_text(live_text);

    let blocking_span = tracing::Span::current();
    let prompt_cancellation = cancellation.clone();
    let accept_questions = driver.slack().is_some()
        && matches!(
            message.liveness,
            Some(crate::transport::LivenessTarget::Slack { .. })
        );
    let decline_offer = if card_route
        || route.supports_follow(&message.conversation)
        || (message.conversation.kind != ConversationKind::DirectMessage
            && runner.thread_ownership.contains_key(&message.transport))
    {
        dekopon_agent::prompt::DeclineOffer::EveryTurn
    } else {
        dekopon_agent::prompt::DeclineOffer::OptionalTurns
    };
    let skills = Arc::clone(&route.skills);
    let agent_id = route.agent.clone();
    let metering = Arc::clone(&runner.metering);
    let session_attachments = Arc::clone(attachments);
    let progress_sink = Arc::clone(sink) as Arc<dyn ProgressSink>;
    let calls = CallBudget::new(limits.max_capability_calls);
    let opens = slack_history::opening_post(route, message, who.participant.as_ref()).map(
        |(message, text)| running::Opens {
            stem: who.room_key.journal_stem(),
            message,
            text,
        },
    );
    let mut turn_calls = turn_calls;
    let running = if let Some(calls) = &mut turn_calls {
        let mut helpers = cancellation.helper_turn(&memory_stem, Arc::downgrade(turn));
        helpers.progress = Arc::downgrade(sink);
        helpers.shared = window.is_some() && (who.shared_state() || shared_room);
        calls.tally = Arc::clone(&sink.tally);
        calls.turn = Arc::new(helpers);
        calls.assets = Some(Arc::clone(&assets));
        if let Some(opens) = &opens {
            turn.opening_room.get_or_init(|| running::OpeningRoom {
                helpers: Arc::clone(&calls.turn),
                histories: calls.live.histories.clone(),
                stem: opens.stem.clone(),
            });
        }
        let running = if model.chain.is_some() {
            Some(calls.track(&model.config))
        } else {
            calls.select(&model.config);
            None
        };
        leg = leg.with_call_watch(calls.bound(&who.identifiers, route, Some(&progress_sink)));
        running
    } else {
        None
    };
    let probe_run = crate::jobs::ScopedRun::of_turn(&runner.jobs, message);
    if let Some(anchor) = Anchor::for_job(message, route) {
        leg = JobContext::for_turn(
            Arc::clone(&runner.jobs),
            message,
            anchor,
            runner.broker.clone(),
            route.job_limits(),
        )
        .with_history(
            crate::jobs::History {
                key: who.key.clone(),
                access: assets.access().clone(),
            },
            Arc::clone(turn),
        )
        .within(probe_run.as_ref())
        .with_invitation(who.invitation.clone())
        .with_assets(Arc::clone(&assets), thread_asset_import.clone())
        .with_participant(who.asker.map(participants::Handle::as_str))
        .with_calls(turn_calls.clone().map(|calls| (calls, route.clone())))
        .bind(leg);
    }

    let wakes = wakes_for(at, who, &leg, shell, turn_calls.as_ref(), routes);
    let script_notes = turn_calls.as_ref().map(|calls| Arc::clone(&calls.notes));
    let steers = Arc::new(SessionSteers {
        calls: calls.clone(),
        script_notes: script_notes.clone(),
        listening,
        turn: Arc::clone(turn),
        runtime: tokio::runtime::Handle::current(),
        questions,
        wakes: wakes.clone(),
        jobs: Arc::clone(&runner.jobs),
        spools: Arc::clone(&deferred.spools),
        tracking: message.tracking.clone(),
        inventory,
        gate: runner.gate.clone(),
        key: admission_key(message),
        cancellation: cancellation.clone(),
        store: Arc::clone(&runner.assets),
        access: held.access.clone(),
        native_inputs: model.native_inputs,
        text_reader,
        listing,
        delivery_notice,
        stop_notice,
        catchup_note: std::sync::atomic::AtomicBool::new(missed),
        participant: who.participant.clone(),
        participants: participant_drain,
        mail,
        received_at: message.received_at,
        raw_texts: Mutex::new("session.raw_texts", Vec::new()),
        opening: message.message_id.native_id().map(str::to_owned),
        previews: Mutex::new("session.previews", opening_previews),
        room_posts: Mutex::new("session.room_posts", room_posts),
    });
    let session_steers = Arc::clone(&steers);
    let questions = accept_questions.then(|| Arc::new(dekopon_shell::Questions::default()));

    let follow_ticket = follow_ticket(at);
    let follows_answer = follow_ticket
        .clone()
        .filter(|_| leg.is_granted(crate::follow::STAY));
    let leg = if mapped_participants {
        participants::Handle::ASKER.bind(leg)
    } else {
        leg
    };
    let opening_limits = ShellLimits {
        timeout: shell.timeout.min(CHAT_HISTORY_TIMEOUT).min(
            route
                .max_duration
                .map_or(Duration::MAX, |duration| duration / 4),
        ),
        max_output_bytes: crate::transport::MAX_INBOUND_TEXT_BYTES,
        ..shell
    };
    let personal_notes = message.conversation.kind == ConversationKind::DirectMessage
        && message.message_id.native_id().is_some()
        && leg.participant().is_some()
        && leg.has_command_word("turso");
    let team_notes = leg.is_granted("turso.team-exec");
    let mut personal = String::new();
    let mut team = String::new();
    let mut memories = None;
    // Progress joins the leg after these commands, or a followed thread would show work for a message the agent declines.
    let leg = if leg.memories().is_empty() && !personal_notes && !team_notes {
        leg
    } else {
        let leg = Arc::new(leg);
        let runtime = ShellRuntime {
            invoker: Arc::clone(&leg),
            limits: opening_limits,
            calls: calls.clone(),
            threads: runner.shell_threads.clone(),
        };
        let who = arrivals::runs_as(route, message);
        memories = memories::listing(runner, &runtime, &who).await;
        if personal_notes || team_notes {
            let skills = Arc::clone(&skills);
            let span = blocking_span.clone();
            let read = move || {
                let _entered = span.enter();
                let mut personal = String::new();
                let mut team = String::new();
                if personal_notes {
                    learned::append_personal(&mut personal, &skills, &runtime, &who);
                }
                if team_notes {
                    learned::append_team(&mut team, &runtime, &who);
                }
                (personal, team)
            };
            match runner
                .thread_owner
                .run(&runner.shell_threads, crate::threads::Work::Turn, read)
                .await
            {
                Ok(notes) => (personal, team) = notes,
                Err(error) => dekopon_core::warn_event!(
                    event: "gateway_learned_lookup_task_failed",
                    class: error.category(),
                    error: &error
                ),
            }
        } else {
            drop(runtime);
        }
        deferred.memories = memories.as_deref().map(memories::recorded);
        let Some(leg) = Arc::into_inner(leg) else {
            return Err(Box::new(Ended::failed("opening-task")));
        };
        leg
    };
    let leg = Arc::new(
        leg.with_progress(Arc::clone(&progress_sink), calls.clone())
            .with_chat_actions(
                wakes
                    .clone()
                    .map(|wakes| wakes as Arc<dyn dekopon_agent::wake::WakeRegistrar>),
                questions.clone(),
            ),
    );
    let spool_leg = Arc::clone(&leg);
    let live = Arc::clone(&deferred.spools);
    let tool_output = Arc::clone(&route.tool_output);
    let participant_table = mapped_participants.then(|| {
        Arc::new(Mutex::new(
            "session.participants",
            participants::Table::new(message.subject.name().clone(), Arc::clone(&leg)),
        ))
    });
    let history = turn_calls
        .as_ref()
        .map(|calls| (Arc::clone(&calls.live), Arc::clone(&calls.turn.memory)));
    let resident_notes = script_notes.clone().filter(|_| runner.journal.is_none());
    if let (Some(notes), Some(window)) = (&resident_notes, window) {
        notes.lock().remember(window.limits);
    }
    let participant_worker = participants::Worker::start(
        participant_requests,
        participants::Inputs {
            turn: Arc::clone(turn),
            broker: runner.broker.clone(),
            route: route.clone(),
            gate: runner.gate.clone(),
            key: admission_key(message),
            conversation: who.key.clone(),
            cancellation: cancellation.clone(),
            asker: message.subject.name().clone(),
            identifiers: who.identifiers.clone(),
            table: participant_table.clone(),
            assets: Arc::clone(&assets),
            thread_asset_import,
            attachments: Arc::clone(attachments),
            jobs: Arc::clone(&runner.jobs),
            calls: calls.clone(),
            progress: Arc::clone(&progress_sink),
            turn_calls,
            wakes,
            questions,
        },
    );
    let model_claim = leg.attestation().cloned();
    let invoker = crate::follow::FollowInvoker::new(
        leg,
        if matches!(
            message.message_id,
            MessageId::Native(_) | MessageId::QuestionAnswer(_) | MessageId::Follow(..)
        ) || message
            .message_id
            .resumed()
            .is_some_and(Resumed::may_ask_to_follow)
        {
            follow_ticket
        } else {
            None
        },
    )
    .with_admission(who.invitation.as_ref().map(|invitation| invitation.id))
    .in_turn(runner.gate.invites(message, cancellation))
    .kept_in(Arc::clone(turn));
    let leave_request = invoker.leave_request();
    let pending_follows = invoker.pending_follows();
    let knobs = route.memory_knobs.clone();
    let attachment_targets = knobs
        .as_ref()
        .filter(|_| !shared_room)
        .and_then(|knobs| knobs.summaries.as_ref())
        .map_or(
            dekopon_agent::memory_tools::AttachmentTargets::Off,
            |summaries| summaries.attachments.memory_targets(),
        );
    let forget_summaries = runner.summaries.clone();
    let memory_journal = runner
        .journal
        .as_ref()
        .filter(|_| window.is_some())
        .cloned();
    let journal_age = runner
        .journal
        .as_ref()
        .map(|journal| journal.age_horizon_ms(&memory_stem, SystemTime::now()));
    let model_runtime = tokio::runtime::Handle::current();
    let threads = runner.shell_threads.clone();
    let model_cancel = cancellation.model_watch();
    let listen_model = route.listen_model.clone();
    let listen_options = session_options.with_live_text(LiveText::Hidden);
    let listen_cancel = cancellation.signal().watch();
    let adapter = Arc::clone(sink);
    let subscriber = tracing::dispatcher::get_default(Clone::clone);
    let carried = message
        .message_id
        .resumed()
        .map(running::Resumed::carried)
        .unwrap_or_default();
    let has_quotes = message
        .message_id
        .resumed()
        .is_some_and(running::Resumed::has_quotes);
    let quote_reminder = Arc::clone(&offer.reminder);
    offer.file = Some(Arc::clone(turn));
    let admission = runner
        .wakes
        .as_ref()
        .and_then(|store| crate::wake::store::NewsAdmission::for_message(store, message, offer));
    let summary_plan = crate::memory::generation::plan(route, model_claim.as_ref());
    let runtime = participants::Runtime {
        tool_output,
        asker: ShellRuntime {
            invoker,
            limits: shell,
            calls,
            threads,
        },
        table: participant_table,
        spool: spool_leg,
        live,
    };

    let past = PastRun {
        replay,
        window,
        knobs,
        journal: memory_journal,
        stem: memory_stem,
        age_ms: journal_age,
        summaries: forget_summaries,
        attachment_targets,
        thread_reader,
        reply_to: at.thread().1.map(str::to_owned),
        carried,
        has_quotes,
        quote_reminder,
        shared_room,
        slack_group_dm: message.is_slack_group_dm(),
    };
    let rules = Rules {
        limits,
        skills,
        receipt: message.message_id.receipt(),
        decline_offer,
        silence: MayStaySilent::of(at),
        capture_cap: at.capture_cap(),
        is_follow: at.is_follow(),
        card_route,
        step_words,
    };
    let listen = Listen {
        config: listen_model,
        options: listen_options,
        cancel: listen_cancel,
    };
    let model = ModelRun {
        choice: model,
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
    };
    let run = Run {
        probe_run,
        subscriber,
        span: blocking_span,
        model,
        runtime,
        past,
        prompt,
        personal,
        team,
        memories,
        rules,
        assets,
        attachments: session_attachments,
        progress: adapter,
        steers: session_steers,
        cancellation: prompt_cancellation,
        history,
        script_notes,
    };
    open_file(at, who, at_end, &run, opens);
    let equipped = Equipped {
        pending_follows,
        leave_request,
        worker: participant_worker,
        resident_notes,
        follows_answer,
        steers,
        summary_plan,
        showing,
    };
    Ok((run, equipped))
}

fn wakes_for(
    at: At<'_>,
    who: &Who,
    leg: &BrokerLeg,
    shell: ShellLimits,
    calls: Option<&TurnCalls>,
    routes: Arc<RoutingTable>,
) -> Option<Arc<SessionWakes>> {
    let At {
        runner,
        route,
        message,
        ..
    } = at;
    let space_access = leg.space_grants().is_some() && !who.is_space_wake;
    runner
        .wakes
        .as_ref()
        .zip(Anchor::from_inbound(message, route))
        .map(|(store, anchor)| {
            SessionWakes::new(
                (anchor, message.asked_at()),
                who.identifiers.clone(),
                Arc::clone(store),
                (runner.broker.clone(), routes),
                dekopon_shell::Interpreter::new(
                    ShellLimits {
                        timeout: store.bounds().watch_probe_max_runtime,
                        ..shell
                    },
                    runner.shell_threads.clone(),
                )
                .with_tool_output(Arc::clone(&route.tool_output)),
                Some((Arc::clone(&runner.jobs), route.job_limits())),
            )
            .with_invitation(who.invitation.clone())
            .with_speaker(message, who.principal())
            .with_space_access(space_access)
            .with_calls(calls.cloned().map(|calls| (calls, route.clone())))
        })
        .map(Arc::new)
}

fn follow_ticket(at: At<'_>) -> Option<FollowTicket> {
    let At {
        runner,
        route,
        message,
        ..
    } = at;
    (route.supports_follow(&message.conversation) || at.is_follow())
        .then(|| {
            runner.follow.as_ref().map(|table| {
                (
                    Arc::clone(table),
                    route.follow_key(&message.conversation),
                    if message.is_slack_room() {
                        crate::follow::FollowHome::Retained
                    } else {
                        durable_home(route, message).map_or(
                            crate::follow::FollowHome::Memory,
                            crate::follow::FollowHome::Conversation,
                        )
                    },
                    route.path.clone(),
                )
            })
        })
        .flatten()
}

fn open_file(at: At<'_>, who: &Who, at_end: &AtEnd<'_>, run: &Run, opens: Option<running::Opens>) {
    let At {
        runner,
        route,
        message,
        cancellation,
        turn,
        ..
    } = at;
    let keeps_steps =
        run.past.journal.is_some() || matches!(message.message_id, MessageId::Github(_));
    let kept =
        keeps_steps.then(|| running::History {
            claim: run.model.claim.clone(),
            stem: run.past.stem.clone(),
            granted: who.granted.clone(),
            cap: run
                .rules
                .capture_cap
                .unwrap_or(crate::transport::MAX_INBOUND_TEXT_BYTES),
            preceding: at_end.sent.preceding,
            request_name: message.request_name.clone(),
            relaxed: match &run.past.replay.audience {
                Audience::Relaxed => true,
                Audience::Grant(_) | Audience::SlackRoom(_) => false,
            },
            arrived: at_end.sent.arrived.clone(),
            memories: at_end.deferred.memories.clone(),
            shared: at_end.sent.room_record.as_ref().map(
                |brief::RoomRecord { source, opening }| running::Shared {
                    message: RoomMessage {
                        others: run.steers.others(),
                        ..source.clone()
                    },
                    opening: opening.clone(),
                },
            ),
            opens,
        });
    let may_follow = || {
        runner
            .gate
            .may_follow(&admission_key(message), cancellation)
    };
    if let Some(opening) = running::Opening::of(route, message, may_follow, kept) {
        turn.opens_with(opening);
    }
}
