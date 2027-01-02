use super::*;

pub(super) struct Prompt {
    pub(super) text: String,
    pub(super) recorded: Option<String>,
    pub(super) earlier: Vec<String>,
    pub(super) live_note: Option<String>,
    pub(super) instructions: Option<String>,
    pub(super) live_instruction: Option<String>,
    pub(super) agent_config: Option<AgentConfigView>,
}

pub(super) struct Joins {
    pub(super) listening: overheard::Listening,
    pub(super) drain: Option<participants::Drain>,
    pub(super) requests: Option<dekopon_concurrency::Receiver<participants::Request>>,
    pub(super) inventory: Arc<Mutex<asset::InventoryUsage>>,
    pub(super) text_reader: asset::TextReader,
    pub(super) listing: asset::Listing,
    pub(super) delivery_notice: Option<String>,
    pub(super) stop_notice: Option<String>,
    pub(super) missed: bool,
    pub(super) mail: Option<mail::TurnMail>,
    pub(super) previews: slack_history::Previews,
    pub(super) posts: slack_history::Posts,
}

pub(super) struct Given {
    pub(super) prompt: Prompt,
    pub(super) replay: Replay,
    pub(super) model: ModelChoice,
    pub(super) thread_reader: Option<ThreadReader>,
    pub(super) offer: quotes::Offer,
    pub(super) assets: Arc<SessionAssets>,
    pub(super) joins: Joins,
}

pub(super) struct Told {
    pub(super) files: Option<dekopon_agent::arrival::UndeliveredFiles>,
    pub(super) stops: Vec<(ConversationKey, PendingNotice)>,
    pub(super) jobs: Option<crate::jobs::UntoldStops>,
}

impl Told {
    pub(super) fn keep_jobs(&mut self, runner: &SessionRunner) {
        if let Some(stopped_jobs) = self.jobs.take() {
            runner.jobs.keep_untold_stops(stopped_jobs);
        }
    }

    pub(super) fn keep_all(self, runner: &SessionRunner, access: &AssetAccess) {
        if let Some(files) = self.files {
            runner.assets.keep_undelivered_files(access, files);
        }
        for (key, notice) in self.stops {
            runner.pending_notices.lock().entry(key).or_insert(notice);
        }
        if let Some(stopped_jobs) = self.jobs {
            runner.jobs.keep_untold_stops(stopped_jobs);
        }
    }
}

pub(super) struct Sent {
    pub(super) as_sent: bool,
    pub(super) refused_request: Option<String>,
    pub(super) room_record: Option<RoomRecord>,
    pub(super) preceding: usize,
    pub(super) arrived: Vec<u64>,
    pub(super) retirements_told: Vec<RetirementTold>,
}

pub(super) struct RoomRecord {
    pub(super) source: RoomMessage,
    pub(super) opening: Vec<Option<(String, String)>>,
}

pub(super) struct AtEnd<'a> {
    pub(super) sent: Sent,
    pub(super) told: Told,
    pub(super) held: Held<'a>,
    pub(super) deferred: Deferred,
}

#[expect(
    clippy::too_many_lines,
    reason = "Build the prompt and the record of exactly which notices it included together"
)]
pub(super) async fn brief<'a>(
    at: At<'a>,
    who: &Who,
    leg: &BrokerLeg,
    recalled: Recalled<'a>,
    clock: Clock,
    offered: &mut Offered<'_>,
) -> (Given, AtEnd<'a>) {
    let At {
        runner,
        route,
        message,
        cancellation,
        turn,
        ..
    } = at;
    let Clock {
        now,
        reference: time_reference,
    } = clock;
    let Recalled {
        deferred,
        held,
        replay,
        model,
        registered,
        listing,
        notice: recalled_notice,
        past,
        room_message,
        offer,
        agent_config,
    } = recalled;
    let asset_access = &held.access;
    let journaled = held.journaled(runner);
    let shared_room = who.shared_room();
    let mapped_participants = who.mapped_participants();
    let is_follow = at.is_follow();
    let native_inputs = model.native_inputs;
    let participant = &who.participant;
    let personal_grant = &who.personal_grant;
    let asker_join = mapped_participants
        .then(|| participants::join_line(leg))
        .flatten();
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only restricted reply targets need the asset note"
    )]
    let assets_note = match &message.reply {
        crate::transport::ReplyTarget::Telegram { .. }
        | crate::transport::ReplyTarget::WhatsApp { .. } => Some(RESTRICTED_REPLY_ASSETS_NOTE),
        _ => None,
    };
    let authored = leg.system_instructions(who.authored_instructions(route).map(str::to_owned));
    let trigger = message
        .trigger_instructions
        .as_ref()
        .map(crate::transport::slack::SlackTrigger::instructions);
    let (prefix_trigger, live_instruction) = if at.card_route() {
        (None, trigger.map(str::to_owned))
    } else {
        (trigger, None)
    };
    let instructions = [
        authored.as_deref(),
        assets_note,
        (mapped_participants && prefix_trigger.is_none()).then_some(participants::FRAME),
        prefix_trigger,
    ]
    .into_iter()
    .flatten()
    .filter(|text| !text.trim().is_empty())
    .collect::<Vec<_>>();
    let thread_reader = match message.transport_kind {
        ChatTransportKind::Slack => Some((ThreadReader::Slack, "chat.slack.history.read")),
        ChatTransportKind::Discord => Some((ThreadReader::Discord, "chat.discord.history.read")),
        ChatTransportKind::Fauxlack
        | ChatTransportKind::Telegram
        | ChatTransportKind::Whatsapp
        | ChatTransportKind::Github
        | ChatTransportKind::Local => None,
    }
    .and_then(|(reader, grant)| {
        (leg.is_granted(grant) && leg.has_command_word("chat")).then_some(reader)
    });
    let text_reader = leg.text_reader();
    let (recalled_files, recalled_notice) = match recalled_notice {
        Some(PreviousTurn::UndeliveredFiles(files)) => (Some(files), None),
        answer @ (None
        | Some(
            PreviousTurn::TimedOut
            | PreviousTurn::Stopped { .. }
            | PreviousTurn::StoppedPartway { .. }
            | PreviousTurn::Refused { .. }
            | PreviousTurn::Unconfirmed { .. },
        )) => (None, answer),
    };
    let previous_files = runner
        .assets
        .take_undelivered_files(asset_access)
        .or(recalled_files);
    let delivery_notice = previous_files
        .clone()
        .and_then(|files| companion(Opening::Previous(PreviousTurn::UndeliveredFiles(files))));
    let mut previous_stops: Vec<_> = {
        let mut pending = runner.pending_notices.lock();
        std::iter::once(&who.key)
            .chain(shared_room.then_some(&who.room_key))
            .filter_map(|key| pending.remove_entry(key))
            .collect()
    };
    if previous_stops.is_empty() {
        previous_stops
            .extend(recalled_notice.map(|notice| (who.key.clone(), PendingNotice::of(notice))));
    }
    let render_notice =
        |notice: &PendingNotice| companion(Opening::Previous(notice.told_to(asset_access)));
    let join = |notices, notice| format!("{notices}\n{notice}");
    let stop_notice = previous_stops
        .iter()
        .filter_map(|(_, notice)| render_notice(notice))
        .reduce(join);
    let stopped_jobs = (!cancellation.signal().is_cancelled())
        .then(|| {
            let chat = route.follow_key(&message.conversation);
            runner.jobs.take_untold_stops(&who.key, &chat)
        })
        .flatten();
    let job = if let MessageId::Job { id, receipt, .. } = &message.message_id {
        if let Some(job) = receipt {
            for saved in job.result.output.saved_receipts() {
                deferred.spools.job(saved);
            }
        }
        if !cancellation.signal().is_cancelled() {
            runner.jobs.report_taken(*id);
        }
        receipt.as_ref()
    } else {
        None
    };
    let speaker = crate::jobs::JobOwner::of(message);
    let job_notices: Vec<_> = stopped_jobs
        .iter()
        .flat_map(|jobs| jobs.told_to(asset_access, &speaker))
        .filter_map(companion)
        .collect();
    let inventory = Arc::new(Mutex::new(
        "asset.inventory",
        asset::InventoryUsage::default(),
    ));
    let (inbound, facts) = if let MessageId::Github(_) = &message.message_id {
        ("", message.text.as_str())
    } else {
        (message.text.as_str(), "")
    };
    let inbound = job.map_or(inbound, |job| {
        &inbound[..inbound.floor_char_boundary(job.metadata)]
    });
    let render_request = |inventory, delivery: Option<&str>, stop: Option<&str>| {
        let text = PromptFrame {
            inventory,
            participant: participant.as_ref(),
            delivery,
            stop,
        }
        .inventory(
            inbound,
            &registered,
            native_inputs,
            text_reader,
            if is_follow {
                InventoryPath::Follow
            } else {
                InventoryPath::Turn
            },
        );
        participants::with_handle(text, who.asker)
    };
    let mut text = render_request(
        Some(&inventory),
        delivery_notice.as_deref(),
        stop_notice.as_deref(),
    );
    let as_sent = (!shared_room || registered.inventory.is_empty())
        && journaled
        && room_message
            .as_ref()
            .is_none_or(|(_, authored)| message.text == *authored);
    let defer_on_refusal = |notice: &PendingNotice| !shared_room || notice.is_delivery();
    let mut refused_request = if as_sent
        && (delivery_notice.is_some()
            || previous_stops
                .iter()
                .any(|(_, notice)| defer_on_refusal(notice)))
    {
        let stop = previous_stops
            .iter()
            .filter(|(_, notice)| !defer_on_refusal(notice))
            .filter_map(|(_, notice)| render_notice(notice))
            .reduce(join);
        Some(render_request(None, None, stop.as_deref()))
    } else {
        None
    };
    let shown_notice = job.map(|job| {
        let metadata = crate::jobs::fit_notice(&mut text, &job.result);
        if let Some(clean) = &mut refused_request {
            crate::jobs::push_window(
                clean,
                &text[metadata..],
                crate::transport::MAX_INBOUND_TEXT_BYTES,
            );
        }
        let mut shown = inbound.to_owned();
        let limit = crate::transport::MAX_INBOUND_TEXT_BYTES
            - attribution_header(participant.as_ref()).len();
        crate::jobs::push_window(&mut shown, &text[metadata..], limit);
        shown
    });
    let mut request_end = text.len();
    text.push_str(facts);
    if !job_notices.is_empty() {
        text.push_str("\n\n");
        text.push_str(&job_notices.join("\n"));
        if as_sent && !shared_room {
            refused_request
                .get_or_insert_with(|| text[..request_end].to_owned())
                .push_str(facts);
            request_end = text.len();
        }
    }
    if let Some(time) = companion(Opening::Time(time_reference)) {
        text.push_str("\n\n");
        text.push_str(&time);
    }
    let mut pause = replay
        .snapshot
        .as_ref()
        .filter(|_| message.message_id.native_id().is_some())
        .and_then(|snapshot| thread_pause_note(now, snapshot));
    let mut retirements_told = Vec::new();
    let mut live_notes = Vec::new();
    for workspace in past
        .iter()
        .flat_map(|past| past.untold(leg.retired_workspaces(), personal_grant))
    {
        match workspace_emptied_note(workspace) {
            Ok(note) => {
                live_notes.extend(note);
                retirements_told.push(RetirementTold {
                    grant: personal_grant.clone(),
                    provider: workspace.provider.clone(),
                    generation: workspace.generation.clone(),
                });
            }
            Err(error) => dekopon_core::warn_event!(
                target: SESSION_TARGET,
                event: "gateway_workspace_notice_failed",
                class: "time",
                error: &error
            ),
        }
    }
    if let Some(notice) = model
        .chain
        .as_ref()
        .and_then(|chain| chain.notice(model.start))
    {
        pause = Some(match pause {
            Some(pause) => format!("{pause}\n{notice}"),
            None => notice,
        });
    }
    if let Some(note) = pause {
        if shared_room {
            live_notes.insert(0, note);
        } else {
            text.push_str("\n\n");
            text.push_str(&note);
        }
    }
    let live_note = (!live_notes.is_empty()).then(|| live_notes.join("\n"));
    let mail = mail::TurnMail::of(runner, route, leg);
    if let Some(mail) = &mail
        && let Some(notice) = mail.opening(&runner.gate, cancellation, message).await
    {
        text.push_str("\n\n");
        text.push_str(&notice);
    }
    let (participant_drain, participant_requests) = participants::channel(
        mapped_participants && message.trigger_instructions.is_none(),
        cancellation,
    );
    let record_request = |registered: &asset::Registered, delivery: Option<&str>| {
        let recorded = bound_inbound(&format!(
            "{}{}",
            message.text,
            asset::arrival_markers(registered)
        ));
        if is_follow {
            return attributed_prompt(participant.as_ref(), &recorded);
        }
        let text = match delivery {
            Some(note) => bound_inbound(&format!("{note}\n{recorded}")),
            None => recorded,
        };
        participants::with_handle(attributed_prompt(participant.as_ref(), &text), who.asker)
    };
    let recorded = (!as_sent).then(|| record_request(&registered, delivery_notice.as_deref()));
    let refused_request = if let Some(mut clean) = refused_request {
        clean.push_str(&text[request_end..]);
        Some(message.tracking.time_line(clean))
    } else if !as_sent && !shared_room && delivery_notice.is_some() {
        Some(record_request(&registered, None))
    } else {
        None
    };
    let mut assets = SessionAssets::new(
        Arc::clone(&runner.assets),
        asset_access.clone(),
        runner.asset_fetchers.get(&message.transport).cloned(),
        tokio::runtime::Handle::current(),
        native_inputs,
    )
    .requested_by(who.principal().cloned())
    .stopped_by(cancellation.signal());
    assets.inventory = Arc::clone(&inventory);
    assets.turn = Some(Arc::clone(turn));
    let assets = Arc::new(assets);
    let listening = overheard::Listening {
        broker: runner.broker.clone(),
        route: route.clone(),
        follow: runner.follow.as_ref().filter(|_| route.follow).cloned(),
        gate: runner.gate.clone(),
        key: admission_key(message),
        cancellation: cancellation.clone(),
    };
    if let Some(participant) = participant {
        listening.introduce(
            message.subject.name(),
            overheard::Introduction::Registered(participant.clone()),
        );
    }
    let mut opening_previews = slack_history::Previews::for_post(message, &text);
    let heard = listening.before_the_lead(message, offered.receipts).await;
    let missed = message
        .tracking
        .missed()
        .or_else(|| heard.iter().find_map(|heard| heard.missed));
    let (mut earlier, before): (Vec<_>, Vec<_>) = heard
        .into_iter()
        .map(|heard| (heard.text, heard.room))
        .unzip();
    let text = message.tracking.time_line(text);
    if let Some(missed) = missed {
        earlier.insert(0, missed.note());
    }
    let room_posts = slack_history::Posts {
        before_the_lead: before
            .iter()
            .flatten()
            .map(|room| (room.id.clone(), room.text.clone()))
            .collect(),
        after_the_lead: Vec::new(),
    };
    for room in before.iter().flatten() {
        if room.with_preview {
            opening_previews.stage(&room.id);
        }
    }
    earlier.extend(asker_join);
    let instructions = (!instructions.is_empty()).then(|| instructions.join("\n\n"));
    let preceding = earlier.len();
    let room_record = room_message.map(|(source, authored)| {
        let text = if as_sent {
            text.clone()
        } else {
            let shown = shown_notice.as_deref().unwrap_or(&authored);
            attributed_prompt(participant.as_ref(), shown)
        };
        let line = |room: overheard::RoomText| (room.id, room.text);
        let posts = before
            .into_iter()
            .flatten()
            .map(line)
            .chain([(source.message_id.clone(), text)])
            .map(Some);
        let opening: Vec<_> = missed.map(|_| None).into_iter().chain(posts).collect();
        RoomRecord { source, opening }
    });

    let prompt = Prompt {
        text,
        recorded,
        earlier,
        live_note,
        instructions,
        live_instruction,
        agent_config,
    };
    let joins = Joins {
        listening,
        drain: participant_drain,
        requests: participant_requests,
        inventory,
        text_reader,
        listing,
        delivery_notice,
        stop_notice,
        missed: missed.is_some(),
        mail,
        previews: opening_previews,
        posts: room_posts,
    };
    let given = Given {
        prompt,
        replay,
        model,
        thread_reader,
        offer,
        assets,
        joins,
    };
    let sent = Sent {
        as_sent,
        refused_request,
        room_record,
        preceding,
        arrived: registered.arrived,
        retirements_told,
    };
    let told = Told {
        files: previous_files,
        stops: previous_stops,
        jobs: stopped_jobs,
    };
    (
        given,
        AtEnd {
            sent,
            told,
            held,
            deferred,
        },
    )
}
