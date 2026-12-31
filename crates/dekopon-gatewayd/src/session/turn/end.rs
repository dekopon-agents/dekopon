use super::*;

struct End<'a> {
    at: At<'a>,
    who: &'a Who,
    news: WatchNews,
    stop_keys: Vec<ConversationKey>,
    leave_request: Arc<Mutex<Option<crate::follow::LeaveTarget>>>,
    resident_notes: Option<Arc<Mutex<dekopon_agent::prompt::ScriptNotes>>>,
    follows_answer: Option<equip::FollowTicket>,
    steers: Arc<SessionSteers>,
    summary_plan: Option<crate::memory::record::SummaryPlan>,
    showing: Showing,
    deferred: Deferred,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum How {
    Finished,
    Failed,
    Stopped,
}

struct Saving<'a> {
    held: Held<'a>,
    sent: Sent,
    commit: Option<Commit>,
    recalled: Option<journal::records::Snapshot>,
    how: How,
}

impl Saving<'_> {
    fn kept_stop(&self, who: &Who) -> bool {
        self.held.memory.is_some() && !who.shared_room() && self.how == How::Stopped
    }

    fn captured(
        &self,
        at: At<'_>,
        who: &Who,
        captured: Option<dekopon_agent::prompt::CapturedTurn>,
        request: Option<String>,
        stop_reply: Option<&str>,
    ) -> Option<dekopon_agent::prompt::CapturedTurn> {
        if self.kept_stop(who) {
            let cap = at
                .capture_cap()
                .unwrap_or(crate::transport::MAX_INBOUND_TEXT_BYTES);
            captured
                .or_else(|| {
                    Some(dekopon_agent::prompt::CapturedTurn {
                        original: vec![dekopon_agent::memory::Item::User(
                            dekopon_agent::memory::Kept::new(&request?, cap),
                        )],
                        model: route_model_key(
                            who.thread_model.as_ref().unwrap_or(&at.route.model),
                        ),
                    })
                })
                .map(|captured| stopped_record(captured, stop_reply, cap))
        } else {
            captured
        }
    }

    fn with_posts(
        &self,
        at: At<'_>,
        who: &Who,
        mut captured: Option<dekopon_agent::prompt::CapturedTurn>,
        posts: Option<&str>,
        answered: bool,
    ) -> Option<dekopon_agent::prompt::CapturedTurn> {
        let cap = at
            .capture_cap()
            .unwrap_or(crate::transport::MAX_INBOUND_TEXT_BYTES);
        if self.held.journaled(at.runner)
            && !who.shared_room()
            && let (Some(turn), Some(posts)) = (&mut captured, posts)
        {
            use dekopon_agent::memory::{Item, Kept};
            let mut at = turn.original.len();
            if answered && matches!(turn.original.last(), Some(Item::Assistant(_))) {
                at -= 1;
            }
            turn.original
                .insert(at, Item::Assistant(Kept::new(posts, cap)));
        }
        captured
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep the resident commit and its deferred journal record paired"
    )]
    fn commit(
        self,
        end: &mut End<'_>,
        previews: &slack_history::Previews,
        captured: Option<dekopon_agent::prompt::CapturedTurn>,
        answer: Option<&str>,
    ) {
        let At {
            runner,
            route,
            message,
            ..
        } = end.at;
        let who = end.who;
        let shared_room = who.shared_room();
        let kept_stop = self.kept_stop(who);
        let cancelled = self.how == How::Stopped;
        let finished = self.how == How::Finished;
        let journaled = self.held.journaled(runner);
        let capture_cap = end.at.capture_cap();
        let (thread_root, _) = end.at.thread();
        let Self {
            held,
            sent,
            commit,
            recalled,
            ..
        } = self;
        let Held {
            memory,
            journal_key,
            cache_key,
            access: journal_access,
            publication,
        } = held;
        let Sent {
            as_sent,
            refused_request: untold,
            room_record,
            preceding,
            arrived,
            retirements_told,
        } = sent;
        let steers = &end.steers;
        let deferred = &mut end.deferred;
        if let Some(recall::Remembered { window, lease }) = memory
            && (!cancelled || shared_room || kept_stop)
            && let Some(mut captured) = captured
        {
            if !shared_room && let Some(clean) = &untold {
                use dekopon_agent::memory::{Item, Kept};
                if let Some(Item::User(request) | Item::Steer(request)) = captured
                    .original
                    .iter_mut()
                    .filter(|item| matches!(item, Item::User(_) | Item::Steer(_)))
                    .nth(preceding)
                {
                    *request = Kept::new(
                        clean,
                        capture_cap.unwrap_or(crate::transport::MAX_INBOUND_TEXT_BYTES),
                    );
                }
            }
            let commit = commit.unwrap_or_else(|| {
                if runner.journal.is_some() {
                    Commit::Journal { prior: Vec::new() }
                } else {
                    let mut turn = ConversationTurn::from_captured(&captured, answer);
                    if let Some(notes) = &end.resident_notes {
                        turn = turn.with_subagents(&notes.lock());
                    }
                    Commit::Owned(turn.with_thread_root(thread_root))
                }
            });
            let told = if finished && answer.is_some() {
                retirements_told
            } else {
                Vec::new()
            };
            let (told, resident) = if journaled {
                (told, Vec::new())
            } else {
                (Vec::new(), told)
            };
            if lease
                .telling(resident)
                .commit(window, commit, &cache_key, Instant::now())
                && runner.journal.is_some()
            {
                let source = room_record.map(
                    |brief::RoomRecord {
                         source,
                         mut opening,
                     }| {
                        if let Some(clean) = untold
                            && let Some(Some((_, prompt))) = opening.last_mut()
                        {
                            *prompt = clean;
                        }
                        let cap = capture_cap.unwrap_or(crate::transport::MAX_INBOUND_TEXT_BYTES);
                        previews.retain_authored(
                            &mut captured,
                            opening,
                            cap,
                            &mut steers.raw_texts.lock(),
                            deferred.memories.as_deref(),
                        );
                        retain_completed_work(
                            &mut captured,
                            if as_sent && !previews.any_sent() {
                                ToolReasoning::Keep
                            } else {
                                ToolReasoning::Drop
                            },
                        );
                        RoomMessage {
                            others: steers.others(),
                            ..source
                        }
                    },
                );
                if slack_history::opens_private_room(route, message, deferred)
                    && let Some((source, text)) =
                        slack_history::opening_post(route, message, who.participant.as_ref())
                {
                    let mut turn = captured.clone();
                    turn.original
                        .retain(|item| !matches!(item, dekopon_agent::memory::Item::Quote(_)));
                    let opening = std::iter::repeat_with(|| None)
                        .take(preceding)
                        .chain([Some((source.message_id, text))])
                        .collect();
                    previews.retain_authored(
                        &mut turn,
                        opening,
                        capture_cap.unwrap_or(crate::transport::MAX_INBOUND_TEXT_BYTES),
                        &mut steers.raw_texts.lock(),
                        deferred.memories.as_deref(),
                    );
                    retain_completed_work(&mut turn, ToolReasoning::Drop);
                    deferred.opening = Some(turn);
                }
                deferred.record = Some(PostReply {
                    key: journal_key,
                    granted: who.granted.clone(),
                    publication: publication.take().map(asset::Publication::seal),
                    captured,
                    next_notice: if shared_room {
                        None
                    } else {
                        let answer = runner
                            .pending_notices
                            .lock()
                            .get(&who.key)
                            .map(|notice| notice.told_to(&journal_access));
                        answer.or_else(|| {
                            runner
                                .assets
                                .undelivered_files(&journal_access)
                                .map(PreviousTurn::UndeliveredFiles)
                        })
                    },
                    access: journal_access,
                    retirements_told: told,
                    arrivals: std::iter::repeat_with(Vec::new)
                        .take(preceding)
                        .chain([arrived])
                        .chain(steers.raw_texts.lock().iter_mut().map(|steer| match steer {
                            TakenSteer::Person { arrived, .. } => std::mem::take(arrived),
                            TakenSteer::Untagged(_) | TakenSteer::Joined | TakenSteer::Notice => {
                                Vec::new()
                            }
                        }))
                        .collect(),
                    attachments: route
                        .memory_knobs
                        .as_ref()
                        .and_then(|knobs| knobs.summaries.as_ref())
                        .map_or_default(|summaries| summaries.attachments),
                    room_message: source,
                    plan: end.summary_plan.take(),
                    recalled,
                });
            }
        }
    }
}

struct Reported<'t> {
    refused: Option<Refused<'t>>,
    endings: Endings,
    postponed: Option<Postponed>,
    repeated_failure: bool,
    terminal_refusal: bool,
    unread: bool,
}

impl<'t> Reported<'t> {
    async fn weigh(
        at: At<'_>,
        refused: Option<Refused<'t>>,
        receipts: &Dispositions,
        news: WatchNews,
    ) -> Self {
        let At { turn, runner, .. } = at;
        let endings = std::mem::take(&mut *turn.endings.lock());
        let repeated_failure = refused.is_none() && endings.repeats_failure();
        let postponed = match (receipts.deliveries.first(), &refused) {
            _ if news == WatchNews::Admitted => None,
            (Some(ticket), Some(refused)) => {
                let reoffer = runner
                    .wakes
                    .as_ref()
                    .filter(|_| news == WatchNews::Waiting)
                    .map(|store| store.reoffer_after());
                postponed(ticket, refused, reoffer).await
            }
            (None, _) | (_, None) => None,
        };
        let terminal_refusal =
            endings.opening.alone() && matches!(postponed, Some(Postponed::Ends(_)));
        let unread = !endings.opening.files().is_empty() && !terminal_refusal;
        Self {
            refused,
            endings,
            postponed,
            repeated_failure,
            terminal_refusal,
            unread,
        }
    }
}

struct Reply {
    terminal: Terminal,
    outcome: MessageOutcome,
    failure: Option<&'static str>,
}

struct Spoken<'t> {
    outcome: &'t Result<dekopon_agent::prompt::PromptOutcome, SessionError>,
    captured: Option<dekopon_agent::prompt::CapturedTurn>,
    previews: slack_history::Previews,
    text_answer: bool,
    resumed_with_input: bool,
    reported: Reported<'t>,
    reply: Reply,
}

impl<'a> End<'a> {
    async fn begin(
        at: At<'a>,
        who: &'a Who,
        mut deferred: Deferred,
        mut equipped: Equipped,
    ) -> Self {
        let At {
            route,
            message,
            driver,
            cancellation,
            ..
        } = at;
        let shared_room = who.shared_room();
        equipped.worker.finish().await;
        for line in equipped.showing.progress_mut().take_post_notices() {
            Delivery::send(&**driver, &message.reply, OutboundReply::text(line)).await;
        }
        deferred.follows = std::mem::take(&mut *equipped.pending_follows.lock());
        let opens_room = slack_history::opens_private_room(route, message, &deferred);
        let stop_keys: Vec<_> = (!shared_room)
            .then(|| who.key.clone())
            .into_iter()
            .chain((shared_room || opens_room).then(|| who.room_key.clone()))
            .collect();
        let news = match message.message_id.subscription_turn() {
            Some((_, turn)) if turn.admitted() => WatchNews::Admitted,
            Some(_) => WatchNews::Waiting,
            None => WatchNews::None,
        };
        if !matches!(cancellation.source(), Some(CancelSource::User { .. })) {
            equipped.steers.script_delivery(ScriptDelivery::Done);
        }

        Self {
            at,
            who,
            news,
            stop_keys,
            leave_request: equipped.leave_request,
            resident_notes: equipped.resident_notes,
            follows_answer: equipped.follows_answer,
            steers: equipped.steers,
            summary_plan: equipped.summary_plan,
            showing: equipped.showing,
            deferred,
        }
    }

    async fn stop_or_seal(
        &mut self,
        outcome: &Result<dekopon_agent::prompt::PromptOutcome, SessionError>,
    ) -> Option<CancelSource> {
        let At {
            runner,
            message,
            cancellation,
            ..
        } = self.at;
        let progress = self.showing.progress_mut();
        let cancelled = matches!(&outcome, Err(SessionError::Prompt(PromptError::Cancelled)))
            || match self.steers.seal() {
                Seal::Stopped => true,
                Seal::Sealed { .. } => false,
            };
        if cancelled {
            Some(deliver_stop(runner, &self.stop_keys, message, progress, cancellation).await)
        } else {
            progress.seal();
            None
        }
    }

    fn remember_model(&self, held: &Held<'_>, step: usize, answered: bool) {
        if let Some(chain) = &self.at.route.failover {
            if !answered {
                chain.forget(&held.journal_key.journal_stem());
            } else if step != 0 {
                chain.remember(held.journal_key.journal_stem(), step);
            }
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep the terminal reply, outcome and failure together for each model result"
    )]
    fn reply(
        &self,
        outcome: &Result<dekopon_agent::prompt::PromptOutcome, SessionError>,
        images: Vec<dekopon_agent::attachment::GeneratedImage>,
        question: Option<participants::Asked>,
        told: Told,
        reported: &Reported<'_>,
    ) -> Reply {
        let At {
            runner,
            route,
            message,
            ..
        } = self.at;
        let is_digest = self.at.digest().is_some();
        let is_follow = self.at.is_follow();
        let room_follow = self.at.room_follow();
        let is_space_wake = self.who.is_space_wake;
        let reminder = self.at.reminder();
        let sink = self.showing.sink();
        let progress = self.showing.progress();
        let steers = &self.steers;
        let (terminal, completed_outcome, failure) = match outcome {
            Ok(outcome) => {
                let limit = outcome.limit.as_ref().map(|limit| match limit {
                    Limit::Tokens(refusal) => refusal.to_string(),
                    Limit::Steps { .. } => MAX_STEPS_REPLY.to_owned(),
                    Limit::Time { .. } => WALL_CLOCK_REPLY.to_owned(),
                });
                if let Some(limit) = &outcome.limit
                    && outcome.answer.is_empty()
                {
                    remember(runner, &self.stop_keys, limit_notice(limit));
                }
                let text = if is_digest {
                    let text = if outcome.answer.is_empty() && images.is_empty() {
                        EMPTY_REPLY
                    } else {
                        &outcome.answer
                    };
                    crate::wake::digest_reply(text, limit.as_deref())
                } else {
                    let text = match &limit {
                        Some(line) => line_under(&outcome.answer, line),
                        None => outcome.answer.clone(),
                    };
                    if images.is_empty() && text.is_empty() {
                        EMPTY_REPLY.to_owned()
                    } else {
                        text
                    }
                };
                let text = if let MessageId::Wake {
                    origin: crate::wake::WakeOrigin::Reminder(crate::store::ReminderState::Late),
                    due,
                    ..
                } = &message.message_id
                {
                    bound_outbound(&format!("{}{text}", crate::wake::late_reminder(*due)))
                } else {
                    text
                };
                let mut reply = if is_digest || images.is_empty() {
                    OutboundReply::text(text)
                } else {
                    OutboundReply::with_images(text, images)
                };
                let footer = match message.reply {
                    ReplyTarget::Slack { .. } => {
                        reply.slack_turn =
                            Some(Arc::new(crate::transport::slack::AnswerTurn::new(
                                message,
                                &route.agent,
                                self.who.identifiers.trace(),
                            )));
                        sink.take_footer()
                    }
                    ReplyTarget::Fauxlack { .. }
                    | ReplyTarget::Discord { .. }
                    | ReplyTarget::Telegram { .. }
                    | ReplyTarget::WhatsApp { .. } => sink.take_footer(),
                    ReplyTarget::GithubTrace | ReplyTarget::Check => None,
                };
                let terminal = match question {
                    Some(participants::Asked { question, joined }) => {
                        let mut task = crate::transport::slack::question::Pending {
                            question,
                            request: String::new(),
                            request_name: message.request_name.clone(),
                            received: message.asked_at(),
                            agent: route.agent.clone(),
                            conversation: message.conversation.clone(),
                            subject: message.subject.name().clone(),
                            user_id: None,
                            room: message.slack_room_text.is_some(),
                            private_follow: message.slack_private_follow,
                        };
                        let request = match joined {
                            // The press runs as this person, so nobody else's words may pass for theirs.
                            Some(person) => {
                                let request = steers.words_of(&person.subject);
                                task.request_name = None;
                                task.received = BidTime::Live(person.received.into());
                                task.subject = person.subject;
                                task.user_id = Some(person.user_id);
                                request
                            }
                            None => steers.user_text(&message.text),
                        };
                        task.request = crate::transport::bound_inbound(&request);
                        Terminal::Question(Box::new(task))
                    }
                    None => Terminal::Answered(reply.with_footer(footer)),
                };
                (terminal, MessageOutcome::Answered, None)
            }
            Err(SessionError::Prompt(
                error @ (PromptError::Model(InferenceError::OverBudget(refusal))
                | PromptError::OutOfTokens(refusal)),
            )) => {
                tracing::info!(
                    name: "gateway.turn.refused",
                    target: SESSION_TARGET,
                    category = "over-budget",
                    "gateway.turn.refused"
                );
                if matches!(error, PromptError::OutOfTokens(_)) {
                    if !is_follow {
                        remember(
                            runner,
                            &self.stop_keys,
                            limit_notice(&Limit::Tokens(refusal.clone())),
                        );
                    }
                } else {
                    told.keep_all(runner, &steers.access);
                }
                let terminal = match &reported.postponed {
                    Some(Postponed::Waits { line: None, .. }) => Terminal::Silent,
                    Some(Postponed::Waits {
                        line: Some(line), ..
                    }) => progress.fails_with(line),
                    Some(Postponed::Ends(line)) => progress.fails_with(line),
                    None => Terminal::Failed(bound_outbound(&refusal.to_string())),
                };
                (terminal, MessageOutcome::Refused, None)
            }
            Err(SessionError::Prompt(PromptError::UnreportedCapabilityWork)) => {
                dekopon_core::error_event!(
                    target: SESSION_TARGET,
                    event: "gateway_turn_failed",
                    class: "unreported-capability-work"
                );
                if !is_follow {
                    remember(runner, &self.stop_keys, StopCause::MaxSteps.notice());
                }
                (
                    if (is_follow && !room_follow) || (is_space_wake && reminder.is_none()) {
                        Terminal::Answered(OutboundReply::text(UNREPORTED_WORK_REPLY.to_owned()))
                    } else {
                        Terminal::Failed(UNREPORTED_WORK_REPLY.to_owned())
                    },
                    MessageOutcome::Failed,
                    Some("unreported-capability-work"),
                )
            }
            Err(error) => {
                let upstream = error.upstream();
                dekopon_core::error_event!(
                    target: SESSION_TARGET,
                    event: "gateway_turn_failed",
                    class: error.category(),
                    error: error,
                    model.upstream = upstream.provider,
                    model.upstream_code = upstream.code,
                    provider.code = upstream.router_code,
                    provider.error_type = upstream.error_type
                );
                let terminal = match error {
                    SessionError::Model(_)
                    | SessionError::Prompt(_)
                    | SessionError::ModelCredential(_)
                        if reported.repeated_failure =>
                    {
                        Terminal::Silent
                    }
                    SessionError::Model(InferenceError::OverBudget(_)) => {
                        Terminal::Failed(bound_outbound(FAILURE_REPLY))
                    }
                    SessionError::Model(error)
                    | SessionError::Prompt(PromptError::Model(error)) => {
                        let cause = StopCause::model(error);
                        if room_follow {
                            Terminal::Failed(follow_failure(&cause.line()))
                        } else if is_follow {
                            Terminal::Silent
                        } else {
                            remember_stop(runner, &self.stop_keys, cause)
                        }
                    }
                    SessionError::Prompt(PromptError::EmptyAnswer) => {
                        if is_follow {
                            Terminal::Silent
                        } else {
                            remember_stop(runner, &self.stop_keys, StopCause::EmptyAnswer)
                        }
                    }
                    SessionError::Prompt(PromptError::MaxSteps { .. }) => {
                        if room_follow {
                            Terminal::Failed(follow_failure(MAX_STEPS_REPLY))
                        } else if is_follow {
                            Terminal::Silent
                        } else {
                            remember_stop(runner, &self.stop_keys, StopCause::MaxSteps)
                        }
                    }
                    SessionError::Prompt(PromptError::TooManyToolCalls { actual, maximum }) => {
                        Terminal::Failed(format!(
                            "I proposed {actual} tool calls in one model turn, but the limit is {maximum}. None of those calls ran."
                        ))
                    }
                    SessionError::BrokerClient(_)
                    | SessionError::BrokerLeg(_)
                    | SessionError::TransportId(_)
                    | SessionError::ModelCredential(_)
                    | SessionError::Prompt(
                        PromptError::Cancelled
                        | PromptError::IncompatibleHistory
                        | PromptError::ZeroSteps
                        | PromptError::UnknownTool(_)
                        | PromptError::EmptyToolCallId
                        | PromptError::InvalidArguments { .. }
                        | PromptError::ArgumentsNotObject { .. }
                        | PromptError::AgentConfigArgumentsNotEmpty { .. }
                        | PromptError::DeclineReplyArgumentsNotEmpty { .. }
                        | PromptError::DropReplyArgumentsNotEmpty { .. }
                        | PromptError::InvalidBash(_)
                        | PromptError::UnknownSkill
                        | PromptError::UnknownSkillResource
                        | PromptError::MissingAssetId { .. }
                        | PromptError::InvalidListenRequest { .. }
                        | PromptError::MissingSkillName { .. }
                        | PromptError::UnexpectedSkillArguments { .. }
                        | PromptError::InvalidSuggestion { .. }
                        | PromptError::OutOfTokens(_)
                        | PromptError::OutOfTime { .. }
                        | PromptError::UnreportedCapabilityWork,
                    ) => Terminal::Failed(bound_outbound(FAILURE_REPLY)),
                };
                (terminal, MessageOutcome::Failed, Some(error.category()))
            }
        };
        Reply {
            terminal,
            outcome: completed_outcome,
            failure,
        }
    }

    async fn keep_reply(&mut self, previews: &slack_history::Previews, reply: Option<&str>) {
        let At {
            runner,
            route,
            message,
            ..
        } = self.at;
        slack_history::keep_reply(
            runner,
            route,
            slack_history::Room {
                key: &self.who.key,
                message,
                participant: self.who.participant.as_ref(),
                posts: &self.steers.posts(),
            },
            &mut self.deferred,
            previews,
            reply,
        )
        .await;
    }

    async fn lost(mut self, failure: crate::threads::Failure) -> Ended {
        let At {
            runner,
            route,
            message,
            cancellation,
            turn,
            ..
        } = self.at;
        let progress = self.showing.progress_mut();
        let steers = &self.steers;
        let news = self.news;
        match steers.seal() {
            Seal::Stopped => {
                let by =
                    deliver_stop(runner, &self.stop_keys, message, progress, cancellation).await;
                if by == CancelSource::Restart {
                    let shown = shown_part(progress);
                    return self.cut(shown).await;
                }
                return stopped(
                    runner,
                    route,
                    &self.who.key,
                    message,
                    progress,
                    StoppedTurn {
                        by,
                        participant: self.who.participant.as_ref(),
                        posts: steers.posts(),
                        deferred: self.deferred,
                        delivery: stop_delivery(runner, turn, by, progress, news),
                    },
                )
                .await;
            }
            Seal::Sealed { .. } => {}
        }
        progress.seal();
        dekopon_core::error_event!(
            target: SESSION_TARGET,
            event: "gateway_turn_failed",
            class: "session-task",
            error: &failure,
            failure = failure.category()
        );
        let offer_again = news == WatchNews::Waiting
            || (failure.never_ran() && message.message_id.is_reoffered());
        let terminal = if offer_again {
            Terminal::Silent
        } else if self.at.room_follow() {
            Terminal::Failed(follow_failure(SESSION_TASK_REPLY))
        } else if self.at.is_follow() {
            Terminal::Silent
        } else {
            remember_stop(runner, &self.stop_keys, StopCause::SessionTask)
        };
        let delivery = end_reply(runner, message, progress, cancellation, terminal).await;
        let replied = delivery.accepted();
        if replied {
            reply_delivered(MessageOutcome::Failed);
        }

        let accepted = progress.accepted_text();
        self.keep_reply(&slack_history::Previews::default(), accepted.as_deref())
            .await;
        Ended {
            outcome: if replied {
                MessageOutcome::Failed
            } else {
                MessageOutcome::ReplyFailed
            },
            failure: Some("session-task"),
            stopped_by: None,
            span_failure: delivery.failure(),
            deferred: self.deferred,
            delivery: if offer_again {
                DeliveryDisposition::Rejected
            } else {
                unposted_reminder(self.showing.progress())
            },
        }
    }

    async fn cut(self, shown: running::Shown) -> Ended {
        cut(self.at.turn, shown).await
    }

    async fn stopped(
        mut self,
        by: CancelSource,
        saving: Saving<'a>,
        spoken: Unspoken,
        stop_reply: Option<String>,
    ) -> Ended {
        let At {
            runner,
            route,
            message,
            turn,
            ..
        } = self.at;
        let Unspoken {
            captured,
            previews,
            resumed_with_input,
        } = spoken;
        let delivery = stop_delivery(runner, turn, by, self.showing.progress(), self.news);
        if delivery != DeliveryDisposition::Unread || resumed_with_input {
            saving.commit(&mut self, &previews, captured, stop_reply.as_deref());
        }
        stopped(
            runner,
            route,
            &self.who.key,
            message,
            self.showing.progress(),
            StoppedTurn {
                by,
                participant: self.who.participant.as_ref(),
                posts: self.steers.posts(),
                deferred: self.deferred,
                delivery,
            },
        )
        .await
    }

    async fn declined(mut self, saving: Saving<'a>, spoken: Unspoken) -> Ended {
        let At {
            runner,
            message,
            turn,
            cancellation,
            ..
        } = self.at;
        let Unspoken {
            captured, previews, ..
        } = spoken;
        use dekopon_agent::memory::Item;
        if self.at.digest().is_some()
            && let MessageId::Wake { id, .. } = &message.message_id
        {
            crate::wake::record_digest(*id, crate::wake::WakeOperation::Declined, Some("model"));
        }
        end_reply(
            runner,
            message,
            self.showing.progress_mut(),
            cancellation,
            Terminal::Silent,
        )
        .await;
        let file = Arc::clone(turn);
        let posts = self.showing.progress().posted_text();
        let said = posts.clone();
        running::in_file(move || file.over(true, said, None)).await;
        let mut captured = captured;
        if let Some(turn) = &mut captured
            && let Some(item @ Item::Assistant(_)) = turn.original.last_mut()
        {
            *item = Item::Step;
        }
        let posts = posts.as_deref();

        let captured = saving.with_posts(self.at, self.who, captured, posts, true);
        saving.commit(&mut self, &previews, captured, posts);
        if posts.is_some() {
            self.keep_reply(&previews, posts).await;
        }
        Ended {
            deferred: self.deferred,
            ..MessageOutcome::Declined.into()
        }
    }

    async fn postponed(
        mut self,
        until: SystemTime,
        line: Option<String>,
        saving: Saving<'a>,
        spoken: Spoken<'_>,
    ) -> Ended {
        let At {
            runner,
            driver,
            message,
            cancellation,
            ..
        } = self.at;
        let Spoken {
            captured,
            previews,
            resumed_with_input,
            reported: Reported {
                endings, refused, ..
            },
            reply:
                Reply {
                    terminal,
                    outcome: completed_outcome,
                    ..
                },
            ..
        } = spoken;
        let posted = end_reply(
            runner,
            message,
            self.showing.progress_mut(),
            cancellation,
            terminal,
        )
        .await;
        settle_refused(runner, driver, endings.joined, refused.as_ref()).await;
        if posted.accepted() {
            reply_delivered(completed_outcome);
        }
        let (line, outcome) = if line.is_none() || posted.may_have_landed() {
            (WaitLine::Said, completed_outcome)
        } else {
            (WaitLine::Owed, MessageOutcome::ReplyFailed)
        };
        if resumed_with_input {
            saving.commit(&mut self, &previews, captured, None);
        }
        Ended {
            span_failure: posted.failure(),
            deferred: self.deferred,
            delivery: DeliveryDisposition::OverBudget { until, line },
            ..outcome.into()
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Preserve the order of delivery, recording and follow changes, including restart cuts"
    )]
    async fn deliver(mut self, saving: Saving<'a>, spoken: Spoken<'_>) -> Ended {
        let At {
            runner,
            route,
            message,
            cancellation,
            turn,
            driver,
        } = self.at;
        let Spoken {
            outcome,
            captured,
            previews,
            text_answer,
            resumed_with_input,
            reported:
                Reported {
                    refused,
                    endings,
                    repeated_failure,
                    terminal_refusal,
                    unread,
                    ..
                },
            reply:
                Reply {
                    terminal,
                    outcome: completed_outcome,
                    failure,
                },
        } = spoken;
        let shared_room = self.who.shared_room();
        let reminder = self.at.reminder();
        let news = self.news;
        let cap = self
            .at
            .capture_cap()
            .unwrap_or(crate::transport::MAX_INBOUND_TEXT_BYTES);
        let refused_room_request = saving
            .sent
            .refused_request
            .as_ref()
            .filter(|_| shared_room)
            .cloned();
        let progress = self.showing.progress_mut();
        let leave_request = *self.leave_request.lock();
        let leave = if matches!(completed_outcome, MessageOutcome::Answered)
            && let Some(table) = runner.follow.as_ref()
            && let Some(target) = leave_request
        {
            match target {
                crate::follow::LeaveTarget::Route
                | crate::follow::LeaveTarget::Invitation(Some(_)) => Some((
                    Arc::clone(table),
                    route.follow_key(&message.conversation),
                    target,
                )),
                crate::follow::LeaveTarget::Invitation(None) => None,
            }
        } else {
            None
        };
        if matches!(completed_outcome, MessageOutcome::Answered)
            && message.slack_private_follow
            && matches!(
                leave_request,
                Some(crate::follow::LeaveTarget::Invitation(None))
            )
        {
            // Revoked before the answer shows, because with no invitation to retire the sender could
            // still reply to it without a mention.
            revoke_thread_ownership(runner, message).await;
        }
        let answered = matches!(terminal, Terminal::Answered(_));
        let asked = match &terminal {
            Terminal::Question(task) => Some(excerpt(&task.question.question)),
            Terminal::Answered(_)
            | Terminal::Stopped(_)
            | Terminal::Failed(_)
            | Terminal::Silent => None,
        };
        if answered && let Ok(outcome) = outcome {
            let (file, answer) = (Arc::clone(turn), outcome.answer.clone());
            running::in_file(move || file.answers(answer)).await;
            if turn.store_failed() {
                return cut(turn, shown_part(progress)).await;
            }
        }
        let delivery = end_reply(runner, message, progress, cancellation, terminal).await;
        if cancellation.source() == Some(CancelSource::Restart) && !delivery.accepted() {
            let shown = match &delivery.words {
                Words::Lost { answer, .. } if answer.fate == PostFate::Unconfirmed => {
                    running::Shown::Unknown
                }
                Words::Lost { .. } | Words::Stopped { .. } | Words::Unsaid | Words::Arrived => {
                    shown_part(progress)
                }
            };
            return cut(turn, shown).await;
        }
        {
            let (file, delivered) = (Arc::clone(turn), delivery.accepted());
            let said = progress.accepted_text();
            let missed: Vec<_> = if delivered && refused.is_none() {
                endings.files().cloned().collect()
            } else {
                Vec::new()
            };
            let opening = endings.opening;
            running::in_file(move || {
                if delivered && terminal_refusal {
                    file.told_jobs(opening.files());
                }
                for job in missed {
                    job.mark_failure_posted();
                }
                file.over(delivered, said, refused_room_request);
            })
            .await;
        }
        settle_refused(runner, driver, endings.joined, refused.as_ref()).await;
        let notice = match &delivery.words {
            Words::Lost { answer, .. } => match asked {
                Some(question) => Some(PendingNotice::question(
                    answer,
                    &question,
                    saving.held.access.clone(),
                )),
                None => answered.then(|| PendingNotice::of(answer.notice())),
            },
            Words::Stopped { confirmed } => {
                if answered {
                    let by = cancellation.source().unwrap_or(CancelSource::Operator);
                    remember(runner, &self.stop_keys, stopped_partway(by, *confirmed));
                }
                None
            }
            Words::Arrived | Words::Unsaid => None,
        };
        if let Some(notice) = notice {
            runner
                .pending_notices
                .lock()
                .insert(self.who.key.clone(), notice);
        }
        let delivered = delivery.accepted();
        let landed = delivery.may_have_landed();
        if delivered {
            reply_delivered(completed_outcome);
        }
        // keep_reply reads the follow to decide whether a private thread's history opens here.
        if delivered
            && completed_outcome.is_answer()
            && leave_request.is_none()
            && let Some((table, follow, home, index)) = self.follows_answer.take()
        {
            let followed =
                runner
                    .gate
                    .follow_answer(&admission_key(message), cancellation, |tagged_at| {
                        let by = crate::follow::Inviter::Answer { tagged_at };
                        table.invite(&follow, home, index, by).ok()
                    });
            if followed.is_some() {
                let (file, key) = (Arc::clone(turn), route.follow_key(&message.conversation));
                running::in_file(move || file.follows(&key)).await;
            }
            self.deferred.follows.extend(followed);
        }
        let accepted = progress.accepted_text();
        let interrupted = !delivered && (answered || text_answer);
        let posts = progress.posted_text();
        let captured = if interrupted {
            captured.map(|turn| stopped_record(turn, accepted.as_deref(), cap))
        } else {
            saving.with_posts(
                self.at,
                self.who,
                captured,
                posts.as_deref(),
                outcome.is_ok(),
            )
        };
        let answer = match outcome {
            Ok(_) if interrupted || text_answer || posts.is_some() => accepted.as_deref(),
            Ok(outcome) => Some(outcome.answer.as_str()),
            Err(_) => posts.as_deref(),
        };
        let stopped = matches!(delivery.words, Words::Stopped { .. });
        let turn_failure = outcome.as_ref().err().map(SessionError::category);
        let model_away = !progress.model_answered()
            && outcome.as_ref().is_err_and(SessionError::model_unavailable);
        let reply_failure = delivery.failure();
        self.showing.attachments().finish(match outcome {
            Ok(_) => FilesOutcome::Tried(delivery.files),
            Err(_) => FilesOutcome::Abandoned,
        });
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "Pass through every reminder disposition except an unposted one while the model is away"
        )]
        let disposition = if news == WatchNews::Waiting {
            DeliveryDisposition::Rejected
        } else if unread && (delivered || repeated_failure || news == WatchNews::Admitted) {
            DeliveryDisposition::Unread
        } else if unread {
            DeliveryDisposition::Rejected
        } else if delivered {
            DeliveryDisposition::Handled
        } else {
            match reminder {
                Some(note) if answered && !landed && !stopped => DeliveryDisposition::Unposted(
                    crate::wake::reminder_text(note, UNDELIVERED_REPLY),
                ),
                Some(_) | None => match unposted_reminder(self.showing.progress()) {
                    DeliveryDisposition::Unposted(_)
                        if model_away && news != WatchNews::Admitted =>
                    {
                        DeliveryDisposition::Rejected
                    }
                    delivery => delivery,
                },
            }
        };
        if (!unread && (!shared_room || disposition != DeliveryDisposition::Rejected))
            || resumed_with_input
        {
            saving.commit(&mut self, &previews, captured, answer);
        }
        self.keep_reply(&previews, accepted.as_deref()).await;
        if delivered {
            let answered = completed_outcome.is_answer();
            if let Some((table, key, target)) = leave {
                let folder = route.path.clone();
                let invited = match target {
                    crate::follow::LeaveTarget::Route => {
                        table.ticket(&key, SystemTime::now()).invitation()
                    }
                    crate::follow::LeaveTarget::Invitation(id) => id,
                };
                let saving = watch::Sender::new(());
                if let Some(id) = invited
                    && let Some(stopped) = runner.end_invitation(
                        &table,
                        (&key, id),
                        SystemTime::now(),
                        &CancelRequest::of(message),
                        &saving,
                    )
                {
                    running::in_file(move || drop(stopped)).await;
                    release_thread_ownership(runner, message).await;
                    #[allow(
                        clippy::wildcard_enum_match_arm,
                        reason = "Both task and persistence failures refuse the follow change"
                    )]
                    match offload(move || table.finish_group_stop(&key, id)).await {
                        Ok(Ok(())) => tracing::info!(
                            name: "gateway.follow",
                            target: SESSION_TARGET,
                            { audit.event = "gateway.follow",
                            operation = "self-left",
                            cause = "leave",
                            folder = %folder },
                            "gateway.follow"
                        ),
                        _ => {
                            dekopon_core::warn_event!(
                                target: SESSION_TARGET,
                                { audit.event = "gateway.follow",
                                operation = "refused",
                                folder = %folder,
                                reason = "persistence" },
                                "gateway.follow"
                            )
                        }
                    }
                }
            }
            if let Some(invitation) = &self.who.invitation
                && answered
                && leave_request.is_none()
                && let Some(table) = runner.follow.as_ref()
            {
                let table = Arc::clone(table);
                let follow_key = route.follow_key(&message.conversation);
                let folder = route.path.clone();
                let expected = invitation.id;
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "Both task and persistence failures refuse the follow change"
                )]
                match offload(move || table.refresh(&follow_key, SystemTime::now(), Some(expected)))
                    .await
                {
                    Ok(Ok(())) => tracing::info!(
                        name: "gateway.follow",
                        target: SESSION_TARGET,
                        { audit.event = "gateway.follow",
                        operation = "refreshed",
                        folder = %folder },
                        "gateway.follow"
                    ),
                    _ => {
                        dekopon_core::warn_event!(
                            target: SESSION_TARGET,
                            { audit.event = "gateway.follow",
                            operation = "refused",
                            folder = %folder,
                            reason = "persistence" },
                            "gateway.follow"
                        )
                    }
                }
            }
            Ended {
                outcome: completed_outcome,
                failure,
                stopped_by: None,
                span_failure: None,
                deferred: self.deferred,
                delivery: disposition,
            }
        } else {
            Ended {
                outcome: if stopped {
                    MessageOutcome::Cancelled
                } else {
                    MessageOutcome::ReplyFailed
                },
                failure: None,
                stopped_by: stopped.then(|| cancellation.source()).flatten(),
                span_failure: reply_failure.or(turn_failure).or(Some("not-delivered")),
                deferred: self.deferred,
                delivery: disposition,
            }
        }
    }
}

struct Unspoken {
    captured: Option<dekopon_agent::prompt::CapturedTurn>,
    previews: slack_history::Previews,
    resumed_with_input: bool,
}

pub(super) async fn end(
    at: At<'_>,
    who: &Who,
    at_end: AtEnd<'_>,
    equipped: Equipped,
    ran: Result<Turn, crate::threads::Failure>,
    receipts: &Dispositions,
) -> Ended {
    let AtEnd {
        mut sent,
        mut told,
        held,
        deferred,
    } = at_end;
    let mut end = End::begin(at, who, deferred, equipped).await;
    let never_reached_a_model = match &ran {
        Ok(turn) => turn.request.is_some(),
        Err(failure) => failure.never_ran(),
    };
    if never_reached_a_model {
        told.keep_jobs(at.runner);
    }
    let Turn {
        question,
        step,
        outcome,
        captured,
        request,
        images,
        commit,
        pins,
        choice,
        recalled,
    } = match ran {
        Ok(turn) => turn,
        Err(failure) => return end.lost(failure).await,
    };
    let previews = std::mem::take(&mut *end.steers.previews.lock());
    end.deferred.pins = pins;
    end.deferred.choice = choice;

    let stopped_by = end.stop_or_seal(&outcome).await;
    if stopped_by == Some(CancelSource::Restart) {
        let shown = shown_part(end.showing.progress());
        return end.cut(shown).await;
    }
    let how = match (stopped_by, &outcome) {
        (Some(_), _) => How::Stopped,
        (None, Ok(_)) => How::Finished,
        (None, Err(_)) => How::Failed,
    };
    let refused = match &outcome {
        Err(SessionError::Prompt(PromptError::Model(InferenceError::OverBudget(refusal))))
            if how != How::Stopped =>
        {
            Some(Refused {
                refusal,
                at: SystemTime::now(),
            })
        }
        Ok(_) | Err(_) => None,
    };
    if how != How::Stopped {
        end.remember_model(&held, step, how == How::Finished);
    }
    sent.refused_request = sent.refused_request.filter(|_| refused.is_some());
    let saving = Saving {
        held,
        sent,
        commit,
        recalled,
        how,
    };
    let stop_reply = end
        .showing
        .progress()
        .accepted_text()
        .filter(|_| saving.kept_stop(who));
    let captured = saving.captured(at, who, captured, request, stop_reply.as_deref());
    let resumed_with_input =
        at.message.message_id.resumed().is_some() && !end.steers.raw_texts.lock().is_empty();
    let unspoken = Unspoken {
        captured,
        previews,
        resumed_with_input,
    };
    if let Some(by) = stopped_by {
        return end.stopped(by, saving, unspoken, stop_reply).await;
    }
    if matches!(&outcome, Ok(outcome) if outcome.disposition == ReplyDisposition::Suppress) {
        return end.declined(saving, unspoken).await;
    }

    let mut reported = Reported::weigh(at, refused, receipts, end.news).await;
    let text_answer = images.is_empty() && outcome.is_ok();
    let reply = end.reply(&outcome, images, question, told, &reported);
    let postponed = reported.postponed.take();
    let Unspoken {
        captured,
        previews,
        resumed_with_input,
    } = unspoken;
    let spoken = Spoken {
        outcome: &outcome,
        captured,
        previews,
        text_answer,
        resumed_with_input,
        reported,
        reply,
    };
    if let Some(Postponed::Waits { until, line }) = postponed {
        return end.postponed(until, line, saving, spoken).await;
    }
    end.deliver(saving, spoken).await
}
