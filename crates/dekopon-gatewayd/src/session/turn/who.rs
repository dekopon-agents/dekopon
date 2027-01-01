use super::*;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Shared {
    No,
    State,
    Room,
}

pub(super) struct Who {
    pub(super) key: ConversationKey,
    pub(super) room_key: ConversationKey,
    pub(super) shared: Shared,
    pub(super) space_destination: bool,
    pub(super) is_space_wake: bool,
    pub(super) reporting_jobs: bool,
    // A comment switches callers, but the delivery leg still holds its workspace lease until the turn ends.
    _delivery: Option<BrokerLeg>,
    pub(super) invitation: Option<crate::follow::RunningInvitation>,
    pub(super) identifiers: IdSequence,
    pub(super) personal_grant: GrantDigest,
    pub(super) granted: Vec<String>,
    pub(super) participant: Option<SessionParticipant>,
    pub(super) asker: Option<participants::Handle>,
    pub(super) personalization: Overrides,
    pub(super) thread_model: Option<crate::routes::MountedModel>,
}

impl Who {
    pub(super) fn principal(&self) -> Option<&PrincipalId> {
        self.participant.as_ref().map(|speaker| &speaker.principal)
    }

    pub(super) fn authored_instructions<'a>(&'a self, route: &'a BoundRoute) -> Option<&'a str> {
        match self
            .personalization
            .applied_prompt(route.private_prompt_overrides)
        {
            Some("") => None,
            Some(prompt) => Some(prompt),
            None => route.instructions.as_deref(),
        }
    }

    pub(super) fn shared_room(&self) -> bool {
        self.shared == Shared::Room
    }

    pub(super) fn shared_state(&self) -> bool {
        self.shared == Shared::State
    }

    pub(super) fn mapped_participants(&self) -> bool {
        self.asker.is_some()
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "Keep the checks that can change the message in admission order"
)]
pub(super) async fn admit<'a>(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &mut InboundMessage,
    driver: &'a Arc<dyn ChatDriver>,
    cancellation: &SessionCancellation,
    offered: &Offered<'_>,
) -> Result<(Who, BrokerLeg, Option<slack_history::Moves<'a>>), Over> {
    let writer = message.message_id.writer().cloned();
    let shared_room = slack_history::enabled(route, message);
    let shared_state = route.memory.window().is_some()
        && message.conversation.kind != ConversationKind::DirectMessage
        && !shared_room;
    let mut key = ConversationKey::of(
        &route.agent,
        &route.transport,
        &message.conversation,
        (!shared_state && !shared_room).then(|| message.state_owner()),
    );
    if shared_room {
        key = key.slack_room_participant(message.state_owner());
    }
    let room_key = key.slack_room(route.session_thread(&message.conversation));

    let shared = if shared_room {
        Shared::Room
    } else if shared_state {
        Shared::State
    } else {
        Shared::No
    };
    let is_follow = message.message_id.is_followed_line();
    let space_destination = crate::wake::space_wake(message);
    let is_space_wake = writer.is_none() && space_destination;
    let follow = runner.follow.as_ref().filter(|_| route.follow);
    if matches!(
        message.message_id,
        MessageId::Native(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::Subagent { .. }
            | MessageId::Resumed(_)
    ) && let Some(table) = follow
    {
        table
            .wait_for_group_stop(&route.follow_key(&message.conversation))
            .await;
    }
    if !message.message_id.starts_its_turn() {
        return Err(Box::new(MessageOutcome::Cancelled.into()));
    }
    let invited = match &message.message_id {
        MessageId::Follow(_, id) => Some((route.follow_key(&message.conversation), *id)),
        MessageId::Job { .. }
        | MessageId::Subagent { .. }
        | MessageId::Native(_)
        | MessageId::QuestionAnswer(_)
        | MessageId::Untagged(_)
        | MessageId::Github(_)
        | MessageId::Wake { .. }
        | MessageId::Resumed(_) => message
            .message_id
            .job_invitation()
            .map(|(key, id)| (key.to_owned(), id)),
    };
    let invitation = if let Some((key, id)) = invited {
        let Some(invitation) = follow.and_then(|table| table.running_invitation(key, id)) else {
            tracing::info!(
                name: "gateway.follow",
                target: SESSION_TARGET,
                { audit.event = "gateway.follow",
                operation = "refused",
                folder = %route.path,
                reason = "inactive" },
                "gateway.follow"
            );
            return Err(Box::new(MessageOutcome::FollowInactive.into()));
        };
        Some(invitation)
    } else {
        None
    };
    let reporting_jobs = job_reports(offered.receipts, offered.cut_wake)
        .next()
        .is_some();

    let (leg, moves) = connect_asker(
        runner,
        route,
        message,
        driver,
        AtTheDoor {
            key: &key,
            room_key: &room_key,
            shared,
            has_writer: writer.is_some(),
            is_space_wake,
            reporting_jobs,
        },
    )
    .await?;
    let identifiers = IdSequence::for_session();
    let leg = leg.with_identifiers(identifiers.clone());

    let leg = authorize_delivery(runner, message, cancellation, leg, reporting_jobs).await?;
    let (leg, delivery) = if let Some(writer) = writer {
        let writer_leg =
            connect_writer(runner, route, message, writer, &identifiers, cancellation).await?;
        (writer_leg, Some(leg))
    } else {
        (leg, None)
    };
    if let Some(id) = message.message_id.wake_id()
        && let Some(wake) = offered.cut_wake
    {
        let mut words = crate::wake::due_again(id, &message.text)
            .unwrap_or_else(|| std::mem::take(&mut message.text));
        if let Some((note, _)) = &wake.jobs {
            words.push('\n');
            words.push_str(note);
        }
        message.replace_words(words);
    }
    let space_grants = if shared_state {
        leg.space_grants()
    } else {
        None
    };
    if space_grants.is_some() {
        key = ConversationKey::for_space(
            dekopon_core::SpaceKey {
                agent: route.agent.clone(),
                transport: message.transport.clone().into(),
                workspace: message.conversation.container.clone().map(Into::into),
                channel: message.conversation.id.clone().into(),
            },
            message.conversation.thread.clone(),
        );
    }
    let granted = leg.granted();
    let personal_grant = GrantDigest::of(&granted);
    if shared_room && leg.participant().is_none() {
        slack_history::record_refusal(runner, route, &key, message, None).await;
        return Err(Box::new(Ended {
            delivery: DeliveryDisposition::Refused,
            ..MessageOutcome::Unauthorized.into()
        }));
    }
    if granted.is_empty() {
        if message.comment.is_some() {
            return Err(Box::new(rejected_comment("comment-prompt-denied", None)));
        }
        if shared_room {
            slack_history::record_refusal(runner, route, &key, message, leg.participant()).await;
        }
        revoke_thread_ownership(runner, message).await;
        if space_grants.is_none() {
            runner
                .conversations
                .remove(&key, EvictionReason::GrantChanged);
        }
        tracing::info!(
            name: "gateway.turn.rejected",
            target: SESSION_TARGET,
            transport = message.transport.as_str(),
            folder = %route.path,
            conversation.kind = message.conversation.kind.as_str(),
            conversation.container = message
                .conversation
                .container
                .as_deref()
                .unwrap_or_default(),
            conversation.id = message.conversation.id.as_str(),
            conversation.thread = message.conversation.thread.as_deref().unwrap_or_default(),
            subject = message.subject.name().canonical(),
            reason = "unauthorized",
            "gateway.turn.rejected"
        );
        if !is_follow && !is_space_wake && answer(driver, message, UNAUTHORIZED_REPLY).await {
            reply_delivered(MessageOutcome::Unauthorized);
        }
        return Err(Box::new(Ended {
            delivery: DeliveryDisposition::Refused,
            ..MessageOutcome::Unauthorized.into()
        }));
    }
    match message.message_id.owed() {
        Some(Owed::Post(text)) => {
            return Err(Box::new(Ended {
                delivery: post_failure(driver, message, text).await,
                ..MessageOutcome::Failed.into()
            }));
        }
        Some(Owed::Finding(text)) => {
            let granted = space_grants.map_or(granted, |grants| {
                grants.iter().map(ToString::to_string).collect()
            });
            let chat = findings::Chat {
                runner,
                route,
                message,
                key: if shared_room { &room_key } else { &key },
                granted,
                leg: &leg,
            };
            return Err(Box::new(chat.post(driver, text).await));
        }
        Some(Owed::Turn) | None => {}
    }
    if message.message_id.writer().is_some() {
        crate::collection::record_received(message);
    }
    let mapped_participants = message.comment.is_none()
        && !shared_room
        && participants::Mapping::for_turn(message) == participants::Mapping::Pending
        && leg.space_grants().is_some()
        && !is_space_wake;
    runner
        .gate
        .resolve_mapping(&admission_key(message), cancellation, mapped_participants);
    let asker_handle = mapped_participants.then_some(participants::Handle::ASKER);
    let granted = space_grants.map_or(granted, |grants| {
        grants.iter().map(ToString::to_string).collect()
    });
    // Claimed only after the broker has just granted this exact sender, so mentioning the bot or
    // putting coordinates in model text cannot claim a thread.
    if !is_follow && message.comment.is_none() {
        claim_thread_ownership(runner, route, message).await;
    }
    let participant = leg.participant().cloned();
    let principal = participant.as_ref().map(|speaker| &speaker.principal);
    let (personalization, thread_model) =
        match personal_settings(runner, route, message, principal, &key).await {
            Ok(settings) => settings,
            Err(crate::store::StoreFailed) => {
                return Err(Box::new(Ended {
                    span_failure: Some("store"),
                    delivery: DeliveryDisposition::Rejected,
                    ..MessageOutcome::Failed.into()
                }));
            }
        };

    Ok((
        Who {
            key,
            room_key,
            shared,
            space_destination,
            is_space_wake,
            reporting_jobs,
            _delivery: delivery,
            invitation,
            identifiers,
            personal_grant,
            granted,
            participant,
            asker: asker_handle,
            personalization,
            thread_model,
        },
        leg,
        moves,
    ))
}

struct AtTheDoor<'a> {
    key: &'a ConversationKey,
    room_key: &'a ConversationKey,
    shared: Shared,
    has_writer: bool,
    is_space_wake: bool,
    reporting_jobs: bool,
}

#[expect(
    clippy::too_many_lines,
    reason = "Keep the refusal policy beside the connection and move scan"
)]
async fn connect_asker<'a>(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
    driver: &'a Arc<dyn ChatDriver>,
    door: AtTheDoor<'_>,
) -> Result<(BrokerLeg, Option<slack_history::Moves<'a>>), Over> {
    let AtTheDoor {
        key,
        room_key,
        shared,
        has_writer,
        is_space_wake,
        reporting_jobs,
    } = door;
    let shared_room = shared == Shared::Room;
    let is_follow = message.message_id.is_followed_line();
    let slack_group_dm = message.is_slack_group_dm();
    let report_to_chat = !is_follow && !has_writer && !is_space_wake;
    let scan = async {
        Ok(if shared_room && slack_group_dm {
            slack_history::scan_moves(runner, route, message, driver.as_ref(), room_key).await
        } else {
            None
        })
    };
    let (leg, moves) = match tokio::try_join!(connect(runner, route, message), scan) {
        Ok(opening) => opening,
        Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::SessionRefused(
            refusal,
        )))) => {
            if has_writer || message.comment.is_some() {
                return Err(Box::new(rejected_comment(
                    "comment-delivery-refused",
                    Some(&refusal),
                )));
            }
            revoke_thread_ownership(runner, message).await;
            let lost_access = match &refusal {
                SessionRefusal::UnmappedSubject | SessionRefusal::AgentDenied { .. } => true,
                SessionRefusal::Other => false,
            };
            let refused = || Ended {
                delivery: if lost_access {
                    DeliveryDisposition::Refused
                } else {
                    DeliveryDisposition::Handled
                },
                ..MessageOutcome::Unauthorized.into()
            };
            let repeats = message
                .message_id
                .wake_origin()
                .is_some_and(crate::wake::WakeOrigin::repeats);
            let quiet = if lost_access {
                repeats || message.trigger_instructions.is_some()
            } else {
                reporting_jobs
            };
            let reply = match refusal {
                SessionRefusal::UnmappedSubject => {
                    tracing::info!(
                        name: "gateway.turn.rejected",
                        target: SESSION_TARGET,
                        { audit.event = "gateway.turn.rejected",
                        transport = message.transport.as_str(),
                        folder = %route.path,
                        conversation.kind = message.conversation.kind.as_str(),
                        conversation.container = message
                            .conversation
                            .container
                            .as_deref()
                            .unwrap_or_default(),
                        conversation.id = message.conversation.id.as_str(),
                        conversation.thread =
                            message.conversation.thread.as_deref().unwrap_or_default(),
                        subject = message.subject.name().canonical(),
                        reason = "unmapped-subject",
                        admission.trigger = message
                            .trigger_instructions
                            .as_ref()
                            .map(crate::transport::slack::SlackTrigger::label) },
                        "gateway.turn.rejected"
                    );
                    if shared_room {
                        slack_history::record_refusal(runner, route, key, message, None).await;
                        return Err(Box::new(refused()));
                    }
                    if !quiet && !runner.gate.stranger_reply() {
                        return Err(Box::new(refused()));
                    }
                    match route.indicators.get(&message.conversation.kind) {
                        Some(resolved) => match &resolved.strangers {
                            StrangerReply::Silent => return Err(Box::new(refused())),
                            StrangerReply::Reply(text) => text.clone(),
                        },
                        None => DEFAULT_STRANGER_REPLY.to_owned(),
                    }
                }
                SessionRefusal::AgentDenied { principal } => {
                    if shared_room {
                        slack_history::record_refusal(
                            runner,
                            route,
                            key,
                            message,
                            Some(&SessionParticipant {
                                principal,
                                github_login: None,
                            }),
                        )
                        .await;
                    }
                    tracing::info!(
                        name: "gateway.turn.rejected",
                        target: SESSION_TARGET,
                        transport = message.transport.as_str(),
                        folder = %route.path,
                        conversation.kind = message.conversation.kind.as_str(),
                        conversation.container = message
                            .conversation
                            .container
                            .as_deref()
                            .unwrap_or_default(),
                        conversation.id = message.conversation.id.as_str(),
                        conversation.thread =
                            message.conversation.thread.as_deref().unwrap_or_default(),
                        subject = message.subject.name().canonical(),
                        reason = "agent-denied",
                        admission.trigger = message
                            .trigger_instructions
                            .as_ref()
                            .map(crate::transport::slack::SlackTrigger::label),
                        "gateway.turn.rejected"
                    );
                    UNAUTHORIZED_REPLY.to_owned()
                }
                SessionRefusal::Other => {
                    tracing::info!(
                        name: "gateway.turn.rejected",
                        target: SESSION_TARGET,
                        reason = "attestation-refused",
                        "gateway.turn.rejected"
                    );
                    UNAUTHORIZED_REPLY.to_owned()
                }
            };
            if !is_follow && !is_space_wake && !quiet && answer(driver, message, &reply).await {
                reply_delivered(MessageOutcome::Unauthorized);
            }
            return Err(Box::new(refused()));
        }
        Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::Remote {
            code, ..
        }))) if code == ERROR_UNAUTHENTICATED => {
            if has_writer || message.comment.is_some() {
                return Err(Box::new(rejected_comment(
                    "comment-delivery-attestation-refused",
                    None,
                )));
            }
            revoke_thread_ownership(runner, message).await;
            tracing::info!(
                name: "gateway.turn.rejected",
                target: SESSION_TARGET,
                reason = "attestation-refused",
                "gateway.turn.rejected"
            );
            if !reporting_jobs
                && !is_follow
                && !is_space_wake
                && answer(driver, message, UNAUTHORIZED_REPLY).await
            {
                reply_delivered(MessageOutcome::Unauthorized);
            }
            return Err(Box::new(MessageOutcome::Unauthorized.into()));
        }
        Err(error) => {
            dekopon_core::error_event!(
                target: SESSION_TARGET,
                event: "gateway_turn_failed",
                class: error.category(),
                error: &error
            );
            report_failure(driver, message, report_to_chat).await;
            return Err(Box::new(Ended::failed(error.category())));
        }
    };
    Ok((leg, moves))
}

async fn authorize_delivery(
    runner: &SessionRunner,
    message: &mut InboundMessage,
    cancellation: &SessionCancellation,
    leg: BrokerLeg,
    reporting_jobs: bool,
) -> Result<BrokerLeg, Over> {
    let leg = if let Some(origin) = message.message_id.wake_origin() {
        let threads = runner.shell_threads.clone();
        let mut batch = origin.batch().cloned();
        let delivery = if leg.granted().is_empty() && batch.is_none() {
            DeliveryDisposition::Refused
        } else if reporting_jobs {
            DeliveryDisposition::Unread
        } else {
            DeliveryDisposition::Handled
        };
        let leg = leg.with_cancel_signal(cancellation.signal());
        let authorize = move || {
            let tree = dekopon_process::TreeContext::new(
                ShellLimits::default(),
                CallBudget::new(
                    batch
                        .as_ref()
                        .map_or(1, crate::pr_subscription::Batch::calls),
                ),
                threads,
            )
            .with_cancel(leg.cancel_signals());
            let check = |input| {
                dekopon_shell::authorize_host_action(
                    &leg,
                    crate::wake::DELIVER_WAKE_CAPABILITY,
                    input,
                    &tree,
                )
            };
            let answer = match &mut batch {
                Some(batch) => batch.authorize(|link| check(serde_json::json!(link.event()))),
                None => check(serde_json::json!({})),
            };
            (answer, leg, batch)
        };
        match runner
            .thread_owner
            .run(&runner.shell_threads, crate::threads::Work::Turn, authorize)
            .await
        {
            Ok((HostActionAnswer::Allowed, leg, filtered)) => {
                if let Some(batch) = filtered
                    && Some(&batch) != origin.batch()
                    && let MessageId::Wake {
                        id,
                        notice,
                        owed,
                        origin: crate::wake::WakeOrigin::Subscription(original),
                        ..
                    } = &mut message.message_id
                {
                    let late = message
                        .text
                        .split_once(crate::pr_subscription::NEWS)
                        .map_or("", |(prefix, _)| prefix);
                    let text = format!("{late}{}", batch.text(*id, notice));
                    if let Owed::Post(post) = owed {
                        *post = format!(
                            "This GitHub watch has ended because this chat got another agent: {}",
                            batch.notice(notice)
                        );
                    }
                    **original = batch;
                    message.replace_words(text);
                }
                leg
            }
            Ok((HostActionAnswer::Unanswered { cause }, _, _)) => {
                dekopon_core::warn_event!(
                    target: SESSION_TARGET,
                    event: "gateway_turn_failed",
                    class: "wake-delivery-authorization-unanswered",
                    cause
                );
                return Err(Box::new(Ended::failed(
                    "wake-delivery-authorization-unanswered",
                )));
            }
            Ok((HostActionAnswer::Denied, _, _)) => {
                tracing::info!(
                    name: "gateway.turn.rejected",
                    target: SESSION_TARGET,
                    reason = "wake-delivery-not-authorized",
                    "gateway.turn.rejected"
                );
                return Err(Box::new(Ended {
                    delivery,
                    ..MessageOutcome::Unauthorized.into()
                }));
            }
            Err(error) => {
                dekopon_core::error_event!(
                    target: SESSION_TARGET,
                    event: "gateway_turn_failed",
                    class: "wake-delivery-authorization-task",
                    error: &error
                );
                return Err(Box::new(Ended::failed("wake-delivery-authorization-task")));
            }
        }
    } else {
        leg
    };
    Ok(leg)
}

async fn connect_writer(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &mut InboundMessage,
    writer: crate::pr_subscription::Writer,
    identifiers: &IdSequence,
    cancellation: &SessionCancellation,
) -> Result<BrokerLeg, Over> {
    let destination = message
        .comment
        .take()
        .map_or_else(|| message.subject.clone(), |origin| origin.destination);
    message.comment = Some(Box::new(dekopon_broker_protocol::CommentOrigin {
        destination,
        target: writer.target,
        principal: writer.principal,
    }));
    message.subject = writer.subject;
    let leg = match connect(runner, route, message).await {
        Ok(writer_leg) => writer_leg
            .with_identifiers(identifiers.clone())
            .with_cancel_signal(cancellation.signal()),
        Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::SessionRefused(
            refusal,
        )))) => {
            return Err(Box::new(rejected_comment(
                "comment-writer-refused",
                Some(&refusal),
            )));
        }
        Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::Remote {
            code, ..
        }))) if code == ERROR_UNAUTHENTICATED => {
            return Err(Box::new(rejected_comment(
                "comment-writer-attestation-refused",
                None,
            )));
        }
        Err(error) => {
            dekopon_core::error_event!(
                target: SESSION_TARGET,
                event: "gateway_turn_failed",
                class: error.category(),
                error: &error
            );
            return Err(Box::new(Ended::failed(error.category())));
        }
    };
    Ok(leg)
}

pub(super) async fn report_failure(
    driver: &Arc<dyn ChatDriver>,
    message: &InboundMessage,
    to_chat: bool,
) {
    if to_chat
        && message.comment.is_none()
        && !message.message_id.is_reoffered()
        && answer(driver, message, FAILURE_REPLY).await
    {
        reply_delivered(MessageOutcome::Failed);
    }
}
