use super::*;

pub(super) struct Showing {
    _started: StartedTurn,
    attachments: Arc<ReplyAttachments>,
    sink: Arc<crate::progress::ProgressAdapter>,
    progress: ProgressPolicy,
    // Drop the sink and progress first so cancellation cannot wake ahead of the terminal reply.
    _cancel_on_drop: CancellationOnDrop,
}

impl Showing {
    pub(super) fn attachments(&self) -> &Arc<ReplyAttachments> {
        &self.attachments
    }

    pub(super) fn sink(&self) -> &Arc<crate::progress::ProgressAdapter> {
        &self.sink
    }

    pub(super) fn progress(&self) -> &ProgressPolicy {
        &self.progress
    }

    pub(super) fn progress_mut(&mut self) -> &mut ProgressPolicy {
        &mut self.progress
    }
}

pub(super) struct Shows {
    pub(super) showing: Showing,
    pub(super) leg: BrokerLeg,
    pub(super) live_text: LiveText,
    pub(super) step_words: bool,
    pub(super) thread_assets: Option<Arc<dyn dekopon_agent::attachment::ThreadAssetImport>>,
}

#[expect(
    clippy::too_many_lines,
    reason = "Keep progress visibility, streaming and reply setup in one place"
)]
pub(super) async fn show(
    at: At<'_>,
    who: &Who,
    leg: BrokerLeg,
    assets: &Arc<SessionAssets>,
    look: Look,
) -> Shows {
    let At {
        runner,
        route,
        message,
        driver,
        cancellation,
        turn,
    } = at;
    let Look { timing, sign } = look;
    let is_follow = at.is_follow();
    let room_follow = at.room_follow();
    let is_digest = at.digest().is_some();
    let leg = leg.with_cancel_signal(cancellation.signal());
    let detail = saved_progress_detail(runner, route, message, who.principal())
        .await
        .unwrap_or(route.progress_detail);
    let step_words = at.card_route()
        && (message.conversation.kind != ConversationKind::DirectMessage
            || detail == ProgressDetail::Plain);
    let mut settings = at.liveness().settings;
    let reply_optional = answer_is_optional(message);
    let session_status = driver.session_status_renewal();
    let unaddressed = is_follow
        || match &message.trigger_instructions {
            Some(crate::transport::slack::SlackTrigger::Message(_)) => true,
            Some(crate::transport::slack::SlackTrigger::ThumbsUp(_)) | None => false,
        };
    if driver.slack().is_some()
        && (reply_optional || unaddressed || message.message_id.is_from_job())
    {
        settings.stream = false;
    }
    let slack_follow_note = is_follow
        && matches!(
            message.liveness,
            Some(crate::transport::LivenessTarget::Slack { .. })
        )
        && leg.is_granted("gateway-actions.progress");
    let follow_card =
        slack_follow_note && settings.progress == crate::config::ProgressSurface::Card;
    let detail =
        if unaddressed && settings.progress == crate::config::ProgressSurface::Card && !follow_card
        {
            ProgressDetail::Off
        } else {
            detail
        };
    let visibility = if follow_card && detail != ProgressDetail::Off {
        if room_follow {
            Visibility::FollowCard
        } else {
            Visibility::QuietFollowCard
        }
    } else if (slack_follow_note && settings.progress == crate::config::ProgressSurface::Off)
        || (reply_optional && session_status.is_some())
    {
        settings.stream = false;
        if room_follow || !is_follow {
            Visibility::FollowWork
        } else {
            Visibility::QuietFollowWork
        }
    } else if room_follow {
        settings.stream = false;
        Visibility::FollowActivity
    } else if is_follow || who.is_space_wake || at.repeating_check() {
        settings.stream = false;
        Visibility::Quiet
    } else {
        if at.subagent_asked() {
            settings.stream = false;
        }
        Visibility::Normal
    };
    let target = if visibility == Visibility::Quiet {
        None
    } else {
        message.liveness.clone()
    };
    let live_text =
        crate::progress::live_text(driver.as_ref(), settings, target.as_ref(), &message.reply);
    let slack_turn = driver
        .slack()
        .filter(|_| !is_digest && matches!(message.reply, ReplyTarget::Slack { .. }))
        .map(|_| {
            crate::transport::slack::PostTurn::new(message, &route.agent, runner.durable.clone())
        });
    let post = match message.reply {
        ReplyTarget::Slack { .. } if slack_turn.is_some() => Some(PostService::Slack),
        ReplyTarget::Discord { .. } => Some(PostService::Discord),
        ReplyTarget::WhatsApp { .. } => Some(PostService::WhatsApp),
        ReplyTarget::Slack { .. }
        | ReplyTarget::Fauxlack { .. }
        | ReplyTarget::Telegram { .. }
        | ReplyTarget::GithubTrace
        | ReplyTarget::Check => None,
    }
    .filter(|service| !is_digest && leg.is_granted(service.capability()));
    let _cancel_on_drop = CancellationOnDrop(cancellation.clone());
    let (progress, sink) = ProgressPolicy::start(ProgressInputs {
        driver: Arc::clone(driver),
        target,
        reply: message.reply.clone(),
        transport: message.transport.clone(),
        detail,
        settings,
        cancellation: SessionCancellation {
            stream_jobs: settings.stream.then(|| {
                Arc::new(StreamJobs {
                    jobs: Arc::clone(&runner.jobs),
                    request: CancelRequest {
                        via: CancelVia::NativeStop,
                        ..CancelRequest::of(message)
                    },
                })
            }),
            ..cancellation.clone()
        },
        max_duration: route.max_duration,
        visibility,
        sign,
        turn: Arc::clone(turn),
    });
    if let Some(note) = at.reminder() {
        progress.remind(note);
    }
    let attachments = ReplyAttachments::new(
        if is_digest {
            dekopon_agent::attachment::AttachmentLimit::NONE
        } else {
            driver.attachments_per_reply()
        },
        Arc::clone(assets) as Arc<dyn dekopon_agent::attachment::GeneratedAssetStore>,
        message.transport.to_string(),
    )
    .with_preflight(driver.attachment_preflight());
    let attachments = if let Some(context) = &slack_turn {
        slack_messages::offer(attachments, driver, context.clone(), cancellation.signal())
    } else {
        attachments
    };
    let attachments = Arc::new(if let Some(service) = post {
        progress.with_posts(service, attachments, slack_turn, cancellation.signal())
    } else {
        attachments
    });
    let thread_asset_import = thread_assets::ThreadAssets::for_turn(message, driver, assets);
    let leg = leg
        .with_provider_attachments(Arc::clone(&attachments))
        .with_thread_asset_import(thread_asset_import.clone())
        .with_chat_asset_inputs(ChatAssetInputs::new(
            Arc::clone(assets) as Arc<dyn dekopon_agent::attachment::ChatAssetSource>
        ));
    let fields = who.personalization.footer();
    let template = crate::progress::takes_template(message.transport_kind).then(|| {
        crate::progress::TemplateSlot {
            templates: Arc::clone(&runner.footer_templates),
            conversation: route.session_key(&message.conversation),
        }
    });
    if fields.is_some() || template.is_some() {
        sink.custom_footer(crate::progress::CustomFooter {
            fields,
            template,
            timing,
            tally: Arc::clone(&sink.tally),
        });
    }
    let _started = StartedTurn(Arc::clone(&runner.gate.last_turn));
    sink.emit(ProgressEvent::Started {
        agent: route.agent.to_string(),
        max_steps: route.limits.max_steps,
    });

    let showing = Showing {
        _started,
        attachments,
        sink,
        progress,
        _cancel_on_drop,
    };
    Shows {
        showing,
        leg,
        live_text,
        step_words,
        thread_assets: thread_asset_import,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Wake, Waker};

    struct OnWake<F>(F);

    impl<F: Fn()> Wake for OnWake<F> {
        fn wake(self: Arc<Self>) {
            (self.0)();
        }
    }

    #[tokio::test]
    async fn cancellation_wakes_after_progress_is_sealed_and_the_sink_is_gone() {
        let cancellation = SessionCancellation::new();
        let (progress, sink) = ProgressPolicy::start(ProgressInputs {
            turn: Arc::default(),
            driver: Arc::new(crate::tests::PartialDeliveryDriver),
            target: None,
            reply: ReplyTarget::Check,
            transport: "chat".into(),
            detail: ProgressDetail::Plain,
            settings: crate::config::LivenessSettings::default(),
            cancellation: cancellation.clone(),
            max_duration: None,
            visibility: Visibility::Normal,
            sign: None,
        });
        let key = crate::tests::private_conversation_key("chat", "room", crate::tests::SUBJECT);
        let assets = SessionAssets::new(
            Arc::new(crate::tests::asset_store()),
            AssetAccess::one_shot(key, String::new()),
            None,
            tokio::runtime::Handle::current(),
            asset::NativeInputs::ALL,
        );
        let showing = Showing {
            _started: StartedTurn(Arc::new(Mutex::new("last_turn", None))),
            attachments: Arc::new(ReplyAttachments::new(
                dekopon_agent::attachment::AttachmentLimit::NONE,
                Arc::new(assets),
                "chat".into(),
            )),
            sink,
            progress,
            _cancel_on_drop: CancellationOnDrop(cancellation.clone()),
        };

        let sealed = showing.progress().observe_seal();
        let sink = Arc::downgrade(showing.sink());
        let observed = Arc::new(std::sync::OnceLock::new());
        let record = Arc::clone(&observed);
        let waker = Waker::from(Arc::new(OnWake(move || {
            record.set((sealed(), sink.upgrade().is_none())).unwrap();
        })));
        let mut cancelled = std::pin::pin!(cancellation.cancelled());
        assert!(
            cancelled
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(showing);
        assert_eq!(observed.get(), Some(&(true, true)));
    }
}
