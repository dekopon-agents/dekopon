use super::*;

#[derive(Default)]
struct DelayedStatusDriver {
    events: Mutex<Vec<&'static str>>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    idle: tokio::sync::Notify,
}

impl DelayedStatusDriver {
    fn events(&self) -> Vec<&'static str> {
        self.events.lock().clone()
    }

    fn push(&self, event: &'static str) {
        self.events.lock().push(event);
    }
}

#[async_trait]
impl ChatDriver for DelayedStatusDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            10,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    async fn reply(
        &self,
        _target: &ReplyTarget,
        _reply: OutboundReply,
    ) -> Result<(), TransportError> {
        self.push("reply");
        Ok(())
    }

    fn status(&self) -> Option<&dyn NativeStatus> {
        Some(self)
    }
}

#[async_trait]
impl NativeStatus for DelayedStatusDriver {
    async fn set(&self, _target: &LivenessTarget, status: Status) -> Result<(), TransportError> {
        match status {
            Status::Working => {
                self.push("working-start");
                self.entered.notify_one();
                self.release.notified().await;
                self.push("working-finish");
            }
            Status::Idle => {
                self.push("idle");
                self.idle.notify_one();
            }
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hung_cosmetic_call_cannot_hold_the_answer_and_cleanup_follows_it() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = BlockedModel::new("not delayed");
    let driver = Arc::new(DelayedStatusDriver::default());
    let runner = runner_with(
        broker,
        Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
        4,
    );
    let mut inbound = message("do it");
    inbound.liveness = Some(LivenessTarget::Discord {
        channel_id: "200000000000000001".to_owned(),
        message_id: "300000000000000002".to_owned(),
        conversation_id: inbound.conversation.key(),
    });
    let session = tokio::spawn(run_session(
        runner,
        route(model_config()),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    tokio::time::timeout(Duration::from_secs(5), driver.entered.notified())
        .await
        .expect("the status call starts");
    model.wait_until_entered().await;
    model.release();

    tokio::time::timeout(Duration::from_secs(10), session)
        .await
        .expect("a cosmetic call cannot hold the answer past the policy's per-call deadline")
        .expect("session task completes");
    tokio::time::timeout(Duration::from_secs(5), driver.idle.notified())
        .await
        .expect("the service's own indicator is returned to rest after the answer");
    assert_eq!(driver.events(), ["working-start", "reply", "idle"]);
}

async fn first_indicator(driver: &RecordingDriver) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !driver.calls().iter().any(|call| {
            matches!(
                call,
                DriverCall::Reaction { .. } | DriverCall::Status { .. } | DriverCall::Typing { .. }
            )
        }) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("an indicator opens before the reply");
}

#[tokio::test(flavor = "multi_thread")]
async fn working_reaction_is_additive_or_fallback_and_cleanup_is_turn_local() {
    for (working, status, typing, reaction_expected) in [
        (WorkingReaction::Off, false, false, false),
        (WorkingReaction::On, true, false, true),
        (WorkingReaction::On, false, true, true),
        (WorkingReaction::Auto, true, false, false),
        (WorkingReaction::Auto, false, true, false),
        (WorkingReaction::Auto, false, false, true),
    ] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let mut driver = RecordingDriver::default().with_reaction();
        if status {
            driver = driver.with_status();
        }
        if typing {
            driver = driver.with_typing(Duration::from_secs(3600));
        }
        let driver = Arc::new(driver);
        let mut route = route(model_config());
        route.indicators.insert(
            ConversationKind::DirectMessage,
            Arc::new(ResolvedLiveness {
                settings: LivenessSettings {
                    working,
                    seen: SeenReaction::On,
                    ..LivenessSettings::default()
                },
                ..ResolvedLiveness::default()
            }),
        );
        let mut inbound = message("answer me");
        let target = LivenessTarget::Discord {
            channel_id: "200000000000000001".to_owned(),
            message_id: "300000000000000002".to_owned(),
            conversation_id: inbound.conversation.key(),
        };
        inbound.liveness = Some(target.clone());
        let model = BlockedModel::new("All good.");
        let session = tokio::spawn(run_session(
            runner_with(
                broker,
                Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
                4,
            ),
            route,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        model.wait_until_entered().await;
        let indicator_expected = reaction_expected || status || typing;
        // The progress task opens indicators on `Started`, and a reply that beats it never shows one.
        if indicator_expected {
            first_indicator(&driver).await;
        }
        model.release();
        session.await.expect("session completes");
        if reaction_expected {
            driver
                .reaction_object()
                .expect("reaction")
                .wait_for_calls(2)
                .await;
        }
        let calls = driver.calls();
        let reactions: Vec<_> = calls
            .iter()
            .filter_map(|call| match call {
                DriverCall::Reaction { target, present } => Some((target.as_str(), *present)),
                DriverCall::Reply { .. }
                | DriverCall::Typing { .. }
                | DriverCall::Status { .. }
                | DriverCall::Progress(_)
                | DriverCall::Stream(_)
                | DriverCall::Seen { .. } => None,
            })
            .collect();
        let expected_target = rendered_target(&target);
        assert_eq!(
            reactions,
            if reaction_expected {
                vec![
                    (expected_target.as_str(), true),
                    (expected_target.as_str(), false),
                ]
            } else {
                vec![]
            },
            "working={working:?} status={status} typing={typing}"
        );
        assert_eq!(
            calls
                .iter()
                .filter(|call| matches!(
                    call,
                    DriverCall::Status {
                        status: "working",
                        ..
                    }
                ))
                .count(),
            usize::from(status)
        );
        assert_eq!(
            calls
                .iter()
                .filter(|call| matches!(call, DriverCall::Typing { .. }))
                .count(),
            usize::from(typing && !status)
        );
        assert!(
            !calls
                .iter()
                .any(|call| matches!(call, DriverCall::Seen { .. })),
            "seen is independent of working"
        );
        assert!(
            calls
                .iter()
                .any(|call| matches!(call, DriverCall::Reply { text, .. } if text == "All good."))
        );
    }
}

#[tokio::test]
async fn a_failed_working_reaction_is_cleared_without_losing_the_reply() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let driver = Arc::new(
        RecordingDriver::default()
            .with_reaction()
            .configure_reaction(|reaction| reaction.failing_call(0, FailureKind::Response)),
    );
    let model = InterruptibleModel::new([answer("still delivered")]);
    let mut route = route(model_config());
    route.indicators.insert(
        ConversationKind::DirectMessage,
        Arc::new(ResolvedLiveness {
            settings: LivenessSettings {
                working: WorkingReaction::On,
                progress: ProgressSurface::Off,
                ..LivenessSettings::default()
            },
            ..ResolvedLiveness::default()
        }),
    );
    let mut inbound = message("work");
    inbound.liveness = Some(LivenessTarget::Discord {
        channel_id: "200000000000000001".to_owned(),
        message_id: "300000000000000002".to_owned(),
        conversation_id: inbound.conversation.key(),
    });
    let running = tokio::spawn(run_session(
        runner_with(
            broker,
            Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
            4,
        ),
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    model.wait_until_entered().await;
    model.release();
    running.await.expect("turn finishes");
    driver
        .reaction_object()
        .expect("reaction")
        .wait_for_calls(2)
        .await;
    let failures = capture.events_where(
        "dekopon_gatewayd",
        &[
            ("message", "gateway.progress.rendered"),
            ("primitive", "reaction"),
            ("outcome", "error"),
        ],
    );
    assert_eq!(
        failures.len(),
        1,
        "injected set failure must be observed: {:?}",
        capture.events_text()
    );
    assert_eq!(failures[0].field("category"), Some("response"));
    let calls = driver.calls();
    assert!(matches!(
        &calls[0],
        DriverCall::Reaction { present: true, .. }
    ));
    assert!(
        calls.iter().any(
            |call| matches!(call, DriverCall::Reply { text, .. } if text == "still delivered")
        )
    );
    assert!(matches!(
        calls.last(),
        Some(DriverCall::Reaction { present: false, .. })
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn steer_seen_targets_only_the_second_persons_message_on_supported_drivers() {
    for transport in ["slack", "discord", "whatsapp"] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let model = BlockedModel::new("final answer");
        let runner = runner_with(
            broker,
            Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
            4,
        );
        let driver = Arc::new(if transport == "discord" {
            RecordingDriver::default().with_steer_ack().with_reaction()
        } else {
            RecordingDriver::default().with_steer_ack()
        });
        let mut route = route(model_config());
        route.indicators.insert(
            ConversationKind::DirectMessage,
            Arc::new(ResolvedLiveness {
                settings: LivenessSettings {
                    working: if transport == "discord" {
                        WorkingReaction::On
                    } else {
                        WorkingReaction::Off
                    },
                    seen: SeenReaction::On,
                    ..LivenessSettings::default()
                },
                ..ResolvedLiveness::default()
            }),
        );
        let target = |id: &str| match transport {
            "slack" => LivenessTarget::Slack {
                channel_id: "D123".to_owned(),
                thread_ts: "1700000000.000001".to_owned(),
                message_ts: id.to_owned(),
                initiator_user_id: "U123".to_owned(),
                initiator_team_id: "T0123ABC".to_owned(),
                conversation_id: "dev".to_owned(),
            },
            "discord" => LivenessTarget::Discord {
                channel_id: "200000000000000001".to_owned(),
                message_id: id.to_owned(),
                conversation_id: "dev".to_owned(),
            },
            "whatsapp" => LivenessTarget::WhatsApp {
                recipient: "16034700182".to_owned(),
                inbound_message_id: id.to_owned(),
            },
            _ => unreachable!(),
        };
        let mut first = message("first");
        first.liveness = Some(target("inbound-1"));
        let anchor = crate::wake::Anchor::for_job(&first, &route).unwrap();
        let job = dekopon_process::JobId::new(1);
        let asker = dekopon_process::SubagentId::new(job, 1);
        let from_jobs = [
            anchor.job_inbound(job, "finished".into(), None),
            anchor.question_inbound(asker, "which?".into(), None, None, CancelSignal::never()),
        ];
        let running = tokio::spawn(run_session(
            Arc::clone(&runner),
            route.clone(),
            first,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        model.wait_until_entered().await;
        let mut second = message("second");
        second.message_id = MessageId::Native("0123456789abcdef0123456789abcdef-2-2".to_owned());
        second.liveness = Some(target("inbound-2"));
        for joining in [second].into_iter().chain(from_jobs) {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                joining,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        assert_eq!(
            driver
                .calls()
                .iter()
                .filter_map(|call| match call {
                    DriverCall::Seen { target } => Some(target.as_str()),
                    DriverCall::Reply { .. }
                    | DriverCall::Typing { .. }
                    | DriverCall::Status { .. }
                    | DriverCall::Progress(_)
                    | DriverCall::Stream(_)
                    | DriverCall::Reaction { .. } => None,
                })
                .collect::<Vec<_>>(),
            [rendered_target(&target("inbound-2"))],
            "{transport}"
        );
        if transport == "discord" {
            driver
                .reaction_object()
                .expect("working reaction")
                .wait_for_calls(1)
                .await;
            assert!(driver.calls().iter().any(|call| matches!(call, DriverCall::Reaction { target: reaction_target, present: true } if reaction_target == &rendered_target(&target("inbound-1")))));
        } else {
            assert!(
                !driver
                    .calls()
                    .iter()
                    .any(|call| matches!(call, DriverCall::Reaction { .. }))
            );
        }
        model.release();
        running.await.expect("first turn finishes");
        if transport == "discord" {
            driver
                .reaction_object()
                .expect("working reaction")
                .wait_for_calls(2)
                .await;
            let calls = driver.calls();
            let first_target = rendered_target(&target("inbound-1"));
            let second_target = rendered_target(&target("inbound-2"));
            assert_eq!(
                calls
                    .iter()
                    .filter_map(|call| match call {
                        DriverCall::Reaction { target, present } =>
                            Some((target.as_str(), *present)),
                        DriverCall::Reply { .. }
                        | DriverCall::Typing { .. }
                        | DriverCall::Status { .. }
                        | DriverCall::Progress(_)
                        | DriverCall::Stream(_)
                        | DriverCall::Seen { .. } => None,
                    })
                    .collect::<Vec<_>>(),
                [
                    (first_target.as_str(), true),
                    (first_target.as_str(), false)
                ]
            );
            assert_eq!(calls.iter().filter(|call| matches!(call, DriverCall::Seen { target } if target == &second_target)).count(), 1, "working cleanup never clears seen");
            assert!(!calls.iter().any(|call| matches!(call, DriverCall::Reaction { target, .. } if target == &second_target)));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn unauthorized_work_never_publishes_liveness() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![ResponseEnvelope::capabilities(
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
        )],
    )
    .await;
    let driver = Arc::new(RecordingDriver::default().with_status().with_reaction());
    let runner = runner(broker, ModelScript::forbidden(), 4);
    let mut inbound = message("not authorized");
    inbound.liveness = Some(LivenessTarget::Discord {
        channel_id: "200000000000000001".to_owned(),
        message_id: "300000000000000002".to_owned(),
        conversation_id: inbound.conversation.key(),
    });

    run_session(
        runner,
        route(model_config()),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(
        driver.rendered(),
        [format!("reply:{UNAUTHORIZED_REPLY}")],
        "liveness begins only after the broker's fresh grant"
    );
}

#[tokio::test]
async fn waiting_and_running_use_native_indicators_without_posting_a_message() {
    use crate::progress::{
        ProgressInputs, ProgressPolicy, SignInputs, Terminal, Visibility, WaitingSign,
        producer_events,
    };
    use crate::session::SessionCancellation;
    use dekopon_agent::{ProgressEvent, ProgressSink as _};
    use dekopon_broker_protocol::ChatTransportKind;

    let api = spawn_http_mock(|path, _| {
        if path.ends_with("sendMessage") {
            json!({"ok":true,"result":{"message_id":9,"chat":{"id":42}}})
        } else {
            json!({"ok":true,"success":true,"result":true,"channel_id":"100","id":"101","messages":[{"id":"wamid.sent"}]})
        }
    });
    let wa = whatsapp_transport("wa", "127.0.0.1:0".parse().unwrap(), &api.base, "test");
    let events = producer_events("Looking", None, Some("probe")).await;
    let mut route = route(model_config());
    route.indicators.clear();
    for (driver, kind, target, reply, indicator) in [
        (
            slack(&api.base).driver(),
            ChatTransportKind::Slack,
            LivenessTarget::Slack {
                channel_id: "d0123abc".into(),
                thread_ts: "1700000000.000001".into(),
                message_ts: "1700000000.000001".into(),
                initiator_user_id: "U9XYZ".into(),
                initiator_team_id: "T0123ABC".into(),
                conversation_id: "d0123abc".into(),
            },
            ReplyTarget::Slack {
                channel: "d0123abc".into(),
                thread_ts: Some("1700000000.000001".into()),
            },
            "agents.sessions.setStatus",
        ),
        (
            discord(&api.base).driver(),
            ChatTransportKind::Discord,
            LivenessTarget::Discord {
                channel_id: "100".into(),
                message_id: "200".into(),
                conversation_id: "100".into(),
            },
            ReplyTarget::Discord {
                channel_id: "100".into(),
                reply_to: Some("200".into()),
            },
            "/typing",
        ),
        (
            telegram(&api.base).driver(),
            ChatTransportKind::Telegram,
            LivenessTarget::Telegram {
                chat_id: 42,
                message_thread_id: None,
                message_id: 7,
            },
            ReplyTarget::Telegram {
                chat_id: 42,
                reply_to: Some(7),
                message_thread_id: None,
            },
            "sendChatAction",
        ),
        (
            wa.driver(),
            ChatTransportKind::Whatsapp,
            LivenessTarget::WhatsApp {
                recipient: "1603".into(),
                inbound_message_id: "wamid.inbound".into(),
            },
            ReplyTarget::WhatsApp {
                recipient: "1603".into(),
            },
            "/messages",
        ),
    ] {
        let mut inbound = message("check");
        inbound.transport_kind = kind;
        inbound.liveness = Some(target.clone());
        inbound.reply = reply.clone();
        let wait_for = async |count| {
            tokio::time::timeout(Duration::from_secs(5), async {
                while api.calls.lock().len() < count {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("native activity");
        };
        api.calls.lock().clear();
        let (sign, shown) = WaitingSign::raise(Box::new(SignInputs::of(&route, &inbound).unwrap()));
        tokio::join!(shown.show(Arc::clone(&driver)), async {
            wait_for(1).await;
            sign.clear().await;
        });
        let waiting = api.calls();
        assert!(waiting[0].0.ends_with(indicator), "{waiting:?}");
        let (mut policy, sink) = ProgressPolicy::start(ProgressInputs {
            driver: Arc::clone(&driver),
            target: Some(target),
            reply,
            transport: inbound.transport.clone(),
            detail: ProgressDetail::Plain,
            settings: Default::default(),
            turn: Arc::default(),
            cancellation: SessionCancellation::new(),
            max_duration: None,
            visibility: Visibility::Normal,
            sign: None,
        });
        sink.emit(ProgressEvent::Started {
            agent: "tester".into(),
            max_steps: 8,
        });
        sink.emit(ProgressEvent::StepStarted {
            remark: None,
            doing: None,
            command: None,
        });
        for event in &events {
            sink.emit(event.clone());
        }
        sink.emit(ProgressEvent::Retrying {
            deadline: tokio::time::Instant::now() + Duration::from_secs(80),
        });
        wait_for(waiting.len() + 1).await;
        super::slack_removals::settle().await;
        step_clock(Duration::from_secs(21)).await;
        wait_for(waiting.len() + 2 + usize::from(driver.status_text().is_some())).await;
        policy.terminal(Terminal::Silent).await;
        let calls = api.calls();
        assert!(calls[waiting.len()].0.ends_with(indicator), "{calls:?}");
        check_activity(&calls, indicator, driver.as_ref());
        if driver.status_text().is_none() {
            let printed = super::slack_plan::note_script(
                inbound,
                driver,
                Default::default(),
                ProgressDetail::Plain,
                &["Looking"],
            )
            .await;
            assert_eq!(printed, format!("{}\n= 0", super::slack_plan::NOT_SHOWN));
        }
    }
}

fn check_activity(calls: &[(String, String)], indicator: &str, driver: &dyn ChatDriver) {
    for (path, body) in calls {
        assert!(
            path.ends_with(indicator) || path.ends_with("assistant.threads.setStatus"),
            "{calls:?}"
        );
        if path.ends_with("/messages") {
            assert!(body.contains("typing_indicator"), "{body}");
        }
    }
    if driver.status_text().is_some() {
        assert!(
            calls.iter().any(|(_, body)| body.contains("Looking")),
            "{calls:?}"
        );
        assert!(
            calls.iter().any(|(_, body)| body.contains("Retrying")),
            "{calls:?}"
        );
    }
}
