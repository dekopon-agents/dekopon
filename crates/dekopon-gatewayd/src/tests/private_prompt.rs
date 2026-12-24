use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn an_owned_slack_dm_uses_the_saved_progress_detail_and_the_authored_reset() {
    let directory = temporary();
    let store = crate::store::DurableStore::acquire(
        &crate::store::DurableSettings {
            path: directory.path().join("settings.sqlite"),
            sync: crate::store::SyncMode::Normal,
        },
        &crate::store::LegacyInputs::default(),
    )
    .unwrap()
    .store;
    let owner = "alice".parse().unwrap();
    let agent = "reviewer".parse().unwrap();
    let answer = "Here is the answer.";
    for (patch, shows_progress) in [
        (json!({"set": {"progressDetail": "off"}}), false),
        (json!({"reset": ["progressDetail"]}), true),
    ] {
        let patch = serde_json::from_value(patch).unwrap();
        store.patch_settings(&owner, &agent, patch).unwrap();

        let socket = spawn_socket_mock(vec![events_envelope(
            "envelope-1",
            direct_message("u9xyz", "1700000000.000001", "handle this"),
        )]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack_with(
            &http.base,
            SlackExperience::Agent,
            LivenessConfig {
                mode: Some(LivenessMode::Native),
                ..LivenessConfig::default()
            },
        );
        transport.connect().await.unwrap();
        let message = next_message(&mut transport).await;
        let driver = transport.driver();
        let broker_directory = temporary();
        let (broker, _observed) =
            stub_broker(broker_directory.path(), principal_listings(&["alice"])).await;
        let model = BlockedModel::new(answer);
        let mut runner = Arc::into_inner(runner_with(
            broker,
            Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
            4,
        ))
        .expect("one fixture runner owner");
        runner.durable = Some(Arc::clone(&store));
        let mut route = route(model_config());
        let liveness = ResolvedLiveness {
            settings: LivenessSettings {
                status: crate::config::IndicatorSurface::Off,
                stream: false,
                ..route.indicators[&ConversationKind::DirectMessage].settings
            },
            keep_alive: KeepAlive {
                at: vec![Duration::from_millis(10)],
                every: Duration::from_secs(60),
                max: 1,
            },
            ..ResolvedLiveness::default()
        };
        route
            .indicators
            .insert(ConversationKind::DirectMessage, Arc::new(liveness));
        let session = tokio::spawn(run_session(Arc::new(runner), route, message, driver));
        model.wait_until_entered().await;

        if shows_progress {
            tokio::time::timeout(Duration::from_secs(5), async {
                while http
                    .calls()
                    .iter()
                    .all(|(path, _)| path != "/api/chat.postMessage")
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("authored progress reaches Slack");
        } else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                http.calls()
                    .iter()
                    .all(|(path, _)| path != "/api/chat.postMessage")
            );
        }

        model.release();
        session.await.unwrap();
        let posts = http
            .calls()
            .into_iter()
            .filter(|(path, _)| path == "/api/chat.postMessage")
            .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
            .collect::<Vec<_>>();
        if shows_progress {
            assert!(posts.iter().any(|body| body["text"] != answer));
        } else {
            assert_eq!(posts.len(), 1);
            assert_eq!(posts[0]["text"], answer);
        }
    }
}

fn as_wake(message: &mut InboundMessage) {
    message.message_id = MessageId::Wake {
        id: dekopon_agent::wake::WakeId(1),
        notice: "scheduled".into(),
        origin: crate::wake::WakeOrigin::Scheduled,
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
    };
}

fn as_job(message: &mut InboundMessage) {
    message.message_id = MessageId::Job {
        withdrawn: dekopon_process::CancelSignal::never(),
        origin: crate::session::JobOrigin::live(&journal_route(), message),
        receipt: None,
        id: dekopon_process::JobId::new(1),
        agent: "reviewer".parse().unwrap(),
        ended: SystemTime::now(),
    };
}

fn as_local(message: &mut InboundMessage) {
    message.transport_kind = dekopon_broker_protocol::ChatTransportKind::Local;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_private_prompt_override_reaches_only_its_owners_next_slack_dm() {
    const AUTHORED: &str = "Use the authored instructions.";
    const UPDATED: &str = "Use the current authored instructions.";
    const PRIVATE: &str = "Use this private instruction.";
    let directory = temporary();
    let options = crate::store::DurableSettings {
        path: directory.path().join("settings.sqlite"),
        sync: crate::store::SyncMode::Normal,
    };
    let open_store = || {
        crate::store::DurableStore::acquire(&options, &crate::store::LegacyInputs::default())
            .unwrap()
            .store
    };
    let owner = "alice".parse().unwrap();
    let agent = "reviewer".parse().unwrap();
    let patch = |store: &crate::store::DurableStore, value| {
        store
            .patch_settings(&owner, &agent, serde_json::from_value(value).unwrap())
            .unwrap()
    };
    {
        let store = open_store();
        patch(&store, json!({"set": {"promptInstructions": PRIVATE}}));
    }
    let store = open_store();

    let (broker, _) = host_action_responses(
        directory.path(),
        principal_listings(&[
            "alice", "alice", "alice", "alice", "bob", "alice", "alice", "alice", "alice", "alice",
            "alice", "alice",
        ]),
        &[crate::wake::DELIVER_WAKE_CAPABILITY],
    )
    .await;
    let models = ModelScript::new((0..12).map(|_| answer("Done.")));
    let driver = Arc::new(RecordingDriver::default());
    let mut runner = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
    runner.durable = Some(Arc::clone(&store));
    let runner = Arc::new(runner);
    let mut route = route(model_config());
    route.instructions = Some(AUTHORED.to_owned());
    route.private_prompt_overrides = true;
    route.thread_models = Arc::new(BTreeMap::from([(
        route.model.name().to_owned(),
        Arc::clone(&route.model),
    )]));
    let [native, wake, job, local]: [fn(&mut InboundMessage); 4] =
        [|_| {}, as_wake, as_job, as_local];

    let (dm, group, thread) = (
        Some(ConversationKind::DirectMessage),
        Some(ConversationKind::GroupDirectMessage),
        None,
    );
    let cases = [
        ("u9xyz", dm, "reviewer", native, Some(PRIVATE), AUTHORED),
        ("u9xyz", dm, "reviewer", wake, Some(AUTHORED), PRIVATE),
        ("u9xyz", dm, "reviewer", job, Some(AUTHORED), PRIVATE),
        ("u9xyz", dm, "reviewer", local, Some(AUTHORED), PRIVATE),
        ("u7abc", dm, "reviewer", native, Some(AUTHORED), PRIVATE),
        ("u9xyz", thread, "reviewer", native, Some(AUTHORED), PRIVATE),
        ("u9xyz", group, "reviewer", native, Some(AUTHORED), PRIVATE),
        ("u9xyz", dm, "writer", native, Some(AUTHORED), PRIVATE),
        ("u9xyz", dm, "reviewer", native, Some(PRIVATE), AUTHORED),
        ("u9xyz", dm, "reviewer", native, None, AUTHORED),
        ("u9xyz", dm, "reviewer", native, Some(UPDATED), PRIVATE),
        ("u9xyz", dm, "reviewer", native, Some(UPDATED), PRIVATE),
    ];
    for (index, (user, kind, bound, shape, expected, excluded)) in cases.into_iter().enumerate() {
        match index {
            8 => {
                let value = json!({"set":{"promptInstructions":false,"progressDetail":"off"}});
                assert!(serde_json::from_value::<crate::settings::Patch>(value).is_err());
                assert!(
                    store
                        .settings(&owner, &agent)
                        .unwrap()
                        .progress_detail()
                        .is_none()
                );
            }
            9 => {
                patch(&store, json!({"set": {"promptInstructions":""}}));
            }
            10 => {
                route.instructions = Some(UPDATED.to_owned());
                patch(&store, json!({"reset": ["promptInstructions"]}));
            }
            11 => {
                store
                    .hold_for_test()
                    .execute(
                        "INSERT INTO personal_settings VALUES ('alice','reviewer',?1)",
                        [r#"{"promptInstructions":true}"#],
                    )
                    .unwrap();
            }
            _ => {}
        }
        let mut message = owned_slack_message("Handle this.", false);
        message.subject = dekopon_core::AttestedSubject::one(
            format!("drn:slack:user:t0123abc:{user}").parse().unwrap(),
        )
        .unwrap();
        if let Some(kind) = kind {
            message.conversation.kind = kind;
            message.conversation.id = format!(
                "{}0123abc",
                if kind == ConversationKind::DirectMessage {
                    "d"
                } else {
                    "g"
                }
            );
            message.reply = ReplyTarget::Slack {
                channel: message.conversation.id.clone(),
                thread_ts: message.conversation.thread.clone(),
            };
            message.thread_continuation = None;
        }
        shape(&mut message);
        let mut bound_route = route.clone();
        bound_route.agent = bound.parse().unwrap();
        run_session(
            Arc::clone(&runner),
            bound_route,
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        let prompt = models.prompt(index);
        let (role, content) = &prompt[0];
        if let Some(expected) = expected {
            assert_eq!(role, "system");
            assert!(content.contains(expected), "request {index}: {content}");
        }
        assert!(
            prompt
                .iter()
                .all(|(_, content)| !content.contains(excluded)),
            "request {index}: {prompt:?}"
        );
    }
    let pins: i64 = store
        .hold_for_test()
        .query_row("SELECT count(*) FROM private_thread_models", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(pins, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_private_prompt_switch_follows_the_generation_that_admitted_each_turn() {
    use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
    use dekopon_test_support::BrokerFixture;
    const AUTHORED: &str = "Answer briefly and never claim authority.";
    const PRIVATE: &str = "Use this private instruction.";
    let root = catalog_root();
    let mut document = document(root.path());
    document["broker"]["serverUid"] = json!(crate::current_uid());
    document["routes"][0]["memory"] = json!({"mode": "persistent"});
    let path = write_config(root.path(), &document);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let _broker = BrokerFixture::scripted(root.path(), |request, _| {
        let response = if matches!(request.request, BrokerRequest::ObserveGeneration) {
            ResponseEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
            }
        } else {
            principal_listings(&["alice"]).remove(0)
        };
        Some((response, Vec::new()))
    });
    let store = crate::store::DurableStore::acquire(
        &crate::store::DurableSettings {
            path: root.path().join("settings.sqlite"),
            sync: crate::store::SyncMode::Normal,
        },
        &crate::store::LegacyInputs::default(),
    )
    .unwrap()
    .store;
    store
        .patch_settings(
            &"alice".parse().unwrap(),
            &"reviewer".parse().unwrap(),
            serde_json::from_value(json!({"set": {"promptInstructions": PRIVATE}})).unwrap(),
        )
        .unwrap();
    let saved_row = || -> String {
        store
            .hold_for_test()
            .query_row("SELECT overrides FROM personal_settings", [], |row| {
                row.get(0)
            })
            .unwrap()
    };
    let saved = saved_row();
    let models = ModelScript::new((0..4).map(|_| answer("Done.")));
    let mut runner = Arc::into_inner(runner(
        candidate.config.broker.clone(),
        Arc::clone(&models),
        4,
    ))
    .unwrap();
    runner.durable = Some(Arc::clone(&store));
    let mut drivers: BTreeMap<String, Arc<dyn ChatDriver>> = BTreeMap::new();
    drivers.insert("dev".to_owned(), Arc::new(RecordingDriver::default()));
    let mut gateway = reloading_gateway(Arc::new(runner), path.clone(), candidate, drivers);
    let dm = |ts: &str, text: &str| {
        let mut message = owned_slack_message(text, false);
        message.transport = "dev".to_owned();
        message.message_id = MessageId::Native(ts.to_owned());
        message.conversation.kind = ConversationKind::DirectMessage;
        message.conversation.id = "d0123abc".to_owned();
        message.conversation.thread = None;
        message.reply = ReplyTarget::Slack {
            channel: "d0123abc".to_owned(),
            thread_ts: None,
        };
        message.thread_continuation = None;
        message
    };
    let mut sessions = tokio::task::JoinSet::new();
    gateway.start_with_generation_for_test(
        &mut sessions,
        &gateway.generation_for_test(),
        dm("1700000000.000010", "first question"),
    );
    while sessions.join_next().await.is_some() {}

    let (locked, held) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = {
        let store = Arc::clone(&store);
        std::thread::spawn(move || {
            let _guard = store.hold_for_test();
            locked.send(()).unwrap();
            released.recv().unwrap();
        })
    };
    held.recv().unwrap();
    gateway.start_with_generation_for_test(
        &mut sessions,
        &gateway.generation_for_test(),
        dm("1700000000.000020", "second question"),
    );
    document["privatePromptOverrides"] = json!(true);
    write_config(root.path(), &document);
    gateway.reconcile().await;
    assert_eq!(models.requests(), 1);
    assert!(
        gateway
            .route_for_test(&dm("1700000000.000020", "probe"))
            .unwrap()
            .private_prompt_overrides
    );
    release.send(()).unwrap();
    holder.join().unwrap();
    while sessions.join_next().await.is_some() {}

    gateway.start_with_generation_for_test(
        &mut sessions,
        &gateway.generation_for_test(),
        dm("1700000000.000030", "third question"),
    );
    while sessions.join_next().await.is_some() {}
    document["privatePromptOverrides"] = json!(false);
    write_config(root.path(), &document);
    gateway.reconcile().await;
    gateway.start_with_generation_for_test(
        &mut sessions,
        &gateway.generation_for_test(),
        dm("1700000000.000040", "fourth question"),
    );
    while sessions.join_next().await.is_some() {}

    for (index, expected, excluded) in [
        (0, AUTHORED, PRIVATE),
        (1, AUTHORED, PRIVATE),
        (2, PRIVATE, AUTHORED),
        (3, AUTHORED, PRIVATE),
    ] {
        let prompt = models.prompt(index);
        let (role, system) = &prompt[0];
        assert_eq!(role, "system");
        assert!(system.contains(expected), "request {index}: {system}");
        assert!(!system.contains(excluded), "request {index}: {system}");
        if index > 0 {
            assert!(
                prompt
                    .iter()
                    .any(|(role, content)| role == "user" && content.contains("first question")),
                "request {index} lost the history: {prompt:?}"
            );
        }
    }
    assert_eq!(saved_row(), saved);
}
