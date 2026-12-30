use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn queued_new_speaker_reconnects_for_its_own_grant_after_route_publication() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper")],
                Vec::new(),
                BTreeMap::new(),
            ),
            ResponseEnvelope::capabilities(Vec::new(), Vec::new(), BTreeMap::new()),
        ],
    )
    .await;
    let model = BlockedModel::new("old turn");
    let runner = runner_with(
        broker,
        Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
        4,
    );
    let driver = Arc::new(RecordingDriver::default());
    let old = route(model_config());
    let current = Arc::new(arc_swap::ArcSwap::from(Arc::new(old.clone())));
    let selected = Arc::clone(&current);
    let running = tokio::spawn(crate::session::run_session_resolving(
        Arc::clone(&runner),
        old.clone(),
        message("first"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        (String::new(), None, None),
        move |_, _queued| Some(((*selected.load_full()).clone(), String::new())),
    ));
    model.wait_until_entered().await;
    let queued = message_from("drn:tel:number::999", "next");
    let second = crate::session::run_session_resolving(
        runner,
        old.clone(),
        queued,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        (String::new(), None, None),
        move |_, _queued| None,
    );
    second.await;
    let mut new_route = old;
    new_route.steering = crate::config::Steering::Boundary;
    new_route.agent = "different-agent".parse().expect("valid new route agent");
    current.store(Arc::new(new_route));
    model.release();
    running
        .await
        .expect("old invocation and queued refusal finish");
    assert_eq!(
        driver.replies(),
        ["old turn", crate::session::UNAUTHORIZED_REPLY]
    );
    assert!(matches!(
        observed.try_recv(),
        Ok(RequestEnvelope {
            request: BrokerRequest::Capabilities { attestation: Some(attestation), .. },
            ..
        }) if attestation.agent.as_str() == "reviewer"
    ));
    assert!(matches!(
        observed.try_recv(),
        Ok(RequestEnvelope {
            request: BrokerRequest::Capabilities { attestation: Some(attestation), .. },
            ..
        }) if attestation.agent.as_str() == "different-agent"
    ));
    assert!(
        observed.try_recv().is_err(),
        "a refused grant starts no model or broker effect"
    );
}

#[tokio::test]
async fn gateway_publishes_its_change_beside_the_active_broker_generation() {
    use dekopon_broker_protocol::{
        BrokerRequest, BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;

    for (outcome, same_broker_digest, gateway_edit) in [
        (GenerationOutcome::Refused, false, true),
        (GenerationOutcome::Active, false, true),
        (GenerationOutcome::Active, true, true),
        (GenerationOutcome::Active, false, false),
        (GenerationOutcome::Active, true, false),
    ] {
        let observed = outcome == GenerationOutcome::Active;
        let published = observed && (gateway_edit || !same_broker_digest);
        let root = catalog_root();
        let mut document = document(root.path());
        document["routes"]["/fauxlack/dev/dm"]["steering"] = json!("abort");
        document["broker"]["serverUid"] = json!(crate::current_uid());
        let path = write_config(root.path(), &document);
        let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
        let initial = candidate.routes.route(&message("before")).unwrap().steering;
        let next_broker = if same_broker_digest { "b" } else { "a" }.repeat(64);
        let policy = dekopon_broker_protocol::gateway_control::ConfigFile::at_root(
            Path::new("policy.cedar"),
            b"// new",
        );
        let response = ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(dekopon_broker_protocol::Generation {
                files: vec![policy.clone()],
                people: Default::default(),
                digest: next_broker.clone(),
                outcome,
            }),
        };
        let mut broker = BrokerFixture::answering(root.path(), [response]);
        let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
        let mut gateway = reloading_gateway(runner, path.clone(), candidate, BTreeMap::new());
        if gateway_edit {
            document["routes"]["/fauxlack/dev/dm"]["steering"] = json!("boundary");
            document["stopWords"] = json!(["halt"]);
            write_config(root.path(), &document);
        }
        let prior_digest = gateway.digest_for_test();
        let (capture, _guard) = capture_spans();
        gateway.reconcile().await;
        assert_eq!(gateway.digest_for_test() != prior_digest, published);
        assert_eq!(
            gateway.generation_for_test().config.broker,
            observed.then_some(policy).into_iter().collect::<Vec<_>>()
        );
        let (selected, words) = gateway.snapshot_for_test(&message("after")).unwrap();
        assert_eq!(
            selected.steering == crate::config::Steering::Boundary,
            published && gateway_edit
        );
        assert_eq!(
            words.iter().any(|word| word == "halt"),
            published && gateway_edit
        );
        if !published {
            assert_eq!(
                gateway.route_for_test(&message("after")).unwrap().steering,
                initial
            );
            assert!(
                capture
                    .events_where("dekopon_gatewayd", &[("message", "gateway.reload.applied")])
                    .is_empty()
            );
        } else {
            let applied =
                capture.events_where("dekopon_gatewayd", &[("message", "gateway.reload.applied")]);
            assert_eq!(applied.len(), 1);
            assert_eq!(applied[0].field("generation.digest").unwrap().len(), 64);
            if gateway_edit {
                assert_eq!(applied[0].field("category.count"), Some("2"));
                assert_eq!(applied[0].field("categories"), Some("routes,stopWords"));
            }
        }
        assert!(matches!(
            broker.request().await.request,
            BrokerRequest::ObserveGeneration
        ));
        assert!(broker.recorded().is_empty(), "one question per reload");
    }
}

#[tokio::test(start_paused = true)]
async fn inbound_starts_while_reconcile_waits_for_broker_observe() {
    let root = catalog_root();
    let mut document = document(root.path());
    document["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &document);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let listener = UnixListener::bind(root.path().join("broker.sock")).unwrap();
    fs::set_permissions(
        root.path().join("broker.sock"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let (requests_tx, mut requests) = mpsc::channel(4);
    let broker_task = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let tx = requests_tx.clone();
            connections.spawn(async move {
                let mut stream = DescriptorStream::new(stream);
                let (request, _) = stream
                    .read_frame::<RequestEnvelope>(FrameLimits::default())
                    .await
                    .unwrap();
                tx.send(request.request).await.unwrap();
                std::future::pending::<()>().await;
            });
        }
    });
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut drivers: BTreeMap<String, Arc<dyn ChatDriver>> = BTreeMap::new();
    drivers.insert("dev".to_owned(), Arc::new(RecordingDriver::default()));
    let gateway = reloading_gateway(runner, path, candidate, drivers);
    let (tx, rx) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 2);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(gateway.serve(
        rx,
        async move {
            stopped.await.expect("shutdown sender stays alive");
        },
        Duration::from_secs(1),
    ));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), requests.recv()).await,
        Ok(Some(BrokerRequest::ObserveGeneration))
    ));
    tx.send(TransportEvent::Message(Box::new(message(
        "while broker is blocked",
    ))))
    .await
    .unwrap();
    assert!(
        matches!(
            tokio::time::timeout(Duration::from_secs(1), requests.recv()).await,
            Ok(Some(BrokerRequest::Capabilities { .. }))
        ),
        "routed inbound must reach broker while reload is blocked"
    );
    stop.send(()).unwrap();
    assert!(matches!(
        serving.await.unwrap(),
        crate::ServeOutcome::Shutdown
    ));
    broker_task.abort();
    broker_task.await.unwrap_err();
}

#[tokio::test]
async fn dispatched_message_starts_on_its_captured_generation_after_route_removal() {
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;
    let root = catalog_root();
    let mut document = document(root.path());
    document["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &document);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let mut broker = BrokerFixture::answering(
        root.path(),
        [ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
        }],
    );
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut drivers: BTreeMap<String, Arc<dyn ChatDriver>> = BTreeMap::new();
    drivers.insert("dev".to_owned(), Arc::new(RecordingDriver::default()));
    let mut gateway = reloading_gateway(runner, path.clone(), candidate, drivers);
    let dispatched = gateway.generation_for_test();
    document["routes"] = json!({"/fauxlack/dev/channel": document["routes"]["/fauxlack/dev/dm"]});
    write_config(root.path(), &document);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert!(gateway.route_for_test(&message("not routed now")).is_none());
    let mut sessions = tokio::task::JoinSet::new();
    gateway.start_with_generation_for_test(
        &mut sessions,
        &dispatched,
        message("already dispatched"),
    );
    assert!(
        matches!(
            broker.request().await.request,
            BrokerRequest::Capabilities { .. }
        ),
        "the message admitted on the captured route must start"
    );
    sessions.abort_all();
    while sessions.join_next().await.is_some() {}
}

#[tokio::test]
async fn yaml_mapping_key_order_does_not_publish_a_new_gateway_generation() {
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;

    let root = catalog_root();
    let catalog = root.path().join("dekopon.yaml");
    let mut document = document(root.path());
    document["broker"]["serverUid"] = json!(crate::current_uid());
    let path = root.path().join("gateway.yaml");
    fs::write(&path, serde_yaml::to_string(&document).unwrap()).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let broker_digest = "b".repeat(64);
    let mut broker = BrokerFixture::answering(
        root.path(),
        [ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(dekopon_broker_protocol::Generation {
                files: Vec::new(),
                people: Default::default(),
                digest: broker_digest.clone(),
                outcome: GenerationOutcome::Active,
            }),
        }],
    );
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = crate::gateway::Gateway::new(
        runner,
        Arc::new(candidate.routes.clone()),
        Arc::new(BTreeMap::new()),
        Arc::new(BTreeMap::new()),
        Arc::new(Vec::new()),
    )
    .with_reload(path.clone(), candidate, broker_digest)
    .unwrap();
    let before = gateway.digest_for_test();
    let original = gateway.generation_for_test();

    let mut config: serde_yaml::Value = serde_yaml::from_slice(&fs::read(&path).unwrap()).unwrap();
    let root_mapping = config.as_mapping_mut().unwrap();
    let version = root_mapping.remove("apiVersion").unwrap();
    root_mapping.insert("apiVersion".into(), version);
    let route = config["routes"]["/fauxlack/dev/dm"]
        .as_mapping_mut()
        .unwrap();
    let agent = route.remove("agent").unwrap();
    route.insert("agent".into(), agent);
    fs::write(&path, serde_yaml::to_string(&config).unwrap()).unwrap();

    let mut agent: serde_yaml::Value =
        serde_yaml::from_slice(&fs::read(&catalog).unwrap()).unwrap();
    let metadata = agent.as_mapping_mut().unwrap().remove("metadata").unwrap();
    agent
        .as_mapping_mut()
        .unwrap()
        .insert("metadata".into(), metadata);
    let spec = agent["spec"].as_mapping_mut().unwrap();
    let description = spec.remove("description").unwrap();
    spec.insert("description".into(), description);
    fs::write(&catalog, serde_yaml::to_string(&agent).unwrap()).unwrap();

    let (capture, _guard) = capture_spans();
    gateway.reconcile().await;
    let refreshed = gateway.generation_for_test();
    assert!(Arc::ptr_eq(&refreshed.routes, &original.routes));
    assert_eq!(
        refreshed.config.gateway,
        ["dekopon.yaml", "gateway.yaml"].map(|name| agent_spawn::git_file(root.path(), name))
    );
    assert_eq!(
        gateway.digest_for_test(),
        before,
        "mapping order is not effective config"
    );
    assert!(
        capture
            .events_where("dekopon_gatewayd", &[("message", "gateway.reload.applied")])
            .is_empty()
    );
    assert!(matches!(
        broker.request().await.request,
        BrokerRequest::ObserveGeneration
    ));
}

#[tokio::test]
async fn every_agent_in_one_catalog_file_is_served_and_reloaded() {
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;

    let root = catalog_root();
    let catalog = root.path().join("dekopon.yaml");
    let first = catalog_text(true, Some("reasoning"));
    let second = first.replace("name: reviewer", "name: second");
    fs::write(&catalog, format!("{first}---\n{second}")).unwrap();
    let mut document = document(root.path());
    document["broker"]["serverUid"] = json!(crate::current_uid());
    document["routes"]["/fauxlack/dev/dm"]["agent"] = json!("second");
    let path = write_config(root.path(), &document);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let unchanged = || ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
    };
    let mut broker = BrokerFixture::answering(root.path(), [unchanged(), unchanged()]);
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path, candidate, BTreeMap::new());
    let before = gateway.digest_for_test();

    fs::write(
        &catalog,
        format!("# both agents\n---\n{first}\n---\n# the second\n{second}---\n"),
    )
    .unwrap();
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_eq!(
        gateway.digest_for_test(),
        before,
        "comments and empty documents are not effective config"
    );

    let edited = second.replace("Answer briefly", "Answer at length");
    fs::write(&catalog, format!("{first}---\n{edited}")).unwrap();
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_ne!(gateway.digest_for_test(), before);
    assert_eq!(
        gateway
            .route_for_test(&message("next turn"))
            .unwrap()
            .instructions
            .as_deref(),
        Some("Answer at length and never claim authority.")
    );
}

#[tokio::test]
async fn an_undecodable_catalog_file_is_named() {
    let root = catalog_root();
    let mut document = document(root.path());
    document["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &document);
    let (mut candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let catalog = candidate.config.catalog_path.clone();
    candidate
        .sources
        .catalog
        .0
        .insert(catalog.clone(), b"kind: Agent\n---\nkind: [".to_vec());
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let refused = crate::gateway::Gateway::new(
        runner,
        Arc::new(candidate.routes.clone()),
        Arc::new(BTreeMap::new()),
        Arc::new(BTreeMap::new()),
        Arc::new(Vec::new()),
    )
    .with_reload(path, candidate, "b".repeat(64));
    assert!(matches!(
        refused,
        Err(ConfigError::DecodeCatalog { path, .. }) if path == catalog
    ));
}

#[tokio::test]
async fn each_daemon_applies_its_own_half_while_the_other_refuses_a_bad_edit() {
    use dekopon_broker_protocol::{
        Attestation, BrokerClient, InvocationOutcome, InvocationRequest, InvokeAssets, Streams,
    };

    const GRANTED: &str = r#"
        @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("upper") permit(principal, action == Dekopon::Action::"cli-probe.upper", resource);
    "#;
    let (prompt, _) = GRANTED.split_at(GRANTED.find("@id(\"upper\")").unwrap());

    let root = catalog_root();
    let broker_root = temporary();
    let policy = broker_root.path().join("policies.cedar");
    let (capture, _guard) = capture_spans();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, task) = start_chat_broker(
        broker_root.path(),
        prompt,
        json!({
            "providers": [private_provider(broker_root.path(), "cli-probe-provider.wasm")],
            "principals": {"alice": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]}},
            "capabilities": {"cli-probe": {"constraints": {"timeoutMs": 30_000},
                "capabilities": {"cli-probe.upper": {}}}}
        }),
        stopped,
    )
    .await;
    let client = BrokerClient::new(&broker.socket_path, broker.server_uid, broker.frame).unwrap();
    let call = async |id: &str| {
        let (stdout, _reader) = std::os::unix::net::UnixStream::pair().unwrap();
        client
            .invoke(
                Some(Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(
                        "drn:slack:user:t0123abc:u9xyz".parse().unwrap(),
                    )
                    .unwrap(),
                    "reviewer".parse().unwrap(),
                )),
                InvocationRequest {
                    id: id.parse().unwrap(),
                    capability: "cli-probe.upper".parse().unwrap(),
                    trace_parent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
                        .parse()
                        .unwrap(),
                    memory: None,
                    secret_use: None,
                    input: json!({"text": "hello", "piped": false}),
                },
                InvokeAssets {
                    streams: Some(Streams {
                        stdin: None,
                        stdout: stdout.into(),
                    }),
                    ..Default::default()
                },
                async |_upcall| unreachable!(),
            )
            .await
            .unwrap()
            .result
            .outcome
    };
    let count =
        |target: &str, event: &str| capture.events_where(target, &[("message", event)]).len();

    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(broker.server_uid);
    config["broker"]["socketPath"] = json!(broker.socket_path);
    let path = write_config(root.path(), &config);
    let (candidate, prepared) = crate::boot_candidate(&path).await.unwrap();
    let active = client.observe_generation().await.unwrap();
    let runner = runner(broker, ModelScript::forbidden(), 4);
    let inspect =
        || crate::control::tests::inspect_config(root.path(), prepared.generation.clone());
    let mut gateway = crate::gateway::Gateway::serving(
        runner,
        prepared.generation.clone(),
        Arc::default(),
        Arc::default(),
    )
    .with_reload(path, candidate, active.digest.clone())
    .unwrap();
    let steering = |gateway: &crate::gateway::Gateway| {
        gateway.route_for_test(&message("now")).unwrap().steering
    };

    config["routes"]["/fauxlack/dev/dm"]["steering"] = json!("boundary");
    write_config(root.path(), &config);
    publish_file(&policy, b"permit(principal, action, resource");
    tokio::time::timeout(Duration::from_secs(20), async {
        while count("dekopon_brokerd", "broker.reload.refused") == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the broker refuses its bad half");
    gateway.reconcile().await;
    assert_eq!(steering(&gateway), crate::config::Steering::Boundary);
    assert_eq!(count("dekopon_gatewayd", "gateway.reload.applied"), 1);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(count("dekopon_brokerd", "broker.reload.refused"), 1);
    assert_eq!(
        client.observe_generation().await.unwrap().digest,
        active.digest
    );
    assert_eq!(call("before-repair").await, InvocationOutcome::Denied);

    publish_file(&policy, GRANTED.as_bytes());
    let granted = broker_polled(&client, |observed| observed.digest != active.digest).await;
    assert_eq!(call("after-repair").await, InvocationOutcome::Succeeded);
    gateway.reconcile().await;
    let held = gateway.digest_for_test();
    let applied = count("dekopon_gatewayd", "gateway.reload.applied");
    let mut expected = inspect().await;
    assert_eq!(expected.broker, granted.files);

    config["routes"]["/fauxlack/dev/dm"]["agent"] = json!("unknown-agent");
    write_config(root.path(), &config);
    gateway.reconcile().await;
    assert_eq!(count("dekopon_gatewayd", "gateway.reload.refused"), 1);
    assert_eq!(inspect().await, expected);

    publish_file(&policy, prompt.as_bytes());
    let observed = broker_polled(&client, |observed| observed.digest != granted.digest).await;
    assert_ne!(observed.files, expected.broker);
    expected.broker = observed.files;
    for _ in 0..2 {
        gateway.reconcile().await;
        assert_eq!(inspect().await, expected);
        assert_eq!(count("dekopon_gatewayd", "gateway.reload.recovered"), 0);
    }
    assert_eq!(count("dekopon_gatewayd", "gateway.reload.refused"), 1);
    assert_eq!(count("dekopon_gatewayd", "gateway.reload.applied"), applied);
    assert_eq!(gateway.digest_for_test(), held);
    assert_eq!(steering(&gateway), crate::config::Steering::Boundary);
    assert_eq!(call("grant-removed").await, InvocationOutcome::Denied);

    config["routes"]["/fauxlack/dev/dm"]["agent"] = json!("reviewer");
    write_config(root.path(), &config);
    gateway.reconcile().await;
    assert_ne!(gateway.digest_for_test(), held);
    assert_eq!(inspect().await, expected);
    assert_eq!(count("dekopon_gatewayd", "gateway.reload.recovered"), 1);

    stop.send(()).unwrap();
    task.await.unwrap();
}
