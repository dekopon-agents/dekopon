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
async fn gateway_publishes_only_after_broker_confirms_the_prepared_generation() {
    use dekopon_broker_protocol::{
        BrokerRequest, BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;

    for (preparation, confirmation, published, same_broker_digest, gateway_edit) in [
        (
            GenerationOutcome::Prepared,
            GenerationOutcome::Refused,
            false,
            false,
            true,
        ),
        (
            GenerationOutcome::Prepared,
            GenerationOutcome::Applied,
            true,
            false,
            true,
        ),
        (
            GenerationOutcome::Prepared,
            GenerationOutcome::Applied,
            true,
            true,
            true,
        ),
        (
            GenerationOutcome::Prepared,
            GenerationOutcome::Applied,
            true,
            false,
            false,
        ),
        (
            GenerationOutcome::Prepared,
            GenerationOutcome::Applied,
            false,
            true,
            false,
        ),
        (
            GenerationOutcome::Active,
            GenerationOutcome::Refused,
            true,
            true,
            true,
        ),
        (
            GenerationOutcome::Active,
            GenerationOutcome::Refused,
            false,
            true,
            false,
        ),
    ] {
        let root = catalog_root();
        let mut document = document(root.path());
        document["routes"][0]["steering"] = json!("abort");
        document["broker"]["serverUid"] = json!(crate::current_uid());
        let path = write_config(root.path(), &document);
        let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
        let initial = candidate.routes.route(&message("before")).unwrap().steering;
        let next_broker = if same_broker_digest { "b" } else { "a" }.repeat(64);
        let policy = dekopon_broker_protocol::gateway_control::ConfigFile::at_root(
            Path::new("policy.cedar"),
            b"// new",
        );
        let response = |outcome| ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(dekopon_broker_protocol::Generation {
                files: vec![policy.clone()],
                digest: next_broker.clone(),
                outcome,
            }),
        };
        let mut broker =
            BrokerFixture::answering(root.path(), [response(preparation), response(confirmation)]);
        let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
        let mut gateway = reloading_gateway(runner, path.clone(), candidate, BTreeMap::new());
        if gateway_edit {
            document["routes"][0]["steering"] = json!("boundary");
            document["stopWords"] = json!(["halt"]);
            write_config(root.path(), &document);
        }
        let prior_digest = gateway.digest_for_test();
        let (capture, _guard) = capture_spans();
        gateway.reconcile().await;
        assert_eq!(
            gateway.digest_for_test() != prior_digest,
            published && (gateway_edit || !same_broker_digest)
        );
        let confirmed =
            confirmation == GenerationOutcome::Applied || preparation == GenerationOutcome::Active;
        assert_eq!(
            gateway.generation_for_test().config.broker,
            confirmed.then_some(policy).into_iter().collect::<Vec<_>>()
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
                    .events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")])
                    .is_empty()
            );
        } else {
            let applied =
                capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")]);
            assert_eq!(applied.len(), 1);
            assert_eq!(applied[0].field("generation.digest").unwrap().len(), 64);
            if gateway_edit {
                assert_eq!(applied[0].field("category.count"), Some("2"));
                assert_eq!(applied[0].field("categories"), Some("routes,stopWords"));
            }
        }
        assert!(matches!(
            broker.request().await.request,
            BrokerRequest::PrepareGeneration { .. }
        ));
        if preparation == GenerationOutcome::Prepared {
            assert!(matches!(
                broker.request().await.request,
                BrokerRequest::CommitGeneration { .. }
            ));
        } else {
            assert!(broker.recorded().is_empty(), "Active is not committed");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn inbound_starts_while_reconcile_waits_for_broker_prepare() {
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
        crate::collection::Collector::new(&[], 4),
    ));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), requests.recv()).await,
        Ok(Some(BrokerRequest::PrepareGeneration { .. }))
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
    document["routes"][0]["conversation"]["kind"] = json!(["channel"]);
    write_config(root.path(), &document);
    reconcile_to_prepare(&mut gateway, &mut broker).await;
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
async fn refused_broker_digest_is_adopted_for_next_prepare_and_publication() {
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;

    let root = catalog_root();
    let mut document = document(root.path());
    document["routes"][0]["steering"] = json!("abort");
    document["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &document);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let old = "b".repeat(64);
    let current = "c".repeat(64);
    let response = |outcome| ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::Generation(dekopon_broker_protocol::Generation {
            files: Vec::new(),
            digest: current.clone(),
            outcome,
        }),
    };
    let mut broker = BrokerFixture::answering(
        root.path(),
        [
            response(GenerationOutcome::Refused),
            response(GenerationOutcome::Active),
        ],
    );
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = crate::gateway::Gateway::new(
        runner,
        Arc::new(candidate.routes.clone()),
        Arc::new(BTreeMap::new()),
        Arc::new(BTreeMap::new()),
        Arc::new(Vec::new()),
    )
    .with_reload(path.clone(), candidate, old.clone())
    .unwrap();
    let prior = gateway.digest_for_test();
    document["routes"][0]["steering"] = json!("boundary");
    write_config(root.path(), &document);
    let (capture, _guard) = capture_spans();
    gateway.reconcile().await;
    assert!(
        matches!(broker.request().await.request, BrokerRequest::PrepareGeneration { digest } if digest == old)
    );
    assert_eq!(
        gateway.digest_for_test(),
        prior,
        "refusal is not publication"
    );
    gateway.reconcile().await;
    assert!(
        matches!(broker.request().await.request, BrokerRequest::PrepareGeneration { digest } if digest == current)
    );
    assert!(broker.recorded().is_empty(), "Active needs no commit");
    assert_eq!(gateway.broker_digest_for_test(), current);
    assert_ne!(gateway.digest_for_test(), prior);
    assert_eq!(
        gateway.route_for_test(&message("new")).unwrap().steering,
        crate::config::Steering::Boundary
    );
    assert_eq!(
        capture
            .events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")])
            .len(),
        1
    );
}

#[tokio::test]
async fn yaml_mapping_key_order_does_not_publish_a_new_gateway_generation() {
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;

    let root = temporary();
    let catalog = root.path().join("dekopon.yaml");
    fs::write(&catalog, catalog_text(true, Some("reasoning"))).unwrap();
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
    let route = config["routes"][0].as_mapping_mut().unwrap();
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
            .events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")])
            .is_empty()
    );
    assert!(matches!(
        broker.request().await.request,
        BrokerRequest::PrepareGeneration { .. }
    ));
    assert!(
        broker.recorded().is_empty(),
        "unchanged broker response needs no commit"
    );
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
    document["routes"][0]["agent"] = json!("second");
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
    reconcile_to_prepare(&mut gateway, &mut broker).await;
    assert_eq!(
        gateway.digest_for_test(),
        before,
        "comments and empty documents are not effective config"
    );

    let edited = second.replace("Answer briefly", "Answer at length");
    fs::write(&catalog, format!("{first}---\n{edited}")).unwrap();
    reconcile_to_prepare(&mut gateway, &mut broker).await;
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
async fn a_lost_commit_confirmation_requires_observation_before_gateway_publication() {
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;

    let root = catalog_root();
    let mut document = document(root.path());
    document["routes"][0]["steering"] = json!("abort");
    document["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &document);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let policy = |bytes: &[u8]| {
        dekopon_broker_protocol::gateway_control::ConfigFile::at_root(
            Path::new("rules.cedar"),
            bytes,
        )
    };
    let mut sequence = 0;
    let mut broker = BrokerFixture::scripted(root.path(), move |_, _| {
        sequence += 1;
        let response = match sequence {
            1 => BrokerResponse::Generation(dekopon_broker_protocol::Generation {
                files: vec![policy(b"prepared")],
                digest: "a".repeat(64),
                outcome: GenerationOutcome::Prepared,
            }),
            2 => BrokerResponse::Error {
                code: dekopon_broker_protocol::ERROR_BROKER_UNAVAILABLE.into(),
                message: "unavailable".into(),
            },
            3 => BrokerResponse::Error {
                code: "private-code".into(),
                message: "unavailable".into(),
            },
            4 => BrokerResponse::Generation(dekopon_broker_protocol::Generation {
                files: vec![policy(b"aborted")],
                digest: "a".repeat(64),
                outcome: GenerationOutcome::Aborted,
            }),
            _ => BrokerResponse::Generation(dekopon_broker_protocol::Generation {
                files: vec![policy(b"active")],
                digest: "a".repeat(64),
                outcome: GenerationOutcome::Active,
            }),
        };
        Some((
            ResponseEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                response,
            },
            Vec::new(),
        ))
    });
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path.clone(), candidate, BTreeMap::new());
    document["routes"][0]["steering"] = json!("boundary");
    write_config(root.path(), &document);
    let (capture, _guard) = capture_spans();
    gateway.reconcile().await;
    assert!(gateway.generation_for_test().config.broker.is_empty());
    assert_eq!(
        gateway
            .route_for_test(&message("still old"))
            .unwrap()
            .steering,
        crate::config::Steering::Abort
    );
    assert!(
        capture
            .events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")])
            .is_empty()
    );
    assert!(matches!(
        broker.request().await.request,
        BrokerRequest::PrepareGeneration { .. }
    ));
    assert!(matches!(
        broker.request().await.request,
        BrokerRequest::CommitGeneration { .. }
    ));
    assert!(matches!(
        broker.request().await.request,
        BrokerRequest::ObserveGeneration
    ));
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].field("cause"), Some("broker-unavailable"));
    assert_eq!(refused[0].field("observation"), Some("remote-error"));
    assert!(!capture.events_text().contains("private-code"));
    gateway.reconcile().await;
    assert!(gateway.generation_for_test().config.broker.is_empty());
    assert!(matches!(
        broker.request().await.request,
        BrokerRequest::ObserveGeneration
    ));
    let failed = capture.events_where(
        "dekopon_gatewayd",
        &[("event", "gateway_reload_monitor_failed")],
    );
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].field("cause"), Some("aborted"));
    gateway.reconcile().await;
    assert_eq!(
        gateway.generation_for_test().config.broker,
        [policy(b"active")]
    );
    assert_eq!(
        gateway
            .route_for_test(&message("confirmed later"))
            .unwrap()
            .steering,
        crate::config::Steering::Boundary
    );
    assert_eq!(
        capture
            .events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")])
            .len(),
        1
    );
    assert!(matches!(
        broker.request().await.request,
        BrokerRequest::ObserveGeneration
    ));
}
