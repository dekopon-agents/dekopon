use super::*;

#[tokio::test]
async fn token_limit_reloads_preserve_spending_and_in_flight_calls() {
    use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
    use dekopon_model_token_governor::{
        Call, Estimate, ModelUsage, NotAdmitted, Outcome, Tokens, UnixMillis, Via,
    };
    use dekopon_test_support::BrokerFixture;

    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    let meters = |limit: u64| {
        json!([
            {"kind":"fixed", "limit":limit, "period":"1d"},
            {"kind":"rolling", "limit":limit, "period":"5h"},
            {"kind":"session", "limit":limit, "length":"2h"},
            {"kind":"credit", "capacity":limit, "refill":limit, "per":"1h", "initial":"full"}
        ])
    };
    config["metering"]["budgets"]["reviewer"]["meters"] = meters(100);
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let mut broker = BrokerFixture::answering(
        root.path(),
        [
            GenerationOutcome::Refused,
            GenerationOutcome::Active,
            GenerationOutcome::Active,
        ]
        .map(|outcome| ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(broker_generation(outcome)),
        }),
    );
    let mut runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let metering = Arc::new(crate::metering::build(
        &candidate.config.metering,
        Arc::new(|| UnixMillis(0)),
    ));
    Arc::get_mut(&mut runner).unwrap().metering = Arc::clone(&metering);
    let mut gateway = reloading_gateway(runner, path.clone(), candidate, BTreeMap::new());
    let call = Call {
        agent: "reviewer".parse().unwrap(),
        model: "local-qwen".into(),
        backend: "openai-compatible",
        effort: None,
        via: Via::Agent,
    };
    let admit = |n| {
        metering.admit(
            call.clone(),
            Estimate {
                input: Tokens(n),
                output_reserve: Tokens(0),
            },
        )
    };
    let remaining = |n| match admit(n) {
        Err(NotAdmitted::OverBudget(refusal)) => refusal.remaining,
        Err(NotAdmitted::Unsaved(unsaved)) => panic!("{unsaved}"),
        Ok(_) => panic!("{n} tokens fit"),
    };
    let balances = || {
        metering
            .statuses(&call.agent)
            .unwrap()
            .into_iter()
            .map(|(_, status)| (status.limit.0, status.used.0))
            .collect::<Vec<_>>()
    };
    let first = admit(80).unwrap();
    first.observe_usage(ModelUsage {
        input_tokens: Some(80),
        output_tokens: Some(30),
        ..Default::default()
    });
    first.settle(Outcome::Succeeded);
    assert_eq!(remaining(20), -10);

    config["metering"]["budgets"]["reviewer"]["meters"] = meters(150);
    write_config(root.path(), &config);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_eq!(balances(), [(100, 110); 4]);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    let held = admit(30).unwrap();
    assert_eq!(balances(), [(150, 110); 4]);
    assert_eq!(remaining(20), 10);

    let digest = gateway.digest_for_test();
    fs::write(&path, "metering: [").unwrap();
    gateway.reconcile().await;
    assert_eq!(gateway.digest_for_test(), digest);
    assert_eq!(balances(), [(150, 110); 4]);
    assert!(broker.recorded().is_empty());

    config["metering"]["budgets"]["reviewer"]["meters"] = meters(100);
    write_config(root.path(), &config);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_eq!(remaining(20), -40);
    held.observe_usage(ModelUsage {
        input_tokens: Some(15),
        ..Default::default()
    });
    held.settle(Outcome::Succeeded);
    assert_eq!(balances(), [(100, 125); 4]);
    assert_eq!(remaining(20), -25);
}

#[tokio::test]
async fn shared_system_instructions_reload_with_the_route_table() {
    let root = catalog_root();
    let mut edited = document(root.path());
    edited["broker"]["serverUid"] = json!(crate::current_uid());
    edited["systemInstructions"] = json!("Prior instruction.");
    let path = write_config(root.path(), &edited);
    let (before, _) = crate::boot_candidate(&path).await.unwrap();

    edited["systemInstructions"] = json!("Batch commands.");
    write_config(root.path(), &edited);
    let (after, report) = crate::load_candidate_against(
        &path,
        None,
        config::LoadMode::Check,
        None,
        Some((&before.config, &before.sources, &before.routes)),
    )
    .await;
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    let after = after.expect("new instructions bind without restarting");
    assert_eq!(
        before.sources.changes(&after.sources).unwrap().swap,
        ["routes"]
    );
    assert!(
        after.routes.routes()[0]
            .instructions
            .as_deref()
            .unwrap()
            .starts_with("Batch commands.\n\n")
    );
}

#[tokio::test(start_paused = true)]
async fn an_unchanged_configuration_emits_no_indicator_records_on_reload_ticks() {
    use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
    use dekopon_test_support::BrokerFixture;

    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &config);
    let (capture, _guard) = capture_spans();
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let expected = candidate
        .config
        .routes
        .iter()
        .map(|route| route.indicators.len())
        .sum::<usize>();
    assert!(expected > 0);
    let mut broker = BrokerFixture::answering(
        root.path(),
        (0..3).map(|_| ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
        }),
    );
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path, candidate, BTreeMap::new());
    let records = || {
        capture.events_where(
            "dekopon_gatewayd",
            &[("event", "gateway_indicators_effective")],
        )
    };
    assert_eq!(records().len(), expected);
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    tick.reset();
    for _ in 0..3 {
        tick.tick().await;
        reconcile_to_observe(&mut gateway, &mut broker).await;
        assert_eq!(records().len(), expected);
    }
}

#[tokio::test]
async fn session_spans_keep_the_generation_activated_for_each_turn() {
    use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
    use dekopon_test_support::{BrokerFixture, Record};

    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    config["routes"][0]["conversation"]["kind"] = json!(["directMessage", "groupDirectMessage"]);
    let mut channel_route = config["routes"][0].clone();
    channel_route["conversation"]["kind"] = json!(["channel"]);
    config["routes"].as_array_mut().unwrap().push(channel_route);
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let mut broker = BrokerFixture::answering(
        root.path(),
        [ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
        }],
    );
    let turn_root = temporary();
    let (session_broker, _) = stub_broker(
        turn_root.path(),
        vec![
            ResponseEnvelope::capabilities(Vec::new(), Vec::new(), BTreeMap::new()),
            ResponseEnvelope::capabilities(Vec::new(), Vec::new(), BTreeMap::new()),
        ],
    )
    .await;
    let expected_indicators = candidate
        .config
        .routes
        .iter()
        .map(|route| route.indicators.len())
        .sum::<usize>();
    let runner = runner(
        session_broker,
        ModelScript::new([answer("old"), answer("new")]),
        4,
    );
    let driver = Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>;
    let mut drivers = BTreeMap::new();
    drivers.insert("dev".to_owned(), driver);
    let mut gateway = reloading_gateway(runner, path.clone(), candidate, drivers);
    let old_digest = gateway.digest_for_test();
    let old_generation = gateway.generation_for_test();
    let (capture, _guard) = capture_spans();
    let mut sessions = tokio::task::JoinSet::new();
    gateway.start_with_generation_for_test(&mut sessions, &old_generation, message("old"));
    sessions.join_next().await.unwrap().unwrap();
    config["routes"][0]["steering"] = json!("boundary");
    for route in config["routes"].as_array_mut().unwrap() {
        route["indicators"] = json!({"mode": "off"});
    }
    write_config(root.path(), &config);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    let indicators = capture.events_where(
        "dekopon_gatewayd",
        &[("event", "gateway_indicators_effective")],
    );
    assert_eq!(indicators.len(), expected_indicators);
    assert!(
        indicators
            .iter()
            .all(|record| record.field("mode") == Some("Off"))
    );
    let new_digest = gateway.digest_for_test();
    assert_ne!(old_digest, new_digest);
    let new_generation = gateway.generation_for_test();
    gateway.start_with_generation_for_test(&mut sessions, &new_generation, message("new"));
    sessions.join_next().await.unwrap().unwrap();
    let spans = capture
        .records()
        .into_iter()
        .filter(|record| {
            matches!(
                record,
                Record::Span {
                    name: "gateway.session",
                    ..
                }
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(spans.len(), 2);
    assert_eq!(
        spans[0].field("generation.digest"),
        Some(old_digest.as_str())
    );
    assert_eq!(
        spans[1].field("generation.digest"),
        Some(new_digest.as_str())
    );
}

#[tokio::test]
async fn unsafe_reload_refusal_and_monitor_failure_are_not_activation() {
    use dekopon_test_support::BrokerFixture;
    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path.clone(), candidate, BTreeMap::new());
    let old_digest = gateway.digest_for_test();
    const SENTINEL: &str = "vendor-config-secret-sentinel-397";
    config["routes"][0]["agent"] = json!(SENTINEL);
    write_config(root.path(), &config);
    let (capture, _guard) = capture_spans();
    gateway.reconcile().await;
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].field("applied"), Some("false"));
    assert_eq!(refused[0].field("problems"), Some("1"));
    assert!(refused[0].field("error").unwrap().len() <= 512);
    assert!(!format!("{refused:?}").contains(SENTINEL));
    assert_eq!(gateway.digest_for_test(), old_digest);
    assert!(
        capture
            .events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")])
            .is_empty()
    );
    config["routes"][0]["agent"] = json!("reviewer");
    config["routes"][0]["steering"] = json!("boundary");
    write_config(root.path(), &config);
    let _broker = BrokerFixture::answering(root.path(), []);
    gateway.reconcile().await;
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("event", "gateway_reload_monitor_failed")]
            )
            .len(),
        1
    );
    assert!(
        capture
            .events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")])
            .is_empty()
    );
    assert_eq!(gateway.digest_for_test(), old_digest);
    gateway.reconcile().await;
    gateway.reconcile().await;
    let failures = capture.events_where(
        "dekopon_gatewayd",
        &[("event", "gateway_reload_monitor_failed")],
    );
    assert_eq!(failures.len(), 2);
    assert_ne!(
        failures[0].field("cause").unwrap(),
        failures[1].field("cause").unwrap()
    );
    assert!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("event", "gateway_indicators_effective")]
            )
            .is_empty()
    );
}

#[tokio::test]
async fn repeated_invalid_gateway_sources_emit_once_until_edit_or_repair() {
    use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
    use dekopon_test_support::BrokerFixture;
    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path, candidate, BTreeMap::new());
    let active = gateway.digest_for_test();
    let (capture, _guard) = capture_spans();
    config["routes"][0]["agent"] = json!("unknown-first");
    write_config(root.path(), &config);
    for _ in 0..3 {
        gateway.reconcile().await;
    }
    let refused =
        || capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    let first = refused();
    assert_eq!(first.len(), 1);
    assert_eq!(
        first[0].field("active_generation.digest"),
        Some(active.as_str())
    );
    let first_rejected = first[0].field("rejected_generation.digest").unwrap();
    assert_eq!(first_rejected.len(), 64);
    assert!(first_rejected.bytes().all(|byte| byte.is_ascii_hexdigit()));
    config["routes"][0]["agent"] = json!("unknown-second");
    write_config(root.path(), &config);
    gateway.reconcile().await;
    let second = refused();
    assert_eq!(second.len(), 2);
    assert_eq!(
        second[1].field("active_generation.digest"),
        Some(active.as_str())
    );
    let second_rejected = second[1].field("rejected_generation.digest").unwrap();
    assert_ne!(first_rejected, second_rejected);
    config["routes"][0]["agent"] = json!("reviewer");
    write_config(root.path(), &config);
    let mut broker = BrokerFixture::answering(
        root.path(),
        [ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
        }],
    );
    reconcile_to_observe(&mut gateway, &mut broker).await;
    let applied = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")]);
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].field("category.count"), Some("0"));
    assert_eq!(applied[0].field("generation.digest"), Some(active.as_str()));
    let recovered =
        capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_recovered")]);
    assert_eq!(recovered.len(), 1);
    assert_eq!(
        recovered[0].field("generation.digest"),
        Some(active.as_str())
    );
    assert_eq!(
        recovered[0].field("rejected_generation.digest"),
        Some(second_rejected)
    );
    config["routes"][0]["agent"] = json!("unknown-second");
    write_config(root.path(), &config);
    gateway.reconcile().await;
    assert_eq!(refused().len(), 3);
    assert_eq!(gateway.digest_for_test(), active);
}

#[tokio::test]
async fn check_and_reload_name_unmounted_open_skills_without_exposing_other_catalog_errors() {
    use dekopon_config::CatalogProblem;

    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path.clone(), candidate, BTreeMap::new());
    let active = gateway.digest_for_test();
    for name in ["counting", "adding"] {
        mounted_skill(root.path(), name);
    }
    let reviewer = catalog_text(true, Some("reasoning"));
    let other = reviewer.replace("name: reviewer", "name: other");
    fs::write(
        root.path().join("dekopon.yaml"),
        format!(
            "{reviewer}  skills: [counting, adding]\n  openSkills: [counting, missing]\n\
             ---\n{other}  openSkills: [absent]\n---\nkind: unrelated-sentinel\n"
        ),
    )
    .unwrap();
    let report = crate::check(&path, None, None).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [crate::GatewaydError::Catalog(dekopon_config::ConfigError::Invalid { problems, .. })]
                if matches!(problems.as_slice(), [
                    CatalogProblem::UnsupportedKind { .. },
                    CatalogProblem::UnmountedOpenSkill { .. },
                    CatalogProblem::UnmountedOpenSkill { .. },
                ])
        ),
        "{report:?}"
    );
    let check = dekopon_core::error_chain(&report.problems[0]);
    let (capture, _guard) = capture_spans();
    gateway.reconcile().await;
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 1);
    let reload = refused[0].field("error").unwrap();
    assert!(!reload.contains("unrelated-sentinel"), "{reload}");
    assert_eq!(gateway.digest_for_test(), active);
    for diagnostic in [check.as_str(), reload] {
        for expected in [
            r#"agent "reviewer" lists "missing" in openSkills but does not mount it. Mounted skills: ["adding", "counting"]"#,
            r#"agent "other" lists "absent" in openSkills but does not mount it. Mounted skills: []"#,
        ] {
            assert!(diagnostic.contains(expected), "{diagnostic}");
        }
    }
}

#[tokio::test]
async fn rejected_budget_and_summary_model_values_stay_out_of_reload_and_boot_diagnostics() {
    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path.clone(), candidate, BTreeMap::new());
    const KEY: &str = "untrusted budget key sentinel";
    const MODEL: &str = "untrusted-budget-model-sentinel";
    const ROUTINE: &str = "untrusted-routine-model-sentinel";
    let meter = json!({"meters": [{"kind": "fixed", "limit": 10, "period": "1d"}]});
    config["metering"] = json!({"budgets": {
        "reviewer": {"meteredModels": [MODEL], "meters": [{"kind": "fixed", "limit": 10, "period": "1d"}]}
    }});
    config["metering"]["budgets"][KEY] = meter;
    config["sessions"] = json!({"memory": {"path": "journal"}, "assets": {"path": "assets"}});
    config["routes"][0]["memory"] = json!({"mode": "persistent", "summaries": {"model": ROUTINE}});
    write_config(root.path(), &config);
    let report = crate::check(&path, None, None).await;
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        crate::GatewaydError::Config(config::ConfigError::Invalid { .. })
    )));
    let boot = dekopon_core::error_chain(&crate::GatewaydError::from_problems(report.problems));
    let (capture, _guard) = capture_spans();
    gateway.reconcile().await;
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 1);
    let reason = refused[0].field("error").unwrap();
    for sentinel in [KEY, MODEL, ROUTINE] {
        assert!(!reason.contains(sentinel), "reload echoed {sentinel}");
        assert!(!boot.contains(sentinel), "boot echoed {sentinel}");
    }
    assert!(reason.contains("metering.budgets entry #"), "{reason}");
    assert!(
        reason.contains("summaries.model names an unknown model"),
        "{reason}"
    );

    assert!(
        reason.contains("(agent reviewer) names an unknown model at meteredModels[0]"),
        "{reason}"
    );

    const VALID_UNSERVED: &str = "unserved-agent-sentinel";
    config["metering"] = json!({"budgets": {}});
    config["metering"]["budgets"][KEY] = json!({"meteredModels": [], "meters": []});
    config["metering"]["budgets"][VALID_UNSERVED] = json!({"meteredModels": ["missing-model"], "meters": [
        {"kind": "credit", "capacity": 10, "refill": 10, "per": "30s", "initial": 11}
    ]});
    config["routes"][0]
        .as_object_mut()
        .unwrap()
        .remove("memory");
    write_config(root.path(), &config);
    let report = crate::check(&path, None, None).await;
    let boot = dekopon_core::error_chain(&crate::GatewaydError::from_problems(report.problems));
    gateway.reconcile().await;
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 2);
    let reason = refused[1].field("error").unwrap();
    assert!(
        reason.contains("entry #1 names an unknown model at meteredModels[0]"),
        "{reason}"
    );
    assert!(reason.contains("entry #2\" lists no meters"), "{reason}");
    assert!(reason.contains("entry #2\" lists no models"), "{reason}");
    assert!(
        reason.contains("meter 0 starts with more credit"),
        "{reason}"
    );
    assert!(
        reason.contains("period shorter than one minute"),
        "{reason}"
    );
    for sentinel in [KEY, VALID_UNSERVED] {
        assert!(!reason.contains(sentinel), "reload echoed {sentinel}");
        assert!(!boot.contains(sentinel), "boot echoed {sentinel}");
    }

    config["metering"]["budgets"][VALID_UNSERVED]["meters"] = json!([
        {"kind": "fixed", "limit": 0, "period": "400d"}
    ]);
    write_config(root.path(), &config);
    let report = crate::check(&path, None, None).await;
    let boot = dekopon_core::error_chain(&crate::GatewaydError::from_problems(report.problems));
    gateway.reconcile().await;
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 3);
    let reason = refused[2].field("error").unwrap();
    for diagnostic in [
        "meter 0 must have a limit above zero",
        "meter 0 has a period longer than 366 days",
    ] {
        assert!(reason.contains(diagnostic), "reload missing {diagnostic}");
        assert!(boot.contains(diagnostic), "boot missing {diagnostic}");
    }
    for sentinel in [KEY, VALID_UNSERVED] {
        assert!(!reason.contains(sentinel), "reload echoed {sentinel}");
        assert!(!boot.contains(sentinel), "boot echoed {sentinel}");
    }
}

#[tokio::test]
async fn each_broker_failure_is_reported_once_and_holds_the_gateways_change_until_it_answers() {
    use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
    use dekopon_test_support::BrokerFixture;
    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path, candidate, BTreeMap::new());
    let held = gateway.digest_for_test();
    config["routes"][0]["steering"] = json!("boundary");
    write_config(root.path(), &config);
    let (capture, _guard) = capture_spans();
    gateway.reconcile().await;
    let failed = capture.events_where(
        "dekopon_gatewayd",
        &[("event", "gateway_reload_monitor_failed")],
    );
    assert_eq!(failed.len(), 1);
    assert_eq!(
        failed[0].field("cause"),
        Some("could not inspect broker socket (NotFound)")
    );
    let response = |outcome| ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::Generation(broker_generation(outcome)),
    };
    let busy = ResponseEnvelope::error(
        dekopon_broker_protocol::ERROR_CAPACITY_EXHAUSTED,
        "private-body https://example.invalid",
    );
    let unknown = ResponseEnvelope::error("private-code", "private-body");
    let mut broker = BrokerFixture::answering(
        root.path(),
        [
            busy.clone(),
            busy,
            unknown.clone(),
            unknown,
            response(GenerationOutcome::Refused),
            response(GenerationOutcome::Refused),
            response(GenerationOutcome::Active),
        ],
    );
    for _ in 0..6 {
        reconcile_to_observe(&mut gateway, &mut broker).await;
    }
    let failed = capture.events_where(
        "dekopon_gatewayd",
        &[("event", "gateway_reload_monitor_failed")],
    );
    assert_eq!(
        failed[1..]
            .iter()
            .map(|event| event.field("cause").unwrap())
            .collect::<Vec<_>>(),
        [
            "capacity-exhausted",
            "remote-error",
            "broker returned an unexpected response variant"
        ]
    );
    assert!(!capture.events_text().contains("private-"));
    let applied =
        || capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")]);
    assert!(applied().is_empty());
    assert_eq!(gateway.digest_for_test(), held);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_eq!(applied().len(), 1);
    assert_ne!(gateway.digest_for_test(), held);
}

#[tokio::test]
async fn twelve_invalid_budgets_render_eight_individual_reasons() {
    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path, candidate, BTreeMap::new());
    let budgets = (0..12)
        .map(|index| {
            (
                format!("unknown-{index:02}"),
                json!({"meters": [{"kind": "fixed", "limit": 10, "period": "1d"}]}),
            )
        })
        .collect::<serde_json::Map<String, Value>>();
    config["metering"] = json!({"budgets": budgets});
    write_config(root.path(), &config);
    let (capture, _guard) = capture_spans();
    gateway.reconcile().await;
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].field("problems"), Some("12"));
    let reason = refused[0].field("error").unwrap();
    assert_eq!(
        reason.matches("metering.budgets entry #").count(),
        8,
        "{reason}"
    );
    assert!(reason.ends_with("and 4 more"), "{reason}");
}

#[tokio::test]
async fn gateway_refusal_identifies_each_unknown_route_without_echoing_its_value() {
    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path, candidate, BTreeMap::new());
    let mut second = config["routes"][0].clone();
    second["agent"] = json!("unknown-second-sentinel");
    config["routes"][0]["agent"] = json!("unknown-first-sentinel");
    config["routes"].as_array_mut().unwrap().push(second);
    write_config(root.path(), &config);
    let (capture, _guard) = capture_spans();
    gateway.reconcile().await;
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 1);
    let reason = refused[0].field("error").unwrap();
    assert!(reason.contains("routes[0]"), "{reason}");
    assert!(reason.contains("routes[1]"), "{reason}");
    assert!(!reason.contains("unknown-first-sentinel"));
    assert!(!reason.contains("unknown-second-sentinel"));
}

#[tokio::test]
async fn a_refused_proxy_rebuild_names_the_model_and_variable_it_lacks() {
    use crate::proxy::tests::{JAIL, pki};
    let pki = pki();
    let tls = pki.directory.path();
    let root = catalog_root();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    config["models"].as_array_mut().unwrap().push(json!({
        "name": "claude",
        "kind": "anthropic",
        "model": "claude-opus-4-1",
        "apiKeyEnv": "DEKOPON_RELOAD_WITNESS_FIRST_KEY"
    }));
    config["proxy"] = json!({
        "bind": "127.0.0.1:0",
        "tls": {
            "certFile": tls.join("tls.crt"),
            "keyFile": tls.join("tls.key"),
            "clientCaFile": tls.join("ca.crt")
        },
        "jailIdentity": JAIL,
        "guests": {"dekopon:reviewer-vm": {"agent": "reviewer", "models": ["claude"]}}
    });
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let proxy = dekopon_model_proxy::ModelProxy::new(
        Vec::new(),
        std::collections::HashMap::new(),
        Arc::clone(&runner.metering),
    )
    .unwrap();
    let mut gateway = crate::gateway::Gateway::new(
        runner,
        Arc::new(candidate.routes.clone()),
        Arc::new(BTreeMap::new()),
        Arc::new(BTreeMap::new()),
        Arc::new(Vec::new()),
    )
    .with_reload_owners(
        path,
        candidate,
        broker_generation(dekopon_broker_protocol::GenerationOutcome::Active),
        crate::gateway::ResidentModels {
            credentials: Arc::new(crate::session::ConfiguredModels::default()),
            proxy: Some(Arc::new(proxy)),
        },
    )
    .unwrap();
    let old_digest = gateway.digest_for_test();
    config["models"][1]["apiKeyEnv"] = json!("DEKOPON_RELOAD_WITNESS_SECOND_KEY");
    write_config(root.path(), &config);
    let (capture, _guard) = capture_spans();
    gateway.reconcile().await;
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].field("error.type"), Some("proxy-model"));
    let error = refused[0]
        .field("error")
        .expect("the refusal names its reason");
    assert!(error.contains("\"claude\""), "{error}");
    assert!(
        error.contains("DEKOPON_RELOAD_WITNESS_SECOND_KEY"),
        "{error}"
    );
    const SENTINEL: &str = "auth-file-secret-sentinel";
    let auth = root.path().join("auth.json");
    fs::write(&auth, format!("{{\"version\":\"{SENTINEL}\"}}")).unwrap();
    fs::set_permissions(&auth, fs::Permissions::from_mode(0o600)).unwrap();
    config["models"][1] = json!({
        "name": "claude",
        "kind": "chatgptSubscription",
        "model": "gpt",
        "authFile": auth,
        "timeoutMs": 2000
    });
    write_config(root.path(), &config);
    gateway.reconcile().await;
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 2);
    assert_eq!(refused[1].field("error.type"), Some("proxy-model"));
    let error = refused[1].field("error").unwrap();
    assert!(
        error.contains("\"claude\" credential could not be opened"),
        "{error}"
    );
    assert!(!capture.text().contains(SENTINEL), "{}", capture.text());
    assert_eq!(gateway.digest_for_test(), old_digest);
}

#[tokio::test]
async fn boot_never_echoes_auth_file_content() {
    use crate::proxy::tests::{JAIL, pki};
    const WORD: &str = "auth-file-boot-sentinel";
    const NUMBER: u32 = 3_141_592_653;
    let valid = json!({
        "version": 1,
        "access": "access-fixture",
        "refresh": "refresh-fixture",
        "expiresAt": 1,
        "accountId": "account-fixture"
    });
    let planted = [
        ("version", json!(NUMBER), NUMBER.to_string()),
        ("version", json!(WORD), WORD.to_owned()),
        ("access", json!(NUMBER), NUMBER.to_string()),
        ("expiresAt", json!(WORD), WORD.to_owned()),
    ];
    let pki = pki();
    let tls = pki.directory.path();
    for (field, value, sentinel) in planted {
        let root = catalog_root();
        let auth = root.path().join("auth.json");
        let mut credential = valid.clone();
        credential[field] = value;
        fs::write(&auth, credential.to_string()).unwrap();
        fs::set_permissions(&auth, fs::Permissions::from_mode(0o600)).unwrap();
        let mut responses = listings(2, &[]);
        responses[1] = ResponseEnvelope {
            api_version: dekopon_broker_protocol::ProtocolVersion::V1Alpha2,
            response: dekopon_broker_protocol::BrokerResponse::Generation(broker_generation(
                dekopon_broker_protocol::GenerationOutcome::Active,
            )),
        };
        let (broker, _observed) = stub_broker(root.path(), responses).await;
        let mut config = document(root.path());
        config["broker"]["serverUid"] = json!(broker.server_uid);
        config["models"].as_array_mut().unwrap().push(json!({
            "name": "codex",
            "kind": "chatgptSubscription",
            "model": "gpt",
            "authFile": auth,
            "timeoutMs": 2000
        }));
        config["proxy"] = json!({
            "bind": "127.0.0.1:0",
            "tls": {
                "certFile": tls.join("tls.crt"),
                "keyFile": tls.join("tls.key"),
                "clientCaFile": tls.join("ca.crt")
            },
            "jailIdentity": JAIL,
            "guests": {"dekopon:reviewer-vm": {"agent": "reviewer", "models": ["codex"]}}
        });
        let path = write_config(root.path(), &config);
        let (capture, guard) = capture_spans();
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            crate::run(&path, std::future::pending(), 32),
        )
        .await
        .expect("boot is bounded")
        .expect_err("an unusable auth file refuses boot");
        drop(guard);
        let rendered = dekopon_core::error_chain(&error);
        assert!(!rendered.contains(&sentinel), "{field}: {rendered}");
        let text = capture.text();
        assert!(!text.contains(&sentinel), "{field}: {text}");
        assert!(rendered.contains(auth.to_str().unwrap()), "{rendered}");
        assert!(rendered.contains(&format!("`{field}`")), "{rendered}");
    }
}

#[tokio::test]
async fn replacing_a_model_ca_at_the_same_path_activates_new_client_trust() {
    use crate::session::ModelFactory as _;
    use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
    use dekopon_test_support::BrokerFixture;
    let root = catalog_root();
    let first = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
        .unwrap()
        .cert
        .pem();
    let second = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
        .unwrap()
        .cert
        .pem();
    let ca = root.path().join("roots.pem");
    fs::write(&ca, &first).unwrap();
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    config["extraCABundles"] = json!([ca]);
    let path = write_config(root.path(), &config);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let sources = gateway_sources(&candidate.config).await;
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path.clone(), candidate, BTreeMap::new());
    let original = gateway.generation_for_test();
    let before = gateway.digest_for_test();
    let original_model = original.routes.models.values().next().unwrap();
    let factory = crate::session::ConfiguredModels::default();
    let runtime = tokio::runtime::Handle::current();
    let cancel = tokio::sync::watch::channel(false).1;
    let _old = factory
        .build_bound(original_model, runtime.clone(), cancel.clone())
        .unwrap();
    let old_client = factory.bound_client_for_test(original_model).unwrap();
    assert_eq!(original_model.ca_bundles()[0].expose(), &first);
    let (capture, _guard) = capture_spans();
    fs::write(&ca, &second).unwrap();
    assert!(
        !sources
            .still_current(
                &path,
                &root.path().join("dekopon.yaml"),
                crate::current_uid()
            )
            .await
            .unwrap()
    );
    let mut broker = BrokerFixture::answering(
        root.path(),
        [ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
        }],
    );
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_ne!(gateway.digest_for_test(), before);
    let current = gateway.generation_for_test();
    let model = current.routes.models.values().next().unwrap();
    assert_eq!(model.ca_bundles()[0].expose(), &second);
    assert_eq!(original_model.ca_bundles()[0].expose(), &first);
    let _new = factory.build_bound(model, runtime, cancel).unwrap();
    assert!(!Arc::ptr_eq(
        &old_client,
        &factory.bound_client_for_test(model).unwrap()
    ));
    let applied = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")]);
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].field("categories"), Some("extraCABundles"));
    let debug = format!(
        "{:?}",
        gateway_sources(
            &crate::config::load(&path, crate::current_uid())
                .await
                .unwrap()
        )
        .await
    );
    assert!(!debug.contains("BEGIN CERTIFICATE"));
    fs::write(
        ca,
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    let error = crate::config::load(&path, crate::current_uid())
        .await
        .unwrap_err();
    assert!(matches!(error, ConfigError::Invalid { problems, .. }
        if problems.iter().any(|problem| matches!(problem, ConfigProblem::ModelCaBundlePem))));
    let active = gateway.digest_for_test();
    gateway.reconcile().await;
    assert_eq!(gateway.digest_for_test(), active);
    assert!(Arc::ptr_eq(&current, &gateway.generation_for_test()));
    let refused = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
    assert_eq!(refused.len(), 1);
    assert!(!format!("{refused:?}").contains("AAAA"));
}
