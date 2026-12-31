use super::*;

#[tokio::test]
async fn reload_publishes_model_additions_edits_and_removals_but_ignores_key_order() {
    use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
    use dekopon_test_support::BrokerFixture;

    let root = catalog_root();
    let mut doc = document(root.path());
    doc["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &doc);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let mut broker = BrokerFixture::answering(
        root.path(),
        (0..4).map(|_| ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
        }),
    );
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path.clone(), candidate, BTreeMap::new());
    let original = gateway.digest_for_test();
    let models = doc.as_object_mut().unwrap().remove("models").unwrap();
    let primary = format!("  local-qwen: {}\n", models["local-qwen"]);
    let mut spare = models["local-qwen"].clone();
    spare["classes"] = json!([]);
    let extra = format!("  spare: {spare}\n");
    let base = serde_yaml::to_string(&doc).unwrap();
    for (entries, expected, changed) in [
        (format!("{primary}{extra}"), Some("qwen3"), true),
        (format!("{extra}{primary}"), Some("qwen3"), false),
        (
            format!("{primary}{}", extra.replace("qwen3", "next")),
            Some("next"),
            true,
        ),
        (primary, None, true),
    ] {
        let before = gateway.digest_for_test();
        write_source(&path, format!("{base}models:\n{entries}"));
        reconcile_to_observe(&mut gateway, &mut broker).await;
        assert_eq!(gateway.digest_for_test() != before, changed);
        let generation = gateway.generation_for_test();
        let models = &generation.routes_for_test().models;
        assert_eq!(
            models.get("spare").map(|model| model.vendor_model()),
            expected
        );
    }
    assert_eq!(gateway.digest_for_test(), original);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one reload fixture carries two generations and all resident owners"
)]
async fn model_edits_keep_the_resident_history_wakes_jobs_assets_and_other_route() {
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;
    let root = temporary();
    let other = catalog_text(true, Some("reasoning")).replace("name: reviewer", "name: other");
    let catalog = root.path().join("catalog");
    create_source_dir(&catalog);
    write_source(
        catalog.join("reviewer.yaml"),
        catalog_text(true, Some("reasoning")),
    );
    write_source(catalog.join("other.yaml"), other);
    let mut document = document(root.path());
    document["catalogPath"] = json!(catalog);
    document["broker"]["serverUid"] = json!(crate::current_uid());
    document["sessions"]["wakes"] = json!({"minWatchIntervalMs":300_000});
    let mut other_route = document["routes"]["/fauxlack/dev/dm"].clone();
    other_route["agent"] = json!("other");
    other_route["id"] = json!("uother");
    document["routes"]["/fauxlack/dev/dm/other"] = other_route;
    let path = write_config(root.path(), &document);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let response = || ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
    };
    let mut broker = BrokerFixture::answering(root.path(), [response(), response()]);
    let configured = Arc::new(crate::session::ConfiguredModels::default());
    let mut runner = runner_with(
        candidate.config.broker.clone(),
        Arc::clone(&configured) as Arc<dyn ModelFactory>,
        4,
    );
    Arc::get_mut(&mut runner).unwrap().wakes = Some(crate::wake::WakeStore::in_memory(
        candidate.config.wakes.as_ref().unwrap().bounds,
    ));
    let private = private_conversation_key("dev", "dev", SUBJECT);
    let shared = ConversationKey::shared(&"reviewer".parse().unwrap(), "dev", "dev");
    let grant = granted(&["cli-probe.upper"]);
    let now = Instant::now();
    for (key, text) in [(&private, "private past"), (&shared, "shared past")] {
        commit(
            &runner.conversations,
            key,
            &grant,
            window(),
            ConversationTurn::completed(text, "answer"),
            now,
        );
    }
    let mut gateway = reloading_gateway(
        Arc::clone(&runner),
        path.clone(),
        candidate,
        BTreeMap::new(),
    );
    let first = gateway.route_for_test(&message("first")).unwrap();
    let job_capacity = runner.jobs.free_permits();
    let inbound_job = message("job");
    let owner = crate::jobs::JobOwner::of(&inbound_job);
    let anchor = crate::wake::Anchor::for_job(&inbound_job, &first).unwrap();
    let (running_job, _signal) = runner
        .jobs
        .admit(
            (owner.clone(), inbound_job.received_at.into_std()),
            anchor,
            None,
            Arc::from("still running"),
            &runner.shell_threads,
        )
        .map(|admitted| (admitted.run, admitted.signal))
        .unwrap();
    let asset_seed = begin_owned(&runner.conversations, &private, &grant, now);
    let access = asset_seed.assets.clone();
    let arriving =
        runner
            .assets
            .assets_for_access(&access, vec![pending("kept.png", "image/png", 10)], now);
    assert_eq!(arriving.arrived, [1]);
    drop(asset_seed);
    let old_generation = gateway.generation_for_test();
    let other = old_generation.routes_for_test();
    let old_model = first.model.clone();
    runner
        .models
        .client_bound(
            &old_model,
            tokio::runtime::Handle::current(),
            tokio::sync::watch::channel(false).1,
            None,
        )
        .unwrap();
    let old_client = configured.bound_client_for_test(&old_model).unwrap();
    let (capture, _guard) = capture_spans();
    for (index, version) in ["next", "newer"].into_iter().enumerate() {
        document["models"]["local-qwen"]["model"] = json!(version);
        write_config(root.path(), &document);
        reconcile_to_observe(&mut gateway, &mut broker).await;
        let selected = gateway.route_for_test(&message("after")).unwrap();
        assert!(!Arc::ptr_eq(&selected.model, &old_model));
        runner
            .models
            .client_bound(
                &selected.model,
                tokio::runtime::Handle::current(),
                tokio::sync::watch::channel(false).1,
                None,
            )
            .unwrap();
        assert!(!Arc::ptr_eq(
            &configured.bound_client_for_test(&selected.model).unwrap(),
            &old_client
        ));
        let applied =
            capture.events_where("dekopon_gatewayd", &[("message", "gateway.reload.applied")]);
        assert_eq!(applied.len(), index + 1);
        assert_eq!(applied[index].field("generation.digest").unwrap().len(), 64);
        assert!(Arc::ptr_eq(gateway.runner_for_test(), &runner));
        assert!(Arc::ptr_eq(
            &gateway.runner_for_test().assets,
            &runner.assets
        ));
        assert!(Arc::ptr_eq(&gateway.runner_for_test().jobs, &runner.jobs));
        assert!(Arc::ptr_eq(
            gateway.runner_for_test().wakes.as_ref().unwrap(),
            runner.wakes.as_ref().unwrap()
        ));
        assert_eq!(gateway.runner_for_test().conversations.tracked(), 2);
        assert_eq!(runner.jobs.list(&owner).len(), 1);
        assert_eq!(
            runner
                .assets
                .assets_for_access(&access, Vec::new(), now)
                .inventory[0]
                .name,
            "kept.png"
        );
        for (key, text) in [(&private, "private past"), (&shared, "shared past")] {
            let history = begin_owned(&runner.conversations, key, &grant, now)
                .history()
                .clone();
            assert_eq!(history.turns()[0].user(), text);
        }
        assert_eq!(other.len(), 2);
        let mut other_message = message("unrelated");
        other_message.conversation.id = "other".into();
        other_message.subject = dekopon_core::AttestedSubject::one(
            dekopon_core::Subject::slack_user("t0123abc", "uother").unwrap(),
        )
        .unwrap();
        assert_eq!(
            gateway
                .route_for_test(&other_message)
                .unwrap()
                .agent
                .as_str(),
            "other"
        );
    }
    drop(running_job);
    assert_eq!(runner.jobs.free_permits(), job_capacity);
}

#[tokio::test]
async fn two_reloads_reuse_the_credential_owner_and_a_new_auth_path_retires_the_old_owner() {
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;
    let root = catalog_root();
    let first_path = root.path().join("first-auth.json");
    let next_path = root.path().join("next-auth.json");
    let fixture = serde_json::json!({"version":1,"access":"synthetic","refresh":"synthetic","expiresAt":u64::MAX,"accountId":"synthetic"});
    for path in [&first_path, &next_path] {
        fs::write(path, serde_json::to_vec(&fixture).unwrap()).unwrap();
    }
    let mut document = document(root.path());
    document["broker"]["serverUid"] = json!(crate::current_uid());
    document["models"] = json!({"codex":{"kind":"chatgptSubscription","model":"first","authFile":first_path,"timeoutMs":2000,"classes":["reasoning"]}});
    let path = write_config(root.path(), &document);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let response = || ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
    };
    let mut broker = BrokerFixture::answering(root.path(), [response(), response(), response()]);
    let configured = Arc::new(crate::session::ConfiguredModels::default());
    let runner = runner_with(
        candidate.config.broker.clone(),
        Arc::clone(&configured) as Arc<dyn ModelFactory>,
        4,
    );
    let mut gateway = crate::gateway::Gateway::new(
        runner,
        Arc::new(candidate.routes.clone()),
        Arc::new(BTreeMap::new()),
        Arc::new(BTreeMap::new()),
        Arc::new(Vec::new()),
    )
    .with_reload_owners(
        path.clone(),
        candidate,
        broker_generation(dekopon_broker_protocol::GenerationOutcome::Active),
        crate::gateway::ResidentModels {
            credentials: Arc::clone(&configured),
            proxy: None,
        },
    )
    .unwrap();
    let first = configured.chatgpt_credential(Some(&first_path)).unwrap();
    let old = Arc::downgrade(&first);
    document["models"]["codex"]["model"] = json!("second");
    write_config(root.path(), &document);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert!(Arc::ptr_eq(
        &first,
        &configured.chatgpt_credential(Some(&first_path)).unwrap()
    ));
    document["routes"]["/fauxlack/dev/dm"]["steering"] = json!("boundary");
    write_config(root.path(), &document);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert!(Arc::ptr_eq(
        &first,
        &configured.chatgpt_credential(Some(&first_path)).unwrap()
    ));
    document["models"]["codex"]["authFile"] = json!(next_path);
    write_config(root.path(), &document);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    let next = configured.chatgpt_credential(Some(&next_path)).unwrap();
    assert!(!Arc::ptr_eq(&first, &next));
    drop(first);
    configured.retire();
    assert!(old.upgrade().is_none());
    assert_eq!(configured.credential_owners_for_test(), 1);
}

#[tokio::test]
async fn a_message_waiting_when_its_route_is_removed_never_runs() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let config = resolved(directory.path(), &document(directory.path())).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = InterruptibleModel::new([answer("first answer")]);
    let driver = Arc::new(RecordingDriver::default());
    let generation =
        crate::gateway::CurrentGeneration::boot(Arc::clone(&routes), Arc::new(Vec::new()));
    let gateway = crate::gateway::Gateway::serving(
        runner_with(broker, Arc::new(Arc::clone(&models)), 4),
        generation.clone(),
        Arc::default(),
        Arc::new(BTreeMap::from([(
            "dev".to_owned(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )])),
    );
    let mut sessions = tokio::task::JoinSet::new();
    gateway.dispatch(&mut sessions, message("first"));
    models.wait_until_entered().await;
    let mut waiting = message_from("drn:tel:number::999", "");
    waiting.assets = vec![pending("photo.png", "image/png", 12)];
    gateway.dispatch(&mut sessions, waiting);
    generation.replace_routes_for_test(Arc::new(RoutingTable::default()));
    models.release();
    while let Some(result) = sessions.join_next().await {
        result.unwrap();
    }
    assert_eq!(driver.replies(), ["first answer"]);
    assert_eq!(models.requests(), 1);
    assert_eq!(capability_listings(&mut observed), 1);
    let lost = [
        ("message", "gateway.input.disposition"),
        ("outcome", "route-lost"),
    ];
    assert_eq!(capture.events_where("dekopon_gatewayd", &lost).len(), 1);
}

async fn assert_warning_per_generation(
    root: &Path,
    mut doc: Value,
    expected: crate::FolderWarning,
) {
    use dekopon_broker_protocol::{BrokerResponse, GenerationOutcome, ProtocolVersion};
    use dekopon_test_support::BrokerFixture;
    let socket = temporary();
    doc["broker"]["socketPath"] = json!(socket.path().join("broker.sock"));
    doc["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root, &doc);
    let (capture, _guard) = capture_spans();
    let report = crate::check(&path, None, None).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let lines: Vec<_> = report
        .warnings
        .iter()
        .filter(|w| matches!(w, crate::CheckWarning::Route(_)))
        .map(|w| dekopon_core::error_chain(w))
        .collect();
    assert_eq!(lines, [expected.to_string()]);
    assert_eq!(lines[0].lines().count(), 1);
    let (candidate, _) = crate::boot_candidate(&path).await.unwrap();
    let mut broker = BrokerFixture::answering(
        socket.path(),
        (0..4).map(|_| ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
        }),
    );
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = reloading_gateway(runner, path, candidate, BTreeMap::new());
    let assert_records = |count| {
        let records =
            capture.events_where("dekopon_gatewayd", &[("message", "gateway.route.doubtful")]);
        assert_eq!(records.len(), count, "{expected}");
        for record in records {
            assert_eq!(record.field("error"), Some(lines[0].as_str()));
        }
    };
    assert_records(1);
    for _ in 0..3 {
        reconcile_to_observe(&mut gateway, &mut broker).await;
        assert_records(1);
    }
    doc["systemInstructions"] = json!("Be brief.");
    write_config(root, &doc);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_records(2);
}

#[tokio::test]
async fn check_and_applied_generations_agree_on_route_warnings() {
    use crate::FolderWarning;
    let root = catalog_root();
    let root = root.path();
    for key in ["limits.maxSteps", "memory.maxBytes"] {
        let (section, field) = key.split_once('.').unwrap();
        let mut doc = document(root);
        doc["routes"]["/fauxlack/dev/dm"][section][field] = json!(0);
        assert_warning_per_generation(
            root,
            doc,
            FolderWarning::Zero {
                folder: "/fauxlack/dev/dm".parse().unwrap(),
                key,
            },
        )
        .await;
    }
    let mut slack = document(root);
    slack["transports"][0] =
        json!({"kind":"slackSocketMode","name":"dev","appTokenEnv":"PATH","botTokenEnv":"PATH"});
    slack["routes"] = json!({"/slack/dev/channel": slack["routes"]["/fauxlack/dev/dm"]});
    let mut inherited = slack.clone();
    inherited["routes"] = json!({
        "/slack/dev": {"memory": {"level": "channel"}},
        "/slack/dev/group": {"agent": "reviewer"},
        "/slack/dev/channel/brief": {"agent": "reviewer", "id": "c1"}
    });
    assert_warning_per_generation(
        root,
        inherited,
        FolderWarning::ChannelMemory {
            folder: "/slack/dev".parse().unwrap(),
            one_shot: false,
        },
    )
    .await;
    slack["routes"]["/slack/dev/channel"]["trigger"] = json!({"match":".*"});
    assert_warning_per_generation(
        root,
        slack,
        FolderWarning::LooseTrigger {
            folder: "/slack/dev/channel".parse().unwrap(),
        },
    )
    .await;
    let mut github = document(root);
    github["transports"][0] =
        json!({"kind":"githubWebhook","name":"dev","bind":"127.0.0.1:9080","secretEnv":"PATH"});
    github["routes"] = json!({"/github/dev/channel/repo": github["routes"]["/fauxlack/dev/dm"]});
    github["routes"]["/github/dev/channel/repo"]["id"] = json!("owner.repo");
    assert_warning_per_generation(
        root,
        github.clone(),
        FolderWarning::NoEvents {
            folder: "/github/dev/channel/repo".parse().unwrap(),
        },
    )
    .await;
    github["routes"]["/github/dev/channel/repo"]["githubEvents"] = json!(["pull_request"]);
    github["routes"]["/github/dev/channel/repo"]["memory"] = json!({"mode":"persistent"});
    assert_warning_per_generation(
        root,
        github,
        FolderWarning::Unused {
            folder: "/github/dev/channel/repo".parse().unwrap(),
            key: "memory.mode",
            because: "GitHub always runs one-shot turns",
        },
    )
    .await;
    let mut limited = document(root);
    limited["sessions"] = json!({"memory":{"path":"journal"},"assets":{"path":"assets"}});
    for (kind, queue, key, because) in [
        (
            "images",
            2,
            "memory.summaries.attachments.images",
            "the summary model cannot see images",
        ),
        (
            "documents",
            1,
            "memory.summaries.attachments",
            "sessions.memory.summaries.queue leaves no room for attachments",
        ),
    ] {
        let mut doc = limited.clone();
        doc["sessions"]["memory"]["summaries"]["queue"] = json!(queue);
        doc["routes"]["/fauxlack/dev/dm"]["memory"]["summaries"]["attachments"][kind] =
            json!("summarize");
        assert_warning_per_generation(
            root,
            doc,
            FolderWarning::Unused {
                folder: "/fauxlack/dev/dm".parse().unwrap(),
                key,
                because,
            },
        )
        .await;
    }
    limited["routes"]["/fauxlack/dev/dm"]["memory"] = json!({"summaries":{}});
    limited["metering"]["models"] =
        json!({"local-qwen":{"meters":[{"kind":"fixed","period":"1d","limit":1000}]}});
    assert_warning_per_generation(
        root,
        limited,
        FolderWarning::UncountedSummaries {
            folder: "/fauxlack/dev/dm".parse().unwrap(),
            model: "local-qwen".into(),
        },
    )
    .await;
    let mut empty = document(root);
    empty.as_object_mut().unwrap().remove("routes");
    assert_warning_per_generation(root, empty, FolderWarning::NobodyAnswered).await;
    let mut root_only = document(root);
    root_only["routes"] = json!({"/":{"agent":"reviewer"}});
    assert_warning_per_generation(root, root_only, FolderWarning::NobodyAnswered).await;
    let agent = "reviewer".parse::<dekopon_core::AgentId>().unwrap();
    write_source(
        root.join("dekopon.yaml"),
        catalog_text(false, Some("reasoning")),
    );
    assert_warning_per_generation(
        root,
        document(root),
        FolderWarning::DisabledAgent {
            folder: "/fauxlack/dev/dm".parse().unwrap(),
            agent: agent.clone(),
        },
    )
    .await;
    write_source(root.join("dekopon.yaml"), catalog_text(true, None));
    assert_warning_per_generation(
        root,
        document(root),
        FolderWarning::NoModel {
            folder: "/fauxlack/dev/dm".parse().unwrap(),
            agent,
        },
    )
    .await;
}

#[tokio::test]
async fn doubtful_folders_warn_once_per_generation_even_with_three_descendants() {
    use crate::FolderWarning;
    let root = catalog_root();
    let mut doc = document(root.path());
    doc["routes"] = json!({
        "/fauxlack/dev":{"agent":"reviewer","indicators":{"progress":"card"}},
        "/fauxlack/dev/dm":{},"/fauxlack/dev/group":{},"/fauxlack/dev/channel":{}
    });
    let folder = "/fauxlack/dev".parse().unwrap();
    assert_warning_per_generation(
        root.path(),
        doc.clone(),
        FolderWarning::Unused {
            folder,
            key: "indicators.progress",
            because: "only Slack can draw the card",
        },
    )
    .await;
    doc["routes"]["/fauxlack/dev"] = json!({"agent":"reviewer","id":"u1"});
    assert_warning_per_generation(
        root.path(),
        doc.clone(),
        FolderWarning::Unused {
            folder: "/fauxlack/dev".parse().unwrap(),
            key: "id",
            because: "only a single chat has an id",
        },
    )
    .await;
    doc["routes"] =
        json!({"/fauxlack/dev/channel":{"agent":"reviewer"},"/fauxlack/dev/dm/alone":{"id":"u1"}});
    assert_warning_per_generation(
        root.path(),
        doc,
        FolderWarning::NoAgent {
            folder: "/fauxlack/dev/dm/alone".parse().unwrap(),
        },
    )
    .await;
}
