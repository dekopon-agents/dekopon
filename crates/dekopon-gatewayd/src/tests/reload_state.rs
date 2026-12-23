use super::*;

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
    fs::create_dir(&catalog).unwrap();
    fs::write(
        catalog.join("reviewer.yaml"),
        catalog_text(true, Some("reasoning")),
    )
    .unwrap();
    fs::write(catalog.join("other.yaml"), other).unwrap();
    let mut document = document(root.path());
    document["catalogPath"] = json!(catalog);
    document["broker"]["serverUid"] = json!(crate::current_uid());
    document["sessions"]["wakes"] = json!({"minWatchIntervalMs":300_000});
    let mut other_route = document["routes"][0].clone();
    other_route["agent"] = json!("other");
    other_route["conversation"]["ids"] = json!(["other"]);
    document["routes"]
        .as_array_mut()
        .unwrap()
        .insert(0, other_route);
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
    let old_model = Arc::clone(&first.model);
    runner
        .models
        .client_bound(
            &old_model,
            tokio::runtime::Handle::current(),
            tokio::sync::watch::channel(false).1,
        )
        .unwrap();
    let old_client = configured.bound_client_for_test(&old_model).unwrap();
    let (capture, _guard) = capture_spans();
    for (index, version) in ["next", "newer"].into_iter().enumerate() {
        document["models"][0]["model"] = json!(version);
        write_config(root.path(), &document);
        reconcile_to_prepare(&mut gateway, &mut broker).await;
        let selected = gateway.route_for_test(&message("after")).unwrap();
        assert!(!Arc::ptr_eq(&selected.model, &old_model));
        runner
            .models
            .client_bound(
                &selected.model,
                tokio::runtime::Handle::current(),
                tokio::sync::watch::channel(false).1,
            )
            .unwrap();
        assert!(!Arc::ptr_eq(
            &configured.bound_client_for_test(&selected.model).unwrap(),
            &old_client
        ));
        let applied =
            capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")]);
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
    document["models"][0] = json!({"name":"codex","kind":"chatgptSubscription","model":"first","authFile":first_path,"timeoutMs":2000,"classes":["reasoning"]});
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
    document["models"][0]["model"] = json!("second");
    write_config(root.path(), &document);
    reconcile_to_prepare(&mut gateway, &mut broker).await;
    assert!(Arc::ptr_eq(
        &first,
        &configured.chatgpt_credential(Some(&first_path)).unwrap()
    ));
    document["routes"][0]["steering"] = json!("boundary");
    write_config(root.path(), &document);
    reconcile_to_prepare(&mut gateway, &mut broker).await;
    assert!(Arc::ptr_eq(
        &first,
        &configured.chatgpt_credential(Some(&first_path)).unwrap()
    ));
    document["models"][0]["authFile"] = json!(next_path);
    write_config(root.path(), &document);
    reconcile_to_prepare(&mut gateway, &mut broker).await;
    let next = configured.chatgpt_credential(Some(&next_path)).unwrap();
    assert!(!Arc::ptr_eq(&first, &next));
    drop(first);
    configured.retire();
    assert!(old.upgrade().is_none());
    assert_eq!(configured.credential_owners_for_test(), 1);
}

fn is_prepare(request: &RequestEnvelope) -> bool {
    matches!(request.request, BrokerRequest::PrepareGeneration { .. })
}

// The paused clock advances by itself when the runtime idles, so the bound is on the wall clock.
async fn yield_until(what: &str, mut reached: impl FnMut() -> bool) {
    let bound = std::time::Instant::now() + Duration::from_secs(60);
    while !reached() {
        assert!(
            std::time::Instant::now() < bound,
            "gave up waiting until {what}"
        );
        tokio::task::yield_now().await;
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn collected_media_never_crosses_a_removed_or_replaced_route() {
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;
    for scenario in ["removed", "replaced", "reordered"] {
        let root = temporary();
        let catalog = root.path().join("catalog");
        fs::create_dir(&catalog).unwrap();
        fs::write(
            catalog.join("reviewer.yaml"),
            catalog_text(true, Some("reasoning")),
        )
        .unwrap();
        fs::write(
            catalog.join("other.yaml"),
            catalog_text(true, Some("reasoning")).replace("name: reviewer", "name: other"),
        )
        .unwrap();
        let mut document = document(root.path());
        document["catalogPath"] = json!(catalog);
        document["broker"]["serverUid"] = json!(crate::current_uid());
        let path = write_config(root.path(), &document);
        let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
        // The reload loop prepares again on every tick, so replies follow the request, not its turn.
        let mut broker = BrokerFixture::scripted(root.path(), |request, _| {
            let response = if is_prepare(request) {
                ResponseEnvelope {
                    api_version: ProtocolVersion::V1Alpha2,
                    response: BrokerResponse::Generation(broker_generation(
                        GenerationOutcome::Active,
                    )),
                }
            } else {
                ResponseEnvelope::capabilities(Vec::new(), Vec::new(), BTreeMap::new())
            };
            Some((response, Vec::new()))
        });
        let model = ModelScript::forbidden();
        let runner = runner(candidate.config.broker.clone(), Arc::clone(&model), 4);
        let driver = Arc::new(RecordingDriver::default());
        let mut drivers: BTreeMap<String, Arc<dyn ChatDriver>> = BTreeMap::new();
        drivers.insert("dev".into(), Arc::clone(&driver) as Arc<dyn ChatDriver>);
        let gateway = reloading_gateway(runner, path.clone(), candidate, drivers);
        let (capture, _guard) = capture_spans();
        let (tx, rx) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let serving = tokio::spawn(gateway.serve(
            rx,
            async move {
                stopped.await.expect("shutdown sender stays alive");
            },
            Duration::from_secs(1),
            crate::collection::Collector::new(&[], 4),
        ));
        for (index, text) in ["first", "second"].into_iter().enumerate() {
            let mut inbound = message(text);
            inbound.transport_kind = dekopon_broker_protocol::ChatTransportKind::Telegram;
            inbound.subject =
                dekopon_core::AttestedSubject::one(Subject::telegram_user("123").unwrap())
                    .expect("one-form subject");
            inbound.conversation.id = "123".into();
            inbound.message_id = MessageId::Native((index + 1).to_string());
            inbound.native_group = Some("group".into());
            tx.send(TransportEvent::Message(Box::new(inbound)))
                .await
                .unwrap();
        }
        tokio::task::yield_now().await;
        let mut new_route = document["routes"][0].clone();
        new_route["agent"] = json!("other");
        match scenario {
            "replaced" => document["routes"][0] = new_route,
            "removed" => {
                document["routes"].as_array_mut().unwrap().remove(0);
                document["routes"].as_array_mut().unwrap().push(new_route);
            }
            "reordered" => {
                new_route["conversation"]["ids"] = json!(["other"]);
                document["routes"]
                    .as_array_mut()
                    .unwrap()
                    .insert(0, new_route);
            }
            _ => unreachable!(),
        }
        write_config(root.path(), &document);
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(matches!(
            broker.request().await.request,
            BrokerRequest::PrepareGeneration { .. }
        ));
        let seen = |fields: &[(&str, &str)]| capture.events_where("dekopon_gatewayd", fields).len();
        let applied = [("event", "gateway_reload_applied")];
        yield_until("the reload is applied", || seen(&applied) > 0).await;
        assert_eq!(seen(&applied), 1);
        tokio::time::advance(Duration::from_secs(2)).await;
        if scenario == "reordered" {
            let mut session = None;
            yield_until("the session reaches the broker", || {
                session = broker.recorded().into_iter().find(|seen| !is_prepare(seen));
                session.is_some()
            })
            .await;
            assert!(matches!(
                session.unwrap().request,
                BrokerRequest::Capabilities { .. }
            ));
        } else {
            let lost = [
                ("event", "gateway_input_disposition"),
                ("outcome", "route-lost"),
            ];
            yield_until("both messages lose their route", || seen(&lost) >= 2).await;
            assert!(
                broker.recorded().iter().all(is_prepare),
                "no broker session on the replacement route"
            );
            assert_eq!(model.requests(), 0);
            assert!(driver.replies().is_empty());
            assert_eq!(seen(&lost), 2);
        }
        stop.send(()).unwrap();
        assert!(matches!(
            serving.await.unwrap(),
            crate::ServeOutcome::Shutdown
        ));
    }
}
