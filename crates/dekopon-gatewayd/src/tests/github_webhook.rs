use super::*;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one config fixture checks structure and boot credential outcomes"
)]
async fn github_config_checks_structure_before_boot_secret_and_mount() {
    let directory = catalog_root();
    let mut doc = document(directory.path());
    doc["transports"][0] = json!({"kind": "githubWebhook", "name": "github", "bind": "127.0.0.1:9080", "secretEnv": "CC07_S2_ABSENT_SECRET"});
    doc["routes"][0]["transport"] = json!("github");
    doc["routes"][0]["conversation"] =
        json!({"kind": ["channel"], "container": "owner", "ids": ["owner.repo"]});
    doc["routes"][0]["memory"] = json!({"mode": "oneShot"});
    doc["routes"][0]["githubEvents"] = json!(["pull_request"]);
    let path = write_config(directory.path(), &doc);
    if std::env::var_os("CC07_S2_BLANK_BOOT_CHILD").is_some() {
        let (candidate, report) =
            crate::load_candidate(&path, None, config::LoadMode::Boot, None).await;
        assert!(candidate.is_none());
        assert!(report.problems.iter().any(|problem| matches!(problem,
            crate::GatewaydError::Startup { problems } if problems.iter().any(|problem| matches!(problem,
                crate::StartupProblem::Transport { transport, source: crate::transport::TransportError::EmptyCredential { name } }
                    if transport == "github" && name == "CC07_S2_ABSENT_SECRET"
            ))
        )));
        std::process::exit(42);
    }
    let (candidate, report) =
        crate::load_candidate(&path, None, config::LoadMode::Check, None).await;
    assert!(candidate.is_some(), "{report:?}");
    assert!(report.warnings.iter().any(|warning| matches!(warning, crate::CheckWarning::TransportCredential { transport, variable } if transport == "github" && variable == "CC07_S2_ABSENT_SECRET")));
    let (candidate, report) =
        crate::load_candidate(&path, None, config::LoadMode::Boot, None).await;
    assert!(candidate.is_none());
    assert!(report.problems.iter().any(|problem| matches!(problem, crate::GatewaydError::Startup { problems } if problems.iter().any(|problem| matches!(problem, crate::StartupProblem::Transport { source: crate::transport::TransportError::MissingCredential { .. }, .. })))));
    let child = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "--exact",
            "tests::github_webhook::github_config_checks_structure_before_boot_secret_and_mount",
        ])
        .env("CC07_S2_BLANK_BOOT_CHILD", "1")
        .env("CC07_S2_ABSENT_SECRET", "")
        .output()
        .expect("blank-credential boot fixture");
    assert!(
        child.status.code() == Some(42),
        "blank-credential boot child: {}",
        String::from_utf8_lossy(&child.stderr)
    );
    let resolved = load(directory.path(), &doc).await.unwrap();
    assert!(matches!(
        crate::build_transport(
            &resolved.transports[0],
            &resolved,
            &crate::gateway::CurrentGeneration::boot(Arc::default(), Arc::default()),
            &mut HashMap::new()
        ),
        Err(crate::transport::TransportError::MissingCredential { .. })
    ));
    assert!(!std::env::var("PATH").expect("Cargo test PATH").is_empty());
    doc["transports"][0]["secretEnv"] = json!("PATH");
    let resolved = load(directory.path(), &doc).await.unwrap();
    assert!(
        crate::build_transport(
            &resolved.transports[0],
            &resolved,
            &crate::gateway::CurrentGeneration::boot(Arc::default(), Arc::default()),
            &mut HashMap::new()
        )
        .is_ok()
    );
    doc["transports"][0]["secretEnv"] = json!("CC07_S2_ABSENT_SECRET");
    for field in ["name", "bind", "secretEnv"] {
        for present in [false, true] {
            let mut bad = doc.clone();
            if present {
                bad["transports"][0][field] = serde_json::Value::Null;
            } else {
                bad["transports"][0].as_object_mut().unwrap().remove(field);
            }
            assert!(
                matches!(
                    load(directory.path(), &bad).await,
                    Err(ConfigError::Decode { .. })
                ),
                "{field} must be present and non-null"
            );
        }
    }
    let mut bad = doc.clone();
    bad["routes"][0]
        .as_object_mut()
        .unwrap()
        .remove("githubEvents");
    assert!(reports(
        &load(directory.path(), &bad).await.unwrap_err(),
        |p| matches!(p, ConfigProblem::InvalidGithubEvents { route: 0 })
    ));
    for events in [
        json!(null),
        json!([]),
        json!(["pull_request", "pull_request"]),
        json!(["unknown"]),
    ] {
        let mut bad = doc.clone();
        bad["routes"][0]["githubEvents"] = events;
        assert!(load(directory.path(), &bad).await.is_err());
    }
    let mut bad = doc.clone();
    bad["routes"][0]["conversation"]["ids"] = json!(["Owner.repo"]);
    assert!(reports(
        &load(directory.path(), &bad).await.unwrap_err(),
        |problem| matches!(
            problem,
            ConfigProblem::InvalidRouteConversation { route: 0, .. }
        )
    ));
    let mut bad = doc.clone();
    bad["transports"][0]["bind"] = json!("127.0.0.1:0");
    assert!(reports(
        &load(directory.path(), &bad).await.unwrap_err(),
        |problem| matches!(problem, ConfigProblem::InvalidGithubBind { name } if name == "github")
    ));
    let mut bad = doc.clone();
    bad["transports"][0]["callbackPath"] = json!("/webhooks/github");
    assert!(matches!(
        load(directory.path(), &bad).await,
        Err(ConfigError::Decode { .. })
    ));
    let mut bad = doc.clone();
    bad["transports"].as_array_mut().unwrap().push(json!({
        "kind": "whatsappCloudApi", "name": "whatsapp", "bind": "127.0.0.1:9081",
        "callbackPath": "/webhooks/whatsapp", "appSecretEnv": "W_APP",
        "verifyTokenEnv": "W_VERIFY", "accessTokenEnv": "W_ACCESS",
        "wabaId": "123", "phoneNumberId": "456", "graphApiVersion": "v23.0"
    }));
    assert!(reports(
        &load(directory.path(), &bad).await.unwrap_err(),
        |p| matches!(p, ConfigProblem::GithubBindNotShared { name } if name == "github")
    ));
    let mut bad = doc.clone();
    bad["routes"][0]["transport"] = json!("dev");
    bad["transports"].as_array_mut().unwrap().push(json!({
        "name": "dev", "kind": "local", "socketPath": directory.path().join("dev.sock")
    }));
    assert!(reports(
        &load(directory.path(), &bad).await.unwrap_err(),
        |problem| matches!(problem, ConfigProblem::InvalidGithubEvents { route: 0 })
    ));
    let mut bad = doc.clone();
    bad["routes"][0]["memory"] = json!({"mode": "persistent"});
    assert!(reports(
        &load(directory.path(), &bad).await.unwrap_err(),
        |p| matches!(p, ConfigProblem::GithubRequiresOneShot { .. })
    ));
    let mut bad = doc.clone();
    bad["routes"][0]["conversation"]["ids"] = json!(["owner"]);
    assert!(reports(
        &load(directory.path(), &bad).await.unwrap_err(),
        |p| matches!(p, ConfigProblem::InvalidRouteConversation { .. })
    ));
}

#[tokio::test]
async fn a_runs_setting_is_refused_on_a_route_that_does_not_list_workflow_run() {
    let directory = catalog_root();
    let mut doc = document(directory.path());
    doc["transports"][0] = json!({"kind": "githubWebhook", "name": "github", "bind": "127.0.0.1:9080", "secretEnv": "PATH"});
    doc["routes"][0]["transport"] = json!("github");
    doc["routes"][0]["memory"] = json!({"mode": "oneShot"});
    doc["routes"][0]["conversation"] =
        json!({"kind": ["channel"], "container": "owner", "ids": ["owner.repo"]});
    doc["routes"][0]["githubEvents"] = json!(["workflow_run"]);
    let mut second = doc["routes"][0].clone();
    second["conversation"]["ids"] = json!(["owner.other"]);
    doc["routes"].as_array_mut().unwrap().push(second);
    for setting in ["all", "failed"] {
        doc["routes"][1]["githubRunsWithoutPullRequest"] = json!(setting);
        doc["routes"][1]["githubEvents"] = json!(["workflow_run"]);
        load(directory.path(), &doc).await.unwrap();
        doc["routes"][1]["githubEvents"] = json!(["pull_request", "workflow_job"]);
        assert!(
            reports(
                &load(directory.path(), &doc).await.unwrap_err(),
                |problem| matches!(
                    problem,
                    ConfigProblem::GithubRunsWithoutWorkflowRun { route: 1 }
                )
            ),
            "{setting}"
        );
    }
}

#[tokio::test]
async fn github_first_selector_wins_before_event_filter() {
    use crate::config::GithubEvent;
    use dekopon_broker_protocol::{Conversation, ConversationKind};
    let directory = catalog_root();
    let mut doc = document(directory.path());
    doc["transports"][0] = json!({"kind": "githubWebhook", "name": "github", "bind": "127.0.0.1:9080", "secretEnv": "CC07_S2_ABSENT_SECRET"});
    let mut first = doc["routes"][0].clone();
    first["transport"] = json!("github");
    first["memory"] = json!({"mode": "oneShot"});
    first["conversation"] =
        json!({"kind": ["channel"], "container": "owner", "ids": ["owner.repo"]});
    first["githubEvents"] = json!(["pull_request"]);
    let mut second = first.clone();
    second["githubEvents"] = json!(["workflow_run"]);
    doc["routes"] = json!([first, second]);
    let resolved = load(directory.path(), &doc).await.unwrap();
    let catalog =
        dekopon_config::LocalCatalog::load(directory.path().join("dekopon.yaml")).unwrap();
    let routes = crate::routes::RoutingTable::bind(&resolved, &catalog).unwrap();
    let conversation = Conversation {
        kind: ConversationKind::Thread,
        container: Some("owner".into()),
        id: "owner.repo".into(),
        thread: Some("guid".into()),
    };
    let subject = dekopon_core::Subject::github_repo("owner", "repo").unwrap();
    assert!(
        routes
            .github_route("github", &conversation, &subject, GithubEvent::WorkflowRun)
            .is_none()
    );
    assert_eq!(
        routes
            .github_route("github", &conversation, &subject, GithubEvent::PullRequest)
            .unwrap()
            .route_index,
        0
    );
    assert!(
        routes
            .github_route(
                "github",
                &Conversation {
                    id: "owner.other".into(),
                    ..conversation
                },
                &subject,
                GithubEvent::PullRequest
            )
            .is_none()
    );
}

async fn signed_github_request(
    client: &reqwest::Client,
    address: std::net::SocketAddr,
    body: &[u8],
    signature: &str,
    guid: &str,
) -> reqwest::StatusCode {
    client
        .post(format!("http://{address}/webhooks/github"))
        .header("x-hub-signature-256", format!("sha256={signature}"))
        .header("x-github-delivery", guid)
        .header("x-github-event", "pull_request")
        .body(body.to_vec())
        .send()
        .await
        .expect("POST")
        .status()
}

async fn take_github_delivery(
    transport: &mut crate::transport::github::GithubTransport,
    posting: impl std::future::Future<Output = reqwest::StatusCode>,
) -> Box<InboundMessage> {
    let receive = async {
        let TransportEvent::Delivery(message, ticket) = transport.next().await.unwrap() else {
            panic!("delivery")
        };
        ticket.answer(crate::transport::github::Acked::Ignored);
        message
    };
    let (status, message) = tokio::join!(posting, receive);
    assert_eq!(status, reqwest::StatusCode::OK);
    message
}

#[tokio::test]
async fn signed_github_ingress_uses_the_published_routes_after_event_edits() {
    use crate::{gateway::CurrentGeneration, transport::github::GithubTransport};
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;
    let root = catalog_root();
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = probe.local_addr().unwrap();
    drop(probe);
    let mut config = document(root.path());
    config["broker"]["serverUid"] = json!(crate::current_uid());
    config["transports"][0] = json!({"kind":"githubWebhook", "name":"github",
        "bind":address.to_string(), "secretEnv":"PATH"});
    config["routes"][0]["transport"] = json!("github");
    config["routes"][0]["memory"] = json!({"mode":"oneShot"});
    config["routes"][0]["conversation"] = json!({"kind":["channel"],
        "container":"owner", "ids":["owner.repo"]});
    config["routes"][0]["githubEvents"] = json!(["pull_request"]);
    let mut control = config["routes"][0].clone();
    control["conversation"]["ids"] = json!(["owner.control"]);
    config["routes"].as_array_mut().unwrap().push(control);
    let path = write_config(root.path(), &config);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let response = || ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
    };
    let mut broker = BrokerFixture::answering(root.path(), [response(), response()]);
    let generation = CurrentGeneration::boot(
        Arc::new(candidate.routes.clone()),
        Arc::new(candidate.config.stop_words.clone()),
    );
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 4);
    let mut gateway = crate::gateway::Gateway::serving(
        runner,
        generation.clone(),
        Arc::new(BTreeMap::new()),
        Arc::new(BTreeMap::new()),
    )
    .with_reload(path.clone(), candidate, "b".repeat(64))
    .unwrap();
    let mut transport =
        GithubTransport::new("github".into(), address, "secret".into(), generation, None);
    transport.connect().await.unwrap();
    let client = reqwest::Client::new();
    let send = |guid, event, repo| signed_reload_delivery(&client, address, guid, event, repo);
    assert_eq!(
        send("run-before", "workflow_run", "REPO").await,
        reqwest::StatusCode::OK
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(30), transport.next())
            .await
            .is_err(),
        "initially unconfigured workflow event must not enter the queue"
    );
    let control_before = take_github_delivery(
        &mut transport,
        send("control-before", "pull_request", "CONTROL"),
    )
    .await;
    assert_eq!(
        control_before.subject.name().canonical(),
        "drn:github:repo:owner:control"
    );
    config["routes"][0]["githubEvents"] = json!(["pull_request", "workflow_run"]);
    write_config(root.path(), &config);
    reconcile_to_prepare(&mut gateway, &mut broker).await;
    let added =
        take_github_delivery(&mut transport, send("run-added", "workflow_run", "REPO")).await;
    assert_eq!(
        added.subject.name().canonical(),
        "drn:github:repo:owner:repo"
    );
    assert_eq!(added.message_id.to_string(), "run-added");
    let before_remove = take_github_delivery(
        &mut transport,
        send("pr-before-remove", "pull_request", "REPO"),
    )
    .await;
    assert_eq!(before_remove.message_id.to_string(), "pr-before-remove");
    config["routes"][0]["githubEvents"] = json!(["workflow_run"]);
    write_config(root.path(), &config);
    reconcile_to_prepare(&mut gateway, &mut broker).await;
    assert_eq!(
        send("pr-removed", "pull_request", "REPO").await,
        reqwest::StatusCode::OK
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(30), transport.next())
            .await
            .is_err(),
        "removed event must not enter the queue despite 200-on-ignore"
    );
    let control_after = take_github_delivery(
        &mut transport,
        send("control-after", "pull_request", "CONTROL"),
    )
    .await;
    assert_eq!(
        control_after.subject.name().canonical(),
        "drn:github:repo:owner:control"
    );
    assert_eq!(control_after.message_id.to_string(), "control-after");
}

async fn authorize_github_fixture(
    inbound: Box<crate::transport::InboundMessage>,
    route: &crate::routes::BoundRoute,
    gate: &SessionGate,
    broker: &mut dekopon_test_support::BrokerFixture,
) {
    use dekopon_broker_protocol::{
        Attestation, BrokerClient, ChatScopeClaim, FrameLimits, RequestEnvelope,
    };
    let crate::session::Admit::Admitted(admission, inbound, _) = gate.admit(
        route,
        *inbound,
        crate::collection::Dispositions::new(vec![]),
    ) else {
        panic!("the delivery must start a new authorized session, not steer or queue");
    };
    let claim = Attestation::for_chat(
        inbound.subject,
        "reviewer".parse().unwrap(),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: inbound.transport.parse().unwrap(),
            kind: inbound.transport_kind,
            conversation: inbound.conversation,
            delivery: None,
            trigger: inbound.message_id.trigger(),
        },
    );
    let client = BrokerClient::new(
        broker.socket(),
        crate::current_uid(),
        FrameLimits::default(),
    )
    .unwrap();
    let leg = dekopon_agent::BrokerLeg::connect(client, Some(claim.clone()))
        .await
        .unwrap();
    assert_eq!(
        leg.effective_capabilities().len(),
        1,
        "the fresh leg has a broker-granted surface"
    );
    drop(leg);
    assert_eq!(
        broker.request().await,
        RequestEnvelope::capabilities(Some(claim), None)
    );
    drop(admission);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one mounted socket exercises signed dedupe, eviction and restart in order"
)]
async fn github_signed_mount_dedupes_in_process_but_accepts_after_restart_and_eviction() {
    use crate::transport::{ChatTransport, github::GithubTransport};
    let directory = catalog_root();
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = probe.local_addr().unwrap();
    drop(probe);
    let mut doc = document(directory.path());
    doc["transports"][0] = json!({"kind": "githubWebhook", "name": "github", "bind": address.to_string(), "secretEnv": "PATH"});
    doc["routes"][0]["transport"] = json!("github");
    doc["routes"][0]["memory"] = json!({"mode": "oneShot"});
    doc["routes"][0]["conversation"] =
        json!({"kind": ["channel"], "container": "owner", "ids": ["owner.repo"]});
    doc["routes"][0]["githubEvents"] = json!(["pull_request"]);
    let mut second = doc["routes"][0].clone();
    second["githubEvents"] = json!(["workflow_run"]);
    doc["routes"].as_array_mut().unwrap().push(second);
    let resolved = load(directory.path(), &doc).await.unwrap();
    let catalog =
        dekopon_config::LocalCatalog::load(directory.path().join("dekopon.yaml")).unwrap();
    let routes =
        std::sync::Arc::new(crate::routes::RoutingTable::bind(&resolved, &catalog).unwrap());
    let body =
        serde_json::to_vec(&crate::transport::github::tests::sample("pull_request")).unwrap();
    let signature = signature_hex(b"secret", &body);
    let client = reqwest::Client::new();
    let mut transport = GithubTransport::new(
        "github".into(),
        address,
        "secret".into(),
        crate::gateway::CurrentGeneration::boot(std::sync::Arc::clone(&routes), Arc::default()),
        None,
    );
    transport.connect().await.unwrap();
    let message = take_github_delivery(
        &mut transport,
        signed_github_request(&client, address, &body, &signature, "first"),
    )
    .await;
    assert_eq!(
        signed_github_request(&client, address, &body, &signature, "first").await,
        reqwest::StatusCode::OK
    );
    assert_eq!(
        message.subject.name().canonical(),
        "drn:github:repo:owner:repo"
    );
    assert_eq!(message.conversation.key(), "owner.repo:7");
    let mut broker = dekopon_test_support::BrokerFixture::answering(
        directory.path(),
        [
            dekopon_broker_protocol::ResponseEnvelope::chat_capabilities(
                vec![capability("repo.read")],
                Vec::new(),
                BTreeMap::new(),
                None,
                Some("repo-principal".parse().unwrap()),
            ),
            dekopon_broker_protocol::ResponseEnvelope::chat_capabilities(
                vec![capability("repo.read")],
                Vec::new(),
                BTreeMap::new(),
                None,
                Some("repo-principal".parse().unwrap()),
            ),
        ],
    );
    let first_subject = message.subject.clone();
    let route = routes.route(&message).expect("routed repo").clone();
    let gate = SessionGate::new(1);
    authorize_github_fixture(message, &route, &gate, &mut broker).await;
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), transport.next())
            .await
            .is_err(),
        "a duplicate must not enqueue a second turn"
    );
    let mut other = crate::transport::github::tests::sample("pull_request");
    other["repository"]["id"] = json!(20);
    other["repository"]["owner"]["login"] = json!("OTHER");
    let other_body = serde_json::to_vec(&other).unwrap();
    let other_signature = signature_hex(b"secret", &other_body);
    assert_eq!(
        signed_github_request(
            &client,
            address,
            &other_body,
            &other_signature,
            "different-repo"
        )
        .await,
        reqwest::StatusCode::OK
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), transport.next())
            .await
            .is_err(),
        "another signed repo cannot use the first repo's route"
    );
    let run_body =
        serde_json::to_vec(&crate::transport::github::tests::sample("workflow_run")).unwrap();
    let run_status = post_signed(
        &client,
        format!("http://{address}/webhooks/github"),
        b"secret",
        run_body,
        &[
            ("x-github-delivery", "run-guid"),
            ("x-github-event", "workflow_run"),
        ],
    )
    .await;
    assert_eq!(run_status.status(), reqwest::StatusCode::OK);
    let mut pending = crate::transport::github::tests::sample("workflow_run");
    pending["action"] = json!("requested");
    pending["workflow_run"]["conclusion"] = Value::Null;
    let pending_run = serde_json::to_vec(&pending).unwrap();
    let pending_status = post_signed(
        &client,
        format!("http://{address}/webhooks/github"),
        b"secret",
        pending_run,
        &[
            ("x-github-delivery", "pending-run-guid"),
            ("x-github-event", "workflow_run"),
        ],
    )
    .await;
    assert_eq!(
        pending_status.status(),
        reqwest::StatusCode::OK,
        "a signed in-progress run with a null conclusion is ignored, not malformed"
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), transport.next())
            .await
            .is_err(),
        "the first selected route lacks workflow_run; the later route cannot claim it"
    );
    for index in 0..1024 {
        let id = format!("evict-{index}");
        let delivery = take_github_delivery(
            &mut transport,
            signed_github_request(&client, address, &body, &signature, &id),
        )
        .await;
        assert_eq!(delivery.message_id.to_string(), id);
    }
    let evicted = take_github_delivery(
        &mut transport,
        signed_github_request(&client, address, &body, &signature, "first"),
    )
    .await;
    assert_eq!(evicted.message_id.to_string(), "first");
    drop(transport);
    tokio::task::yield_now().await;
    let mut restarted = GithubTransport::new(
        "github".into(),
        address,
        "secret".into(),
        crate::gateway::CurrentGeneration::boot(routes, Arc::default()),
        None,
    );
    restarted.connect().await.unwrap();
    let second = take_github_delivery(
        &mut restarted,
        signed_github_request(&client, address, &body, &signature, "first"),
    )
    .await;
    assert_eq!(second.subject, first_subject);
    authorize_github_fixture(second, &route, &gate, &mut broker).await;
}

#[tokio::test]
async fn github_and_whatsapp_share_one_listener_with_distinct_secrets() {
    use crate::transport::{ChatTransport, TransportEvent, github::GithubTransport};
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = probe.local_addr().unwrap();
    drop(probe);
    let wa = whatsapp_transport(
        "wa",
        address,
        "http://127.0.0.1:9",
        "wa-secret",
        LivenessSettings::default(),
    );
    let combined = GithubTransport::new(
        "github".into(),
        address,
        "gh-secret".into(),
        crate::gateway::CurrentGeneration::boot(Arc::default(), Arc::default()),
        Some(wa),
    );
    let mut drivers = BTreeMap::new();
    let mut fetchers = HashMap::new();
    let mut owners = HashMap::new();
    let mut combined =
        crate::register_transport(Box::new(combined), &mut drivers, &mut fetchers, &mut owners);
    assert!(drivers.contains_key("github") && drivers.contains_key("wa"));
    assert!(fetchers.contains_key("wa"));
    assert!(!fetchers.contains_key("github"));
    let lone = whatsapp_transport(
        "wa-alone",
        address,
        "http://127.0.0.1:9",
        "wa-secret",
        LivenessSettings::default(),
    );
    let _lone = crate::register_transport(Box::new(lone), &mut drivers, &mut fetchers, &mut owners);
    assert!(drivers.contains_key("wa-alone") && fetchers.contains_key("wa-alone"));
    combined.connect().await.unwrap();
    let client = reqwest::Client::new();
    let challenge = client
        .get(format!(
            "http://{address}/wa?hub.mode=subscribe&hub.verify_token=verify&hub.challenge=ok"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(challenge.text().await.unwrap(), "ok");
    let body = serde_json::to_vec(
        &json!({"object":"whatsapp_business_account", "entry":[{"id":"123",
        "changes":[{"field":"messages","value":{"messaging_product":"whatsapp",
        "metadata":{"phone_number_id":"456"},"contacts":[{"wa_id":"1603"}],
        "messages":[{"id":"wamid.1","from":"1603","type":"text","text":{"body":"hello"}}]}}]}]}),
    )
    .unwrap();
    let response = post_signed(
        &client,
        format!("http://{address}/wa"),
        b"wa-secret",
        body,
        &[],
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert!(
        matches!(combined.next().await.unwrap(), TransportEvent::Connected { name, .. } if name == "wa")
    );
    let TransportEvent::Message(message) = combined.next().await.unwrap() else {
        panic!("WhatsApp still queues")
    };
    assert_eq!(
        message.subject.name().canonical(),
        "drn:whatsapp:number::1603"
    );
}
