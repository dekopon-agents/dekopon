use super::*;

#[tokio::test]
async fn a_policy_edit_swaps_in_one_step_and_records_what_it_loaded() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let fixture = ResidentFixture::boot().await;
    let old_digest = fixture.active.digest.clone();
    let old_policy = fixture.active.ready.broker.policy_digest().to_owned();
    let owner = crate::Coordination::new(fixture.path.clone(), fixture.active);
    write_owner_only(
        &fixture.cedar,
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let capture = dekopon_test_support::CaptureLayer::new();
    let (next_digest, outcome) = reloaded(&owner)
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert_eq!(outcome, Reload::Applied);
    assert_ne!(next_digest, old_digest);
    assert_ne!(owner.active().ready.broker.policy_digest(), old_policy);
    let loaded = capture.events_where(
        "dekopon_broker::audit",
        &[("audit.event", "broker.policy.loaded")],
    );
    assert_eq!(loaded.len(), 1);
    assert_eq!(
        loaded[0].field("policy.digest"),
        Some(owner.active().ready.broker.policy_digest())
    );
    assert_eq!(
        loaded[0].field("identity.digest"),
        Some(owner.active().ready.identity_digest.as_str())
    );
    let applied = capture.events_where("dekopon_brokerd", &[("message", "broker.reload.applied")]);
    assert_eq!(applied.len(), 1);
    assert_eq!(
        applied[0].field("generation.digest"),
        Some(next_digest.as_str())
    );
    assert_eq!(applied[0].field("category.count"), Some("1"));
    assert_eq!(applied[0].field("categories"), Some("policies"));
    assert!(
        capture
            .events_where(
                "dekopon_broker::audit",
                &[("audit.event", "broker_reload_applied")]
            )
            .is_empty()
    );
}

#[tokio::test]
async fn reload_warns_once_when_a_permitted_command_lacks_a_constraint_set() {
    use tracing_subscriber::prelude::*;

    let mut fixture = ResidentFixture::boot().await;
    let owner = crate::Coordination::new(fixture.path.clone(), fixture.active);
    let (_, upper) = POLICIES.split_at(POLICIES.find("@id(\"chat-agent-upper\")").unwrap());
    let reverse = upper.replace("upper", "reverse");
    write_owner_only(&fixture.cedar, format!("{POLICIES}\n{reverse}").as_bytes());

    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let warnings = || {
        capture.events_where(
            "dekopon_brokerd::audit",
            &[
                ("audit.event", "config.startup.warning"),
                ("reason", "unconstrained-capability"),
            ],
        )
    };
    assert_eq!(reloaded(&owner).await.1, Reload::Applied);
    let logged = warnings();
    assert_eq!(logged.len(), 1);
    assert_eq!(logged[0].field("capability.id"), Some("cli-probe.reverse"));
    assert_eq!(reloaded(&owner).await.1, Reload::Unchanged);
    assert_eq!(warnings().len(), 1);

    fixture.document["capabilities"]["cli-probe"]["capabilities"]["cli-probe.reverse"] = json!({});
    write_config(&fixture.path, &fixture.document);
    assert_eq!(reloaded(&owner).await.1, Reload::Applied);
    assert_eq!(warnings().len(), 1);
}

#[tokio::test]
async fn projected_grants_change_on_one_live_broker_and_a_bad_edit_keeps_the_last_policy() {
    use std::os::unix::fs::symlink;

    use dekopon_broker_protocol::{Attestation, BrokerClient, FrameLimits};
    use tracing_subscriber::prelude::*;

    let fixture = ManagedBroker::gateway();
    fixture.publish_lock('1');
    let root = fixture.directory.path().join("broker.d");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o777)).unwrap();
    let mut host: serde_json::Value =
        serde_json::from_slice(&fs::read(fixture.config()).unwrap()).unwrap();
    let peers = host.as_object_mut().unwrap().remove("identities").unwrap();
    host.as_object_mut().unwrap().remove("policiesPath");
    host["socketPath"] = json!("../broker.sock");
    host["providerSet"] = json!({"lockPath": "../providers.lock.yaml", "storePath": "../store"});
    let policy = fs::read_to_string(fixture.directory.path().join("policies.cedar")).unwrap();
    let (prompt, grant) = policy.split_at(policy.find("@id(\"chat-agent-upper\")").unwrap());
    let publish = |name: &str, extra: &[(&str, &str)]| {
        let generation = root.join(name);
        fs::create_dir(&generation).unwrap();
        write_config(&generation.join("host.yaml"), &host);
        write_config(
            &generation.join("peers@chart.yaml"),
            &json!({"apiVersion": config::CONFIG_API_VERSION, "identities": peers}),
        );
        fs::write(generation.join("prompt.cedar"), prompt).unwrap();
        for (key, body) in extra {
            fs::write(generation.join(key), body).unwrap();
        }
        symlink(name, root.join("..data_tmp")).unwrap();
        fs::rename(root.join("..data_tmp"), root.join("..data")).unwrap();
        for entry in fs::read_dir(&generation).unwrap() {
            let key = entry.unwrap().file_name();
            fs::set_permissions(generation.join(&key), fs::Permissions::from_mode(0o444)).unwrap();
            if !root.join(&key).is_symlink() {
                symlink(Path::new("..data").join(&key), root.join(key)).unwrap();
            }
        }
        for entry in fs::read_dir(&root).unwrap() {
            let path = entry.unwrap().path();
            if path.is_symlink() && !path.exists() {
                fs::remove_file(path).unwrap();
            }
        }
    };

    publish("..initial", &[(".disabled.cedar", grant)]);
    assert!(matches!(
        config::load(&root, current_uid()).await,
        Err(config::ConfigError::Projection(
            dekopon_core::projection::ProjectionError::Untrusted { .. }
        ))
    ));
    READ_ONLY_MOUNT.set(Some(root.clone()));
    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(crate::serve(
        root.clone(),
        async { stopped.await.unwrap() },
        crate::ShutdownDeadline::default(),
        LOCK_POLL,
    ));
    fixture.ready(&task).await;
    let client =
        BrokerClient::new(fixture.socket(), current_uid(), FrameLimits::default()).unwrap();
    let granted = async || {
        let claim = Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap());
        let surface = client.session_surface(Some(claim)).await.unwrap();
        surface
            .capabilities
            .iter()
            .any(|item| item.capability.id.as_str() == "cli-probe.upper")
    };
    let polled = async |want: bool| {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while granted().await != want {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the broker applies its own edit");
    };
    let refused_for = |reason: &str| {
        capture
            .events_where("dekopon_brokerd", &[("message", "broker.reload.refused")])
            .iter()
            .any(|event| event.field("error") == Some(reason))
    };

    assert!(!granted().await);
    publish("..added", &[("grant.cedar", grant)]);
    polled(true).await;
    publish(
        "..removed",
        &[
            (".disabled.cedar", grant),
            (".disabled.yaml", "socketPath: /elsewhere.sock"),
            ("README", "notes"),
        ],
    );
    polled(false).await;

    let active = client.observe_generation().await.unwrap().digest;
    for (name, key, body, reason) in [
        (
            "..collision",
            "peers.yaml",
            "{}",
            "broker configuration is invalid: peers.yaml collides with the chart-rendered identities. Rename it or set broker.configDirectory.peers=false",
        ),
        (
            "..resident",
            "limits.yaml",
            "serverLimits: {maxConnections: 12}",
            r#"broker configuration changed restart-required categories: ["serverLimits"]"#,
        ),
        (
            "..invalid-policy",
            "bad.cedar",
            "permit(principal, action, resource);",
            "policy policy0 has no @id annotation; every statement needs one so audit records name it stably",
        ),
        (
            "..broken",
            "bad.yaml",
            "strict: \"open\n",
            "broker configuration is invalid: broker configuration in bad.yaml, line 2, column 1: not strict valid YAML/JSON",
        ),
    ] {
        publish(name, &[("grant.cedar", grant), (key, body)]);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !refused_for(reason) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{name} is refused with its reason"));
        assert_eq!(client.observe_generation().await.unwrap().digest, active);
        assert!(!granted().await);
    }
    publish("..repaired", &[("grant.cedar", grant)]);
    polled(true).await;
    stop.send(()).unwrap();
    stopped_within(task).await.unwrap();
    READ_ONLY_MOUNT.set(None);
}

#[test]
fn a_reload_shows_only_the_position_of_policy_text_cedar_cannot_parse() {
    let sentinel = "private_policy_sentinel";
    let source = dekopon_broker::PolicyBuildError::Parse {
        messages: vec![format!("unexpected token `{sentinel}`")],
        offsets: vec![7],
    };
    assert_eq!(
        crate::reload_entries(&crate::BrokerdError::Policy { path: None, source }),
        ["policy source could not be parsed (byte offsets 7)"]
    );
}

#[tokio::test]
async fn captured_old_broker_leg_retains_its_grant_after_new_policy_activates() {
    use dekopon_broker_protocol::{
        Attestation, BrokerClient, FrameLimits, GenerationOutcome, InvocationOutcome, InvokeAssets,
        Streams,
    };
    use tracing_subscriber::prelude::*;

    let fixture = ManagedBroker::gateway();
    fixture.publish_lock('1');
    let (active, report) = candidate_or_refusal(&fixture.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.unwrap();
    let old_policy = active.ready.broker.policy_digest().to_owned();
    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(crate::serve(
        fixture.config(),
        async {
            stopped.await.unwrap();
        },
        crate::ShutdownDeadline::default(),
        LOCK_POLL,
    ));
    fixture.ready(&task).await;
    let client =
        BrokerClient::new(fixture.socket(), current_uid(), FrameLimits::default()).unwrap();
    let (old_digest, outcome) = digest_outcome(client.observe_generation().await.unwrap());
    assert_eq!(outcome, GenerationOutcome::Active);
    let claim = Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap());
    let (stdin, mut feeder) = std::os::unix::net::UnixStream::pair().unwrap();
    let (stdout, mut receiver) = std::os::unix::net::UnixStream::pair().unwrap();
    let old_client = client.clone();
    let old_leg = tokio::spawn(async move {
        old_client
            .invoke(
                Some(claim.clone()),
                generation_invocation("leg-old", true),
                InvokeAssets {
                    streams: Some(Streams {
                        stdin: Some(stdin.into()),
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
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while capture
            .events_where(
                "dekopon_broker::audit",
                &[
                    ("audit.event", "broker.decision"),
                    ("invocation.id", "leg-old"),
                    ("decision.allowed", "true"),
                ],
            )
            .is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!old_leg.is_finished());
    write_owner_only(
        &fixture.directory.path().join("policies.cedar"),
        POLICIES
            .split("@id(\"chat-agent-upper\")")
            .next()
            .unwrap()
            .replace(
                "context.via == \"gateway\"",
                "context.via == \"dekopon-gatewayd\"",
            )
            .as_bytes(),
    );
    let (next, report) =
        candidate_or_refusal(&fixture.config(), crate::Mode::Reload(&active)).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let digest = next.unwrap().digest;
    assert_eq!(polled_past(&client, &old_digest).await, digest);
    let denied = client
        .invoke(
            Some(Attestation::for_subject(
                slack_subjects(),
                "chat-agent".parse().unwrap(),
            )),
            generation_invocation("leg-new", false),
            InvokeAssets::default(),
            async |_upcall| unreachable!(),
        )
        .await
        .unwrap();
    assert_eq!(denied.result.outcome, InvocationOutcome::Denied);
    std::io::Write::write_all(&mut feeder, b"hello").unwrap();
    drop(feeder);
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(10), old_leg)
            .await
            .unwrap()
            .unwrap(),
        InvocationOutcome::Succeeded
    );
    let old_decision = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.decision"),
            ("invocation.id", "leg-old"),
        ],
    );
    assert_eq!(
        old_decision[0].field("policy.digest"),
        Some(old_policy.as_str())
    );
    let new_decision = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.decision"),
            ("invocation.id", "leg-new"),
        ],
    );
    assert_ne!(
        new_decision[0].field("policy.digest"),
        Some(old_policy.as_str())
    );
    let mut output = Vec::new();
    std::io::Read::read_to_end(&mut receiver, &mut output).unwrap();
    assert_eq!(output, b"{\"text\":\"HELLOHELLO\"}\n");
    stop.send(()).unwrap();
    stopped_within(task).await.unwrap();
}
