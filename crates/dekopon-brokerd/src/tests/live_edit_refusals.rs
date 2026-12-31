use super::*;

#[tokio::test]
async fn a_refused_live_edit_names_what_boot_names_and_the_old_settings_keep_serving() {
    use dekopon_broker_protocol::{Attestation, BrokerClient, FrameLimits};
    use tracing_subscriber::prelude::*;

    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let token = broker.directory.path().join("token");
    write_owner_only(&token, b"fixture-token");
    let policy_path = broker.directory.path().join("policies.cedar");
    let map_path = broker.directory.path().join("secret-map.yaml");
    let policy = |secret: &str| {
        format!(
            r#"@id("support-may-pick-audit")
            permit(principal, action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"{secret}");"#
        )
    };
    let map = |capability: &str| {
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:tracker/audit\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [api.example.test]\n    bindings:\n      - id: tracker-support\n        capabilities: [{capability}]\n        sink: httpBearer\n        allowedHosts: [api.example.test]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            token.display()
        )
    };
    let good_policy = format!(
        "{}\n{}",
        fs::read_to_string(&policy_path).unwrap(),
        policy("drn:secret:tracker/audit")
    );
    let good_map = map("cli-probe.upper");
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["secretMapPath"] = json!("secret-map.yaml");
    document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["api.example.test"],
        "allowedMethods": ["GET"], "maxRequests": 1,
        "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    write_config(&broker.config(), &document);
    write_owner_only(&policy_path, good_policy.as_bytes());
    write_owner_only(&map_path, good_map.as_bytes());

    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = broker.serve(async { stopped.await.unwrap() });
    broker.ready(&task).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let active = client.observe_generation().await.unwrap().digest;
    let refused_for = |reason: &str| {
        capture
            .events_where("dekopon_brokerd", &[("message", "broker.reload.refused")])
            .iter()
            .any(|event| event.field("error") == Some(reason))
    };

    let misspelled_login = policy("drn:secret:tracker/adit");
    let misspelled_capability = map("curl.fetch");
    for (bad_policy, bad_map, reason) in [
        (
            misspelled_login.as_str(),
            good_map.as_str(),
            r#"policy support-may-pick-audit names undeclared secret "drn:secret:tracker/adit""#,
        ),
        (
            good_policy.as_str(),
            misspelled_capability.as_str(),
            r#"broker policy could not start: secret binding "tracker-support" names capability curl.fetch with no constraint set"#,
        ),
    ] {
        write_owner_only(&policy_path, bad_policy.as_bytes());
        write_owner_only(&map_path, bad_map.as_bytes());
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !refused_for(reason) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the broker refuses its own edit: {reason}"));
        assert_eq!(client.observe_generation().await.unwrap().digest, active);
        let (_, boot) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
        assert!(
            matches!(boot.problems.as_slice(), [problem]
                if dekopon_core::error_chain(problem).ends_with(reason)),
            "{boot:?}"
        );
        let claim = Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap());
        let surface = client.session_surface(Some(claim)).await.unwrap();
        assert!(
            surface
                .capabilities
                .iter()
                .any(|item| item.capability.id.as_str() == "cli-probe.upper")
        );
    }
    stop.send(()).unwrap();
    stopped_within(task).await.unwrap();
}
