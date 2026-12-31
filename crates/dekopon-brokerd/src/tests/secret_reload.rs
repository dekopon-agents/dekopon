use super::*;

fn enable_managed_oauth(broker: &ManagedBroker) -> std::path::PathBuf {
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["secretMapPath"] = json!("bindings.yaml");
    document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["a.example.test"],
        "allowedMethods": ["GET"], "maxRequests": 1,
        "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    write_config(&broker.config(), &document);
    broker.directory.path().join("bindings.yaml")
}

fn managed_oauth_map(record: &Path, revision: &str, name: &str) -> String {
    format!(
        "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: {revision}\nsecrets:\n  - drn: drn:secret:oauth/{name}\n    source: {{ kind: oauth2Refresh, recordPath: {}, tokenEndpoint: https://auth.example.test/token, clientId: public-client-id }}\n    destinations: [a.example.test]\n    bindings:\n      - id: api-token\n        capabilities: [cli-probe.upper]\n        sink: httpBearer\n        allowedHosts: [a.example.test]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
        record.display()
    )
}

const SEALED_OAUTH_RECORD: &[u8] =
    br#"{"version":2,"state":"sealed","since":10,"cause":"reauthorization-required"}"#;

#[tokio::test]
async fn a_malformed_oauth_record_is_reported_at_boot_and_per_real_change_not_per_poll() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let record = broker
        .directory
        .path()
        .canonicalize()
        .unwrap()
        .join("record.json");
    write_owner_only(&record, b"{\"state\":");
    let bindings = enable_managed_oauth(&broker);
    let map = |revision: &str| managed_oauth_map(&record, revision, "one");
    write_owner_only(&bindings, map("one").as_bytes());
    let capture = dekopon_test_support::CaptureLayer::new();
    let reported = || {
        capture
            .events_where(
                "dekopon_brokerd",
                &[("message", "broker.credential.record.invalid")],
            )
            .len()
    };
    let recoveries = || {
        capture.events_where(
            "dekopon_brokerd",
            &[("message", "broker.credential.record.recovered")],
        )
    };
    async {
        let (active, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        assert_eq!(reported(), 1, "boot reports the record");
        let owner = crate::Coordination::new(broker.config(), active.unwrap());
        let digest = owner.active().digest.clone();
        for _ in 0..2 {
            assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
        }
        assert_eq!(reported(), 1, "an unchanged poll does not inspect");
        write_owner_only(&bindings, map("two").as_bytes());
        let (next, outcome) = reloaded(&owner).await;
        assert_eq!(outcome, Reload::Applied);
        assert_eq!(reloaded(&owner).await, (next.clone(), Reload::Unchanged));
        assert_eq!(reported(), 2, "an applied change reports once");
        assert!(recoveries().is_empty());

        fs::remove_file(&record).unwrap();
        write_owner_only(&bindings, map("three").as_bytes());
        let (_, outcome) = reloaded(&owner).await;
        assert_eq!(outcome, Reload::Applied);
        assert!(
            recoveries().is_empty(),
            "a missing record is not a valid record"
        );

        write_owner_only(&record, SEALED_OAUTH_RECORD);
        write_owner_only(&bindings, map("four").as_bytes());
        let (repaired, outcome) = reloaded(&owner).await;
        assert_eq!(outcome, Reload::Applied);
        let recovered = recoveries();
        assert_eq!(recovered.len(), 1);
        assert_eq!(
            recovered[0].field("generation.digest"),
            Some(repaired.as_str())
        );
        let record_digest: String = Sha256::digest("drn:secret:oauth/one")
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            recovered[0].field("credential.digest"),
            Some(record_digest.as_str())
        );

        write_owner_only(&bindings, map("five").as_bytes());
        let (_, outcome) = reloaded(&owner).await;
        assert_eq!(outcome, Reload::Applied);
        assert_eq!(recoveries().len(), 1);
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
}

#[tokio::test]
async fn preparation_uses_the_validated_private_read_for_runtime_and_digest() {
    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let bindings = broker.directory.path().join("bindings.yaml");
    let secret = broker.directory.path().join("token");
    write_owner_only(&secret, b"fixture-token");
    let map = |host: &str| {
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:api/token\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [{host}]\n    bindings:\n      - id: api-token\n        capabilities: [cli-probe.upper]\n        sink: httpBearer\n        allowedHosts: [{host}]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            secret.display()
        )
    };
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["secretMapPath"] = json!("bindings.yaml");
    document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["a.example.test", "b.example.test"],
        "allowedMethods": ["GET"], "maxRequests": 1,
        "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    write_config(&broker.config(), &document);
    write_owner_only(&bindings, map("a.example.test").as_bytes());
    let binding_reads = crate::private_read_witness::TrackedRead::new(&bindings);
    let (active, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert_eq!(binding_reads.count(), 1, "boot secret map read once");
    let active = active.unwrap();
    let mut observed = active.snapshot.clone();
    observed
        .record_authority_references(Some(&binding_reads.last_bytes()))
        .unwrap();
    assert_eq!(
        active.digest,
        observed.digest().unwrap(),
        "boot reference digest comes from runtime input"
    );
    binding_reads.reset();
    let owner = crate::Coordination::new(broker.config(), active);
    let old = owner.active().digest.clone();
    write_owner_only(&bindings, map("b.example.test").as_bytes());
    let hook: std::sync::Arc<dyn Fn() + Send + Sync> = std::sync::Arc::new(move || {
        write_owner_only(&bindings, b"not-a-secret-map");
    });
    let (digest, outcome) = crate::AFTER_PRIVATE_READ
        .scope(hook, reloaded(&owner))
        .await;
    assert_eq!(outcome, Reload::Applied);
    assert_eq!(binding_reads.count(), 1, "reload secret map read once");
    let mut observed = owner.active().snapshot.clone();
    observed
        .record_authority_references(Some(&binding_reads.last_bytes()))
        .unwrap();
    assert_eq!(
        digest,
        observed.digest().unwrap(),
        "reloaded digest comes from runtime input"
    );
    assert_ne!(digest, old);
    assert_eq!(reloaded(&owner).await, (digest, Reload::Refused));
}

#[tokio::test]
async fn secret_map_reference_edits_change_digest_but_reordering_does_not() {
    let root = tempfile::tempdir().unwrap();
    let bindings = root.path().join("bindings.yaml");
    let map = |destination: &str| {
        format!("secrets:\n  - drn: example\n    bindings:\n      - destination: {destination}\n")
    };
    write_owner_only(&bindings, map("first").as_bytes());
    let snapshot = || {
        let mut snapshot = crate::config::ConfigSnapshot::default();
        snapshot
            .record_authority_references(Some(&std::fs::read(&bindings).unwrap()))
            .unwrap();
        snapshot.digest().unwrap()
    };
    let initial = snapshot();
    write_owner_only(&bindings, map("second").as_bytes());
    let binding = snapshot();
    assert_ne!(initial, binding);
    write_owner_only(
        &bindings,
        b"secrets:\n  - bindings:\n      - destination: second\n    drn: example\n",
    );
    assert_eq!(binding, snapshot());
}
