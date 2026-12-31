use super::*;

const GITHUB_APP_KEY: &[u8] = include_bytes!("../../tests/fixture/github-app-test-only.pem");

async fn generation_with_github_app_map() -> (ManagedBroker, std::path::PathBuf, crate::Coordination)
{
    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let directory = broker.directory.path().canonicalize().unwrap();
    let key = directory.join("github-app.pem");
    write_owner_only(&key, GITHUB_APP_KEY);
    let map = directory.join("secret-map.yaml");
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["secretMapPath"] = json!("secret-map.yaml");
    document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["api.github.com"],
        "allowedMethods": ["GET"], "maxRequests": 1,
        "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    write_config(&broker.config(), &document);
    write_owner_only(
        &map,
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: one\nsecrets:\n  - drn: drn:secret:github/app\n    destinations: [api.github.com]\n    source: {{ kind: githubApp, appId: 1000001, installationId: 2000002, privateKey: {} }}\n    bindings:\n      - id: github-app\n        capabilities: [cli-probe.upper]\n        sink: httpBearer\n        allowedHosts: [api.github.com]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            key.display()
        )
        .as_bytes(),
    );
    let (candidate, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let owner = crate::Coordination::new(broker.config(), candidate.expect("boot generation"));
    (broker, key, owner)
}

#[tokio::test]
async fn unchanged_private_inputs_emit_no_broker_activation() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let (_broker, _key, owner) = generation_with_github_app_map().await;
    let digest = owner.active().digest.clone();
    let capture = dekopon_test_support::CaptureLayer::new();
    async {
        assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
        assert_eq!(owner.active().digest, digest);
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    assert!(
        capture
            .events_where("dekopon_brokerd", &[("message", "broker.reload.applied")])
            .is_empty()
    );
}

#[tokio::test]
async fn rotating_only_a_github_app_key_applies_once_and_reads_it_once_per_poll() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let (_broker, key, owner) = generation_with_github_app_map().await;
    let reads = crate::private_read_witness::TrackedRead::new(&key);
    let digest = owner.active().digest.clone();
    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
    assert_eq!(reads.count(), 1, "one key read per poll");
    write_owner_only(&key, &[b"\n".as_slice(), GITHUB_APP_KEY].concat());
    let capture = dekopon_test_support::CaptureLayer::new();
    async {
        assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Applied));
        assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    assert_eq!(reads.count(), 3, "one key read per poll");
    let applied = capture.events_where("dekopon_brokerd", &[("message", "broker.reload.applied")]);
    assert_eq!(applied.len(), 1);
}

#[tokio::test]
async fn a_lock_and_settings_changed_between_two_ticks_end_the_broker_with_the_lock_change() {
    use crate::self_reload::{BrokerStop, poll};

    let (broker, key, owner) = generation_with_github_app_map().await;
    let owner = std::sync::Arc::new(owner);
    let booted = owner.active().digest.clone();
    let settings_reads = crate::private_read_witness::TrackedRead::new(&key);
    broker.publish_lock('2');
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );

    let stop = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        poll(std::sync::Arc::clone(&owner), LOCK_POLL),
    )
    .await
    .expect("the changed lock ends the task");

    assert!(matches!(stop, BrokerStop::LockChanged), "{stop:?}");
    assert_ne!(owner.active().digest, booted);
    assert_eq!(
        settings_reads.count(),
        1,
        "the tick that confirms the lock change ends before the settings"
    );
}

#[tokio::test]
async fn a_broker_without_a_provider_lock_still_reloads_its_settings() {
    let fixture = ResidentFixture::boot().await;
    assert!(fixture.active.provider_lock.is_none());
    let booted = fixture.active.digest.clone();
    let owner = std::sync::Arc::new(crate::Coordination::new(
        fixture.path.clone(),
        fixture.active,
    ));
    write_owner_only(
        &fixture.cedar,
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );

    let applied = async {
        while owner.active().digest == booted {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::select! {
            stop = crate::self_reload::poll(std::sync::Arc::clone(&owner), LOCK_POLL) => {
                panic!("the task ended: {stop:?}")
            }
            () = applied => {}
        }
    })
    .await
    .expect("the edit is applied");
}

#[tokio::test]
async fn a_refused_reload_is_reported_once_until_a_repair_commits() {
    use std::os::unix::fs::PermissionsExt as _;

    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let (_broker, key, owner) = generation_with_github_app_map().await;
    fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();
    let digest = owner.active().digest.clone();
    let capture = dekopon_test_support::CaptureLayer::new();
    let recovered =
        || capture.events_where("dekopon_brokerd", &[("message", "broker.reload.recovered")]);
    async {
        for _ in 0..3 {
            assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Refused));
        }
        assert_eq!(owner.active().digest, digest);
        assert!(recovered().is_empty());
        write_owner_only(&key, &[b"\n".as_slice(), GITHUB_APP_KEY].concat());
        assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Applied));
        assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    let refused = capture.events_where("dekopon_brokerd", &[("message", "broker.reload.refused")]);
    assert_eq!(refused.len(), 1);
    assert_eq!(
        refused[0].field("active_generation.digest"),
        Some(digest.as_str())
    );
    let rejected = refused[0].field("rejected_generation.digest").unwrap();
    assert_eq!(rejected.len(), 64);
    assert!(rejected.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let recovered = recovered();
    assert_eq!(recovered.len(), 1);
    assert_eq!(
        recovered[0].field("generation.digest"),
        Some(digest.as_str())
    );
    assert_eq!(
        recovered[0].field("rejected_generation.digest"),
        Some(rejected)
    );
    let error = refused[0].field("error").expect("refusal reason");
    assert!(
        error.contains(&format!(
            "drn:secret:github/app privateKey {} is not trusted input (insecure-mode)",
            key.display()
        )),
        "{error}"
    );
    assert!(error.contains("has mode 0644"), "{error}");
    assert!(!error.contains("PRIVATE KEY"), "{error}");
}

#[tokio::test]
async fn an_unchanged_poll_keeps_the_active_generation_without_preparing_a_broker() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let (_broker, key, owner) = generation_with_github_app_map().await;
    let reads = crate::private_read_witness::TrackedRead::new(&key);
    let prepares = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&prepares);
    let active = owner.active();
    let digest = active.digest.clone();
    crate::BEFORE_BROKER_PREPARE
        .scope(
            Arc::new(move || {
                counter.fetch_add(1, Ordering::SeqCst);
            }),
            async {
                for _ in 0..2 {
                    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
                }
                assert_eq!(prepares.load(Ordering::SeqCst), 0);
                assert_eq!(reads.count(), 2, "one trusted private read per poll");
                assert!(Arc::ptr_eq(&owner.active(), &active));
                write_owner_only(&key, &[b"\n".as_slice(), GITHUB_APP_KEY].concat());
                assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Applied));
                assert_eq!(prepares.load(Ordering::SeqCst), 1);
            },
        )
        .await;
}

#[tokio::test]
async fn a_fragment_edit_after_unchanged_polls_applies() {
    let uid = current_uid();
    let root = tempfile::tempdir().unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).unwrap();
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm")).unwrap();
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    let mut host = attested_document(uid);
    let object = host.as_object_mut().unwrap();
    let principals = object.remove("principals").unwrap();
    object.remove("capabilities");
    object.remove("policiesPath");
    object.insert("providers".to_owned(), json!(["../cli-probe.wasm"]));
    object.insert(
        "identities".to_owned(),
        json!([{
            "uid": uid,
            "principal": "dekopon-gatewayd",
            "actor": {"type": "service", "principal": "dekopon-gatewayd"},
            "attestor": {}
        }]),
    );
    write_config(&directory.join("host.yaml"), &host);
    write_config(
        &directory.join("people.yaml"),
        &json!({"apiVersion": config::CONFIG_API_VERSION, "principals": principals}),
    );
    let mut probe = json!({
        "apiVersion": config::CONFIG_API_VERSION,
        "capabilities": probe_capabilities()
    });
    write_config(&directory.join("probe.yaml"), &probe);
    write_owner_only(&directory.join("probe.cedar"), POLICIES.as_bytes());
    let (active, report) = candidate_or_refusal(&directory, crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let owner = crate::Coordination::new(directory.clone(), active.expect("fragment boot"));
    let digest = owner.active().digest.clone();
    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
    probe["capabilities"]["cli-probe"]["constraints"]["timeoutMs"] = json!(20_000);
    write_config(&directory.join("probe.yaml"), &probe);
    let (next, outcome) = reloaded(&owner).await;
    assert_eq!(outcome, Reload::Applied);
    assert_ne!(next, digest);
    assert_eq!(reloaded(&owner).await, (next.clone(), Reload::Unchanged));
}

#[tokio::test]
async fn unchanged_poll_reads_the_private_file_once_before_answering_active() {
    let (_broker, key, owner) = generation_with_github_app_map().await;
    let tracked = crate::private_read_witness::TrackedRead::new(&key);
    let digest = owner.active().digest.clone();
    let polled = reloaded(&owner).await;
    assert_eq!(tracked.count(), 1, "one validated private read per poll");
    assert_eq!(polled, (digest, Reload::Unchanged));
}
