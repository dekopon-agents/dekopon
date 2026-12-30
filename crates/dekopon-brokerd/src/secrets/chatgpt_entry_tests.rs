use std::os::unix::fs::PermissionsExt as _;

use super::{
    SecretMapError, load,
    test_support::{chatgpt_auth_document, minted_map, uid, write},
};

#[tokio::test]
async fn a_chatgpt_auth_file_cannot_become_another_entrys_secret_material() {
    let directory = tempfile::tempdir().expect("temporary directory");
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))
        .expect("private directory");
    let auth = directory.path().join("auth.json");
    write(&auth, chatgpt_auth_document().as_bytes()).await;
    let map = directory.path().join("map.yaml");
    let chatgpt = format!(
        "  - drn: drn:secret:chatgpt/image\n    destinations: [chatgpt.com]\n    source: {{ kind: chatgptSubscription, authFile: {} }}\n",
        auth.display()
    );
    let projected = format!(
        "  - drn: drn:secret:chatgpt/refresh\n    destinations: [chatgpt.com]\n    source: {{ kind: secureFile, path: {} }}\n    projection: {{ format: json, pointer: /refresh }}\n",
        auth.display()
    );
    let both = format!(
        "{}{}",
        minted_map(&chatgpt),
        minted_map(&projected)
            .split_once("secrets:\n")
            .expect("one entry")
            .1
            .replace("id: minted", "id: projected")
    );
    write(&map, both.as_bytes()).await;
    let Err(SecretMapError::Validation { problems }) = load(&map, uid()).await else {
        panic!("the auth file must stay bootstrap, never material");
    };
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("is also a backend bootstrap credential")),
        "{problems:?}"
    );
}

#[tokio::test]
async fn chatgpt_credential_load_is_reported_only_at_boot_and_when_a_change_applies() {
    use crate::tests::{ManagedBroker, candidate_or_refusal, write_config, write_owner_only};
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let directory = broker.directory.path().canonicalize().unwrap();
    let auth = directory.join("auth.json");
    let before = chatgpt_auth_document();
    write_owner_only(&auth, before.as_bytes());
    const ROTATED: &str = "rotated-fixture-refresh-token";
    const BEFORE_EXPIRY: &str = "4102444800000";
    const AFTER_EXPIRY: &str = "4102444800001";
    let rotated = before
        .replace("fixture-refresh-token", ROTATED)
        .replace(BEFORE_EXPIRY, AFTER_EXPIRY);
    let replacement = directory.join("replacement.json");
    write_owner_only(&replacement, rotated.as_bytes());
    let reads = crate::private_read_witness::TrackedRead::new(&auth);
    reads.replace_after_next_read(replacement);

    let mut config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(broker.config()).unwrap()).unwrap();
    config["secretMapPath"] = serde_json::json!("map.yaml");
    config["capabilities"]["cli-probe"]["constraints"]["http"] = serde_json::json!({
        "allowedHosts": ["chatgpt.com"], "allowedMethods": ["POST"], "maxRequests": 1,
        "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    write_config(&broker.config(), &config);
    let entry = format!(
        "  - drn: drn:secret:chatgpt/image\n    destinations: [chatgpt.com]\n    source: {{ kind: chatgptSubscription, authFile: {} }}\n",
        auth.display()
    );
    let map = minted_map(&entry).replace("http-probe.fetch", "cli-probe.upper");
    write_owner_only(&directory.join("map.yaml"), map.as_bytes());

    let capture = dekopon_test_support::CaptureLayer::new();
    let loaded = || {
        capture.events_where(
            "dekopon_brokerd",
            &[("message", "broker.chatgpt.credential.loaded")],
        )
    };
    async {
        let (candidate, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        let owner = crate::Coordination::new(broker.config(), candidate.unwrap());
        let digest = owner.active().digest.clone();
        assert_eq!(loaded().len(), 1);
        assert_eq!(loaded()[0].field("expires_at"), Some(BEFORE_EXPIRY));
        assert_eq!(std::fs::read(&auth).unwrap(), rotated.as_bytes());
        assert_eq!(
            crate::tests::reloaded(&owner).await,
            (digest.clone(), crate::tests::Reload::Applied)
        );
        for _ in 0..10 {
            assert_eq!(
                crate::tests::reloaded(&owner).await,
                (digest.clone(), crate::tests::Reload::Unchanged)
            );
        }
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;

    assert_eq!(reads.count(), 12);
    let events = loaded();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].field("expires_at"), Some(AFTER_EXPIRY));
    for event in events {
        assert_eq!(event.field("credential"), Some("drn:secret:chatgpt/image"));
        assert_eq!(event.field("path"), auth.to_str());
    }
    let captured = capture.text();
    let fixture: serde_json::Value = serde_json::from_str(&before).unwrap();
    for secret in [
        "fixture-refresh-token",
        ROTATED,
        fixture["access"].as_str().unwrap(),
    ] {
        assert!(!captured.contains(secret));
    }
}

#[tokio::test]
async fn a_chatgpt_auth_file_cannot_serve_two_entries() {
    let directory = tempfile::tempdir().expect("temporary directory");
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))
        .expect("private directory");
    let auth = directory.path().join("auth.json");
    write(&auth, chatgpt_auth_document().as_bytes()).await;
    let map = directory.path().join("map.yaml");
    let first = format!(
        "  - drn: drn:secret:chatgpt/first\n    destinations: [chatgpt.com]\n    source: {{ kind: chatgptSubscription, authFile: {} }}\n",
        auth.display()
    );
    let second = format!(
        "  - drn: drn:secret:chatgpt/second\n    destinations: [chatgpt.com]\n    source: {{ kind: chatgptSubscription, authFile: {} }}\n",
        auth.display()
    );
    let document = format!(
        "{}{}",
        minted_map(&first),
        minted_map(&second)
            .split_once("secrets:\n")
            .expect("one entry")
            .1
            .replace("id: minted", "id: second")
    );
    write(&map, document.as_bytes()).await;

    let Err(SecretMapError::Validation { problems }) = load(&map, uid()).await else {
        panic!("one authFile must belong to one entry");
    };
    assert!(
        problems.iter().any(|problem| {
            problem
                == &format!(
                    "secret path {} is used by secret-map entries drn:secret:chatgpt/first, drn:secret:chatgpt/second",
                    auth.display()
                )
        }),
        "{problems:?}"
    );
}

#[tokio::test]
async fn chatgpt_and_github_app_entries_open_their_locators_and_take_no_projection() {
    let directory = tempfile::tempdir().expect("temporary directory");
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))
        .expect("private directory");
    let auth = directory.path().join("auth.json");
    write(&auth, chatgpt_auth_document().as_bytes()).await;
    let key = directory.path().join("github-app.pem");
    write(
        &key,
        include_bytes!("../../tests/fixture/github-app-test-only.pem"),
    )
    .await;
    let map = directory.path().join("map.yaml");
    let chatgpt = format!(
        "  - drn: drn:secret:chatgpt/image\n    destinations: [chatgpt.com]\n    source: {{ kind: chatgptSubscription, authFile: {} }}\n",
        auth.display()
    );
    let github = format!(
        "  - drn: drn:secret:github/app\n    destinations: [chatgpt.com]\n    source: {{ kind: githubApp, appId: 1000001, installationId: 2000002, privateKey: {} }}\n",
        key.display()
    );
    let both = format!(
        "{}{}",
        minted_map(&chatgpt),
        minted_map(&github)
            .split_once("secrets:\n")
            .expect("one entry")
            .1
            .replace("id: minted", "id: minted-app")
    );
    write(&map, both.as_bytes()).await;
    let loaded = super::load_with_bytes(&map, uid())
        .await
        .expect("both minted sources open");
    assert_eq!(loaded.chatgpt.len(), 1);
    assert_eq!(loaded.catalog.drns().count(), 2);

    write(
        &map,
        minted_map(&format!(
            "{chatgpt}    projection: {{ format: json, pointer: /token }}\n"
        ))
        .as_bytes(),
    )
    .await;
    let Err(SecretMapError::Validation { problems }) = load(&map, uid()).await else {
        panic!("a minted source refuses a projection");
    };
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("mints its own token and takes no projection")),
        "{problems:?}"
    );
}
