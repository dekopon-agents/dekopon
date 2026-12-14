use axum::{Router, http::header::AUTHORIZATION};
use dekopon_broker_protocol::gateway_control::{SETTINGS_PATH, Signer, Verifier};
use dekopon_core::Redacted;
use ring::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair as _},
};
use serde_json::Value;

use crate::{
    control::{
        router,
        tests::{ISSUER, routes, routes_with_authored_prompt, scope},
    },
    store::{DurableSettings, LegacyInputs, SyncMode},
};

use super::*;

const SET_DETAILED: &[u8] = br#"{"set":{"progressDetail":"detailed"}}"#;

fn signed(signer: &Signer, operation: &str, scope: Scope, body: Option<&[u8]>) -> Redacted {
    let now = clock().unwrap().as_secs();
    let hash = body.map(|bytes| Sha256::digest(bytes).into());
    signer
        .sign_http(operation, scope, now, now + 15, hash)
        .unwrap()
}

async fn send(
    router: &Router,
    method: Method,
    assertion: &str,
    media: &str,
    body: &'static [u8],
) -> Response {
    let request = Request::builder()
        .method(method)
        .uri(SETTINGS_PATH)
        .header(AUTHORIZATION, format!("Bearer {assertion}"))
        .header(CONTENT_TYPE, media)
        .body(Body::from(body))
        .unwrap();
    tower_service::Service::call(&mut router.clone(), request)
        .await
        .unwrap()
}

async fn json(response: Response) -> Value {
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn the_settings_handler_binds_the_absolute_patch_and_uses_only_authenticated_dm_ownership() {
    let directory = tempfile::tempdir().unwrap();
    let acquired = DurableStore::acquire(
        &DurableSettings {
            path: directory.path().join("settings.sqlite"),
            sync: SyncMode::Normal,
        },
        &LegacyInputs::default(),
    )
    .unwrap();
    let store = acquired.store;
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let public = Ed25519KeyPair::from_pkcs8(key.as_ref())
        .unwrap()
        .public_key()
        .as_ref()
        .try_into()
        .unwrap();
    let audience = "https://gateway.example";
    let signer = Signer::from_pkcs8(key.as_ref(), ISSUER.to_owned(), audience.to_owned()).unwrap();
    let router = router(
        routes().await,
        Verifier::new(ISSUER.to_owned(), audience.to_owned(), public),
        Some(Arc::clone(&store)),
        crate::children::tests::idle(),
    );
    let mut owner = scope("reviewer", "first");
    owner.transport_kind = Some(ChatTransportKind::Slack);
    owner.conversation.container = Some("t0123abc".to_owned());
    let read = signed(&signer, SETTINGS_READ_OPERATION, owner.clone(), None);
    let before =
        json(send(&router, Method::GET, read.expose(), "application/json", b"").await).await;
    assert_eq!(before["effective"]["progressDetail"], "plain");
    assert!(before["schema"]["properties"]["progressDetail"]["description"].is_string());
    let count: u32 = store
        .hold_for_test()
        .query_row("SELECT count(*) FROM personal_settings", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(count, 0);

    let preview =
        br#"{"preview":true,"set":{"footer":["queueWait","workTime","cache","effort","tokens"]}}"#;
    let proposed = json(patch(&router, &signer, &owner, preview).await).await;
    assert_eq!(
        proposed["effective"]["footerPreview"],
        "queue 180 s · 10 s · 🔥 (retry ☃️) · effort high · 1234 tokens"
    );
    assert_eq!(
        before["effective"]["footerPreview"],
        "model-a · 2 steps · 10 s"
    );
    assert!(before["schema"]["properties"]["footer"]["description"].is_string());
    assert_refuses_invalid_requests(&router, &owner, &signer).await;
    assert_refuses_unlisted_models(&router, &owner, &signer).await;
    assert!(
        store
            .settings(&owner.principal, &owner.agent)
            .unwrap()
            .as_value()
            .is_empty()
    );

    let valid = signed(
        &signer,
        SETTINGS_PATCH_OPERATION,
        owner.clone(),
        Some(SET_DETAILED),
    );
    let after = json(
        send(
            &router,
            Method::PATCH,
            valid.expose(),
            "application/json",
            SET_DETAILED,
        )
        .await,
    )
    .await;
    assert_eq!(after["effective"]["progressDetail"], "detailed");
    let mut bob = owner.clone();
    bob.principal = "bob".parse().unwrap();
    bob.subject = "drn:slack:user:t0123abc:u7abc".parse().unwrap();
    let bob_read = signed(&signer, SETTINGS_READ_OPERATION, bob, None);
    let bob_values = json(
        send(
            &router,
            Method::GET,
            bob_read.expose(),
            "application/json",
            b"",
        )
        .await,
    )
    .await;
    assert_eq!(bob_values["effective"]["progressDetail"], "plain");
    assert!(bob_values["overrides"].as_object().unwrap().is_empty());

    let reset = br#"{"reset":["progressDetail"]}"#;
    let token = signed(&signer, SETTINGS_PATCH_OPERATION, owner, Some(reset));
    let after = json(
        send(
            &router,
            Method::PATCH,
            token.expose(),
            "application/json",
            reset,
        )
        .await,
    )
    .await;
    assert_eq!(after["effective"]["progressDetail"], "plain");
    assert!(after["overrides"].as_object().unwrap().is_empty());
}

async fn assert_refuses_unlisted_models(router: &Router, classic: &Scope, signer: &Signer) {
    let mut threaded = classic.clone();
    threaded.conversation.thread = Some("1700000000.000001".to_owned());
    let mut disabled = threaded.clone();
    disabled.agent = "writer".parse().unwrap();
    disabled.conversation.id = "second".to_owned();
    let alternate = br#"{"set":{"threadModel":"second-model"}}"#.as_slice();
    let unlisted = br#"{"set":{"threadModel":"local-qwen","progressDetail":"off"}}"#.as_slice();
    for (scope, body) in [
        (classic, alternate),
        (&disabled, alternate),
        (&threaded, unlisted),
    ] {
        assert_eq!(
            patch(router, signer, scope, body).await.status(),
            StatusCode::CONFLICT
        );
    }
    let conflict = br#"{"set":{"threadModel":"second-model"},"reset":["threadModel"]}"#;
    assert_eq!(
        patch(router, signer, &threaded, conflict).await.status(),
        StatusCode::BAD_REQUEST
    );
}

async fn assert_refuses_invalid_requests(router: &Router, owner: &Scope, signer: &Signer) {
    let changed = br#"{"set":{"progressDetail":"plain"}}"#;
    let duplicates = br#"{"set":{"progressDetail":"plain"},"set":{}}"#;
    let unknown = br#"{"owner":"bob"}"#;
    let read = signed(signer, SETTINGS_READ_OPERATION, owner.clone(), None);
    let valid = signed(
        signer,
        SETTINGS_PATCH_OPERATION,
        owner.clone(),
        Some(SET_DETAILED),
    );
    let missing = signed(signer, SETTINGS_PATCH_OPERATION, owner.clone(), None);
    let duplicates_token = signed(
        signer,
        SETTINGS_PATCH_OPERATION,
        owner.clone(),
        Some(duplicates),
    );
    let unknown_token = signed(
        signer,
        SETTINGS_PATCH_OPERATION,
        owner.clone(),
        Some(unknown),
    );
    let read_digest = signed(
        signer,
        SETTINGS_READ_OPERATION,
        owner.clone(),
        Some(SET_DETAILED),
    );
    let mut channel = owner.clone();
    channel.conversation.kind = ConversationKind::Channel;
    channel.conversation.thread = Some("1712345678.000100".to_owned());
    let channel_read = signed(signer, SETTINGS_READ_OPERATION, channel.clone(), None);
    let channel_patch = signed(
        signer,
        SETTINGS_PATCH_OPERATION,
        channel,
        Some(SET_DETAILED),
    );
    let mut wrong_agent = owner.clone();
    wrong_agent.agent = "writer".parse().unwrap();
    let wrong_agent_patch = signed(
        signer,
        SETTINGS_PATCH_OPERATION,
        wrong_agent,
        Some(SET_DETAILED),
    );
    let mut synthetic = owner.clone();
    synthetic.transport_kind = Some(ChatTransportKind::Local);
    let synthetic_patch = signed(
        signer,
        SETTINGS_PATCH_OPERATION,
        synthetic,
        Some(SET_DETAILED),
    );
    for (method, token, media, body, expected) in [
        (
            Method::PATCH,
            missing.expose(),
            "application/json",
            SET_DETAILED,
            StatusCode::UNAUTHORIZED,
        ),
        (
            Method::PATCH,
            valid.expose(),
            "application/json",
            changed.as_slice(),
            StatusCode::UNAUTHORIZED,
        ),
        (
            Method::PATCH,
            read.expose(),
            "application/json",
            SET_DETAILED,
            StatusCode::UNAUTHORIZED,
        ),
        (
            Method::GET,
            valid.expose(),
            "application/json",
            b"".as_slice(),
            StatusCode::UNAUTHORIZED,
        ),
        (
            Method::GET,
            read_digest.expose(),
            "application/json",
            b"".as_slice(),
            StatusCode::UNAUTHORIZED,
        ),
        (
            Method::PATCH,
            duplicates_token.expose(),
            "application/json",
            duplicates.as_slice(),
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::PATCH,
            unknown_token.expose(),
            "application/json",
            unknown.as_slice(),
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::PATCH,
            valid.expose(),
            "text/plain",
            SET_DETAILED,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ),
        (
            Method::GET,
            channel_read.expose(),
            "application/json",
            b"".as_slice(),
            StatusCode::FORBIDDEN,
        ),
        (
            Method::PATCH,
            channel_patch.expose(),
            "application/json",
            SET_DETAILED,
            StatusCode::FORBIDDEN,
        ),
        (
            Method::PATCH,
            wrong_agent_patch.expose(),
            "application/json",
            SET_DETAILED,
            StatusCode::NOT_FOUND,
        ),
        (
            Method::PATCH,
            synthetic_patch.expose(),
            "application/json",
            SET_DETAILED,
            StatusCode::FORBIDDEN,
        ),
    ] {
        assert_eq!(
            send(router, method, token, media, body).await.status(),
            expected
        );
    }
}

#[tokio::test]
async fn a_group_dm_or_another_owner_never_reads_or_replaces_a_saved_private_prompt() {
    const PRIVATE: &str = "Saved private fixture instruction.";
    const AUTHORED: &str = "Authored fixture instruction.";
    const SET_PROMPT: &[u8] = br#"{"set":{"promptInstructions":"Group replacement."}}"#;
    let directory = tempfile::tempdir().unwrap();
    let store = DurableStore::acquire(
        &DurableSettings {
            path: directory.path().join("settings.sqlite"),
            sync: SyncMode::Normal,
        },
        &LegacyInputs::default(),
    )
    .unwrap()
    .store;
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let public = Ed25519KeyPair::from_pkcs8(key.as_ref())
        .unwrap()
        .public_key()
        .as_ref()
        .try_into()
        .unwrap();
    let audience = "https://gateway.example";
    let signer = Signer::from_pkcs8(key.as_ref(), ISSUER.to_owned(), audience.to_owned()).unwrap();
    let router = router(
        routes_with_authored_prompt(AUTHORED, true).await,
        Verifier::new(ISSUER.to_owned(), audience.to_owned(), public),
        Some(Arc::clone(&store)),
        crate::children::tests::idle(),
    );
    let mut owner = scope("reviewer", "first");
    owner.transport_kind = Some(ChatTransportKind::Slack);
    owner.conversation.container = Some("t0123abc".to_owned());
    let saved = serde_json::from_value(serde_json::json!({"set": {"promptInstructions": PRIVATE}}));
    store
        .patch_settings(&owner.principal, &owner.agent, saved.unwrap())
        .unwrap();

    let mut group = owner.clone();
    group.conversation.kind = ConversationKind::GroupDirectMessage;
    group.conversation.id = "g0123abc".to_owned();
    let group_read = signed(&signer, SETTINGS_READ_OPERATION, group.clone(), None);
    let group_patch = signed(&signer, SETTINGS_PATCH_OPERATION, group, Some(SET_PROMPT));
    for (method, token, body) in [
        (Method::GET, group_read.expose(), b"".as_slice()),
        (Method::PATCH, group_patch.expose(), SET_PROMPT),
    ] {
        let response = send(&router, method, token, "application/json", body).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    assert_eq!(
        store
            .settings(&owner.principal, &owner.agent)
            .unwrap()
            .prompt_instructions(),
        Some(PRIVATE)
    );

    let mut bob = owner.clone();
    bob.principal = "bob".parse().unwrap();
    bob.subject = "drn:slack:user:t0123abc:u7abc".parse().unwrap();
    for (scope, source) in [(bob, "authored"), (owner, "override")] {
        let read = signed(&signer, SETTINGS_READ_OPERATION, scope, None);
        let response = send(&router, Method::GET, read.expose(), "application/json", b"").await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let view: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(view["effective"]["promptInstructionsSource"], source);
        let text = String::from_utf8_lossy(&bytes);
        assert!(
            !text.contains(PRIVATE) && !text.contains(AUTHORED),
            "{text}"
        );
    }
}

fn saved_row(store: &DurableStore) -> rusqlite::types::Value {
    store
        .hold_for_test()
        .query_row("SELECT overrides FROM personal_settings", [], |row| {
            row.get(0)
        })
        .unwrap()
}

async fn patch(router: &Router, signer: &Signer, owner: &Scope, body: &'static [u8]) -> Response {
    let token = signed(signer, SETTINGS_PATCH_OPERATION, owner.clone(), Some(body));
    send(
        router,
        Method::PATCH,
        token.expose(),
        "application/json",
        body,
    )
    .await
}

#[tokio::test]
async fn the_operator_switch_keeps_a_saved_prompt_dormant_and_refuses_prompt_patches_whole() {
    const PRIVATE: &str = "Saved private fixture instruction.";
    const AUTHORED: &str = "Authored fixture instruction.";
    let directory = tempfile::tempdir().unwrap();
    let store = DurableStore::acquire(
        &DurableSettings {
            path: directory.path().join("settings.sqlite"),
            sync: SyncMode::Normal,
        },
        &LegacyInputs::default(),
    )
    .unwrap()
    .store;
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let public = Ed25519KeyPair::from_pkcs8(key.as_ref())
        .unwrap()
        .public_key()
        .as_ref()
        .try_into()
        .unwrap();
    let audience = "https://gateway.example";
    let signer = Signer::from_pkcs8(key.as_ref(), ISSUER.to_owned(), audience.to_owned()).unwrap();
    let generation = routes_with_authored_prompt(AUTHORED, false).await;
    let enabled = Arc::clone(
        &routes_with_authored_prompt(AUTHORED, true)
            .await
            .load()
            .routes,
    );
    let router = router(
        generation.clone(),
        Verifier::new(ISSUER.to_owned(), audience.to_owned(), public),
        Some(Arc::clone(&store)),
        crate::children::tests::idle(),
    );
    let mut owner = scope("reviewer", "first");
    owner.transport_kind = Some(ChatTransportKind::Slack);
    owner.conversation.container = Some("t0123abc".to_owned());
    let saved = serde_json::json!({"set": {"promptInstructions": PRIVATE}});
    store
        .patch_settings(
            &owner.principal,
            &owner.agent,
            serde_json::from_value(saved).unwrap(),
        )
        .unwrap();
    let read = |expected_source: &'static str, expected_status: &'static str| {
        let router = router.clone();
        let token = signed(&signer, SETTINGS_READ_OPERATION, owner.clone(), None);
        async move {
            let response = send(
                &router,
                Method::GET,
                token.expose(),
                "application/json",
                b"".as_slice(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let view: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                view["defaults"]["privatePromptOverrides"],
                expected_status == "active"
            );
            assert_eq!(
                view["effective"]["promptInstructionsSource"],
                expected_source
            );
            assert_eq!(
                view["overrides"]["promptInstructions"]["status"],
                expected_status
            );
            let text = String::from_utf8_lossy(&bytes);
            assert!(
                !text.contains(PRIVATE) && !text.contains(AUTHORED),
                "{text}"
            );
            view
        }
    };
    read("authored", "dormant").await;

    let before = saved_row(&store);
    for refused in [
        br#"{"set":{"promptInstructions":"Other.","progressDetail":"detailed"}}"#.as_slice(),
        br#"{"reset":["promptInstructions"]}"#.as_slice(),
        br#"{"set":{"progressDetail":"off"},"reset":["promptInstructions"]}"#.as_slice(),
    ] {
        assert_eq!(
            patch(&router, &signer, &owner, refused).await.status(),
            StatusCode::CONFLICT
        );
        assert_eq!(saved_row(&store), before);
    }
    let patched = json(patch(&router, &signer, &owner, SET_DETAILED).await).await;
    assert_eq!(
        patched["overrides"]["promptInstructions"]["status"],
        "dormant"
    );
    let view = read("authored", "dormant").await;
    assert_eq!(view["effective"]["progressDetail"], "detailed");

    let before = saved_row(&store);
    let replacement = br#"{"set":{"promptInstructions":"Other."}}"#.as_slice();
    let token = signed(
        &signer,
        SETTINGS_PATCH_OPERATION,
        owner.clone(),
        Some(replacement),
    );
    let (polled, reached_body) = tokio::sync::oneshot::channel::<()>();
    let (release, released) = tokio::sync::oneshot::channel::<&'static [u8]>();
    let stream = futures_util::stream::unfold(Some((polled, released)), |state| async move {
        let (polled, released) = state?;
        polled.send(()).unwrap();
        let bytes = released.await.unwrap();
        Some((Ok::<_, std::io::Error>(bytes), None))
    });
    let request = Request::builder()
        .method(Method::PATCH)
        .uri(SETTINGS_PATH)
        .header(AUTHORIZATION, format!("Bearer {}", token.expose()))
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from_stream(stream))
        .unwrap();
    let mut in_flight = router.clone();
    let response =
        tokio::spawn(async move { tower_service::Service::call(&mut in_flight, request).await });
    reached_body.await.unwrap();
    generation.replace_routes_for_test(Arc::clone(&enabled));
    release.send(replacement).unwrap();
    assert_eq!(
        response.await.unwrap().unwrap().status(),
        StatusCode::CONFLICT
    );
    assert_eq!(saved_row(&store), before);

    read("override", "active").await;
    let multibyte = serde_json::json!({"set": {"promptInstructions": "\u{8a9e}".repeat(2_000)}})
        .to_string()
        .into_bytes()
        .leak();
    assert!(multibyte.len() > MAX_SETTINGS_BODY_BYTES);
    assert_eq!(
        patch(&router, &signer, &owner, &*multibyte).await.status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert_eq!(saved_row(&store), before);
}
