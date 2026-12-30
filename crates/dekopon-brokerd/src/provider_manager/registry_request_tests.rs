use std::sync::atomic::Ordering;

use axum::{
    Router,
    body::Body,
    extract::State,
    http::{HeaderMap as AxumHeaderMap, Response},
    routing::get,
};

use dekopon_test_support::{CaptureLayer, LoopbackServer};
use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::layer::SubscriberExt as _;

use super::test_support::{TestRegistry, cli_probe_component, test_manager};
use super::*;

#[derive(Clone)]
struct RedirectState {
    location: String,
}

async fn redirect_source(State(state): State<RedirectState>) -> Response<Body> {
    Response::builder()
        .status(StatusCode::FOUND)
        .header(reqwest::header::LOCATION, state.location)
        .body(Body::empty())
        .expect("redirect fixture")
}

async fn redirect_target(
    State(saw_authorization): State<Arc<std::sync::atomic::AtomicBool>>,
    headers: AxumHeaderMap,
) -> Response<Body> {
    saw_authorization.store(headers.contains_key(AUTHORIZATION), Ordering::Relaxed);
    Response::new(Body::from("redirected"))
}

#[tokio::test]
async fn relaxed_probe_uses_head_and_refuses_a_size_mismatch() {
    let registry = TestRegistry::start(cli_probe_component()).await;
    let client = RegistryClient::new(vec![registry.authority.clone()], None).unwrap();
    let source = format!("{}/test/provider:1.0.0", registry.authority);
    client.probe(&source).await.unwrap();
    *registry.state.blob_head.lock() = Some((StatusCode::OK, 1));
    assert!(matches!(
        client.probe(&source).await,
        Err(ProviderManagerError::DigestMismatch {
            reason: BLOB_SIZE_MISMATCH,
            ..
        })
    ));
    assert_eq!(registry.state.heads.load(Ordering::Relaxed), 2);
    assert_eq!(registry.state.blobs.load(Ordering::Relaxed), 0);
    registry.stop().await;
}

#[tokio::test]
async fn relaxed_probe_distinguishes_authenticated_missing_from_inconclusive_responses() {
    let registry = TestRegistry::start(cli_probe_component()).await;
    let source = format!("{}/test/provider:1.0.0", registry.authority);
    let manifest = "test/provider/manifests/1.0.0".to_owned();
    let oversized = HARD_MAX_REGISTRY_ERROR_BYTES + 1;
    registry
        .state
        .manifest_failure_bytes
        .store(oversized, Ordering::Relaxed);
    for (token, failure, operation, authentication, outcome) in [
        (
            None,
            StatusCode::NOT_FOUND,
            RegistryOperation::Manifest,
            RegistryAuthentication::Anonymous,
            ProbeOutcome::Inconclusive,
        ),
        (
            Some(StatusCode::UNAUTHORIZED),
            StatusCode::UNAUTHORIZED,
            RegistryOperation::Token,
            RegistryAuthentication::Anonymous,
            ProbeOutcome::Inconclusive,
        ),
        (
            Some(StatusCode::FORBIDDEN),
            StatusCode::FORBIDDEN,
            RegistryOperation::Token,
            RegistryAuthentication::Anonymous,
            ProbeOutcome::Inconclusive,
        ),
        (
            Some(StatusCode::OK),
            StatusCode::NOT_FOUND,
            RegistryOperation::Manifest,
            RegistryAuthentication::Bearer,
            ProbeOutcome::Missing,
        ),
        (
            Some(StatusCode::OK),
            StatusCode::NOT_FOUND,
            RegistryOperation::Blob,
            RegistryAuthentication::Bearer,
            ProbeOutcome::Missing,
        ),
        (
            Some(StatusCode::OK),
            StatusCode::TOO_MANY_REQUESTS,
            RegistryOperation::Blob,
            RegistryAuthentication::Bearer,
            ProbeOutcome::Inconclusive,
        ),
        (
            Some(StatusCode::OK),
            StatusCode::SERVICE_UNAVAILABLE,
            RegistryOperation::Manifest,
            RegistryAuthentication::Bearer,
            ProbeOutcome::Inconclusive,
        ),
    ] {
        *registry.state.token_status.lock() = token;
        registry.state.manifest_failures.lock().clear();
        *registry.state.blob_head.lock() = None;
        match operation {
            RegistryOperation::Manifest => {
                registry
                    .state
                    .manifest_failures
                    .lock()
                    .insert(manifest.clone(), (failure, Duration::ZERO));
            }
            RegistryOperation::Blob => {
                *registry.state.blob_head.lock() = Some((failure, oversized as u64))
            }
            RegistryOperation::Token => {}
        }
        let client = RegistryClient::new(vec![registry.authority.clone()], None).unwrap();
        let error = client.probe(&source).await.unwrap_err().for_probe();
        assert!(
            matches!(
                &error,
                ProviderManagerError::Probe { outcome: result, source }
                    if *result == outcome && matches!(
                        &**source,
                        ProviderManagerError::RegistryStatus {
                            operation: actual_operation, status, authentication: actual_authentication, ..
                        } if *actual_operation == operation && *status == failure && *actual_authentication == authentication
                    )
            ),
            "{error:?}"
        );
    }
    let client = RegistryClient::new(vec![registry.authority.clone()], None).unwrap();
    registry.stop().await;
    let probe = client.probe(&source).await.unwrap_err().for_probe();
    let ProviderManagerError::Probe {
        outcome: ProbeOutcome::Inconclusive,
        source: transport,
    } = probe
    else {
        panic!("expected an inconclusive transport failure, got {probe:?}");
    };
    assert!(matches!(
        *transport,
        ProviderManagerError::RegistryTransport { .. }
    ));
    let interrupted_404 = ProviderManagerError::RegistryStatus {
        operation: RegistryOperation::Manifest,
        status: StatusCode::NOT_FOUND,
        authentication: RegistryAuthentication::Bearer,
        source: Some(transport),
    };
    assert!(matches!(
        interrupted_404.for_probe(),
        ProviderManagerError::Probe {
            outcome: ProbeOutcome::Inconclusive,
            ..
        }
    ));
}

#[test]
fn exact_sources_require_a_registry_and_selector() {
    assert!(ParsedSource::parse("ghcr.io/org/provider:1.2.3").is_ok());
    assert!(
        ParsedSource::parse(
            "ghcr.io/org/provider@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        )
        .is_ok()
    );
    assert!(ParsedSource::parse("127.0.0.1:5000/org/provider:test").is_ok());
    assert!(ParsedSource::parse("org/provider:1.2.3").is_err());
    assert!(ParsedSource::parse("ghcr.io/org/provider").is_err());
    assert!(ParsedSource::parse("ghcr.io/Org/provider:1.2.3").is_err());
    assert!(ParsedSource::parse("https://ghcr.io/org/provider:1.2.3").is_err());
}

#[test]
fn bearer_challenge_parsing_preserves_required_fields() {
    let challenge = parse_bearer_challenge(
        r#"Bearer realm="https://ghcr.io/token",service="ghcr.io",scope="repository:org/provider:pull""#,
    )
    .expect("challenge parses");
    assert_eq!(challenge.realm, "https://ghcr.io/token");
    assert_eq!(challenge.service.as_deref(), Some("ghcr.io"));
    assert_eq!(
        challenge.scope.as_deref(),
        Some("repository:org/provider:pull")
    );
}

#[test]
fn a_negative_layer_size_is_reported_as_itself() {
    let manifest: OciProviderManifest = serde_json::from_value(serde_json::json!({
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST_MEDIA_TYPE,
        "artifactType": PROVIDER_ARTIFACT_TYPE,
        "config": {
            "mediaType": OCI_EMPTY_CONFIG_MEDIA_TYPE,
            "digest": OCI_EMPTY_CONFIG_DIGEST,
            "size": 2,
            "data": OCI_EMPTY_CONFIG_DATA
        },
        "layers": [{
            "mediaType": PROVIDER_LAYER_MEDIA_TYPE,
            "digest": OCI_EMPTY_CONFIG_DIGEST,
            "size": -4096
        }]
    }))
    .expect("manifest fixture decodes");

    let Err(error) = validate_manifest(&manifest) else {
        panic!("a negative size is refused");
    };
    let rendered = error.to_string();
    assert!(rendered.contains("-4096"), "{rendered}");
    assert!(!rendered.contains("is 0 bytes"), "{rendered}");
}

#[test]
fn malformed_authentication_input_never_reaches_rendered_errors() {
    let sentinel = "registry-secret-sentinel";
    let challenge = format!(r#"Bearer realm="unterminated-{sentinel}"#);
    let error = parse_bearer_challenge(&challenge).expect_err("challenge is malformed");
    assert!(!error.to_string().contains(sentinel));
    assert!(!format!("{error:?}").contains(sentinel));

    let realm = Url::parse(&format!("file:///{sentinel}?token={sentinel}"))
        .expect("syntactically valid hostless URL");
    let error = url_authority(&realm).expect_err("hostless realm fails");
    assert!(!error.to_string().contains(sentinel));
    assert!(!format!("{error:?}").contains(sentinel));
}

#[tokio::test]
async fn request_errors_strip_registry_urls_from_the_complete_source_chain() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve port");
    let authority = listener.local_addr().expect("reserved address");
    drop(listener);
    let registry = RegistryClient::new(vec![authority.to_string()], None).expect("client");
    let sentinel = "request-secret-sentinel";
    let url = Url::parse(&format!("http://{authority}/{sentinel}?token={sentinel}"))
        .expect("request URL");
    let error = registry
        .send_request(
            Method::GET,
            url,
            None,
            RegistryOperation::Manifest,
            REGISTRY_OPERATION_TIMEOUT,
        )
        .await
        .expect_err("closed port refuses request");
    let mut rendered = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(current) = source {
        use std::fmt::Write as _;
        write!(&mut rendered, ": {current}").expect("write error chain");
        source = current.source();
    }
    assert!(!rendered.contains(sentinel), "{rendered}");
}

#[test]
fn token_realms_require_https_or_an_exact_loopback_opt_in() {
    let client = RegistryClient::new(vec!["127.0.0.1:5000".to_owned()], None).expect("client");
    for (realm, allowed) in [
        ("https://registry.example/token", true),
        ("http://127.0.0.1:5000/token", true),
        ("http://127.0.0.1:5001/token", false),
    ] {
        let result = client.token_realm(realm);
        if allowed {
            assert_eq!(result.expect(realm).as_str(), realm);
        } else {
            assert!(
                matches!(
                    result,
                    Err(ProviderManagerError::Registry { source: None, .. })
                ),
                "{realm}: {result:?}"
            );
        }
    }
}

#[test]
fn redirects_reject_usernames_and_require_https_or_an_exact_loopback_opt_in() {
    let plaintext = BTreeSet::from(["127.0.0.1:5000".to_owned()]);
    assert!(redirect_target_allowed(
        &Url::parse("https://cdn.example/provider.wasm").expect("HTTPS target"),
        &plaintext
    ));
    assert!(!redirect_target_allowed(
        &Url::parse("https://alice@cdn.example/provider.wasm").expect("username only"),
        &plaintext
    ));
    assert!(!redirect_target_allowed(
        &Url::parse("http://registry.example/provider.wasm").expect("HTTP target"),
        &plaintext
    ));
    assert!(!redirect_target_allowed(
        &Url::parse("http://127.0.0.1:5001/provider.wasm").expect("wrong loopback target"),
        &plaintext
    ));
    assert!(redirect_target_allowed(
        &Url::parse("http://127.0.0.1:5000/provider.wasm").expect("allowed loopback target"),
        &plaintext
    ));
}

#[tokio::test]
async fn cross_authority_redirects_strip_bearer_tokens_and_loops_are_bounded() {
    let saw_authorization = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("target listener");
    let target_authority = target_listener.local_addr().expect("target address");
    let target_saw_authorization = Arc::clone(&saw_authorization);
    let target_task = tokio::spawn(async move {
        axum::serve(
            target_listener,
            Router::new()
                .route("/target", get(redirect_target))
                .with_state(target_saw_authorization),
        )
        .await
    });

    let source_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("source listener");
    let source_authority = source_listener.local_addr().expect("source address");
    let source_task = tokio::spawn(async move {
        axum::serve(
            source_listener,
            Router::new()
                .route("/source", get(redirect_source))
                .with_state(RedirectState {
                    location: format!("http://{target_authority}/target"),
                }),
        )
        .await
    });
    let client = RegistryClient::new(
        vec![source_authority.to_string(), target_authority.to_string()],
        None,
    )
    .expect("redirect client");
    let response = client
        .send_request(
            Method::GET,
            Url::parse(&format!("http://{source_authority}/source")).expect("source URL"),
            Some(&RegistryToken("bearer-secret-sentinel".to_owned())),
            RegistryOperation::Blob,
            REGISTRY_OPERATION_TIMEOUT,
        )
        .await
        .expect("approved cross-authority redirect follows");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        !saw_authorization.load(Ordering::Relaxed),
        "reqwest must strip Authorization when redirect authority changes"
    );

    source_task.abort();
    target_task.abort();
    assert!(
        source_task
            .await
            .expect_err("source task cancelled")
            .is_cancelled()
    );
    assert!(
        target_task
            .await
            .expect_err("target task cancelled")
            .is_cancelled()
    );

    let loop_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loop listener");
    let loop_authority = loop_listener.local_addr().expect("loop address");
    let loop_task = tokio::spawn(async move {
        axum::serve(
            loop_listener,
            Router::new()
                .route("/loop", get(redirect_source))
                .with_state(RedirectState {
                    location: format!("http://{loop_authority}/loop"),
                }),
        )
        .await
    });
    let client = RegistryClient::new(vec![loop_authority.to_string()], None).expect("loop client");
    let error = client
        .send_request(
            Method::GET,
            Url::parse(&format!("http://{loop_authority}/loop")).expect("loop URL"),
            None,
            RegistryOperation::Manifest,
            REGISTRY_OPERATION_TIMEOUT,
        )
        .await
        .expect_err("redirect loop reaches the hard hop ceiling");
    assert!(matches!(
        error,
        ProviderManagerError::RegistryTransport { .. }
    ));
    loop_task.abort();
    assert!(
        loop_task
            .await
            .expect_err("loop task cancelled")
            .is_cancelled()
    );
}

#[test]
fn plaintext_is_limited_to_literal_loopback() {
    assert!(is_literal_loopback_registry("localhost:5000"));
    assert!(is_literal_loopback_registry("127.0.0.1:5000"));
    assert!(!is_literal_loopback_registry("registry.example.com"));
    assert!(!is_literal_loopback_registry("localhost.example.com:5000"));
}

fn challenge(issuer: &LoopbackServer) -> Vec<u8> {
    format!(
        "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer realm=\"{}/token\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        issuer.url()
    ).into_bytes()
}

#[tokio::test]
async fn sync_recovers_an_early_close_on_manifest_and_authenticated_blob_gets() {
    let component = cli_probe_component();
    let manifest = TestRegistry::manifest(&component);
    let response = |media_type: &str, body: &[u8]| {
        let mut bytes = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: {media_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        ).into_bytes();
        bytes.extend_from_slice(body);
        bytes
    };
    let issuer = LoopbackServer::once(&crate::test_tls::response(
        "200 OK",
        r#"{"token":"fixture","access_token":"fixture"}"#,
    ));
    let registry = LoopbackServer::sequence([
        Vec::new(),
        response(OCI_MANIFEST_MEDIA_TYPE, &manifest),
        challenge(&issuer),
        Vec::new(),
        response(PROVIDER_LAYER_MEDIA_TYPE, &component),
    ]);
    let directory = tempfile::tempdir().unwrap();
    let authority = registry.authority().to_owned();
    let source = format!("{authority}/test/provider:1.0.0");
    let (mut manager, paths) = test_manager(
        directory.path(),
        registry.authority(),
        std::slice::from_ref(&source),
    )
    .await;
    manager.registry = RegistryClient::new(
        vec![registry.authority().into(), issuer.authority().into()],
        None,
    )
    .unwrap();
    let capture = CaptureLayer::workspace();
    manager
        .sync()
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await
        .unwrap();
    let requests = registry.recorded();
    assert_eq!(requests.len(), 5);
    assert_eq!(issuer.recorded().len(), 1);
    registry.join();
    issuer.join();
    assert_eq!(requests[0], requests[1]);
    assert!(requests[0].starts_with(b"GET /v2/test/provider/manifests/1.0.0 HTTP/1.1\r\n"));
    assert!(
        std::str::from_utf8(&requests[0])
            .unwrap()
            .contains(&format!("accept: {OCI_MANIFEST_MEDIA_TYPE}\r\n"))
    );
    let digest = prefixed_sha256(&component);
    for request in &requests[2..] {
        assert!(
            request.starts_with(
                format!("GET /v2/test/provider/blobs/{digest} HTTP/1.1\r\n").as_bytes()
            )
        );
    }
    assert_eq!(requests[3], requests[4]);
    assert!(
        std::str::from_utf8(&requests[3])
            .unwrap()
            .contains("authorization: Bearer fixture\r\n")
    );
    let lock = load_lock(&paths.lock_file, socket::current_uid())
        .await
        .unwrap();
    let [provider] = &lock.providers[..] else {
        panic!("one locked provider")
    };
    assert_eq!(provider.source, source);
    assert_eq!(provider.manifest_digest, prefixed_sha256(&manifest));
    assert_eq!(provider.component_digest, digest);
    assert_eq!(provider.component_bytes, component.len() as u64);
    let store = ProviderStore::open(&paths.store, socket::current_uid(), false).unwrap();
    assert_eq!(
        fs::read(store.blob_path(&digest).unwrap()).unwrap(),
        component
    );
    let retries = capture.events_where(
        "dekopon_brokerd::registry",
        &[
            ("message", "provider.registry.get.retry"),
            ("error.type", "connection-closed-before-headers"),
        ],
    );
    assert_eq!(
        retries
            .iter()
            .map(|event| event.field("operation"))
            .collect::<Vec<_>>(),
        [Some("manifest"), Some("blob")]
    );
    let logged = format!("{retries:?}");
    assert!(
        !logged.contains("fixture") && !logged.contains("http://") && !logged.contains(&authority)
    );
}

#[tokio::test]
async fn a_second_early_close_keeps_the_operation_and_cause() {
    for (method, operation, attempts) in [
        (Method::GET, RegistryOperation::Manifest, 2),
        (Method::GET, RegistryOperation::Blob, 2),
        (Method::HEAD, RegistryOperation::Blob, 1),
    ] {
        let registry = LoopbackServer::until_stopped(b"");
        let client = RegistryClient::new(vec![registry.authority().into()], None).unwrap();
        let source = format!("{}/test/provider:1.0.0", registry.authority());
        let reference = ParsedSource::parse(&source).unwrap().reference;
        let url = client.registry_url(&reference, "sentinel").unwrap();
        let error = client
            .request_authorized(&reference, method, url, operation)
            .await
            .unwrap_err();
        assert_eq!(registry.stop().len(), attempts, "{operation:?}: {error:?}");
        let ProviderManagerError::RegistryTransport {
            reason: REGISTRY_REQUEST_FAILED,
            operation: actual,
            source,
        } = error
        else {
            panic!("{error:?}")
        };
        assert_eq!(actual, operation.label());
        assert!(source.url().is_none());
        assert!(
            std::iter::successors(std::error::Error::source(&source), |cause| cause.source()).any(
                |cause| cause
                    .downcast_ref::<hyper::Error>()
                    .is_some_and(hyper::Error::is_incomplete_message)
            )
        );
    }
}

#[tokio::test]
async fn authentication_neither_replenishes_the_retry_nor_retries_the_token() {
    for (reply, operation) in [
        (
            crate::test_tls::response("200 OK", r#"{"token":"fixture"}"#),
            "manifest",
        ),
        (Vec::new(), "token"),
    ] {
        let issuer = LoopbackServer::until_stopped(&reply);
        let mut responses = vec![Vec::new(), challenge(&issuer)];
        if !reply.is_empty() {
            responses.push(Vec::new());
        }
        let expected = responses.len();
        let registry = LoopbackServer::sequence(responses);
        let client = RegistryClient::new(
            vec![registry.authority().into(), issuer.authority().into()],
            None,
        )
        .unwrap();
        let source = format!("{}/test/provider:1.0.0", registry.authority());
        let result = client.resolve(&source).await;
        assert_eq!(issuer.stop().len(), 1);
        assert_eq!(registry.recorded().len(), expected);
        registry.join();
        assert!(matches!(
            result,
            Err(ProviderManagerError::RegistryTransport { operation: actual, source, .. })
                if actual == operation && early_close(&source)
        ));
    }
}

#[tokio::test]
async fn a_denied_redirect_is_not_retried() {
    let registry = LoopbackServer::until_stopped(
        b"HTTP/1.1 302 Found\r\nLocation: http://example.invalid/blob\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    let client = RegistryClient::new(vec![registry.authority().into()], None).unwrap();
    let source = format!("{}/test/provider:1.0.0", registry.authority());
    let result = client.resolve(&source).await;
    assert_eq!(registry.stop().len(), 1);
    assert!(
        matches!(result, Err(ProviderManagerError::RegistryTransport { source, .. }) if source.is_redirect())
    );
}

#[tokio::test]
async fn interrupted_and_digest_mismatched_blob_bodies_are_not_restarted() {
    let descriptor = LayerDescriptor {
        digest: prefixed_sha256(b"ab"),
        size: 2,
    };
    for body in ["a", "ac"] {
        let response =
            format!("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{body}");
        let registry = LoopbackServer::until_stopped(response.as_bytes());
        let client = RegistryClient::new(vec![registry.authority().into()], None).unwrap();
        let source = format!("{}/test/provider:1.0.0", registry.authority());
        let mut file = tokio::fs::File::from_std(tempfile::tempfile().unwrap());
        let error = client
            .download_blob(&source, &descriptor, &mut file)
            .await
            .unwrap_err();
        assert_eq!(registry.stop().len(), 1);
        assert!(matches!(
            (body, error),
            (
                "a",
                ProviderManagerError::RegistryTransport {
                    reason: REGISTRY_STREAM_FAILED,
                    operation: "blob",
                    ..
                }
            ) | (
                "ac",
                ProviderManagerError::DigestMismatch {
                    reason: BLOB_DIGEST_MISMATCH,
                    ..
                }
            )
        ));
    }
}

#[tokio::test]
async fn the_resend_and_body_share_the_original_request_deadline() {
    use tokio::io::{AsyncBufReadExt as _, BufReader};
    use tokio::time;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let reference = ParsedSource::parse(&format!("{authority}/test/provider:1.0.0"))
        .unwrap()
        .reference;
    let client = RegistryClient::new(vec![authority], None).unwrap();
    let url = client.registry_url(&reference, "manifests/1.0.0").unwrap();
    let request =
        client.request_authorized(&reference, Method::GET, url, RegistryOperation::Manifest);
    let serve = async {
        let mut first = BufReader::new(listener.accept().await.unwrap().0);
        let mut line = String::new();
        while first.read_line(&mut line).await.unwrap() > 2 {
            line.clear();
        }
        time::pause();
        time::advance(REGISTRY_OPERATION_TIMEOUT / 2).await;
        time::resume();
        drop(first);
        let mut second = listener.accept().await.unwrap().0;
        second
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n")
            .await
            .unwrap();
        Ok(second)
    };
    let (response, _connection) = tokio::try_join!(request, serve).unwrap();
    time::pause();
    let error = time::timeout(REGISTRY_OPERATION_TIMEOUT * 3 / 4, response.bytes())
        .await
        .expect("body still has only half the budget")
        .unwrap_err();
    assert!(error.is_timeout());
}
