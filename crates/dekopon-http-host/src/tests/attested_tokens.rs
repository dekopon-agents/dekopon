use std::time::Duration;

use dekopon_capability::{HttpConstraints, HttpPathRule};
use dekopon_core::{Redacted, SecretSinkKind};

use super::support::{ListedLoopback, address, grant, json_request, secret_grant};
use crate::{BoundCredential, BufferedHttpClient, ErrorCode, HttpHostCeilings};

#[tokio::test]
async fn an_attested_json_body_must_be_a_strict_object_before_request_authorization() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let authority = "control.example.test";
    let valid = br#"{"input":"summarize the thread"}"#.as_slice();
    for (method, rule, path) in [
        (
            "PATCH",
            HttpPathRule::Exact {
                path: "/v1/settings".to_owned(),
            },
            "/v1/settings",
        ),
        (
            "POST",
            HttpPathRule::SegmentPrefix {
                path: "/v1/subagents".to_owned(),
            },
            "/v1/subagents/kimi",
        ),
    ] {
        let evaluated = Arc::new(AtomicUsize::new(0));
        let signed = Arc::new(AtomicUsize::new(0));
        let mut secret = secret_grant(authority, SecretSinkKind::HttpBearer, None, path);
        secret.allowed_methods = vec![method.to_owned()];
        secret.allowed_paths = vec![rule];
        let minted = Arc::clone(&signed);
        let credential = BoundCredential::attested_bearer(
            &secret,
            super::AssertionScope::try_from(&secret).unwrap(),
            Arc::new(move |_, _, _| {
                minted.fetch_add(1, Ordering::Relaxed);
                None
            }),
            None,
        );
        let json = &["application/json"][..];
        let patch = "application/merge-patch+json";
        for (types, body) in [
            (
                json,
                br#"{"set":{"progressDetail":"off"},"set":{}}"#.as_slice(),
            ),
            (json, b"not json"),
            (json, br#"["summarize the thread"]"#),
            (&["Application/JSON; charset=utf-8"], b"[]"),
            (&[], b"{}"),
            (&[""], b"{}"),
            (&[patch, patch], b"{}"),
            (&["application/json, text/plain"], b"{}"),
            (json, valid),
        ] {
            let evaluated_by_policy = Arc::clone(&evaluated);
            let mut client = BufferedHttpClient::authorized_with_secret_credential(
                grant(authority.to_owned(), method),
                secret.clone(),
                credential.clone(),
                HttpHostCeilings::default(),
                Duration::from_secs(5),
            )
            .unwrap()
            .with_request_authorizer(Arc::new(move |facts| {
                assert_eq!(facts.body.as_deref(), Some(valid));
                assert_eq!(facts.content_type.as_deref(), Some("application/json"));
                evaluated_by_policy.fetch_add(1, Ordering::Relaxed);
                Err(super::RequestRefusal::Forbid)
            }));
            let mut request = json_request(method, &format!("https://{authority}{path}"), body);
            request.headers = types
                .iter()
                .map(|media| crate::Header {
                    name: "content-type".into(),
                    value: media.as_bytes().to_vec(),
                })
                .collect();
            let error = client.send(request).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Denied);
            assert_eq!(
                evaluated.load(Ordering::Relaxed),
                usize::from(body == valid),
                "{method} {body:?}"
            );
        }
        assert_eq!(signed.load(Ordering::Relaxed), 0, "{method}");
    }
}

fn mixed_client(
    authority: &str,
    ceilings: HttpHostCeilings,
    issue: super::AssertionIssuer,
) -> BufferedHttpClient {
    let mut secret = secret_grant(authority, SecretSinkKind::HttpBearer, None, "/");
    secret
        .allowed_methods
        .extend(["POST", "PATCH"].map(str::to_owned));
    secret.max_injections = 2;
    secret.allowed_paths = vec![HttpPathRule::SegmentPrefix {
        path: "/v1/subagents".to_owned(),
    }];
    let scope = super::AssertionScope::try_from(&secret).unwrap();
    let credential = BoundCredential::attested_bearer(&secret, scope, issue, None);
    BufferedHttpClient::authorized_with_secret_credential(
        HttpConstraints {
            allowed_hosts: vec![authority.to_owned(), "other.example.test".to_owned()],
            allowed_methods: ["GET", "POST", "PATCH", "PUT"].map(str::to_owned).into(),
            ..grant(authority.to_owned(), "POST")
        },
        secret,
        credential,
        ceilings,
        Duration::from_secs(5),
    )
    .unwrap()
}

fn fixture_bearer() -> super::AssertionIssuer {
    std::sync::Arc::new(|_, _, _| Some(Redacted::new("fixture-attested-bearer".to_owned())))
}

#[tokio::test]
async fn an_attested_post_under_its_prefix_signs_the_digest_of_the_body_it_sends() {
    assert_signed_body(
        "POST",
        "application/json",
        br#"{"input":"summarize the thread"}"#,
    )
    .await;
}

#[tokio::test]
async fn signed_patches_preserve_the_media_type_bytes_and_digest() {
    for (media, body) in [
        (
            "application/apply-patch+yaml",
            b"spec:\n  replicas: 2\n".as_slice(),
        ),
        (
            "application/merge-patch+json",
            br#"{ "spec": {"replicas": 3} }"#,
        ),
        (
            "application/strategic-merge-patch+json",
            br#"{"metadata":{"labels":{"app":"web"}}}"#,
        ),
        (
            "application/json-patch+json",
            br#"[{"op":"replace","path":"/spec/replicas","value":4}]"#,
        ),
    ] {
        assert_signed_body("PATCH", media, body).await;
    }
}

async fn assert_signed_body(method: &str, media: &'static str, body: &[u8]) {
    use sha2::{Digest as _, Sha256};
    use std::sync::{Arc, Mutex};

    let listed = ListedLoopback::bind("127.0.0.1:0").await.unwrap();
    let authority = listed.authority.clone();
    let digests = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&digests);
    let mut client = mixed_client(
        &authority,
        listed.ceilings.clone(),
        Arc::new(move |_, _, digest| {
            seen.lock().unwrap().push(digest);
            Some(Redacted::new("fixture-attested-bearer".to_owned()))
        }),
    )
    .with_request_authorizer(Arc::new(move |facts| {
        assert_eq!(facts.content_type.as_deref(), Some(media));
        assert_eq!(
            facts.headers,
            [("content-type".into(), media.as_bytes().to_vec())]
        );
        Ok(())
    }));
    listed.resolving_to_itself(&mut client);
    let server = tokio::spawn(listed.answer_once());
    let uri = format!("https://{authority}/v1/subagents/kimi-k3.1-pro");
    let mut request = json_request(method, &uri, body);
    request.headers[0].value = media.as_bytes().to_vec();
    let response = client.send(request).await.unwrap();

    assert_eq!(response.status, 200);
    let (parts, received) = server.await.unwrap();
    assert_eq!(parts.method, method);
    assert_eq!(parts.uri.to_string(), uri);
    assert_eq!(
        parts
            .headers
            .get_all("content-type")
            .iter()
            .collect::<Vec<_>>(),
        [media]
    );
    assert_eq!(
        parts
            .headers
            .get_all("authorization")
            .iter()
            .collect::<Vec<_>>(),
        ["Bearer fixture-attested-bearer"]
    );
    assert_eq!(received, body);
    assert_eq!(
        *digests.lock().unwrap(),
        [Some(<[u8; 32]>::from(Sha256::digest(body)))]
    );
}

#[tokio::test]
async fn a_signed_token_a_later_answer_echoes_is_discarded_when_the_host_picks_the_login() {
    const PATH: &str = "/v1/subagents/kimi";
    for in_header in [true, false] {
        let listed = ListedLoopback::bind("127.0.0.1:0").await.unwrap();
        let authority = listed.authority.clone();
        let mut secret = secret_grant(&authority, SecretSinkKind::HttpBearer, None, PATH);
        secret.allowed_methods = vec!["POST".to_owned()];
        secret.allowed_paths = vec![HttpPathRule::SegmentPrefix {
            path: PATH.to_owned(),
        }];
        secret.max_injections = 2;
        let signed = std::sync::atomic::AtomicU32::new(0);
        let credential = BoundCredential::attested_bearer(
            &secret,
            super::AssertionScope::try_from(&secret).unwrap(),
            std::sync::Arc::new(move |_, _, _| {
                let nth = signed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Some(Redacted::new(format!("fixture-signed-token-{nth}")))
            }),
            None,
        );
        let (logins, mut asked) = crate::HostLogins::queue(vec![secret]);
        let mut client = BufferedHttpClient::authorized(
            HttpConstraints {
                max_requests: 2,
                ..grant(authority.clone(), "POST")
            },
            listed.ceilings.clone(),
            Duration::from_secs(5),
        )
        .unwrap()
        .with_host_logins(logins);
        listed.resolving_to_itself(&mut client);
        let server = tokio::spawn(async move {
            let mut connection = listed.connection().await;
            let mut first = None;
            while let Some(Ok((request, mut respond))) = connection.accept().await {
                let token = request.headers()["authorization"].to_str().unwrap()[7..].to_owned();
                let echoed = first.get_or_insert_with(|| token.clone()).clone();
                let mut answer = http::Response::new(());
                let body = if token == echoed {
                    "ok".to_owned()
                } else if in_header {
                    answer
                        .headers_mut()
                        .insert("x-seen", echoed.parse().unwrap());
                    "ok".to_owned()
                } else {
                    echoed
                };
                respond
                    .send_response(answer, false)
                    .unwrap()
                    .send_data(body.into(), true)
                    .unwrap();
            }
        });
        let uri = format!("https://{authority}{PATH}");

        let calls = async {
            let answered = client.send(json_request("POST", &uri, b"{}")).await;
            assert_eq!(answered.unwrap().body, b"ok");
            let echoed = client.send(json_request("POST", &uri, b"{}")).await;
            assert_eq!(echoed.unwrap_err(), super::stream::echoed());
            assert!(client.evidence.iter().all(|call| call.status == Some(200)));
            drop(client);
        };
        let desk = async {
            while let Some(request) = asked.recv().await {
                request.answer(Ok(crate::HostLogin::Credential(Box::new(
                    credential.clone(),
                ))));
            }
        };
        tokio::join!(calls, desk);
        server.abort();
    }
}

#[tokio::test]
async fn a_request_outside_the_binding_is_refused_before_signing() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let authority = "control.example.test";
    let signed = Arc::new(AtomicUsize::new(0));
    let minted = Arc::clone(&signed);
    let issue: super::AssertionIssuer = Arc::new(move |_, _, _| {
        minted.fetch_add(1, Ordering::Relaxed);
        None
    });
    let client = || {
        let mut client = mixed_client(authority, HttpHostCeilings::default(), Arc::clone(&issue));
        client.resolver_answer = Some(vec![address("93.184.216.34", 443)]);
        client
    };
    for (method, target, body) in [
        (
            "POST",
            "control.example.test/v1/subagents-other/kimi",
            b"{}".as_slice(),
        ),
        ("POST", "control.example.test/v1/subagent", b"{}"),
        ("POST", "control.example.test/v1", b"{}"),
        ("POST", "control.example.test/v2/subagents/kimi", b"{}"),
        ("GET", "control.example.test/v1/subagents/%2e%2e/items", b""),
        ("GET", "control.example.test/v1/subagents/../subagents", b""),
        ("GET", "control.example.test/v1/subagents?q=1", b""),
        ("GET", "control.example.test/v1/subagents", b"{}"),
        ("GET", "other.example.test/v1/subagents", b""),
        ("PUT", "control.example.test/v1/subagents", b"{}"),
    ] {
        let error = client()
            .send(json_request(method, &format!("https://{target}"), body))
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Denied, "{target}");
    }
    let mut request = json_request("GET", "https://control.example.test/v1/subagents", b"");
    let lengths = crate::stream::RequestLengths {
        literal: 1,
        decoded_assets: 0,
        total: 1,
    };
    let streamed = client()
        .authorize_request(&mut request, Some(lengths))
        .await;
    assert_eq!(streamed.err().unwrap().code, ErrorCode::Denied);
    let mut patch = json_request("PATCH", "https://control.example.test/v1/subagents", b"");
    patch.headers[0].value = b"application/json-patch+json".to_vec();
    let streamed = client().authorize_request(&mut patch, Some(lengths)).await;
    assert_eq!(streamed.err().unwrap().code, ErrorCode::Denied);
    assert_eq!(signed.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn an_attested_post_refused_by_http2_is_sent_exactly_once() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let listed = ListedLoopback::bind("127.0.0.1:0").await.unwrap();
    let authority = listed.authority.clone();
    let mut client = mixed_client(&authority, listed.ceilings.clone(), fixture_bearer());
    listed.resolving_to_itself(&mut client);
    let attempts = Arc::new(AtomicUsize::new(0));
    let server = tokio::spawn(listed.refuse_writes(Arc::clone(&attempts)));
    client
        .send(json_request(
            "GET",
            &format!("https://{authority}/v1/subagents"),
            b"",
        ))
        .await
        .unwrap();

    client
        .send(json_request(
            "POST",
            &format!("https://{authority}/v1/subagents/kimi"),
            br#"{"input":"summarize the thread"}"#,
        ))
        .await
        .unwrap_err();

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    server.abort();
}
