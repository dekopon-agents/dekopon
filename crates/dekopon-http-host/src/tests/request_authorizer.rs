use std::time::Duration;

use super::support::{credential_for, grant, json_request, slack_replies};
use crate::{BufferedHttpClient, ErrorCode, Header, HttpHostCeilings, PolicyViolation, Request};

#[tokio::test]
async fn request_denials_bound_the_path_and_advice() {
    let authority = "example.test";
    let limit = dekopon_core::MAX_FAILURE_MESSAGE_BYTES;
    let mut client = BufferedHttpClient::authorized(
        grant(authority.to_owned(), "GET"),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .unwrap()
    .with_request_authorizer(std::sync::Arc::new(|_| Err(super::RequestRefusal::Forbid)));
    let prefix = "a rule here refuses GET /";
    for (path, advice, expected) in [
        (
            "p".repeat(limit),
            String::new(),
            format!(
                "{prefix}{}…[truncated]{}",
                "p".repeat(limit / 2 - prefix.len()),
                "p".repeat(limit / 2)
            ),
        ),
        (
            "list".to_owned(),
            "é".repeat(limit),
            format!(
                "{prefix}list\n{}…[truncated]{}",
                "é".repeat((limit / 2 - prefix.len() - "list\n".len()) / 2),
                "é".repeat(limit / 4)
            ),
        ),
    ] {
        let uri = format!("https://{authority}/{path}?private=query");
        let error = client
            .send(json_request("GET", &uri, b""))
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Denied);
        let Some(PolicyViolation::Denied(denial)) = client.take_policy_violation(&advice) else {
            panic!("expected an HTTP denial");
        };
        assert_eq!(denial.detail("").message, expected);
    }
}

#[tokio::test]
async fn credential_echoes_in_the_request_and_advice_stay_out_of_the_denial() {
    use tracing_subscriber::layer::SubscriberExt as _;

    let capture = dekopon_test_support::CaptureLayer::workspace();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let authority = "example.test";
    let mut client = BufferedHttpClient::authorized_with_credential(
        grant(authority.to_owned(), "POST"),
        Some(credential_for(authority)),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .unwrap();
    let uri = "https://example.test/fixture-secret-value?private=query";
    let error = client
        .send(json_request("GET", uri, b""))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Denied);
    let advice = format!(
        "{}fixture-secret-value\n",
        "x".repeat(dekopon_core::MAX_FAILURE_MESSAGE_BYTES - 8)
    );
    let Some(PolicyViolation::Denied(denial)) = client.take_policy_violation(&advice) else {
        panic!("expected an HTTP denial");
    };
    assert_eq!(
        denial.detail("").message,
        "GET [REDACTED]: HTTP method is not authorized for this invocation\n[REDACTED]"
    );
    assert!(!capture.text().contains("fixture-secret-value"));
    assert!(capture.spans_text().contains("url.full=\"[REDACTED]\""));
}

#[tokio::test]
async fn request_hook_sees_effective_guest_facts_and_denial_precedes_resolution() {
    use std::sync::{Arc, Mutex};

    let seen = Arc::new(Mutex::new(Vec::new()));
    let capture = {
        let seen = Arc::clone(&seen);
        Arc::new(move |facts: super::HttpRequestFacts| {
            seen.lock().expect("facts").push(facts);
            Err(super::RequestRefusal::Forbid)
        }) as super::RequestAuthorizer
    };
    let mut client = BufferedHttpClient::authorized(
        grant("no-such-egress.invalid".to_owned(), "POST"),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("client")
    .with_request_authorizer(capture);
    let error = client
        .send(Request {
            method: "POST".to_owned(),
            uri: "https://NO-SUCH-EGRESS.INVALID/reply?".to_owned(),
            headers: vec![Header {
                name: "Content-Type".to_owned(),
                value: b"application/json; charset=utf-8".to_vec(),
            }],
            body: br#"{"channel":"C0123","thread_ts":"1"}"#.to_vec(),
        })
        .await
        .expect_err("policy refusal, not DNS failure");
    assert_eq!(error.code, ErrorCode::Denied);
    let error = client
        .send(Request {
            method: "POST".to_owned(),
            uri: "https://no-such-egress.invalid/reply".to_owned(),
            headers: vec![
                Header {
                    name: "CONTENT-TYPE".to_owned(),
                    value: b"application/json".to_vec(),
                },
                Header {
                    name: "content-type".to_owned(),
                    value: b"application/problem+json".to_vec(),
                },
            ],
            body: br#"{"channel":"C0123"}"#.to_vec(),
        })
        .await
        .expect_err("policy refusal with duplicate content type");
    assert_eq!(error.code, ErrorCode::Denied);
    let seen = seen.lock().expect("facts");
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1].content_type, None);
    assert_eq!(seen[1].headers.len(), 2);
    let facts = &seen[0];
    assert_eq!(facts.method, "POST");
    assert_eq!(facts.host, "no-such-egress.invalid");
    assert_eq!(facts.path, "/reply");
    assert_eq!(facts.query, "");
    assert_eq!(
        facts.headers,
        vec![(
            "content-type".to_owned(),
            b"application/json; charset=utf-8".to_vec()
        )]
    );
    assert_eq!(
        facts.content_type.as_deref(),
        Some("application/json; charset=utf-8")
    );
    assert_eq!(
        facts.body.as_deref(),
        Some(br#"{"channel":"C0123","thread_ts":"1"}"#.as_slice())
    );
}

#[tokio::test(flavor = "current_thread")]
async fn request_decision_completes_on_the_invocation_thread() {
    let invocation_thread = std::thread::current().id();
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut client = BufferedHttpClient::authorized(
        grant("no-such-egress.invalid".to_owned(), "GET"),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("client")
    .with_request_authorizer(std::sync::Arc::new(move |_| {
        sender
            .send(std::thread::current().id())
            .expect("decision observation");
        Err(super::RequestRefusal::Forbid)
    }));
    let result = client
        .send(Request {
            method: "GET".to_owned(),
            uri: "https://no-such-egress.invalid/reply".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await;
    assert!(matches!(
        result,
        Err(super::HttpError {
            code: ErrorCode::Denied,
            ..
        })
    ));
    assert_eq!(
        receiver
            .try_recv()
            .expect("decision completed before the host call returned"),
        invocation_thread,
        "request decision must run inside the calling thread's poll"
    );
    assert!(matches!(
        receiver.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn unmatched_template_and_lowercase_method_never_call_request_hook() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let hook = {
        let calls = Arc::clone(&calls);
        Arc::new(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(super::RequestRefusal::Forbid)
        }) as super::RequestAuthorizer
    };
    let mut client = BufferedHttpClient::authorized(
        slack_replies("127.0.0.1:9"),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("client")
    .with_request_authorizer(hook);
    let result = client
        .send(Request {
            method: "POST".to_owned(),
            uri: "http://127.0.0.1:9/api/conversations.replies".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await;
    assert!(matches!(
        result,
        Err(super::HttpError {
            code: ErrorCode::Denied,
            ..
        })
    ));
    let lower_calls = std::sync::Arc::clone(&calls);
    let mut lowercase = BufferedHttpClient::authorized(
        grant("127.0.0.1:9".to_owned(), "get"),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("lowercase grant admits the token")
    .with_request_authorizer(std::sync::Arc::new(move |_| {
        lower_calls.fetch_add(1, Ordering::SeqCst);
        Err(super::RequestRefusal::Forbid)
    }));
    let error = lowercase
        .send(Request {
            method: "get".to_owned(),
            uri: "http://127.0.0.1:9/".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("lowercase admitted token cannot reach Cedar or the wire");
    assert_eq!(error.code, ErrorCode::Denied);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}
