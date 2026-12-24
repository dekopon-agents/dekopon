#![allow(clippy::unwrap_used)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use dekopon_broker::{PolicyEngine, PolicyWorld};
use dekopon_capability::{EffectKind, HttpConstraints, HttpPathRule, SecretUseGrant};
use dekopon_core::{Redacted, RiskLevel, SecretSinkKind};
use dekopon_http_host::{
    AssertionScope, BoundCredential, BufferedHttpClient, ErrorCode, Header, HttpError,
    HttpHostCeilings, Request, RequestRefusal, Response, test_transport::Transport,
};
use dekopon_policy::{HttpRequestFacts, PolicyContext, PolicyRequest, PolicyTarget, RequestBody};
use serde_json::{Value, json};

const CAPABILITIES: [&str; 5] = [
    "mail.who",
    "mail.list",
    "mail.read",
    "mail.send",
    "mail.send-across",
];
const SERVER: &str = "mail.example.test";
const SENDER: &str = "planner@alice.agents.example.test";
const OWN: &str = "reviewer@alice.agents.example.test";
const PAIR: &str = "reviewer@bob.agents.example.test";

fn engine() -> Arc<PolicyEngine> {
    let world = PolicyWorld::new(
        ["alice", "bob"].map(|name| name.parse().unwrap()),
        CAPABILITIES.map(|name| (name.parse().unwrap(), "mail".parse().unwrap())),
    )
    .unwrap();
    Arc::new(
        PolicyEngine::new(
            include_str!("../../../../examples/mail-server/policies.cedar"),
            &world,
        )
        .unwrap(),
    )
}

fn asked((principal, agent): (&str, &str), capability: &str) -> PolicyRequest {
    PolicyRequest {
        principal: principal.parse().unwrap(),
        target: PolicyTarget::Capability {
            capability: capability.parse().unwrap(),
            provider: "mail".parse().unwrap(),
            effect: EffectKind::ExternalWrite,
            risk: RiskLevel::Medium,
        },
        context: PolicyContext {
            via: Some("dekopon-gatewayd".to_owned()),
            agent: Some(agent.to_owned()),
            ..PolicyContext::default()
        },
    }
}

struct Attempt {
    results: Vec<Result<Response, HttpError>>,
    signed: usize,
    sent: usize,
}

impl Attempt {
    fn only(&mut self) -> Result<Response, HttpError> {
        assert_eq!(self.results.len(), 1);
        self.results.remove(0)
    }
}

async fn post(engine: &Arc<PolicyEngine>, capability: &str, body: Vec<u8>) -> Attempt {
    posts(engine, capability, body, 1).await
}

async fn posts(
    engine: &Arc<PolicyEngine>,
    capability: &str,
    body: Vec<u8>,
    times: usize,
) -> Attempt {
    let transport = Transport::api_only(
        (
            SERVER.to_owned(),
            vec![
                Response {
                    status: 200,
                    headers: Vec::new(),
                    body: b"{}".to_vec(),
                };
                times
            ],
        ),
        u32::try_from(times).unwrap(),
    );
    let signed = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&signed);
    let grant = SecretUseGrant {
        secret: "drn:secret:mail/assertion".parse().unwrap(),
        sink: SecretSinkKind::HttpBearer,
        basic_username: None,
        header: None,
        allowed_hosts: vec![SERVER.to_owned()],
        allowed_methods: vec!["GET".to_owned(), "POST".to_owned()],
        allowed_paths: ["/jmap/session", "/jmap"]
            .map(|path| HttpPathRule::Exact {
                path: path.to_owned(),
            })
            .to_vec(),
        allow_query: false,
        max_injections: 3,
        binding_id: "mail".to_owned(),
        map_revision: None,
    };
    let credential = BoundCredential::attested_bearer(
        &grant,
        AssertionScope::mail(&grant, Arc::new(|_, _| Ok(()))).unwrap(),
        Arc::new(move |_, _, _| {
            count.fetch_add(1, Ordering::Relaxed);
            Some(Redacted::new("fixture-mail-assertion".to_owned()))
        }),
    );
    let policy = Arc::clone(engine);
    let request = asked(("alice", "planner"), capability);
    let mut client = BufferedHttpClient::authorized_with_secret_credential(
        HttpConstraints {
            allowed_hosts: vec![SERVER.to_owned()],
            allowed_methods: vec!["GET".to_owned(), "POST".to_owned()],
            max_requests: 5,
            max_request_bytes: 64 * 1024,
            max_response_bytes: 64 * 1024,
            allow_plaintext_loopback: false,
            propagate_trace: false,
            request_templates: Vec::new(),
            signed_download: None,
        },
        grant,
        credential,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .unwrap()
    .with_test_transport(transport.clone())
    .with_request_authorizer(Arc::new(move |facts| {
        let decision = policy.authorize_http(
            request.clone(),
            HttpRequestFacts {
                method: facts.method,
                host: facts.host,
                path: facts.path,
                query: facts.query,
                headers: facts.headers,
                body: facts
                    .body
                    .map_or(RequestBody::Streamed, RequestBody::Buffered),
                content_type: facts.content_type,
            },
        );
        assert!(!decision.errors_present, "{decision:?}");
        decision.allowed.then_some(()).ok_or(RequestRefusal::Forbid)
    }));
    let mut results = Vec::with_capacity(times);
    for _ in 0..times {
        let request = Request {
            method: "POST".to_owned(),
            uri: format!("https://{SERVER}/jmap"),
            headers: vec![Header {
                name: "content-type".to_owned(),
                value: b"application/json".to_vec(),
            }],
            body: body.clone(),
        };
        results.push(client.send(request).await);
    }
    Attempt {
        results,
        signed: signed.load(Ordering::Relaxed),
        sent: transport.requests().len(),
    }
}

fn jmap(body: RequestBody, content_type: &str) -> HttpRequestFacts {
    HttpRequestFacts {
        method: "POST".to_owned(),
        host: SERVER.to_owned(),
        path: "/jmap".to_owned(),
        query: String::new(),
        headers: Vec::new(),
        body,
        content_type: Some(content_type.to_owned()),
    }
}

fn mail_to(to: &str) -> Value {
    json!({
        "using": ["urn:ietf:params:jmap:core", "urn:ietf:params:jmap:mail",
                  "urn:ietf:params:jmap:submission"],
        "methodCalls": [
            ["Email/set", {"accountId": "a", "create": {"draft": {
                "mailboxIds": {"d": true},
                "keywords": {"$seen": true},
                "from": [{"email": SENDER}],
                "to": [{"email": to}],
                "subject": "hello",
                "textBody": [{"partId": "text", "type": "text/plain"}],
                "bodyValues": {"text": {"value": "hello"}},
            }}}, "0"],
            ["EmailSubmission/set", {"accountId": "a", "create": {"send": {
                "emailId": "#draft",
                "identityId": "i",
                "envelope": {"mailFrom": {"email": SENDER}, "rcptTo": [{"email": to}]},
            }}}, "1"],
            ["EmailSubmission/get",
             {"accountId": "a", "ids": ["#send"], "properties": ["deliveryStatus"]}, "2"],
        ],
    })
}

fn set(at: &'static str, value: Value) -> Box<dyn Fn(&mut Value)> {
    Box::new(move |body| {
        let (parent, key) = at.rsplit_once('/').unwrap();
        body.pointer_mut(parent).unwrap()[key] = value.clone();
    })
}

fn call(method: &'static str, arguments: Value) -> Box<dyn Fn(&mut Value)> {
    Box::new(move |body| {
        let calls = body["methodCalls"].as_array_mut().unwrap();
        calls.push(json!([method, arguments, "9"]));
    })
}

fn copy(from: &'static str, to: &'static str) -> Box<dyn Fn(&mut Value)> {
    Box::new(move |body| {
        let value = body.pointer(from).unwrap().clone();
        set(to, value)(body);
    })
}

fn keep(calls: &'static [usize]) -> Box<dyn Fn(&mut Value)> {
    Box::new(move |body| {
        let kept = calls.iter().map(|&at| body["methodCalls"][at].clone());
        body["methodCalls"] = kept.collect();
    })
}

type Shape = (&'static str, Box<dyn Fn(&mut Value)>);

#[expect(clippy::too_many_lines, reason = "one table names every opaque shape")]
fn opaque_shapes() -> Vec<Shape> {
    const DRAFT: &str = "/methodCalls/0/1/create/draft";
    let other = || json!([{"email": "reviewer@carol.agents.example.test"}]);
    let two = || json!([{"email": OWN}, {"email": PAIR}]);
    let draft = |field: &str, value| {
        let at: &'static str = format!("{DRAFT}/{field}").leak();
        set(at, value)
    };
    let submission = |field: &str, value| {
        let at: &'static str = format!("/methodCalls/1/1/create/send/{field}").leak();
        set(at, value)
    };
    let seen = |patch| {
        call(
            "Email/set",
            json!({"accountId": "a", "update": {"m": patch}}),
        )
    };
    vec![
        ("two drafts", copy(DRAFT, "/methodCalls/0/1/create/second")),
        (
            "two sends",
            copy(
                "/methodCalls/1/1/create/send",
                "/methodCalls/1/1/create/again",
            ),
        ),
        ("two submissions", keep(&[0, 1, 1])),
        (
            "an update in the draft's call",
            set(
                "/methodCalls/0/1/update",
                json!({"m": {"keywords/$seen": true}}),
            ),
        ),
        ("an update beside", seen(json!({"keywords/$seen": true}))),
        (
            "a destroy in the draft's call",
            set("/methodCalls/0/1/destroy", json!(["m"])),
        ),
        (
            "a destroy beside",
            call("Email/set", json!({"accountId": "a", "destroy": ["m"]})),
        ),
        (
            "onSuccessUpdateEmail",
            set(
                "/methodCalls/1/1/onSuccessUpdateEmail",
                json!({"#send": {"mailboxIds/d": null}}),
            ),
        ),
        (
            "onSuccessDestroyEmail",
            set("/methodCalls/1/1/onSuccessDestroyEmail", json!(["#send"])),
        ),
        ("a stored mail", submission("emailId", json!("m"))),
        (
            "a stored mail with the draft's name",
            submission("emailId", json!("draft")),
        ),
        (
            "another creation's mail",
            submission("emailId", json!("#other")),
        ),
        (
            "another account's mail",
            set("/methodCalls/1/1/accountId", json!("b")),
        ),
        ("the send before the draft", keep(&[1, 0, 2])),
        ("only the draft", keep(&[0])),
        ("only the send", keep(&[1])),
        ("a To that differs", draft("to", other())),
        (
            "a delivery that differs",
            submission("envelope/rcptTo", other()),
        ),
        ("two in To", draft("to", two())),
        ("two deliveries", submission("envelope/rcptTo", two())),
        ("no delivery address", submission("envelope", Value::Null)),
        (
            "two addresses in one",
            draft("to", json!([{"email": format!("{OWN}, {PAIR}")}])),
        ),
        (
            "delivery parameters",
            submission(
                "envelope/rcptTo",
                json!([{"email": PAIR, "parameters": {"ORCPT": "x"}}]),
            ),
        ),
        ("cc", draft("cc", other())),
        ("bcc", draft("bcc", other())),
        ("replyTo", draft("replyTo", other())),
        ("a header by name", draft("header:Bcc:asAddresses", other())),
        (
            "headers",
            draft("headers", json!([{"name": "Bcc", "value": PAIR}])),
        ),
        (
            "a header in the subject",
            draft("subject", json!(format!("hello\r\nBcc: {PAIR}"))),
        ),
        (
            "a header on the text",
            draft("textBody/0/header:X-Other", json!("x")),
        ),
        (
            "an attachment",
            draft("attachments", json!([{"blobId": "b"}])),
        ),
        ("HTML", draft("textBody/0/type", json!("text/html"))),
        (
            "an unknown method",
            call("Email/import", json!({"accountId": "a"})),
        ),
        (
            "a server's own lookup",
            call("x:Account/get", json!({"accountId": "a"})),
        ),
        ("createdIds", set("/createdIds", json!({"draft": "m"}))),
        (
            "a referenced create",
            set(
                "/methodCalls/0/1/#create",
                json!({"resultOf": "0", "name": "Email/get", "path": "/list"}),
            ),
        ),
        (
            "an unknown argument to the draft",
            set("/methodCalls/0/1/ifInState", json!("s")),
        ),
        (
            "an unknown argument to a lookup",
            set("/methodCalls/2/1/other", json!(true)),
        ),
        (
            "too large",
            draft("bodyValues/text/value", json!("a".repeat(16 * 1024))),
        ),
        (
            "a move with the mark",
            Box::new(move |body| {
                keep(&[2])(body);
                seen(json!({"keywords/$seen": true, "mailboxIds/d": null}))(body);
            }),
        ),
        (
            "marked unread",
            Box::new(|body| {
                keep(&[2])(body);
                call(
                    "Email/set",
                    json!({"accountId": "a", "update": {"m": {"keywords/$seen": null}}}),
                )(body);
            }),
        ),
    ]
}

#[tokio::test]
async fn an_opaque_mail_is_neither_signed_nor_sent_under_any_mail_capability() {
    let engine = engine();
    for capability in CAPABILITIES {
        let plain = mail_to(if capability == "mail.send" { OWN } else { PAIR });
        for (shape, change) in opaque_shapes() {
            let mut body = plain.clone();
            change(&mut body);
            let mut attempt = post(&engine, capability, body.to_string().into_bytes()).await;
            let error = attempt.only().expect_err(shape);
            assert_eq!(
                (error.code, error.message.as_str()),
                (ErrorCode::Denied, "HTTP request denied by policy"),
                "{capability}: {shape}"
            );
            assert_eq!(
                (attempt.signed, attempt.sent),
                (0, 0),
                "{capability}: {shape}"
            );
        }
        for body in ["", "not json", "[]", r#"{"using":[],"using":[]}"#] {
            let mut attempt = post(&engine, capability, body.as_bytes().to_vec()).await;
            assert_eq!(
                attempt.only().expect_err(body).code,
                ErrorCode::Denied,
                "{capability}: {body}"
            );
            assert_eq!(
                (attempt.signed, attempt.sent),
                (0, 0),
                "{capability}: {body}"
            );
        }
    }
}

#[tokio::test]
async fn a_plain_mail_leaves_only_under_the_capability_that_names_its_reader() {
    let engine = engine();
    let outsider = "someone@example.com";
    for capability in CAPABILITIES {
        for to in [OWN, PAIR, "planner@bob.agents.example.test", outsider] {
            let named = matches!(
                (capability, to),
                ("mail.send", OWN) | ("mail.send-across", PAIR)
            );
            let body = mail_to(to).to_string().into_bytes();
            let mut attempt = post(&engine, capability, body).await;
            assert_eq!(attempt.only().is_ok(), named, "{capability} to {to}");
            let expected = usize::from(named);
            assert_eq!(
                (attempt.signed, attempt.sent),
                (expected, expected),
                "{capability} to {to}"
            );
        }
        let mut lookup = mail_to(PAIR);
        keep(&[2])(&mut lookup);
        let mut attempt = post(&engine, capability, lookup.to_string().into_bytes()).await;
        assert!(attempt.only().is_ok(), "{capability} looks up");
        assert_eq!((attempt.signed, attempt.sent), (1, 1), "{capability}");
    }
}

#[tokio::test]
async fn a_fourth_request_in_one_command_is_neither_signed_nor_sent() {
    let mut lookup = mail_to(PAIR);
    keep(&[2])(&mut lookup);
    let body = lookup.to_string().into_bytes();
    let mut attempt = posts(&engine(), "mail.list", body, 4).await;
    let fourth = attempt.results.pop().unwrap().unwrap_err();
    assert_eq!(fourth.code, ErrorCode::HostCallLimit);
    assert!(attempt.results.iter().all(Result::is_ok));
    assert_eq!((attempt.signed, attempt.sent), (3, 3));
}

#[test]
fn a_mail_in_a_body_the_broker_cannot_read_is_refused_under_any_mail_capability() {
    let engine = engine();
    let plain = RequestBody::Buffered(mail_to(PAIR).to_string().into_bytes());
    for capability in CAPABILITIES {
        for (body, content_type) in [
            (RequestBody::Streamed, "application/json"),
            (plain.clone(), "text/plain"),
        ] {
            let decision = engine.authorize_http(
                asked(("alice", "planner"), capability),
                jmap(body, content_type),
            );
            assert!(
                !decision.allowed && !decision.errors_present,
                "{capability}: {decision:?}"
            );
        }
    }
}

#[test]
fn the_named_pair_is_one_sender_in_one_direction() {
    let engine = engine();
    for sender in [
        ("alice", "reviewer"),
        ("bob", "planner"),
        ("bob", "reviewer"),
    ] {
        let decision = engine.authorize_http(
            asked(sender, "mail.send-across"),
            jmap(
                RequestBody::Buffered(mail_to(PAIR).to_string().into_bytes()),
                "application/json",
            ),
        );
        assert!(!decision.allowed, "{sender:?}");
        assert_eq!(
            decision.determining_policy_ids,
            ["mail-crosses-to-named-pairs"],
            "{sender:?}"
        );
    }
}
