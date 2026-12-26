use std::time::Duration;

use dekopon_capability::{ChatSlot, ChatSlotValues, HttpConstraints};
use dekopon_test_support::LoopbackServer;

use super::support::{slack_replies, templated};
use crate::{BufferedHttpClient, ErrorCode, Header, HttpHostCeilings, Request};

fn discord_messages(authority: &str) -> HttpConstraints {
    templated(
        authority,
        serde_json::json!({
            "method": "GET",
            "path": "/channels/{conversation.apiChannel}/messages",
            "query": {"allowed": ["limit", "before"]}
        }),
    )
}

fn slots(values: &[(ChatSlot, &str)]) -> ChatSlotValues {
    let mut slots = ChatSlotValues::default();
    for (slot, value) in values {
        slots.insert(*slot, (*value).to_owned());
    }
    slots
}

async fn sent_request_line(grant: HttpConstraints, slots: ChatSlotValues, path: &str) -> String {
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
    );
    let authority = server.authority().to_owned();
    let mut client = BufferedHttpClient::authorized(
        HttpConstraints {
            allowed_hosts: vec![authority.clone()],
            ..grant
        },
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization")
    .with_chat_slots(slots);
    client
        .send(Request {
            method: "GET".to_owned(),
            uri: format!("http://{authority}{path}"),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect("templated request succeeds");
    let request = String::from_utf8(server.request()).expect("fixture request is UTF-8");
    server.join();
    request.lines().next().expect("request line").to_owned()
}

async fn template_denial(
    grant: HttpConstraints,
    slots: ChatSlotValues,
    method: &str,
    path: &str,
) -> super::HttpError {
    template_denial_with_body(grant, slots, method, path, Vec::new(), Vec::new()).await
}

async fn template_denial_with_body(
    grant: HttpConstraints,
    slots: ChatSlotValues,
    method: &str,
    path: &str,
    headers: Vec<Header>,
    body: Vec<u8>,
) -> super::HttpError {
    let mut client =
        BufferedHttpClient::authorized(grant, HttpHostCeilings::default(), Duration::from_secs(1))
            .expect("valid fixture authorization")
            .with_chat_slots(slots);
    let error = client
        .send(Request {
            method: method.to_owned(),
            uri: format!("http://127.0.0.1:9{path}"),
            headers,
            body,
        })
        .await
        .expect_err("the request template refuses this request");
    assert_eq!(error.code, ErrorCode::Denied, "{method} {path}");
    assert!(
        error.message.contains("request template"),
        "{method} {path}: {}",
        error.message
    );
    error
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_replies_template_pins_the_attested_channel_and_thread() {
    let line = sent_request_line(
        slack_replies("127.0.0.1:9"),
        slots(&[
            (ChatSlot::ConversationId, "C0123ABC"),
            (ChatSlot::ConversationThread, "1700000000.000100"),
        ]),
        "/api/conversations.replies?limit=5",
    )
    .await;
    assert_eq!(
        line,
        "GET /api/conversations.replies?limit=5&channel=C0123ABC&ts=1700000000.000100 HTTP/1.1"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_replies_template_denies_another_channel_and_unlisted_keys() {
    let attested = slots(&[
        (ChatSlot::ConversationId, "C0123ABC"),
        (ChatSlot::ConversationThread, "1700000000.000100"),
    ]);
    for query in [
        "?channel=C0999ZZZ&limit=5",
        "?ts=1.2",
        "?limit=5&user=U1",
        "?a;channel=C0999ZZZ",
    ] {
        let error = template_denial(
            slack_replies("127.0.0.1:9"),
            attested.clone(),
            "GET",
            &format!("/api/conversations.replies{query}"),
        )
        .await;
        assert_eq!(error.code, ErrorCode::Denied, "{query}");
        assert!(!error.message.contains("C0123ABC"), "{}", error.message);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn hook_sees_template_rendered_path_and_pinned_query() {
    use std::sync::{Arc, Mutex};

    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
    );
    let authority = server.authority().to_owned();
    let grant = templated(
        &authority,
        serde_json::json!({
            "method": "GET",
            "path": "/channels/{conversation.apiChannel}/messages",
            "query": {
                "pinned": {"channel": "conversation.id"},
                "allowed": ["limit"]
            }
        }),
    );
    let seen = Arc::new(Mutex::new(Vec::new()));
    let facts = Arc::clone(&seen);
    let mut client =
        BufferedHttpClient::authorized(grant, HttpHostCeilings::default(), Duration::from_secs(5))
            .expect("template grant")
            .with_chat_slots(slots(&[
                (ChatSlot::ConversationApiChannel, "1122334455"),
                (ChatSlot::ConversationId, "C0123ABC"),
            ]))
            .with_request_authorizer(Arc::new(move |request| {
                facts.lock().expect("facts").push(request);
                Ok(())
            }));
    client
        .send(Request {
            method: "GET".to_owned(),
            uri: format!(
                "http://{authority}/channels/%7Bconversation.apiChannel%7D/messages?limit=10"
            ),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect("rendered request admitted");
    let facts = seen.lock().expect("facts");
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].path, "/channels/1122334455/messages");
    assert_eq!(facts[0].query, "limit=10&channel=C0123ABC");
    assert!(
        server.request().starts_with(
            b"GET /channels/1122334455/messages?limit=10&channel=C0123ABC HTTP/1.1\r\n"
        )
    );
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discord_template_fills_the_api_channel_into_the_path() {
    let attested = slots(&[(ChatSlot::ConversationApiChannel, "1122334455")]);
    for path in [
        "/channels/{conversation.apiChannel}/messages?limit=10",
        "/channels/%7Bconversation.apiChannel%7D/messages?limit=10",
    ] {
        assert_eq!(
            sent_request_line(discord_messages("127.0.0.1:9"), attested.clone(), path).await,
            "GET /channels/1122334455/messages?limit=10 HTTP/1.1"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discord_template_denies_another_channel_in_the_path_and_other_methods() {
    let attested = slots(&[(ChatSlot::ConversationApiChannel, "1122334455")]);
    for (method, path) in [
        ("GET", "/channels/9988776655/messages"),
        ("GET", "/channels/{conversation.id}/messages"),
        ("GET", "/channels/{conversation.apiChannel}/messages/1"),
        (
            "GET",
            "/channels/{conversation.apiChannel}/../9988776655/messages",
        ),
        ("POST", "/channels/{conversation.apiChannel}/messages"),
    ] {
        let error = template_denial(
            discord_messages("127.0.0.1:9"),
            attested.clone(),
            method,
            path,
        )
        .await;
        assert_eq!(error.code, ErrorCode::Denied, "{method} {path}");
        assert!(!error.message.contains("1122334455"), "{}", error.message);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_templated_get_with_a_body_is_denied_so_the_body_carries_no_second_channel() {
    let error = template_denial_with_body(
        slack_replies("127.0.0.1:9"),
        slots(&[
            (ChatSlot::ConversationId, "C0123ABC"),
            (ChatSlot::ConversationThread, "1700000000.000100"),
        ]),
        "GET",
        "/api/conversations.replies?limit=5",
        vec![Header {
            name: "content-type".to_owned(),
            value: b"application/x-www-form-urlencoded".to_vec(),
        }],
        b"channel=C0999ZZZ&ts=1.2".to_vec(),
    )
    .await;
    assert!(error.message.contains("takes no body"), "{}", error.message);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_template_slot_the_invocation_lacks_is_denied_before_connection() {
    let error = template_denial(
        slack_replies("127.0.0.1:9"),
        slots(&[(ChatSlot::ConversationId, "C0123ABC")]),
        "GET",
        "/api/conversations.replies",
    )
    .await;
    assert_eq!(error.code, ErrorCode::Denied);
}
