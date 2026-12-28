use super::*;

const LONG_LINE: &str = "a line of the long answer\n";

#[derive(Clone, Copy, Debug)]
pub(super) enum Service {
    Discord,
    Telegram,
    WhatsApp,
}

const SERVICES: [Service; 3] = [Service::Discord, Service::Telegram, Service::WhatsApp];

#[derive(Clone, Copy, Debug)]
pub(super) enum Reply {
    Takes,
    Refuses,
    RefusesAndHangsUp,
    Fails,
    Silence,
    Gibberish,
}

impl Service {
    fn name(self) -> &'static str {
        match self {
            Self::Discord => "Discord",
            Self::Telegram => "Telegram",
            Self::WhatsApp => "WhatsApp",
        }
    }

    pub(super) fn driver(self, endpoint: &str) -> Arc<dyn ChatDriver> {
        match self {
            Self::Discord => discord(endpoint).driver(),
            Self::Telegram => telegram(endpoint).driver(),
            Self::WhatsApp => whatsapp_transport(
                "wa",
                "127.0.0.1:0".parse().unwrap(),
                endpoint,
                "app-fixture",
            )
            .driver(),
        }
    }

    pub(super) fn target(self) -> ReplyTarget {
        match self {
            Self::Discord => ReplyTarget::Discord {
                channel_id: DISCORD_CHANNEL.into(),
                reply_to: None,
            },
            Self::Telegram => ReplyTarget::Telegram {
                chat_id: 42,
                reply_to: None,
                message_thread_id: None,
            },
            Self::WhatsApp => ReplyTarget::WhatsApp {
                recipient: "15550000001".into(),
            },
        }
    }

    fn body(self, status: u16, path: &str) -> Value {
        match (self, status) {
            (Self::Discord, 200) => json!({"id": DISCORD_MESSAGE, "channel_id": DISCORD_CHANNEL}),
            (Self::Telegram, 200) => json!({"ok": true, "result": {
                "message_id": 7, "chat": {"id": 42}, "photo": [{"file_id": "f"}],
            }}),
            (Self::WhatsApp, 200) if path.ends_with("/media") => json!({"id": "987"}),
            (Self::WhatsApp, 200) => {
                json!({"messaging_product": "whatsapp", "messages": [{"id": "wamid.reply"}]})
            }
            (Self::Discord, code) => json!({"code": code}),
            (Self::Telegram, code) => json!({"ok": false, "error_code": code}),
            (Self::WhatsApp, code) => json!({"error": {"code": code}}),
        }
    }

    fn posted(self, path: &str, body: &str) -> String {
        let Ok(body) = serde_json::from_str::<Value>(body) else {
            return path.rsplit('/').next().unwrap().to_owned();
        };
        let text = match self {
            Self::Discord => body
                .pointer("/embeds/0/description")
                .unwrap_or(&body["content"]),
            Self::Telegram => &body["text"],
            Self::WhatsApp => &body["text"]["body"],
        };
        text.as_str().unwrap_or("media message").to_owned()
    }
}

impl Reply {
    pub(super) fn bytes(self, service: Service, path: &str) -> Vec<u8> {
        let (status, body, missing) = match self {
            Self::Takes => (200, service.body(200, path), 0),
            Self::Refuses => (400, service.body(400, path), 0),
            Self::RefusesAndHangsUp => (400, service.body(400, path), 9),
            Self::Fails => (503, service.body(503, path), 0),
            Self::Silence => return Vec::new(),
            Self::Gibberish => (200, json!({}), 0),
        };
        let body = body.to_string();
        format!(
            "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len() + missing
        )
        .into_bytes()
    }
}

struct Told {
    posts: Vec<String>,
    opening: String,
    kept: Vec<String>,
}

// Answers through a service that gives `replies` in order and then takes everything.
async fn told_after(service: Service, text: &str, file: bool, replies: Vec<Reply>) -> Told {
    let posts = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&posts);
    let endpoint = serve_http(move |path, _, body| {
        let mut posts = recorded.lock();
        let reply = replies.get(posts.len()).copied().unwrap_or(Reply::Takes);
        posts.push(service.posted(path, body));
        reply.bytes(service, path)
    });
    let (opening, kept) = told_through(service, &endpoint, text, file).await;
    let posts = posts.lock().clone();
    Told {
        posts,
        opening,
        kept,
    }
}

async fn told_through(
    service: Service,
    endpoint: &str,
    text: &str,
    file: bool,
) -> (String, Vec<String>) {
    let directory = temporary();
    let mut responses = vec![plain_response(probe_listing())];
    let mut script = Vec::new();
    if file {
        responses.extend([
            plain_response(upper_proposal("create")),
            asset_response(b"\x89PNG\r\n\x1a\npixels", "image/png"),
            plain_response(upper_proposal("send")),
            queued_response(1),
        ]);
        script.extend(
            ["create", "send"].map(|text| script_call(&format!("probe upper --text {text}"))),
        );
    }
    responses.push(plain_response(probe_listing()));
    let (broker, _observed) = stub_broker_assets(directory.path(), responses).await;
    script.extend([answer(text), answer("next")]);
    let models = ModelScript::new(script);
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = persistent_route(model_config(), window());
    let mut asked = message("question");
    asked.reply = service.target();
    run_session(
        Arc::clone(&runner),
        route.clone(),
        asked,
        service.driver(endpoint),
    )
    .await;
    let quiet = Arc::new(RecordingDriver::default());
    run_session(runner, route, message("did it arrive?"), quiet).await;
    let mut prompt = models.prompt(models.requests() - 1);
    let (_, opening) = prompt.pop().unwrap();
    let kept = prompt
        .into_iter()
        .filter_map(|(role, text)| (role == "assistant" && !text.is_empty()).then_some(text))
        .collect();
    (opening, kept)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_no_service_took_is_said_in_the_chat_and_told_to_the_next_turn() {
    const REFUSED: (&str, &str) = ("I couldn't deliver my answer.", "was not delivered");
    const MAYBE: (&str, &str) = (
        "I may not have delivered my answer.",
        "may not have been delivered",
    );
    for service in SERVICES {
        let name = service.name();
        for (reply, (line, end), said) in [
            (Reply::Refuses, REFUSED, format!("{name} said 400")),
            (
                Reply::RefusesAndHangsUp,
                REFUSED,
                format!("{name} said http-400"),
            ),
            (Reply::Fails, MAYBE, format!("{name} said 503")),
            (Reply::Silence, MAYBE, "request".to_owned()),
            (Reply::Gibberish, MAYBE, "response".to_owned()),
        ] {
            let case = format!("{service:?} {reply:?}");
            let told = told_after(service, "The whole answer.", false, vec![reply]).await;
            assert_eq!(told.posts.len(), 2, "{case}: {:?}", told.posts);
            assert!(told.posts[0].starts_with("The whole answer."), "{case}");
            assert_eq!(told.posts[1], line, "{case}");
            let notice = format!("[gateway: Your previous answer {end} ({said}).");
            assert!(told.opening.contains(&notice), "{case}: {}", told.opening);
            assert!(told.kept.is_empty(), "{case}: {:?}", told.kept);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_answer_cut_after_its_first_part_keeps_that_part_in_the_record() {
    let text = format!("```\n{}```", LONG_LINE.repeat(200));
    for service in SERVICES {
        for (reply, line, end) in [
            (
                Reply::Refuses,
                "I couldn't deliver the rest of my answer.",
                "was not delivered",
            ),
            (
                Reply::Fails,
                "I may not have delivered the rest of my answer.",
                "may not have been delivered",
            ),
        ] {
            let case = format!("{service:?} {reply:?}");
            let told = told_after(service, &text, false, vec![Reply::Takes, reply]).await;
            assert_eq!(told.posts.len(), 3, "{case}");
            assert_eq!(told.posts[2], line, "{case}");
            let notice = format!("[gateway: The rest of your previous answer {end} (");
            assert!(told.opening.contains(&notice), "{case}: {}", told.opening);
            let [kept] = told.kept.as_slice() else {
                panic!("{case}: {:?}", told.kept);
            };
            assert!(kept.contains(LONG_LINE), "{case}");
            assert!(text.starts_with(kept.as_str()), "{case}: {kept}");
            assert_eq!(
                told.posts[0].trim_end_matches('`').trim_end(),
                kept.trim_end(),
                "{case}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_whose_file_fails_is_not_kept_as_said() {
    const COULD_NOT: &str = "I couldn't deliver my answer.";
    const MAY_NOT: &str = "I may not have delivered my answer.";
    for (service, replies, line) in [
        (Service::Discord, vec![Reply::Refuses], COULD_NOT),
        (Service::Telegram, vec![Reply::Refuses], COULD_NOT),
        (Service::Telegram, vec![Reply::Fails], MAY_NOT),
        // The upload comes first, so the message with the words was never sent.
        (Service::WhatsApp, vec![Reply::Fails], COULD_NOT),
        (Service::WhatsApp, vec![Reply::Takes, Reply::Fails], MAY_NOT),
    ] {
        let case = format!("{service:?} {replies:?}");
        let failed = replies.len();
        let told = told_after(service, "Here it is.", true, replies).await;
        assert_eq!(told.posts.len(), failed + 1, "{case}: {:?}", told.posts);
        assert_eq!(told.posts[failed], line, "{case}");
        assert!(told.opening.contains("Your previous answer"), "{case}");
        assert!(told.opening.contains("a previous asset send"), "{case}");
        assert!(
            !told.kept.iter().any(|kept| kept.contains("Here it is.")),
            "{case}: {:?}",
            told.kept
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_whose_line_fails_too_is_still_told_to_the_next_turn() {
    for service in SERVICES {
        let told = told_after(service, "Answer.", false, vec![Reply::Refuses; 2]).await;
        assert_eq!(told.posts.len(), 2, "{service:?}: one try at the line");
        let notice = "Your previous answer was not delivered";
        assert!(told.opening.contains(notice), "{service:?}");

        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);
        let (opening, kept) = told_through(service, &endpoint, "Answer.", false).await;
        let unopened = format!("{notice} (request)");
        assert!(opening.contains(&unopened), "{service:?}: {opening}");
        assert!(kept.is_empty(), "{service:?}");
    }
}

#[tokio::test]
async fn only_a_confirmed_retry_resolves_an_uncertain_photo_and_caption() {
    use crate::transport::receipt::{Attempt, Receipt};

    for (service, throttle) in [
        (
            Service::Telegram,
            json!({"ok":false, "error_code":429, "parameters":{"retry_after":0}}),
        ),
        (
            Service::WhatsApp,
            json!({"error":{"code":130429, "retry_after":0}}),
        ),
    ] {
        for (retry, expected) in [(429, Attempt::Unconfirmed), (200, Attempt::Confirmed)] {
            let messages = AtomicUsize::new(0);
            let busy = throttle.to_string();
            let http = spawn_raw_http_mock(move |path| {
                let (status, body) = if path.ends_with("/media") {
                    (200, service.body(200, path).to_string())
                } else if messages.fetch_add(1, Ordering::SeqCst) == 0 {
                    (503, busy.clone())
                } else {
                    (retry, service.body(retry, path).to_string())
                };
                (status, "application/json", body.into_bytes())
            });
            let reply = OutboundReply::with_images("caption", generated_images(1));
            let mut receipt = Receipt::of(&reply);
            let sent = service
                .driver(&http.base)
                .send(&service.target(), reply, &mut receipt)
                .await;
            if retry == 429 {
                assert!(matches!(
                    sent,
                    Err(TransportError::ReplyRefused { status: 429, .. })
                ));
            } else {
                sent.expect("the retry was accepted");
            }
            assert_eq!(
                http.calls()
                    .iter()
                    .filter(|(path, _)| !path.ends_with("/media"))
                    .count(),
                2
            );
            assert_eq!(receipt.files(), [expected], "{service:?}");
            assert_eq!(receipt.rest(), expected, "{service:?}");
        }
    }
}

#[tokio::test]
async fn discord_applies_one_response_to_every_file_in_the_message() {
    use dekopon_agent::attachment::Attempt;
    let service = Service::Discord;
    for (reply, expected) in [
        (Reply::Silence, Attempt::Unconfirmed),
        (Reply::Refuses, Attempt::Refused),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&calls);
        let endpoint = serve_http(move |path, _, body| {
            recorded.lock().push(body.to_owned());
            reply.bytes(service, path)
        });
        let delivery = crate::progress::Delivery::send(
            &*service.driver(&endpoint),
            &service.target(),
            OutboundReply::with_images("photos", generated_images(3)),
        )
        .await;
        let calls = calls.lock();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].matches("name=\"files[").count(), 3);
        assert_eq!(delivery.files, [expected; 3]);
        assert!(!delivery.accepted());
        assert_eq!(delivery.owed, None);
    }
}
