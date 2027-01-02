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
    Throttles,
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
            (Self::Discord, 200) => {
                json!({"id": DISCORD_MESSAGE, "channel_id": DISCORD_CHANNEL, "attachments": [{"id": "555555555555555555"}]})
            }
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
            Self::Throttles => {
                let body = match service {
                    Service::Discord => json!({"retry_after": 2}),
                    Service::Telegram => {
                        json!({"ok": false, "error_code": 429, "parameters": {"retry_after": 2}})
                    }
                    Service::WhatsApp => json!({"error": {"code": 130429, "retry_after": 2}}),
                };
                (429, body, 0)
            }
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
    next_turn(runner, route, &models).await
}

async fn next_turn(
    runner: Arc<SessionRunner>,
    route: crate::routes::BoundRoute,
    models: &ModelScript,
) -> (String, Vec<String>) {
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

fn on_second_part(
    service: Service,
    second: impl Fn() -> Reply + Send + Sync + 'static,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let posts = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&posts);
    let endpoint = serve_http(move |path, _, body| {
        let mut posts = recorded.lock();
        posts.push(service.posted(path, body));
        let reply = if posts.len() == 2 {
            second()
        } else {
            Reply::Takes
        };
        reply.bytes(service, path)
    });
    (endpoint, posts)
}

const STOPPED_BY_REPLY: (&str, Option<&str>) = ("terminal_cancelled", Some("user:stop-reply"));
const ANSWERED: (&str, Option<&str>) = ("terminal_answered", None);

fn assert_terminal(
    capture: &dekopon_test_support::CaptureLayer,
    service: Service,
    expected: (&str, Option<&str>),
) {
    let progress = capture.events_where("dekopon_gatewayd", &[("message", "gateway.progress")]);
    let terminals: Vec<_> = progress
        .iter()
        .filter_map(|event| Some((event.field("kind")?, event.field("by"))))
        .filter(|(kind, _)| kind.starts_with("terminal_"))
        .collect();
    assert_eq!(terminals, [expected], "{service:?}");
}

#[tokio::test]
async fn stop_during_a_retry_keeps_only_the_first_part_for_the_next_turn() {
    let text = format!("```\n{}```", LONG_LINE.repeat(400));
    for service in SERVICES {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), vec![probe_listing(), probe_listing()]).await;
        let models = ModelScript::new([answer(&text), answer("next")]);
        let runner = runner(broker, Arc::clone(&models), 4);
        let route = persistent_route(model_config(), window());
        let mut asked = message("question");
        asked.reply = service.target();
        let stop = crate::transport::CancelRequest::of(&message("stop"));
        let (endpoint, posts) = on_second_part(service, || Reply::Throttles);
        let turn = run_session(
            Arc::clone(&runner),
            route.clone(),
            asked,
            service.driver(&endpoint),
        );
        let ((), outcome) = tokio::join!(turn, async {
            wait_for_events(&capture, &[("message", "rate.limit.wait")], 1).await;
            let outcome = runner.gate.cancel(&stop).running;
            step_clock(Duration::from_secs(3)).await;
            outcome
        });
        assert_terminal(&capture, service, STOPPED_BY_REPLY);
        let (opening, kept) = next_turn(runner, route, &models).await;
        let posts = posts.lock();
        assert_eq!(outcome, CancelOutcome::Cancelled, "{service:?}");
        assert_eq!(posts.len(), 3, "{service:?}");
        assert!(posts[1].contains(LONG_LINE));
        assert_eq!(posts[2], crate::session::STOPPED_REPLY, "{service:?}");
        let prefix = posts[0].strip_suffix("```").unwrap();
        assert!(text.starts_with(prefix));
        assert_eq!(kept, [prefix], "{service:?}");
        let notice = "[gateway: your previous answer was stopped partway: the person stopped it. The person saw only the part kept above.]";
        assert!(opening.contains(notice), "{service:?}: {opening}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_file_leaves_one_answer_and_a_file_notice_in_the_next_turn() {
    for (service, replies) in [
        (Service::Discord, vec![Reply::Refuses]),
        (Service::Telegram, vec![Reply::Refuses]),
        (Service::WhatsApp, vec![Reply::Refuses]),
        (Service::WhatsApp, vec![Reply::Takes, Reply::Refuses]),
        (Service::WhatsApp, vec![Reply::Silence]),
    ] {
        let (capture, _guard) = capture_spans();
        let case = format!("{service:?} {replies:?}");
        let failed = replies.len();
        let told = told_after(service, "Here it is.", true, replies).await;
        assert_eq!(told.posts.len(), failed + 1, "{case}: {:?}", told.posts);
        let sent = &told.posts[failed];
        assert!(
            sent.starts_with("Here it is.\n\nNot attached: asset-1.png"),
            "{case}: {sent}"
        );
        assert_eq!(sent.matches("Here it is.").count(), 1);
        assert_eq!(sent.matches("Not attached:").count(), 1);
        assert!(!told.opening.contains("Your previous answer"), "{case}");
        assert!(
            told.opening
                .contains("did not complete: asset-1.png (chat-asset:1)"),
            "{case}: {}",
            told.opening
        );
        assert_eq!(told.kept, ["Here it is."], "{case}");
        let answered = capture.events_where(
            "dekopon_gatewayd::audit",
            &[("audit.event", "reply.delivered"), ("outcome", "answered")],
        );
        assert_eq!(answered.len(), 2, "{case}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unconfirmed_caption_or_post_is_never_repeated() {
    for service in SERVICES {
        for failure in [Reply::Silence, Reply::Fails] {
            let mut replies = Vec::new();
            if matches!(service, Service::WhatsApp) {
                replies.push(Reply::Takes);
            }
            replies.push(failure);
            let failed = replies.len();
            let told = told_after(service, "Here it is.", true, replies).await;
            assert_eq!(
                told.posts.len(),
                failed + 1,
                "{service:?}: {:?}",
                told.posts
            );
            assert_eq!(told.posts[failed], "I may not have delivered my answer.");
            assert!(
                told.opening
                    .contains("Your previous answer may not have been delivered")
            );
            assert!(told.opening.contains("may not have arrived: asset-1.png"));
            assert!(told.kept.is_empty());
        }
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

async fn final_answer(
    service: Service,
    endpoint: &str,
    answer: OutboundReply,
    cancellation: crate::session::SessionCancellation,
) -> crate::progress::Delivery {
    use crate::progress::{ProgressInputs, ProgressPolicy, Terminal, Visibility};

    assert!(cancellation.complete());
    let (mut policy, _sink) = ProgressPolicy::start(ProgressInputs {
        turn: Arc::default(),
        driver: service.driver(endpoint),
        target: None,
        reply: service.target(),
        transport: "chat".into(),
        detail: ProgressDetail::Plain,
        settings: LivenessSettings::default(),
        cancellation,
        max_duration: None,
        visibility: Visibility::Normal,
        sign: None,
    });
    policy.terminal(Terminal::Answered(answer)).await
}

#[tokio::test]
async fn stop_holds_a_refused_part_but_leaves_an_in_flight_part_uncertain() {
    use crate::progress::Words;
    use crate::session::SessionCancellation;
    use crate::transport::PostFate;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Stop {
        Never,
        Waiting,
        InFlight,
    }

    let text = "abcdefghij".repeat(1000);
    for service in SERVICES {
        for stop in [Stop::Never, Stop::Waiting, Stop::InFlight] {
            let (capture, _guard) = capture_spans();
            let cancellation = SessionCancellation::new();
            let owner = cancellation.clone();
            let (endpoint, posts) = on_second_part(service, move || {
                if stop == Stop::InFlight {
                    assert!(owner.cancel_for_owner(CancelVia::StopReply));
                    Reply::Takes
                } else {
                    Reply::Throttles
                }
            });
            let send = final_answer(
                service,
                &endpoint,
                OutboundReply::text(&text),
                cancellation.clone(),
            );
            let (delivery, ()) = tokio::join!(send, async {
                if stop != Stop::InFlight {
                    wait_for_events(&capture, &[("message", "rate.limit.wait")], 1).await;
                    assert!(!cancellation.cancel(dekopon_agent::CancelSource::Restart));
                    if stop == Stop::Waiting {
                        assert!(cancellation.cancel_for_owner(CancelVia::StopReply));
                    }
                    step_clock(Duration::from_secs(3)).await;
                }
            });
            let mut posts = posts.lock();
            let confirmed = posts[0].len();
            assert!(text.starts_with(&posts[0]));
            match stop {
                Stop::Never => {
                    assert_terminal(&capture, service, ANSWERED);
                    assert_eq!(delivery.words, Words::Arrived);
                    let refused = posts.remove(1);
                    assert_eq!(refused, posts[1]);
                    assert_eq!(posts.concat(), text);
                }
                Stop::Waiting => {
                    assert_terminal(&capture, service, STOPPED_BY_REPLY);
                    assert_eq!(delivery.words, Words::Stopped { confirmed });
                    assert_eq!(posts.len(), 3);
                    assert_eq!(posts[2], crate::session::STOPPED_REPLY);
                }
                Stop::InFlight => {
                    assert_terminal(&capture, service, ANSWERED);
                    let Words::Lost {
                        confirmed: kept,
                        answer,
                        ..
                    } = delivery.words
                    else {
                        panic!("{service:?}: {delivery:?}");
                    };
                    assert_eq!(kept, confirmed);
                    assert_eq!(answer.fate, PostFate::Unconfirmed);
                    assert_eq!(posts.len(), 3);
                    assert_eq!(posts[2], "I may not have delivered the rest of my answer.");
                }
            }
        }
    }
}

#[tokio::test]
async fn telegram_file_only_answers_keep_one_footer() {
    check_file_answers(Service::Telegram, None).await;
}

#[tokio::test]
async fn discord_file_only_answers_keep_one_footer_and_step_summary() {
    check_file_answers(Service::Discord, Some("probe succeeded")).await;
}

async fn check_file_answers(service: Service, steps: Option<&str>) {
    use crate::progress::Footer;

    let names = ["asset-1.png", "asset-2.png"];
    let mut cases = vec![("", None), ("", Some(1)), ("", Some(0))];
    if steps.is_some() {
        cases.push(("Here it is.", None));
    }
    for (caption, refused) in cases {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&calls);
        let endpoint = serve_http(move |path, _, body| {
            let mut calls = recorded.lock();
            let reply = if Some(calls.len()) == refused {
                Reply::Refuses
            } else {
                Reply::Takes
            };
            calls.push(body.to_owned());
            reply.bytes(service, path)
        });
        let mut answer = OutboundReply::with_images(caption, generated_images(2))
            .with_footer(Some(Footer::Custom("42 tokens".into())));
        answer.steps = steps.map(str::to_owned);
        let delivery = final_answer(
            service,
            &endpoint,
            answer,
            crate::session::SessionCancellation::new(),
        )
        .await;
        assert!(delivery.accepted());
        let calls = calls.lock();
        assert_eq!(calls.len(), 2 + usize::from(refused.is_some()));
        for (body, name) in calls.iter().zip(names) {
            assert_eq!(body.matches("filename=\"").count(), 1);
            assert!(body.contains(&format!("filename=\"{name}\"")));
        }
        let accepted_posts = calls
            .iter()
            .enumerate()
            .filter(|(index, _)| Some(*index) != refused);
        let accepted: String = accepted_posts
            .clone()
            .map(|(_, body)| body.as_str())
            .collect();
        assert_eq!(
            accepted.matches("Not attached:").count(),
            usize::from(refused.is_some())
        );
        if let Some(index) = refused {
            let notice = service.posted("", &calls[2]);
            assert!(!notice.contains(names[1 - index]));
            assert_eq!(
                notice.lines().next().unwrap(),
                format!("Not attached: {}", names[index])
            );
        }
        assert_eq!(accepted.matches("42 tokens").count(), 1, "{refused:?}");
        if let Some(steps) = steps {
            let mut embeds = Vec::new();
            for (index, body) in accepted_posts {
                let post: Value = if index < names.len() {
                    let (_, payload) = body.split_once("name=\"payload_json\"\r\n\r\n").unwrap();
                    let upload: Value =
                        serde_json::from_str(payload.lines().next().unwrap()).unwrap();
                    assert_eq!(upload["content"], "");
                    let expected = (index == 0 && !caption.is_empty()).then(|| json!(caption));
                    assert_eq!(upload.pointer("/embeds/0/description"), expected.as_ref());
                    upload
                } else {
                    serde_json::from_str(body).unwrap()
                };
                if let Some(items) = post["embeds"].as_array() {
                    embeds.extend_from_slice(items);
                }
            }
            assert!(!accepted.contains("[empty response]"));
            assert_eq!(accepted.matches(steps).count(), 1, "{refused:?}");
            assert_eq!(embeds.len(), 1);
            assert_eq!(
                embeds[0]["fields"],
                json!([{"name": "Steps", "value": steps}])
            );
            assert_eq!(embeds[0]["footer"]["text"], "42 tokens");
        }
    }
}

#[tokio::test]
async fn a_refusal_preserves_the_next_file_and_all_words_unless_stopped() {
    use crate::progress::Words;
    use dekopon_agent::attachment::Attempt;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Case {
        Refused,
        Local,
        Stop,
    }
    for service in SERVICES {
        for case in [Case::Refused, Case::Local, Case::Stop] {
            let cancellation = crate::session::SessionCancellation::new();
            let stop = cancellation.clone();
            let calls = Arc::new(Mutex::new(Vec::new()));
            let recorded = Arc::clone(&calls);
            let endpoint = serve_http(move |path, _, body| {
                recorded.lock().push((path.to_owned(), body.to_owned()));
                if body.contains("filename=\"asset-1.png\"") {
                    return Reply::Refuses.bytes(service, path);
                }
                if case == Case::Stop && body.contains("filename=\"asset-2.png\"") {
                    assert!(stop.cancel_for_owner(CancelVia::StopReply));
                }
                Reply::Takes.bytes(service, path)
            });
            let mut images = generated_images(2);
            let text = if case == Case::Local {
                images[0] = GeneratedImage::new(
                    dekopon_model::asset::DiskBlob::from_bytes(b"bad").unwrap(),
                    "image/*".into(),
                    dekopon_broker_protocol::AssetEncoding::Identity,
                );
                "short answer".to_owned()
            } else {
                "abcdefghij".repeat(500)
            };
            let missing = images[0].filename(0);
            let answer = OutboundReply::with_images(&text, images);
            let delivery = final_answer(service, &endpoint, answer, cancellation).await;
            let calls = calls.lock();
            let files: Vec<_> = calls
                .iter()
                .filter_map(|(_, body)| body.split_once("filename=\"")?.1.split('"').next())
                .collect();
            let expected = ["asset-1.png", "asset-2.png"];
            assert_eq!(
                files,
                expected[usize::from(case == Case::Local)..],
                "{service:?} {case:?}"
            );
            assert!(
                calls
                    .iter()
                    .filter(|(_, body)| body.contains("filename="))
                    .all(|(_, body)| !body.contains(&text))
            );
            let words: String = calls
                .iter()
                .filter(|(_, body)| !body.contains("filename=\""))
                .map(|(path, body)| service.posted(path, body))
                .filter(|text| text != "media message")
                .collect();
            if case == Case::Stop {
                assert_eq!(delivery.words, Words::Stopped { confirmed: 0 });
                assert!(!words.contains("abcdefghij") && !words.contains("Not attached:"));
            } else {
                assert_eq!(delivery.words, Words::Arrived, "{service:?} {case:?}");
                assert_eq!(delivery.files, [Attempt::Refused, Attempt::Confirmed]);
                assert_eq!(
                    words,
                    format!("{text}\n\nNot attached: {missing}"),
                    "{service:?} {case:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_timeout_sends_only_words_that_were_outside_the_upload() {
    use dekopon_agent::attachment::Attempt;
    use tokio::io::AsyncWriteExt as _;

    let long = "abcdefghij".repeat(500);
    for (service, stall, text) in [
        (Service::Discord, 1, "Here it is."),
        (Service::Telegram, 1, "Here it is."),
        (Service::WhatsApp, 1, "Here it is."),
        (Service::WhatsApp, 2, "Here it is."),
        (Service::Discord, 1, &long),
        (Service::Telegram, 1, &long),
        (Service::WhatsApp, 2, &long),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let mut calls = Vec::new();
        let server = async {
            let mut held = Vec::new();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (path, _, body) = read_http_request_parts(&mut stream).await.unwrap();
                calls.push(body);
                if calls.len() == stall {
                    held.push(stream);
                    step_clock(Duration::from_secs(120)).await;
                } else {
                    stream
                        .write_all(&Reply::Takes.bytes(service, &path))
                        .await
                        .unwrap();
                }
            }
        };
        let answer = OutboundReply::with_images(text, generated_images(1));
        let delivery = tokio::select! {
            result = final_answer(service, &endpoint, answer, crate::session::SessionCancellation::new()) => result,
            () = server => unreachable!(),
        };
        assert_eq!(
            calls[..stall]
                .iter()
                .filter(|body| body.contains("filename="))
                .count(),
            1
        );
        let sent: String = calls[stall..]
            .iter()
            .map(|body| service.posted("", body))
            .collect();
        if text == long {
            assert!(delivery.accepted());
            assert_eq!(delivery.files, [Attempt::Unconfirmed]);
            assert!(!calls[..stall].concat().contains("abcdefghij"));
            assert_eq!(sent, format!("{long}I may not have attached: asset-1.png."));
            continue;
        }
        assert_eq!(calls.len(), stall + 1, "{service:?}");
        assert_eq!(calls.concat().matches(text).count(), 1);
        if matches!(service, Service::WhatsApp) && stall == 1 {
            assert_eq!(delivery.files, [Attempt::Refused]);
            assert_eq!(sent, "Here it is.\n\nNot attached: asset-1.png");
        } else {
            assert_eq!(delivery.files, [Attempt::Unconfirmed]);
            assert_eq!(sent, "I may not have delivered my answer.");
        }
    }
}

#[tokio::test]
async fn a_stop_while_the_service_has_the_words_keeps_delivery_uncertain() {
    use crate::progress::Words;
    use dekopon_agent::attachment::{Attempt, PostFate};

    for service in SERVICES {
        for first in [Reply::Takes, Reply::Refuses] {
            let cancellation = crate::session::SessionCancellation::new();
            let stop = cancellation.clone();
            let posts = Arc::new(Mutex::new(Vec::new()));
            let recorded = Arc::clone(&posts);
            let endpoint = serve_http(move |path, _, body| {
                if !path.ends_with("/media") {
                    let mut posts = recorded.lock();
                    if posts.is_empty() && matches!(first, Reply::Refuses) {
                        posts.push(body.to_owned());
                        return first.bytes(service, path);
                    }
                    if body.contains("Here it is.") {
                        assert!(stop.cancel_for_owner(CancelVia::StopReply));
                    }
                    posts.push(body.to_owned());
                }
                Reply::Takes.bytes(service, path)
            });
            let reply = OutboundReply::with_images("Here it is.", generated_images(1));
            let delivery = final_answer(service, &endpoint, reply, cancellation).await;
            let Words::Lost {
                confirmed, answer, ..
            } = delivery.words
            else {
                panic!("{service:?} {first:?}: {delivery:?}");
            };
            assert_eq!(confirmed, 0);
            assert_eq!(answer.fate, PostFate::Unconfirmed);
            let posts = posts.lock();
            let fallback = matches!(first, Reply::Refuses);
            assert_eq!(
                delivery.files,
                [if fallback {
                    Attempt::Refused
                } else {
                    Attempt::Unconfirmed
                }]
            );
            assert_eq!(posts.len(), 2 + usize::from(fallback));
            assert!(posts[usize::from(fallback)].contains("Here it is."));
            assert_eq!(
                service.posted("", posts.last().unwrap()),
                "I may not have delivered my answer."
            );
        }
    }
}

#[tokio::test]
async fn only_a_definitely_refused_notice_is_still_owed_after_a_caption() {
    for service in SERVICES {
        for (notice, expected) in [(Reply::Refuses, 2), (Reply::Silence, 1), (Reply::Takes, 1)] {
            let posts = Arc::new(Mutex::new(Vec::new()));
            let recorded = Arc::clone(&posts);
            let endpoint = serve_http(move |path, _, body| {
                if path.ends_with("/media") {
                    return Reply::Takes.bytes(service, path);
                }
                let mut posts = recorded.lock();
                posts.push(body.to_owned());
                match posts.len() {
                    2 => Reply::Refuses,
                    3 => notice,
                    _ => Reply::Takes,
                }
                .bytes(service, path)
            });
            let reply = OutboundReply::with_images("Here it is.", generated_images(2));
            let delivery = final_answer(
                service,
                &endpoint,
                reply,
                crate::session::SessionCancellation::new(),
            )
            .await;
            assert!(delivery.accepted());
            let posts = posts.lock();
            assert_eq!(posts.len(), 2 + expected, "{service:?} {notice:?}");
            assert!(posts[0].contains("Here it is."));
            for body in &posts[2..] {
                assert_eq!(service.posted("", body), "Not attached: asset-2.png");
            }
        }
    }
}
