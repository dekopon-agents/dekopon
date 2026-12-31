use super::*;
use dekopon_agent::attachment::PostService::{self, Discord, Slack, WhatsApp};
use dekopon_broker_protocol::ChatTransportKind;

const ALL: [PostService; 3] = [Slack, Discord, WhatsApp];

fn listing(services: &[PostService]) -> ResponseEnvelope {
    let mut grants = vec![capability("cli-probe.upper")];
    grants.extend(
        services
            .iter()
            .map(|service| capability(service.capability())),
    );
    ResponseEnvelope::capabilities(grants, vec!["probe".into(), "chat".into()], BTreeMap::new())
}

fn ask(service: PostService, kind: ConversationKind) -> InboundMessage {
    let mut inbound = message("Send an update");
    inbound.conversation.kind = kind;
    match service {
        Discord => {
            inbound.transport_kind = ChatTransportKind::Discord;
            inbound.conversation.id = DISCORD_CHANNEL.into();
            inbound.message_id = MessageId::Native(DISCORD_MESSAGE.into());
            if kind != ConversationKind::DirectMessage {
                inbound.conversation.container = Some(DISCORD_GUILD.into());
            }
            if kind == ConversationKind::Thread {
                inbound.conversation.thread = Some(DISCORD_CHANNEL.into());
                inbound.conversation.id = "123456789012345678".into();
            }
            inbound.reply = ReplyTarget::Discord {
                channel_id: DISCORD_CHANNEL.into(),
                reply_to: (kind != ConversationKind::DirectMessage).then(|| DISCORD_MESSAGE.into()),
            };
        }
        WhatsApp => {
            inbound.transport_kind = ChatTransportKind::Whatsapp;
            inbound.conversation.id = "1603".into();
            inbound.reply = ReplyTarget::WhatsApp {
                recipient: "1603".into(),
            };
        }
        Slack => {
            inbound.transport_kind = ChatTransportKind::Slack;
            inbound.reply = ReplyTarget::Slack {
                channel: "d0123abc".into(),
                thread_ts: None,
            };
        }
    }
    inbound
}

fn driver(service: PostService, base: &str) -> Arc<dyn ChatDriver> {
    match service {
        Discord => discord(base).driver(),
        WhatsApp => whatsapp_transport("wa", "127.0.0.1:0".parse().unwrap(), base, "test").driver(),
        Slack => slack(base).driver(),
    }
}

fn accepted(path: &str, body: &str) -> Value {
    if path.contains("/channels/") {
        let attachments = if body.contains("name=\"files[0]\"") {
            json!([{"id": "555555555555555555"}])
        } else {
            json!([])
        };
        json!({"channel_id": DISCORD_CHANNEL, "id": "444444444444444444", "attachments": attachments})
    } else if path.ends_with("/media") {
        json!({"id": "1234567890"})
    } else if path.starts_with("/api/chat.") {
        json!({"ok":true,"channel":"d0123abc","ts":"1700000000.000100"})
    } else {
        json!({"messaging_product": "whatsapp", "messages": [{"id": "wamid.sent"}]})
    }
}

fn payload(body: &str) -> Value {
    serde_json::Deserializer::from_str(&body[body.find('{').unwrap()..])
        .into_iter::<Value>()
        .next()
        .unwrap()
        .unwrap()
}

fn command(service: PostService) -> &'static str {
    match service {
        Discord => "chat discord message post",
        WhatsApp => "chat whatsapp message post",
        Slack => "chat slack message post",
    }
}

fn proposal(service: PostService, text: &str) -> ResponseEnvelope {
    invoked(&command(service).replace(' ', "."), json!({"text": text}))
}

#[tokio::test(flavor = "multi_thread")]
async fn two_posts_reach_the_asking_conversation_before_the_answer_and_take_the_file_once() {
    use ConversationKind::{Channel, DirectMessage, Thread};
    for (service, kind) in [
        (Discord, DirectMessage),
        (Discord, Channel),
        (Discord, Thread),
        (WhatsApp, DirectMessage),
    ] {
        let http = spawn_http_mock(accepted);
        let directory = temporary();
        let long = match service {
            Discord => format!("{}{}", "😀".repeat(2000), "x".repeat(97)),
            WhatsApp => "x".repeat(4097),
            Slack => unreachable!(),
        };
        let (broker, _) = stub_broker_assets(
            directory.path(),
            vec![
                plain_response(listing(&[service])),
                plain_response(upper_proposal("create")),
                asset_response(b"\x89PNG\r\n\x1a\nphoto", "image/png"),
                plain_response(upper_proposal("send")),
                queued_response(1),
                plain_response(proposal(service, &long)),
                plain_response(proposal(service, "first")),
                plain_response(proposal(service, "second")),
            ],
        )
        .await;
        let post = command(service);
        let model = InterruptibleModel::at_request(
            [
                script_call(&format!(
                    "probe upper --text create; probe upper --text send; {post} long; {post} first; {post} second"
                )),
                answer("last"),
            ],
            2,
        );
        let running = tokio::spawn(run_session(
            runner_with(broker, Arc::new(Arc::clone(&model)), 1),
            route(model_config()),
            ask(service, kind),
            driver(service, &http.base),
        ));
        model.wait_until_entered().await;
        let tool: String = model
            .prompt(1)
            .into_iter()
            .filter_map(|(role, text)| (role == "tool").then_some(text))
            .collect();
        assert!(tool.contains("is ready, not in your reply yet]"), "{tool}");
        assert!(
            tool.contains(&format!(
                "will be attached to your next `{post}` or final answer"
            )),
            "{tool}"
        );
        assert!(
            tool.contains("the post is too long for one message"),
            "{tool}"
        );
        let receipt = match service {
            Discord => "Discord confirmed the post",
            WhatsApp => "WhatsApp accepted the post",
            Slack => unreachable!(),
        };
        assert_eq!(tool.matches(receipt).count(), 2, "{tool}");
        assert_eq!(
            http.calls()
                .iter()
                .filter(|(path, _)| path.ends_with("/messages"))
                .count(),
            2
        );
        model.release();
        running.await.unwrap();
        let calls = http.calls();
        assert_eq!(
            calls
                .iter()
                .filter(|(_, body)| body.contains("photo"))
                .count(),
            1
        );
        let mut messages = calls.as_slice();
        if service == WhatsApp {
            assert_eq!(calls[0].0, "/v23.0/456/media");
            assert!(calls[0].1.contains("photo"));
            messages = &calls[1..];
        }
        assert_eq!(messages.len(), 3, "{calls:?}");
        for ((path, body), expected) in messages.iter().zip(["first", "second", "last"]) {
            let sent = payload(body);
            let text = match service {
                Discord => {
                    assert_eq!(
                        path,
                        &format!("/api/v10/channels/{DISCORD_CHANNEL}/messages")
                    );
                    assert_eq!(
                        sent["message_reference"]["message_id"].as_str(),
                        (kind != DirectMessage).then_some(DISCORD_MESSAGE)
                    );
                    assert_eq!(body.contains("name=\"files[0]\""), expected == "first");
                    assert_eq!(sent["allowed_mentions"]["parse"], json!([]));
                    &sent["content"]
                }
                WhatsApp => {
                    assert_eq!(path, "/v23.0/456/messages");
                    assert_eq!(sent["to"], "1603");
                    if expected == "first" {
                        assert_eq!(sent["image"]["id"], "1234567890");
                        &sent["image"]["caption"]
                    } else {
                        &sent["text"]["body"]
                    }
                }
                Slack => unreachable!(),
            };
            assert_eq!(
                text.as_str().unwrap().lines().next(),
                Some(expected),
                "{sent}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_decline_after_a_repeating_check_keeps_the_post_in_the_chat() {
    for service in [Discord, WhatsApp] {
        let directory = temporary();
        let (broker, _) = host_action_responses(
            directory.path(),
            vec![
                listing(&[service]),
                proposal(service, "update"),
                listing(&[service]),
            ],
            &[crate::wake::DELIVER_WAKE_CAPABILITY],
        )
        .await;
        let model = ModelScript::new([
            script_call(&format!("{} update", command(service))),
            decline_reply(),
            answer("next"),
        ]);
        let runner = runner(broker, Arc::clone(&model), 1);
        let route = journal_route();
        let next = ask(service, ConversationKind::DirectMessage);
        let check = crate::wake::Anchor::from_inbound(&next, &route)
            .unwrap()
            .inbound(
                (dekopon_agent::wake::WakeId(1), SystemTime::now()),
                "Check again.".into(),
                (String::new(), crate::wake::Owed::Turn),
                crate::wake::WakeOrigin::Repeat(Some(crate::store::CheckState::Ready)),
                crate::wake::WakeTurn::default(),
            );
        let http = spawn_http_mock(accepted);
        let driver = driver(service, &http.base);
        run_session(
            Arc::clone(&runner),
            route.clone(),
            check,
            Arc::clone(&driver),
        )
        .await;
        let calls = http.calls();
        assert_eq!(calls.len(), 1, "{service:?}: {calls:?}");
        assert!(calls[0].1.contains("update"));
        run_session(runner, route, next, driver).await;
        let replies: Vec<_> = model
            .prompt(2)
            .into_iter()
            .filter_map(|(role, text)| (role == "assistant").then_some(text))
            .collect();
        assert_eq!(replies, ["update"], "{service:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_post_needs_the_matching_grant_and_broker_success_even_when_all_commands_are_visible() {
    for service in ALL {
        let http = spawn_http_mock(accepted);
        let others: Vec<_> = ALL.into_iter().filter(|other| *other != service).collect();
        for grants in [&[][..], &others, ALL.as_slice()] {
            let directory = temporary();
            let mut replies = vec![listing(grants)];
            let mut script = String::new();
            for invoked in ALL {
                script.push_str(&format!("{} private\n", command(invoked)));
                replies.push(proposal(invoked, "private"));
                if invoked == service && grants.contains(&service) {
                    replies.push(ResponseEnvelope::invocation(
                        record_result(InvocationOutcome::Denied, Some("posting denied")),
                        vec![],
                        vec![],
                        vec![],
                    ));
                }
            }
            let (broker, _) = stub_broker(directory.path(), replies).await;
            let model = ModelScript::new([script_call(&script), answer("done")]);
            run_session(
                runner(broker, Arc::clone(&model), 1),
                route(model_config()),
                ask(service, ConversationKind::DirectMessage),
                driver(service, &http.base),
            )
            .await;
            let tool = tool_message(&model, 1);
            let expected = if grants.contains(&service) { 2 } else { 3 };
            assert_eq!(
                tool.matches("posting is unavailable in this conversation")
                    .count(),
                expected,
                "{service:?}: {tool}"
            );
        }
        let calls = http.calls();
        assert_eq!(calls.len(), 3, "{calls:?}");
        assert!(
            calls
                .iter()
                .all(|(_, body)| body.contains("done") && !body.contains("private"))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_refusal_reaches_the_command_once_with_its_code() {
    for (service, failure, reason) in [
        (Discord, json!({"code":50013}), "Discord said 50013"),
        (
            WhatsApp,
            json!({"error":{"code":131047}}),
            "WhatsApp said 131047, the 24-hour reply window has closed",
        ),
    ] {
        let directory = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            vec![listing(&[service]), proposal(service, "first")],
        )
        .await;
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&calls);
        let base = serve_http(move |path, _, body| {
            seen.lock().push(body.to_owned());
            let (status, response) = if body.contains("first") {
                ("400 Bad Request", failure.clone())
            } else {
                ("200 OK", accepted(path, body))
            };
            format!("HTTP/1.1 {status}\r\nConnection: close\r\n\r\n{response}").into_bytes()
        });
        let model = ModelScript::new([
            script_call(&format!("{} first", command(service))),
            answer("last"),
        ]);
        run_session(
            runner(broker, Arc::clone(&model), 1),
            route(model_config()),
            ask(service, ConversationKind::DirectMessage),
            driver(service, &base),
        )
        .await;
        let tool = tool_message(&model, 1);
        assert!(tool.contains(&format!("Post refused ({reason})")), "{tool}");
        let calls = calls.lock();
        assert_eq!(calls.len(), 2);
        assert!(calls[0].contains("first") && calls[1].contains("last"));
    }
}

#[derive(Clone, Copy, Debug)]
enum DiscordTurn {
    NoPost,
    EditRefused,
    EditRateLimited { response: &'static str },
    EditRateLimitStalled,
    EditWithheld,
    EditDisconnected,
    EditServerError,
    TwoPosts,
    Stream,
    PostRefused,
    PostUnclear,
    AnswerUnclear,
    StopDuringPost,
    Failure,
}

#[tokio::test]
async fn a_discord_answer_follows_both_posts_without_a_placeholder() {
    discord_live_answer(DiscordTurn::TwoPosts).await;
}

#[tokio::test]
async fn a_discord_stream_started_before_both_posts_finishes_below_them() {
    discord_live_answer(DiscordTurn::Stream).await;
}

#[tokio::test]
async fn a_discord_answer_stays_in_place_without_a_post_or_after_a_refusal() {
    discord_live_answer(DiscordTurn::NoPost).await;
    discord_live_answer(DiscordTurn::EditRefused).await;
    discord_live_answer(DiscordTurn::PostRefused).await;
}

#[tokio::test]
async fn a_discord_final_edit_refused_with_an_unreadable_delay_posts_the_answer_once() {
    for (response, cause) in [
        (
            "HTTP/1.1 429 Busy\r\nConnection: close\r\n\r\n{}",
            "response",
        ),
        (
            "HTTP/1.1 429 Busy\r\nConnection: close\r\n\r\n<html>private-body</html>",
            "malformed-response",
        ),
        (
            "HTTP/1.1 429 Busy\r\nContent-Length: 100\r\n\r\nprivate-body",
            "request",
        ),
    ] {
        {
            let (capture, _guard) = capture_spans();
            discord_live_answer(DiscordTurn::EditRateLimited { response }).await;
            let errors = capture.events_where(
                "dekopon_gatewayd",
                &[("message", "gateway.discord.rate_limit.unreadable")],
            );
            assert_eq!(errors.len(), 1);
            assert_eq!(errors[0].field("cause"), Some(cause));
            assert!(!capture.text().contains("private-body"));
        }
    }
}

#[tokio::test]
async fn an_uncertain_discord_final_edit_never_reposts_the_answer_or_deletes_the_message() {
    discord_live_answer(DiscordTurn::EditWithheld).await;
    discord_live_answer(DiscordTurn::EditRateLimitStalled).await;
    discord_live_answer(DiscordTurn::EditDisconnected).await;
    discord_live_answer(DiscordTurn::EditServerError).await;
}

#[tokio::test]
async fn a_possible_discord_post_moves_the_answer_below_it() {
    discord_live_answer(DiscordTurn::PostUnclear).await;
}

#[tokio::test]
async fn an_uncertain_new_discord_answer_gets_only_a_delivery_notice() {
    discord_live_answer(DiscordTurn::AnswerUnclear).await;
}

#[tokio::test]
async fn a_discord_stop_line_follows_a_post_interrupted_during_delivery() {
    discord_live_answer(DiscordTurn::StopDuringPost).await;
}

#[tokio::test]
async fn a_discord_failure_line_follows_the_post_and_keeps_the_partial_answer() {
    discord_live_answer(DiscordTurn::Failure).await;
}

async fn discord_runner(
    turn: DiscordTurn,
    directory: &std::path::Path,
    showing: std::sync::mpsc::Receiver<()>,
) -> Arc<SessionRunner> {
    use DiscordTurn::*;
    let mut replies = vec![listing(&[Discord])];
    let mut turns = Vec::new();
    let posts: &[&str] = match turn {
        NoPost
        | EditRefused
        | EditRateLimited { .. }
        | EditRateLimitStalled
        | EditWithheld
        | EditDisconnected
        | EditServerError => &[],
        TwoPosts | Stream => &["first", "second"],
        PostRefused | PostUnclear | AnswerUnclear | StopDuringPost | Failure => &["first"],
    };
    if !posts.is_empty() {
        let script = posts
            .iter()
            .map(|text| {
                replies.push(proposal(Discord, text));
                format!("chat discord message post {text}")
            })
            .collect::<Vec<_>>()
            .join(" && ");
        turns.push(script_call(&script));
    }
    if !matches!(turn, Failure | StopDuringPost) {
        turns.push(answer("finished"));
    }
    let (broker, _) = stub_broker(directory, replies).await;
    let model: Arc<dyn ModelFactory> = if matches!(turn, TwoPosts) {
        Arc::new(ModelScript::new(turns))
    } else {
        let mut written = BTreeMap::from([(0, vec!["draft".to_owned()])]);
        if matches!(turn, Stream) {
            written.insert(1, vec!["finishing".to_owned()]);
        }
        Arc::new(super::slack_stream::PostsThenStreams {
            script: ModelScript::new(turns),
            written,
            showing: Arc::new(Mutex::new(showing)),
        })
    };
    runner_with(broker, model, 1)
}

fn discord_live_route(turn: DiscordTurn) -> crate::routes::BoundRoute {
    use DiscordTurn::*;
    let mut route = route(model_config());
    let stream = !matches!(turn, TwoPosts);
    route.indicators.insert(
        ConversationKind::Channel,
        Arc::new(ResolvedLiveness {
            settings: LivenessSettings {
                progress: ProgressSurface::Off,
                stream,
                ..LivenessSettings::default()
            },
            ..ResolvedLiveness::default()
        }),
    );
    route
}

async fn discord_live_answer(turn: DiscordTurn) {
    use DiscordTurn::*;
    use tokio::io::AsyncWriteExt as _;
    let directory = temporary();
    let (shown, showing) = std::sync::mpsc::channel();
    let runner = discord_runner(turn, directory.path(), showing).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let mut inbound = ask(Discord, ConversationKind::Channel);
    inbound.liveness = Some(LivenessTarget::Discord {
        channel_id: DISCORD_CHANNEL.into(),
        message_id: DISCORD_MESSAGE.into(),
        conversation_id: inbound.conversation.key(),
    });
    let route = discord_live_route(turn);

    let cancel = crate::transport::CancelRequest::of(&inbound);
    let session = run_session(Arc::clone(&runner), route, inbound, driver(Discord, &base));
    let messages = format!("/api/v10/channels/{DISCORD_CHANNEL}/messages");
    let edits = format!("{messages}/444444444444444444");
    let mut writes = Vec::new();
    let serve = async {
        let mut withheld = None;
        let mut showing_draft = false;
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (path, headers, body) = read_http_request_parts(&mut socket).await.unwrap();
            let mut status = "200 OK";
            let mut response = accepted(&path, &body);
            if path == messages {
                assert!(headers.starts_with("POST "));
                let sent = payload(&body);
                let text = sent["embeds"][0]["description"]
                    .as_str()
                    .or_else(|| sent["content"].as_str())
                    .unwrap();
                assert!(sent.get("components").is_none());
                if sent["embeds"][0]["description"].is_string() && !showing_draft {
                    writes.push("progress".to_owned());
                } else {
                    let text = text
                        .split_once("\n\n-# ")
                        .map_or(text, |(answer, _)| answer);
                    writes.push(text.to_owned());
                    response["id"] = json!(format!("55555555555555555{}", writes.len()));
                    match (turn, text) {
                        (PostRefused, "first") => status = "403 Forbidden",
                        (PostUnclear, "first") | (AnswerUnclear, "finished") => {
                            status = "503 Service Unavailable"
                        }
                        (StopDuringPost, "first") => {
                            assert_eq!(
                                runner.gate.cancel(&cancel).running,
                                CancelOutcome::Cancelled
                            );
                            withheld = Some(socket);
                            continue;
                        }
                        _ => {}
                    }
                }
            } else if path == edits && headers.starts_with("DELETE ") {
                writes.push("delete".into());
            } else if path.starts_with(&messages) {
                assert_eq!(path, edits);
                assert!(headers.starts_with("PATCH "));
                if body.contains("finished") {
                    writes.push("final edit".into());
                    match turn {
                        EditRefused => status = "403 Forbidden",
                        EditRateLimited { response, .. } => {
                            socket.write_all(response.as_bytes()).await.unwrap();
                            continue;
                        }
                        EditRateLimitStalled => {
                            socket
                                .write_all(b"HTTP/1.1 429 Busy\r\nContent-Length: 100\r\n\r\n")
                                .await
                                .unwrap();
                            assert!(withheld.replace(socket).is_none());
                            continue;
                        }
                        EditServerError => status = "503 Service Unavailable",
                        EditDisconnected => continue,
                        EditWithheld => {
                            assert!(withheld.replace(socket).is_none());
                            tokio::time::pause();
                            tokio::time::advance(Duration::from_secs(3)).await;
                            tokio::time::resume();
                            continue;
                        }
                        NoPost | TwoPosts | Stream | PostRefused | PostUnclear | AnswerUnclear
                        | StopDuringPost | Failure => {}
                    }
                }
            }
            socket
                .write_all(
                    format!("HTTP/1.1 {status}\r\nConnection: close\r\n\r\n{response}").as_bytes(),
                )
                .await
                .unwrap();
            drop(socket);
            if !showing_draft && body.contains("draft") {
                showing_draft = true;
                shown.send(()).unwrap();
            } else if body.contains("finishing") {
                shown.send(()).unwrap();
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::select! {
            () = session => {}
            () = serve => unreachable!(),
        }
    })
    .await
    .expect("turn ends");
    assert_discord_writes(turn, &writes);
}

fn assert_discord_writes(turn: DiscordTurn, writes: &[String]) {
    use DiscordTurn::*;
    let notice = "I may not have delivered my answer.";
    let stopped = format!("draft\n\n{}", crate::session::STOPPED_REPLY);
    let failed = format!("draft\n\n{FAILURE_REPLY}");
    let expected = match turn {
        TwoPosts => vec!["first", "second", "finished"],
        Stream => vec!["progress", "first", "second", "delete", "finished"],
        PostRefused => vec!["progress", "first", "final edit"],
        PostUnclear => vec!["progress", "first", "delete", "finished"],
        AnswerUnclear => vec!["progress", "first", "delete", "finished", notice],
        StopDuringPost => vec!["progress", "first", "delete", &stopped],
        Failure => vec!["progress", "first", "delete", &failed],
        NoPost => vec!["progress", "final edit"],
        EditRefused | EditRateLimited { .. } => {
            vec!["progress", "final edit", "delete", "finished"]
        }
        EditWithheld | EditRateLimitStalled | EditDisconnected | EditServerError => {
            vec!["progress", "final edit", notice]
        }
    };
    assert_eq!(writes, expected, "{turn:?}");
}

#[tokio::test]
async fn a_timeout_or_stop_after_dispatch_never_repeats_a_post() {
    use tokio::io::AsyncWriteExt as _;
    for service in [Discord, WhatsApp] {
        for (stop, retry) in [(false, false), (true, false), (true, true)] {
            let (capture, _guard) = capture_spans();
            let directory = temporary();
            let (broker, _) = stub_broker(
                directory.path(),
                vec![listing(&[service]), proposal(service, "first")],
            )
            .await;
            let model = ModelScript::new([
                script_call(&format!("{} first", command(service))),
                answer("last"),
            ]);
            let runner = runner(broker, Arc::clone(&model), 1);
            let inbound = ask(service, ConversationKind::DirectMessage);
            let cancel = crate::transport::CancelRequest::of(&inbound);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let session = run_session(
                Arc::clone(&runner),
                route(model_config()),
                inbound,
                driver(service, &base),
            );
            let mut replies = Vec::new();
            let stall = async {
                if retry {
                    let (mut refused, _) = listener.accept().await.unwrap();
                    let (_, _, body) = read_http_request_parts(&mut refused).await.unwrap();
                    assert!(body.contains("first"));
                    refused
                        .write_all(b"HTTP/1.1 429 Busy\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{\"retry_after\":0}")
                        .await
                        .unwrap();
                }
                let (mut first, _) = listener.accept().await.unwrap();
                let (_, _, body) = read_http_request_parts(&mut first).await.unwrap();
                assert!(body.contains("first"));
                if stop {
                    assert_eq!(
                        runner.gate.cancel(&cancel).running,
                        CancelOutcome::Cancelled
                    );
                } else {
                    tokio::time::pause();
                    tokio::time::advance(Duration::from_secs(31)).await;
                    tokio::time::resume();
                }
                loop {
                    let (mut last, _) = listener.accept().await.unwrap();
                    let (path, _, body) = read_http_request_parts(&mut last).await.unwrap();
                    assert!(!body.contains("first"), "{body}");
                    let response = accepted(&path, &body);
                    replies.push(body);
                    last.write_all(
                        format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{response}")
                            .as_bytes(),
                    )
                    .await
                    .unwrap();
                }
            };
            tokio::time::timeout(Duration::from_secs(45), async {
                tokio::select! {
                    () = session => {}
                    () = stall => unreachable!(),
                }
            })
            .await
            .expect("turn ends");
            if stop {
                assert!(!replies.iter().any(|body| body.contains("last")));
                assert_eq!(model.requests(), 1);
                let output = capture.events_where(
                    "dekopon_agent::audit",
                    &[("audit.event", "agent.tool.output")],
                );
                assert!(
                    output
                        .iter()
                        .any(|event| event.field("output").is_some_and(|text| text
                            .contains("Stopped while sending. Delivery unclear. Do not retry."))),
                    "{output:?}"
                );
            } else {
                assert_eq!(replies.len(), 1);
                assert!(replies[0].contains("last"));
                let tool = tool_message(&model, 1);
                assert!(
                    tool.contains("timed out). Do not retry this post."),
                    "{tool}"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_alone_needs_no_placeholder_and_an_empty_post_sends_nothing() {
    for service in [Discord, WhatsApp] {
        let directory = temporary();
        let http = spawn_http_mock(accepted);
        let (broker, _) = stub_broker_assets(
            directory.path(),
            vec![
                plain_response(listing(&[service])),
                plain_response(upper_proposal("create")),
                asset_response(b"audio sample", "audio/mpeg"),
                plain_response(upper_proposal("send")),
                queued_response(1),
                plain_response(proposal(service, "")),
                plain_response(proposal(service, "")),
            ],
        )
        .await;
        let post = command(service);
        let model = ModelScript::new([
            script_call(&format!(
                "probe upper --text create; probe upper --text send; {post}; {post}"
            )),
            answer("last"),
        ]);
        run_session(
            runner(broker, Arc::clone(&model), 1),
            route(model_config()),
            ask(service, ConversationKind::DirectMessage),
            driver(service, &http.base),
        )
        .await;
        let tool = tool_message(&model, 1);
        assert_eq!(
            tool.matches("a post needs text or queued files").count(),
            1,
            "{tool}"
        );
        let calls = http.calls();
        assert!(calls[0].1.contains("audio sample"), "{calls:?}");
        let messages: Vec<_> = calls
            .iter()
            .filter(|(path, _)| path.ends_with("/messages"))
            .collect();
        assert_eq!(messages.len(), 2, "{calls:?}");
        assert!(!messages[0].1.contains("[empty response]"));
        assert!(messages[1].1.contains("last"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_before_broker_success_prevents_dispatch() {
    for service in [Discord, WhatsApp] {
        let directory = temporary();
        let held = Arc::new(HeldRun::default());
        let (broker, _) = scripted_broker(
            directory.path(),
            vec![
                plain_response(listing(&[service])),
                plain_response(proposal(service, "unsent")),
            ],
            &[],
            Some(Arc::clone(&held)),
        )
        .await;
        let model = ModelScript::new([script_call(&format!("{} unsent", command(service)))]);
        let runner = runner(broker, Arc::clone(&model), 1);
        let inbound = ask(service, ConversationKind::DirectMessage);
        let stop = crate::transport::CancelRequest::of(&inbound);
        let http = spawn_http_mock(accepted);
        let running = tokio::spawn(run_session(
            Arc::clone(&runner),
            route(model_config()),
            inbound,
            driver(service, &http.base),
        ));
        tokio::time::timeout(Duration::from_secs(10), held.reached.notified())
            .await
            .unwrap();
        assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
        held.release.notify_one();
        running.await.unwrap();
        assert_eq!(model.requests(), 1);
        assert!(
            http.calls()
                .iter()
                .all(|(_, body)| !body.contains("unsent"))
        );
    }
}

#[tokio::test]
async fn a_confirmed_caption_still_needs_a_report_if_the_next_file_is_unconfirmed() {
    for (failure, steps) in [("/media", 2), ("/messages", 3)] {
        let directory = temporary();
        let (responses, script) = photo_post(WhatsApp, 2);
        let (broker, _) = stub_broker_assets(directory.path(), responses).await;
        let attempts = AtomicUsize::new(0);
        let http = spawn_http_mock(move |path, body| {
            if path.ends_with(failure) && attempts.fetch_add(1, Ordering::SeqCst) == 1 {
                return json!({});
            }
            accepted(path, body)
        });
        let model = ModelScript::new([
            script_call(&script),
            decline_reply(),
            answer("Check the second photo."),
        ]);
        let mut runner = runner(broker, Arc::clone(&model), 1);
        let mut route = route(model_config());
        route.follow = true;
        let mut inbound = ask(WhatsApp, ConversationKind::DirectMessage);
        inbound.message_id = MessageId::Follow("next".into(), 0);
        let table = Arc::new(crate::follow::FollowTable::restored(
            None,
            vec![],
            SystemTime::now(),
        ));
        table
            .stay_and_write(
                &route.follow_key(&inbound.conversation),
                crate::follow::FollowHome::Memory,
                SystemTime::now(),
            )
            .unwrap();
        Arc::get_mut(&mut runner).unwrap().follow = Some(table);
        run_session(runner, route, inbound, driver(WhatsApp, &http.base)).await;

        let receipt = tool_message(&model, 1);
        assert!(
            receipt.contains("WhatsApp accepted part of the post"),
            "{receipt}"
        );
        assert!(
            receipt.contains("Do not repeat the post or its files."),
            "{receipt}"
        );
        assert_eq!(model.requests(), steps, "{failure}");
        let calls = http.calls();
        assert_eq!(
            calls
                .iter()
                .filter(|(path, _)| path.ends_with("/media"))
                .count(),
            2
        );
        assert_eq!(
            calls.last().unwrap().1.contains("Check the second photo."),
            steps == 3
        );
    }
}

#[tokio::test]
async fn whatsapp_keeps_the_accepted_caption_and_marks_only_the_uncertain_file_unclear() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(listing(&[WhatsApp])),
            plain_response(upper_proposal("create")),
            asset_response(b"first file", "image/png"),
            plain_response(upper_proposal("more")),
            asset_response(b"second file", "image/png"),
            plain_response(upper_proposal("send")),
            plain_response(ResponseEnvelope::invocation(
                record_success(),
                vec![],
                vec![],
                vec![
                    dekopon_broker_protocol::AssetSend::Unnamed(1),
                    dekopon_broker_protocol::AssetSend::Unnamed(2),
                ],
            )),
            plain_response(proposal(WhatsApp, "caption")),
            plain_response(listing(&[WhatsApp])),
        ],
    )
    .await;
    let messages = AtomicUsize::new(0);
    let http = spawn_http_mock(move |path, body| {
        if path.ends_with("/messages") && messages.fetch_add(1, Ordering::SeqCst) == 1 {
            json!({})
        } else {
            accepted(path, body)
        }
    });
    let model = ModelScript::new([
        script_call(
            "probe upper --text create; probe upper --text more; probe upper --text send; chat whatsapp message post caption",
        ),
        answer("last"),
        answer("next"),
    ]);
    let runner = runner(broker, Arc::clone(&model), 1);
    let mut inbound = ask(WhatsApp, ConversationKind::DirectMessage);
    let driver = driver(WhatsApp, &http.base);
    run_session(
        Arc::clone(&runner),
        journal_route(),
        inbound.clone(),
        Arc::clone(&driver),
    )
    .await;
    assert!(tool_message(&model, 1).contains("WhatsApp accepted part of the post"));
    assert_eq!(http.calls().len(), 6);
    assert_eq!(
        payload(&http.calls()[4].1)["text"]["body"],
        "I may not have attached: asset-2.png."
    );
    inbound.message_id = MessageId::Native("next".into());
    run_session(runner, journal_route(), inbound, driver).await;
    assert!(
        model
            .prompt(2)
            .iter()
            .any(|(role, text)| role == "assistant"
                && text == "caption\n[attached chat-asset:1]\n\nlast"),
        "{:?}",
        model.prompt(2)
    );
    let audit = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "agent.asset.send")],
    );
    assert_eq!(audit.len(), 2);
    assert_eq!(audit[0].field("dispatched"), Some("true"));
    assert_eq!(audit[1].field("error"), Some("delivery unconfirmed"));
}

fn tool_output(capture: &dekopon_test_support::CaptureLayer) -> String {
    capture
        .events_where(
            "dekopon_agent::audit",
            &[("audit.event", "agent.tool.output")],
        )
        .iter()
        .filter_map(|event| event.field("output"))
        .collect()
}

async fn run_holding(
    listener: tokio::net::TcpListener,
    hold: &str,
    occurrence: usize,
    session: impl Future<Output = ()>,
    stop: impl Future<Output = ()>,
) -> Vec<(String, String)> {
    use tokio::io::AsyncWriteExt as _;
    let mut calls = Vec::new();
    let mut stop = Some(stop);
    let mut seen = 0;
    let serve = async {
        let mut held = None;
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (path, _, body) = read_http_request_parts(&mut socket).await.unwrap();
            let response = accepted(&path, &body);
            seen += usize::from(path == hold);
            calls.push((path, body));
            if seen == occurrence
                && let Some(stop) = stop.take()
            {
                assert!(held.replace(socket).is_none());
                stop.await;
                continue;
            }
            socket
                .write_all(
                    format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{response}").as_bytes(),
                )
                .await
                .unwrap();
        }
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        tokio::select! {
            () = session => {}
            () = serve => unreachable!(),
        }
    })
    .await
    .expect("turn ends with the request still held");
    assert!(stop.is_none(), "never reached {hold}: {calls:?}");
    calls
}

#[tokio::test]
async fn stopping_a_whatsapp_upload_leaves_the_file_unsent_and_preserves_earlier_posts() {
    const MEDIA: &str = "/v23.0/456/media";
    const MESSAGES: &str = "/v23.0/456/messages";
    for (hold, earlier) in [(MEDIA, false), (MEDIA, true), (MESSAGES, false)] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let mut replies = vec![plain_response(listing(&[WhatsApp]))];
        let mut script = String::new();
        if earlier {
            replies.push(plain_response(proposal(WhatsApp, "earlier")));
            script.push_str("chat whatsapp message post earlier; ");
        }
        replies.extend([
            plain_response(upper_proposal("create")),
            asset_response(b"first file", "image/png"),
            plain_response(upper_proposal("send")),
            queued_response(1),
            plain_response(proposal(WhatsApp, "caption")),
            plain_response(listing(&[WhatsApp])),
        ]);
        script.push_str("probe upper --text create; probe upper --text send; chat whatsapp message post caption");
        let (broker, _) = stub_broker_assets(directory.path(), replies).await;
        let model = ModelScript::new([script_call(&script), answer("next")]);
        let runner = runner(broker, Arc::clone(&model), 1);
        let mut inbound = ask(WhatsApp, ConversationKind::DirectMessage);
        let stop = crate::transport::CancelRequest::of(&inbound);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let session = run_session(
            Arc::clone(&runner),
            journal_route(),
            inbound.clone(),
            driver(WhatsApp, &base),
        );
        let calls = run_holding(listener, hold, 1, session, async {
            assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
        })
        .await;
        assert_eq!(model.requests(), 1);
        let output = tool_output(&capture);
        let audit = capture.events_where(
            "dekopon_agent::audit",
            &[("audit.event", "agent.asset.send")],
        );
        assert_eq!(audit.len(), 1);
        let upload = usize::from(earlier);
        assert_eq!(calls[upload].0, MEDIA);
        assert!(calls[upload].1.contains("first file"));
        let messages: Vec<_> = calls
            .iter()
            .filter(|(path, _)| path == MESSAGES)
            .map(|(_, body)| payload(body))
            .collect();
        assert_eq!(calls.len(), messages.len() + 1);
        if hold == MESSAGES {
            assert_eq!(messages[0]["image"]["caption"], "caption");
            assert_eq!(messages[0]["image"]["id"], "1234567890");
            assert!(
                messages[1..]
                    .iter()
                    .all(|body| body["text"]["body"] == crate::session::STOPPED_REPLY)
            );
            assert!(
                output.contains("Stopped while sending. Delivery unclear. Do not retry."),
                "{output}"
            );
            assert_eq!(audit[0].field("error"), Some("delivery unconfirmed"));
        } else {
            assert!(
                output.contains("posting stopped before delivery"),
                "{output}"
            );
            assert!(!output.contains("Delivery unclear"), "{output}");
            assert_eq!(messages.len(), 1, "{messages:?}");
            assert_eq!(messages[0]["to"], "1603");
            assert_eq!(messages[0]["type"], "text");
            assert_eq!(
                messages[0]["text"]["body"],
                if earlier {
                    "earlier"
                } else {
                    crate::session::STOPPED_REPLY
                }
            );
            assert_eq!(audit[0].field("error"), Some("delivery failed"));
        }

        inbound.message_id = MessageId::Native("next".into());
        let http = spawn_http_mock(accepted);
        run_session(
            runner,
            journal_route(),
            inbound,
            driver(WhatsApp, &http.base),
        )
        .await;
        let history = model.prompt(1);
        assert_eq!(
            history.iter().any(|(_, text)| text
                .contains("a previous asset send did not complete: asset-1.png (chat-asset:1)")),
            hold == MEDIA,
            "{history:?}"
        );
        assert_eq!(
            history
                .iter()
                .any(|(_, text)| text.contains("may already have it")),
            hold == MESSAGES,
            "{history:?}"
        );
        assert_eq!(
            history
                .iter()
                .any(|(role, text)| role == "assistant" && text == "earlier"),
            earlier,
            "{history:?}"
        );
    }
}

#[tokio::test]
async fn a_discord_post_cancelled_in_cooldown_before_progress_handles_stop_gets_one_stopped_line() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![listing(&[Discord]), proposal(Discord, "update")],
    )
    .await;
    let model = ModelScript::new([script_call("chat discord message post update")]);
    let runner = runner(broker, Arc::clone(&model), 1);
    let mut inbound = ask(Discord, ConversationKind::DirectMessage);
    inbound.liveness = Some(LivenessTarget::Discord {
        channel_id: DISCORD_CHANNEL.into(),
        message_id: DISCORD_MESSAGE.into(),
        conversation_id: inbound.conversation.key(),
    });
    let stop = crate::transport::CancelRequest::of(&inbound);
    let mut route = route(model_config());
    route.indicators.insert(
        ConversationKind::DirectMessage,
        Arc::new(ResolvedLiveness {
            settings: LivenessSettings {
                progress: ProgressSurface::Off,
                ..LivenessSettings::default()
            },
            ..ResolvedLiveness::default()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let transport = discord(&format!("http://{}", listener.local_addr().unwrap()));
    tokio::time::pause();
    transport.cool_posts(DISCORD_CHANNEL, COOLDOWN);
    let session = run_session(Arc::clone(&runner), route, inbound, transport.driver());
    let typing = format!("/api/v10/channels/{DISCORD_CHANNEL}/typing");
    let calls = with_clock_guard(run_holding(
        listener,
        &typing,
        1,
        session,
        cancel_in_cooldown(&capture, &runner, &stop),
    ))
    .await;
    assert_eq!(model.requests(), 1);
    let output = tool_output(&capture);
    assert_eq!(calls.len(), 2, "{calls:?} {output}");
    assert_eq!(calls[0].0, typing);
    assert_eq!(
        calls[1].0,
        format!("/api/v10/channels/{DISCORD_CHANNEL}/messages")
    );
    assert_eq!(
        payload(&calls[1].1)["content"],
        crate::session::STOPPED_REPLY
    );
    assert!(
        output.contains("posting stopped before delivery"),
        "{output}"
    );
}

const COOLDOWN: Duration = Duration::from_secs(5);

async fn with_clock_guard<T>(turn: impl Future<Output = T>) -> T {
    tokio::select! {
        result = turn => result,
        () = async {
            let end = Instant::now() + Duration::from_secs(10);
            while Instant::now() < end {
                tokio::task::yield_now().await;
            }
        } => panic!("missing cooldown or cancellation event"),
    }
}

async fn cancel_in_cooldown(
    capture: &dekopon_test_support::CaptureLayer,
    runner: &SessionRunner,
    stop: &crate::transport::CancelRequest,
) {
    wait_for_cooldown(capture).await;
    assert_eq!(runner.gate.cancel(stop).running, CancelOutcome::Cancelled);
    finish_cooldown(capture).await;
}

async fn wait_for_cooldown(capture: &dekopon_test_support::CaptureLayer) {
    while capture
        .events_where("dekopon_gatewayd", &[("message", "rate.limit.wait")])
        .is_empty()
    {
        tokio::task::yield_now().await;
    }
}

async fn finish_cooldown(capture: &dekopon_test_support::CaptureLayer) {
    while tool_output(capture).is_empty() {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(COOLDOWN).await;
    tokio::time::resume();
}

#[tokio::test]
async fn stopping_after_discord_refuses_the_first_post_leaves_it_unsent() {
    for files in [1, 0] {
        stop_during_retry(Discord, files, 429).await;
    }
}

#[tokio::test]
async fn stopping_after_whatsapp_refuses_the_first_post_leaves_it_unsent() {
    for (files, status) in [(1, 429), (0, 429), (0, 400), (0, 200)] {
        stop_during_retry(WhatsApp, files, status).await;
    }
}

#[tokio::test]
async fn stopping_during_whatsapp_backoff_preserves_possible_or_prior_acceptance() {
    stop_during_retry(WhatsApp, 1, 503).await;
    stop_during_retry(WhatsApp, 2, 429).await;
}

pub(crate) fn photo_post(
    service: PostService,
    files: usize,
) -> (Vec<(ResponseEnvelope, Vec<std::os::fd::OwnedFd>)>, String) {
    let mut replies = vec![plain_response(listing(&[service]))];
    let mut script = String::new();
    for id in 1..=files {
        replies.extend([
            plain_response(upper_proposal("create")),
            asset_response(b"photo", "image/png"),
            plain_response(upper_proposal("send")),
            queued_response(id as u64),
        ]);
        script.push_str("probe upper --text create; probe upper --text send; ");
    }
    replies.push(plain_response(proposal(service, "update")));
    script.push_str(&format!("{} update", command(service)));
    (replies, script)
}

fn assert_final_answer(text: &Value) {
    let text = text.as_str().unwrap();
    assert_eq!(text.lines().next(), Some("last"));
    assert!(!text.contains("update"), "{text}");
}

#[tokio::test]
async fn a_whatsapp_photo_post_keeps_the_outcome_of_both_attempts() {
    whatsapp_post_retry(1).await;
}

#[tokio::test]
async fn a_whatsapp_text_post_keeps_the_outcome_of_both_attempts() {
    whatsapp_post_retry(0).await;
}

async fn whatsapp_post_retry(files: usize) {
    for (first, retry, expected, file_error) in [
        (503, 200, "[gateway: WhatsApp accepted the post]", None),
        (
            429,
            429,
            "Post refused (WhatsApp said 429). Report the refusal.",
            Some("delivery failed"),
        ),
        (
            503,
            429,
            "Delivery unclear (WhatsApp said 429). Do not retry this post.",
            Some("delivery unconfirmed"),
        ),
    ] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let (replies, script) = photo_post(WhatsApp, files);
        let (broker, _) = stub_broker_assets(directory.path(), replies).await;
        let model = ModelScript::new([script_call(&script), answer("last")]);
        let messages = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&messages);
        let base = serve_http(move |path, _, body| {
            let (status, response) = if path.ends_with("/messages") {
                let mut messages = recorded.lock();
                messages.push(payload(body));
                match messages.len() {
                    1 => (first, json!({"error":{"code":130429,"retry_after":0}})),
                    2 if retry == 429 => (retry, json!({"error":{"code":429}})),
                    _ => (200, accepted(path, body)),
                }
            } else {
                (200, accepted(path, body))
            };
            format!("HTTP/1.1 {status} Mock\r\nConnection: close\r\n\r\n{response}").into_bytes()
        });
        run_session(
            runner(broker, Arc::clone(&model), 1),
            route(model_config()),
            ask(WhatsApp, ConversationKind::DirectMessage),
            driver(WhatsApp, &base),
        )
        .await;
        let messages = messages.lock();
        assert_eq!(messages.len(), 3, "{messages:?}");
        let update = if files == 0 {
            "/text/body"
        } else {
            "/image/caption"
        };
        assert_eq!(messages[0].pointer(update), Some(&json!("update")));
        assert_eq!(messages[1], messages[0]);
        assert_final_answer(&messages[2]["text"]["body"]);
        let audit = capture.events_where(
            "dekopon_agent::audit",
            &[("audit.event", "agent.asset.send")],
        );
        assert_eq!(audit.len(), files);
        for file in audit {
            assert_eq!(file.field("error"), file_error);
            assert_eq!(
                file.field("dispatched") == Some("true"),
                file_error.is_none()
            );
        }
        let tool = tool_message(&model, 1);
        assert!(tool.contains(expected), "{first} then {retry}: {tool}");
    }
}

fn assert_deadline_before_delivery(capture: &dekopon_test_support::CaptureLayer) {
    let output = tool_output(capture);
    assert!(
        output.contains("Deadline expired before delivery. Nothing was sent."),
        "{output}"
    );
    assert!(!output.contains("Delivery unclear"), "{output}");
    let audit = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "agent.asset.send")],
    );
    assert_eq!(audit.len(), 1);
    assert_eq!(audit[0].field("error"), Some("delivery failed"));
}

#[tokio::test]
async fn a_deadline_during_the_first_whatsapp_upload_leaves_the_post_unsent() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (replies, script) = photo_post(WhatsApp, 1);
    let (broker, _) = stub_broker_assets(directory.path(), replies).await;
    let model = ModelScript::new([script_call(&script), answer("last")]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let mut route = route(model_config());
    route.script_timeout = Duration::from_secs(5);
    let session = run_session(
        runner(broker, model, 1),
        route,
        ask(WhatsApp, ConversationKind::DirectMessage),
        driver(WhatsApp, &base),
    );
    let calls = run_holding(listener, "/v23.0/456/media", 1, session, async {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6)).await;
        tokio::time::resume();
    })
    .await;
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(calls[0].1.contains("photo"));
    assert_eq!(calls[1].0, "/v23.0/456/messages");
    assert_final_answer(&payload(&calls[1].1)["text"]["body"]);
    assert_deadline_before_delivery(&capture);
}

#[tokio::test]
async fn a_deadline_during_discord_cooldown_leaves_the_post_unsent() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (replies, script) = photo_post(Discord, 1);
    let (broker, _) = stub_broker_assets(directory.path(), replies).await;
    let model = ModelScript::new([script_call(&script), answer("last")]);
    let http = spawn_http_mock(accepted);
    let transport = discord(&http.base);
    let mut route = route(model_config());
    route.script_timeout = Duration::from_secs(2);
    tokio::time::pause();
    transport.cool_posts(DISCORD_CHANNEL, COOLDOWN);
    let session = run_session(
        runner(broker, model, 1),
        route,
        ask(Discord, ConversationKind::DirectMessage),
        transport.driver(),
    );
    with_clock_guard(async {
        tokio::join!(session, async {
            wait_for_cooldown(&capture).await;
            tokio::time::advance(Duration::from_secs(3)).await;
            finish_cooldown(&capture).await;
        });
    })
    .await;
    let calls = http.calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_final_answer(&payload(&calls[0].1)["content"]);
    assert_deadline_before_delivery(&capture);
}

#[tokio::test]
async fn an_interrupted_third_whatsapp_message_leaves_the_first_two_confirmed() {
    const MESSAGES: &str = "/v23.0/456/messages";
    for stop in [false, true] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let (mut replies, script) = photo_post(WhatsApp, 3);
        replies.push(plain_response(listing(&[WhatsApp])));
        let (broker, _) = stub_broker_assets(directory.path(), replies).await;
        let mut steps = vec![script_call(&script)];
        if !stop {
            steps.push(answer("last"));
        }
        steps.push(answer("next"));
        let model = ModelScript::new(steps);
        let runner = runner(broker, Arc::clone(&model), 1);
        let mut inbound = ask(WhatsApp, ConversationKind::DirectMessage);
        let cancel = crate::transport::CancelRequest::of(&inbound);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let mut route = journal_route();
        route.script_timeout = Duration::from_secs(5);
        let session = run_session(
            Arc::clone(&runner),
            route,
            inbound.clone(),
            driver(WhatsApp, &base),
        );
        let calls = run_holding(listener, MESSAGES, 3, session, async {
            if stop {
                assert_eq!(
                    runner.gate.cancel(&cancel).running,
                    CancelOutcome::Cancelled
                );
            } else {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(6)).await;
                tokio::time::resume();
            }
        })
        .await;
        let output = tool_output(&capture);
        let expected = if stop {
            "Stopped while sending. Delivery unclear. Do not retry."
        } else {
            "Delivery unclear (deadline). Do not retry this post."
        };
        assert!(output.contains(expected), "{output}");
        assert_eq!(
            calls
                .iter()
                .filter(|(path, body)| path == MESSAGES && payload(body)["type"] == "image")
                .count(),
            3
        );
        let notices: Vec<_> = calls
            .iter()
            .filter(|(path, _)| path == MESSAGES)
            .map(|(_, body)| payload(body))
            .filter_map(|body| body["text"]["body"].as_str().map(str::to_owned))
            .filter(|text| text.contains("attached:"))
            .collect();
        assert_eq!(
            notices,
            ["I may not have attached: asset-3.png."],
            "stop={stop}"
        );
        let audit = capture.events_where(
            "dekopon_agent::audit",
            &[("audit.event", "agent.asset.send")],
        );
        assert_eq!(audit.len(), 3);
        for file in &audit[..2] {
            assert_eq!(file.field("dispatched"), Some("true"));
            assert_eq!(file.field("error"), None);
        }
        assert_eq!(audit[2].field("error"), Some("delivery unconfirmed"));
        inbound.message_id = MessageId::Native("next".into());
        let http = spawn_http_mock(accepted);
        let next = model.requests();
        run_session(
            runner,
            journal_route(),
            inbound,
            driver(WhatsApp, &http.base),
        )
        .await;
        let history = model.prompt(next);
        let warnings: Vec<_> = history
            .iter()
            .flat_map(|(_, text)| text.lines())
            .filter(|line| line.contains("a previous asset send"))
            .collect();
        assert_eq!(warnings.len(), 1, "{history:?}");
        assert!(
            warnings[0].contains("may not have arrived: asset-3.png (chat-asset:3)."),
            "{history:?}"
        );
        assert!(
            history.iter().any(|(role, text)| role == "assistant"
                && text.starts_with("update\n[attached chat-asset:1]\n[attached chat-asset:2]")),
            "{history:?}"
        );
    }
}

async fn stop_during_retry(service: PostService, files: usize, status: u16) {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (replies, script) = photo_post(service, files);
    let (broker, _) = stub_broker_assets(directory.path(), replies).await;
    let model = ModelScript::new([script_call(&script)]);
    let runner = runner(broker, Arc::clone(&model), 1);
    let inbound = ask(service, ConversationKind::DirectMessage);
    let stop = crate::transport::CancelRequest::of(&inbound);
    let messages = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&messages);
    let base = serve_http(move |path, _, body| {
        if path.ends_with("/messages") {
            let mut messages = recorded.lock();
            messages.push(payload(body));
            if messages.len() == files.max(1) {
                let delay = COOLDOWN.as_secs();
                let error =
                    json!({"retry_after":delay, "error":{"code":130429,"retry_after":delay}});
                return format!("HTTP/1.1 {status} Busy\r\nConnection: close\r\n\r\n{error}")
                    .into_bytes();
            }
        }
        let response = accepted(path, body);
        format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{response}").into_bytes()
    });
    let session = run_session(
        Arc::clone(&runner),
        route(model_config()),
        inbound,
        driver(service, &base),
    );
    tokio::time::pause();
    with_clock_guard(async {
        tokio::join!(session, cancel_in_cooldown(&capture, &runner, &stop));
    })
    .await;
    assert_eq!(model.requests(), 1);
    let messages = messages.lock();
    let update = match service {
        Discord => &messages[0]["content"],
        WhatsApp if files > 0 => &messages[0]["image"]["caption"],
        WhatsApp => &messages[0]["text"]["body"],
        Slack => unreachable!(),
    };
    assert_eq!(update, "update");
    let output = tool_output(&capture);
    let audit = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "agent.asset.send")],
    );
    assert_eq!(audit.len(), files);
    if status != 503 && files <= 1 {
        assert!(
            output.contains("posting stopped before delivery"),
            "{output} {messages:?}"
        );
        assert_eq!(messages.len(), 2, "{messages:?}");
        let line = match service {
            Discord => &messages[1]["content"],
            WhatsApp => &messages[1]["text"]["body"],
            Slack => unreachable!(),
        };
        assert_eq!(line, crate::session::STOPPED_REPLY);
        for file in audit {
            assert_eq!(file.field("error"), Some("delivery failed"));
        }
    } else {
        assert!(
            output.contains("Stopped while sending. Delivery unclear. Do not retry."),
            "{output}"
        );
        if status == 503 {
            assert_eq!(audit[0].field("error"), Some("delivery unconfirmed"));
        } else {
            assert_eq!(audit[0].field("dispatched"), Some("true"));
            assert_eq!(audit[0].field("error"), None);
            assert_eq!(audit[1].field("error"), Some("upload failed"));
        }
        let mut lines = messages[files..]
            .iter()
            .map(|body| body["text"]["body"].as_str().unwrap())
            .filter(|line| *line != crate::session::STOPPED_REPLY);
        if files == 2 {
            assert_eq!(lines.next(), Some("Not attached: asset-2.png"));
        }
        assert_eq!(lines.next(), None);
    }
}
