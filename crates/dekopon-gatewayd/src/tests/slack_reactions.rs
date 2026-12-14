use super::*;
use crate::{gateway::CurrentGeneration, transport::slack::AnswerTurn};

const ROOT: &str = "1700000000.000001";
const SECOND: &str = "1700000000.000002";
const EARLY: &str = "1700000000.000100";
const LATE: &str = "1700000000.000101";
const REACTOR: &str = "u8other";

fn reaction(name: &str, reply: &str, user: &str) -> Value {
    events_envelope(
        name,
        json!({
            "type": "reaction_added", "reaction": name, "user": user, "item_user": BOT_USER,
            "item": {"type": "message", "channel": "c0123abc", "ts": reply},
            "event_ts": "1700000000.000200"
        }),
    )
}

fn end() -> Value {
    events_envelope("end", direct_message("u9xyz", "1700000000.000300", "done"))
}

fn slack_api(socket: &SocketMock) -> HttpMock {
    let standard = slack_handler(vec![socket.url.clone()]);
    let posts = AtomicUsize::new(100);
    spawn_http_mock(move |path, body| {
        let request = serde_json::from_str::<Value>(body).unwrap_or_default();
        match path {
            "/api/chat.postMessage" => {
                let number = posts.fetch_add(1, Ordering::SeqCst);
                json!({"ok":true,"channel":request["channel"],"ts":format!("1700000000.{number:06}")})
            }
            "/api/chat.update" if request["text"] == "failed" => {
                json!({"ok":false,"error":"cant_update_message"})
            }
            "/api/chat.update" => json!({"ok":true}),
            "/api/users.info" if request["user"] == "umissing" => {
                json!({"ok":false,"error":"user_not_found"})
            }
            "/api/users.info" => json!({"ok":true,"user":{
                "id": request["user"], "is_bot": request["user"] == "urobot",
                "is_app_user": request["user"] == "uapp"
            }}),
            _ => standard(path, body),
        }
    })
}

async fn enabled_routes(directory: &Path) -> Arc<RoutingTable> {
    let mut doc = document(directory);
    doc["transports"][0] = json!({"name":"scientist-slack","kind":"slackSocketMode","appTokenEnv":"APP","botTokenEnv":"BOT"});
    doc["routes"][0] = json!({
        "transport":"scientist-slack", "conversation":{"kind":["channel"]},
        "agent":"reviewer", "wakeOnThumbsUp":true, "memory":{"mode":"oneShot"}
    });
    let config = resolved(directory, &doc).await;
    Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap())
}

async fn dispatch(dispatcher: &mut Dispatcher<'_>, inbound: InboundMessage) {
    dispatcher.dispatch(&[], inbound);
    assert_eq!(dispatcher.sessions.len(), 1);
    while let Some(result) = dispatcher.sessions.join_next().await {
        result.unwrap();
    }
}

#[tokio::test]
async fn thumbs_up_revisits_only_the_selected_answer_once_as_the_reactor() {
    let directory = temporary();
    let routes = enabled_routes(directory.path()).await;
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let mut heart = reaction("heart", LATE, REACTOR);
    heart["payload"]["event_id"] = json!("EvHeart");
    let mut replay = heart.clone();
    replay["envelope_id"] = json!("retry");
    let socket = spawn_socket_mock(vec![
        events_envelope("first", app_mention("u9xyz", ROOT, None, "first")),
        events_envelope("second", app_mention("u9xyz", SECOND, Some(ROOT), "second")),
        heart,
        replay,
        reaction("+1", EARLY, "urobot"),
        reaction("+1", EARLY, "uapp"),
        reaction("+1", EARLY, "umissing"),
        reaction("+1", "1700000000.000099", REACTOR),
        reaction("+1", EARLY, REACTOR),
        reaction("+1", EARLY, REACTOR),
        end(),
    ]);
    let http = slack_api(&socket);
    let mut transport = slack(&http.base).with_generation(generation);
    transport.connect().await.unwrap();
    let (broker, mut requests) = stub_broker(
        directory.path(),
        principal_listings(&["alice", "alice", "bob"]),
    )
    .await;
    let models = ModelScript::new([
        answer("earlier answer"),
        answer("later answer"),
        answer("revisited"),
    ]);
    let running = runner(broker, Arc::clone(&models), 4);
    let mut dispatcher = Dispatcher::new(&running, &routes).with_drivers(BTreeMap::from([(
        "scientist-slack".into(),
        transport.driver(),
    )]));
    for _ in 0..2 {
        dispatch(&mut dispatcher, next_message(&mut transport).await).await;
        assert!(matches!(
            requests.try_recv().unwrap().request,
            BrokerRequest::Capabilities { .. }
        ));
    }
    let (capture, _guard) = capture_spans();
    let wake = next_message(&mut transport).await;
    assert_eq!(next_message(&mut transport).await.text, "done");
    assert_eq!(models.requests(), 2);
    assert!(requests.try_recv().is_err());
    let ratings = capture.events_where(
        "dekopon_gatewayd::audit",
        &[("audit.event", "gateway.slack.rating")],
    );
    assert_eq!(ratings.len(), 1);
    let subject = Subject::slack_user(TEAM, REACTOR).unwrap();
    let rating = &ratings[0];
    assert_eq!(rating.field("subject"), Some(subject.canonical().as_str()));
    assert_eq!(rating.field("reaction"), Some("heart"));
    assert_eq!(rating.field("slack.channel"), Some("c0123abc"));
    assert_eq!(rating.field("slack.reply_ts"), Some(LATE));
    assert_eq!(rating.field("turn.message_id"), Some(SECOND));
    assert!(
        rating
            .field("turn.trace_id")
            .unwrap()
            .parse::<dekopon_core::TraceId>()
            .is_ok()
    );
    assert_eq!(wake.subject.name(), &subject);
    assert_eq!(wake.conversation.thread.as_deref(), Some(ROOT));
    assert_eq!(wake.control_text(), "");
    dispatch(&mut dispatcher, wake).await;
    assert_eq!(models.requests(), 3);
    let prompt = models.prompt(2);
    assert!(prompt.iter().any(|(role, text)| role == "user"
        && text.contains(EARLY)
        && text.contains("earlier answer")));
    assert!(!prompt.iter().any(|(_, text)| text.contains("later answer")));
    assert!(
        prompt
            .iter()
            .any(|(role, text)| role == "system" && text.contains("does not approve any action"))
    );
    assert!(
        matches!(requests.try_recv().unwrap().request, BrokerRequest::Capabilities {
        attestation: Some(Attestation { subjects, scope: Some(scope), .. })
    } if subjects.name() == &subject && scope.trigger == dekopon_broker_protocol::Trigger::Message)
    );
    let posts = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path == "/api/chat.postMessage")
        .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 3);
    assert_eq!(posts[2]["thread_ts"], ROOT);
}

#[tokio::test]
async fn only_finalized_answers_take_fire_and_thumbs_up_defaults_off() {
    let fixture = SlackFollowFixture::new().await;
    let socket = spawn_socket_mock(vec![
        events_envelope("start", app_mention("u9xyz", ROOT, None, "hello")),
        reaction("fire", EARLY, REACTOR),
        reaction("fire", LATE, REACTOR),
        reaction("fire", LATE, "urobot"),
        reaction("thumbsup", LATE, REACTOR),
        end(),
    ]);
    let http = slack_api(&socket);
    let mut transport = slack(&http.base).with_generation(fixture.generation);
    transport.connect().await.unwrap();
    let inbound = next_message(&mut transport).await;
    let driver = transport.driver();
    let progress = driver.progress().unwrap();
    let trace = dekopon_core::TraceId::new([1; 16]).unwrap();
    for text in ["failed", "final answer"] {
        let posted = progress
            .post(
                inbound.liveness.as_ref().unwrap(),
                &ProgressText::for_test("working"),
                false,
            )
            .await
            .unwrap();
        let mut reply = OutboundReply::text(text);
        reply.slack_turn = Some(Arc::new(AnswerTurn::new(
            &inbound,
            &fixture.routes.routes()[0].agent,
            trace,
        )));
        let result = progress.finalize(&posted, &reply).await;
        if text == "failed" {
            assert!(matches!(result, Err(TransportError::Service { .. })));
        } else {
            result.unwrap();
        }
    }
    let (capture, _guard) = capture_spans();
    assert_eq!(next_message(&mut transport).await.text, "done");
    let ratings = capture.events_where(
        "dekopon_gatewayd::audit",
        &[("audit.event", "gateway.slack.rating")],
    );
    assert_eq!(ratings.len(), 1);
    assert_eq!(ratings[0].field("reaction"), Some("fire"));
    assert_eq!(ratings[0].field("slack.reply_ts"), Some(LATE));
    assert_eq!(
        ratings[0].field("turn.trace_id"),
        Some(trace.to_string().as_str())
    );
}

#[tokio::test]
async fn non_slack_routes_report_every_unsupported_reaction_wake() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"][0]["wakeOnThumbsUp"] = json!(true);
    doc["routes"] = json!([doc["routes"][0], doc["routes"][0]]);
    let ConfigError::Invalid { problems, .. } = load(directory.path(), &doc).await.unwrap_err()
    else {
        panic!("expected route problems")
    };
    for index in [0, 1] {
        assert!(problems.iter().any(|problem| matches!(problem, ConfigProblem::UnsupportedReactionWake {route} if *route == index)));
    }
}

#[tokio::test]
async fn a_reaction_queues_a_fresh_turn_and_cannot_steer_or_outlive_opt_in_at_dispatch() {
    use crate::{collection::Dispositions, session::Admit};

    let directory = temporary();
    let routes = enabled_routes(directory.path()).await;
    let route = &routes.routes()[0];
    let socket = spawn_socket_mock(vec![reaction("thumbsup", EARLY, REACTOR)]);
    let http = slack_api(&socket);
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let mut transport = slack(&http.base).with_generation(generation);
    transport.connect().await.unwrap();
    let original = owned_slack_message("request", false);
    let mut reply = OutboundReply::text("answer");
    reply.slack_turn = Some(Arc::new(AnswerTurn::new(
        &original,
        &route.agent,
        dekopon_core::TraceId::new([2; 16]).unwrap(),
    )));
    transport
        .driver()
        .reply(&original.reply, reply)
        .await
        .unwrap();
    let wake = next_message(&mut transport).await;
    let gate = SessionGate::new(1);
    let key = (original.transport.clone(), original.conversation.key());
    let Admit::Admitted(active, _, _) = gate.admit(route, original, Dispositions::new(vec![]))
    else {
        panic!("expected an active session")
    };
    gate.resolve_mapping(&key, &active.cancellation(), true);
    assert!(matches!(
        gate.admit(route, wake.clone(), Dispositions::new(vec![])),
        Admit::Queued
    ));
    let mut another = wake.clone();
    another.message_id = MessageId::Native("1700000000.000201".into());
    assert!(matches!(
        gate.admit(route, another.clone(), Dispositions::new(vec![])),
        Admit::Queued
    ));
    let (active, next) = active.next_or_release().unwrap();
    assert_eq!(next.message.subject, wake.subject);
    assert_eq!(next.message.text, wake.text);
    let (_, second) = active.next_or_release().unwrap();
    assert_eq!(second.message.message_id, another.message_id);

    let disabled = SlackFollowFixture::new().await;
    assert!(disabled.routes.route(&wake).is_none());
    let (broker, _requests) = stub_broker(directory.path(), vec![]).await;
    let running = runner(broker, ModelScript::forbidden(), 1);
    let mut dispatcher = Dispatcher::new(&running, &disabled.routes).with_drivers(BTreeMap::from(
        [(wake.transport.clone(), transport.driver())],
    ));
    dispatcher.dispatch(&[], wake);
    assert!(dispatcher.sessions.is_empty());
}
