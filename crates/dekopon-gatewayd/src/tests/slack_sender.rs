use super::*;
use crate::{
    follow::{FollowHome, FollowTable},
    gateway::{CurrentGeneration, Gateway},
};
use dekopon_test_support::{CaptureLayer, shutdown_on};
use std::os::unix::fs::OpenOptionsExt as _;
use tracing::instrument::WithSubscriber as _;

const TRANSPORT: &str = "fixture-slack";
const ROOM: &str = "g0123abc";
const ROOT: &str = "1700000000.000001";
const REPLY: &str = "1700000000.000002";

#[derive(Clone, Copy)]
struct Sender {
    user: &'static str,
    principal: &'static str,
    service: &'static str,
    command: &'static str,
    capability: &'static str,
    method: &'static str,
}

impl Sender {
    fn subject(self) -> String {
        format!("drn:slack:user:{TEAM}:{}", self.user)
    }

    fn secret(self) -> String {
        format!("drn:secret:{}/fixture-token", self.service)
    }

    fn path(self) -> String {
        format!("/{}/search", self.service)
    }

    fn token(self) -> String {
        format!("{}-fixture-bearer", self.service)
    }

    fn text(self) -> String {
        format!("Look up a topic for {}.", self.principal)
    }
}

const ALICE: Sender = Sender {
    user: "u0alice",
    principal: "alice",
    service: "wikipedia",
    command: "fetch",
    capability: "http-probe.fetch",
    method: "GET",
};
const BOB: Sender = Sender {
    user: "u0bob",
    principal: "bob",
    service: "exa",
    command: "purge",
    capability: "http-probe.purge",
    method: "DELETE",
};

fn write_private(path: &Path, contents: &[u8]) {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    std::io::Write::write_all(&mut file, contents).unwrap();
}

async fn start_broker(
    directory: &Path,
    authority: &str,
    stopped: tokio::sync::oneshot::Receiver<()>,
) -> (ResolvedBroker, tokio::task::JoinHandle<()>) {
    let socket_path = directory.join("broker.sock");
    let config_path = directory.join("broker.json");
    let policy_path = directory.join("policies.cedar");
    let secret_map_path = directory.join("secret-map.json");
    let mut policy = String::from(
        r#"@id("prompt")
           permit(principal, action == Dekopon::Action::"agent.prompt",
                  resource == Dekopon::Agent::"reviewer");"#,
    );
    policy.push_str(
        r#"@id("leave")
        permit(principal, action == Dekopon::Action::"dekopon-provider-follow.leave", resource);
        @id("no-leave")
        forbid(principal, action == Dekopon::Action::"dekopon-provider-follow.leave", resource);"#,
    );
    let secrets = [ALICE, BOB].map(|sender| {
        let secret = sender.secret();
        let credential = directory.join(sender.service);
        write_private(&credential, sender.token().as_bytes());
        use std::fmt::Write as _;
        writeln!(
            policy,
            r#"@id("{0}-credential")
               permit(principal == Dekopon::Principal::"{0}", action == Dekopon::Action::"{1}",
                      resource == Dekopon::Provider::"http-probe");
               @id("{0}-secret")
               permit(principal == Dekopon::Principal::"{0}", action == Dekopon::Action::"secret.use",
                      resource == Dekopon::Secret::"{secret}");"#,
            sender.principal, sender.capability
        )
        .unwrap();
        json!({
            "drn": secret,
            "source": {"kind": "secureFile", "path": credential},
            "destinations": [authority],
            "bindings": [{
                "id": sender.service, "capabilities": [sender.capability], "sink": "httpBearer",
                "allowedHosts": [authority], "allowedMethods": [sender.method],
                "allowedPaths": [{"match": "exact", "path": sender.path()}]
            }]
        })
    });
    write_private(&policy_path, policy.as_bytes());
    let secret_map = json!({
        "apiVersion": dekopon_brokerd::SECRET_MAP_API_VERSION,
        "mapRevision": "sender-fixture",
        "secrets": secrets
    });
    write_private(&secret_map_path, &serde_json::to_vec(&secret_map).unwrap());
    let uid = crate::current_uid();
    let config = json!({
        "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
        "socketPath": socket_path, "policiesPath": policy_path, "secretMapPath": secret_map_path,
        "providers": [private_provider(directory, "http-probe-provider.wasm"), private_provider(directory, "follow-provider.wasm")],
        "identities": [{"uid": uid, "principal": "gateway",
            "actor": {"type": "service", "principal": "gateway"},
            "attestor": {"namespaces": [format!("drn:slack:user:{TEAM}:*")]}}],
        "principals": {
            (ALICE.principal): {"subjects": [ALICE.subject()]},
            (BOB.principal): {"subjects": [BOB.subject()]}
        },
        "capabilities": {"dekopon-provider-follow": {"capabilities": {
            "dekopon-provider-follow.leave": {"constraints": {"timeoutMs": 5000}}
        }}, "http-probe": {
            "constraints": {"timeoutMs": 5000, "http": {
                "allowedHosts": [authority], "allowedMethods": ["GET","DELETE"], "maxRequests": 1,
                "maxRequestBytes": 65536, "maxResponseBytes": 65536, "allowPlaintextLoopback": true
            }},
            "capabilities": {
                (ALICE.capability): {},
                (BOB.capability): {}
            }
        }},
        "agents": {"reviewer": {"credentials": {"http-probe": {"default": [ALICE.secret(), BOB.secret()]}}}}
    });
    write_private(&config_path, &serde_json::to_vec(&config).unwrap());

    dekopon_brokerd::enable_test_component_memoization();
    let task = tokio::spawn(
        async move {
            dekopon_brokerd::run(
                config_path,
                shutdown_on(stopped),
                dekopon_brokerd::ShutdownDeadline::default(),
            )
            .await
            .expect("the real broker runs");
        }
        .with_current_subscriber(),
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while !socket_path.exists() {
            assert!(!task.is_finished(), "broker exited before binding");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("broker binds its test socket");
    (
        ResolvedBroker {
            socket_path,
            server_uid: uid,
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        task,
    )
}

async fn invited_group(directory: &Path) -> (CurrentGeneration, Arc<FollowTable>, String) {
    let mut doc = document(directory);
    doc["routes"][0]["transport"] = json!(TRANSPORT);
    doc["routes"][0]["conversation"] = json!({"kind": ["groupDirectMessage"]});
    doc["routes"][0]["memory"] = json!({"mode": "oneShot"});
    doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"memory": {"path": directory.join("journal")},
        "assets": {"path": directory.join("assets")}});
    let config = resolved(directory, &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let follow = Arc::new(FollowTable::restored(
        Some(durable_store(directory)),
        Vec::new(),
        SystemTime::now(),
    ));
    let key = routes.routes()[0].follow_key(&Conversation {
        kind: ConversationKind::GroupDirectMessage,
        container: Some(TEAM.into()),
        id: ROOM.into(),
        thread: Some(ROOT.into()),
    });
    let generation = CurrentGeneration::boot(routes, Arc::default());
    follow
        .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    generation.set_follow(Some(Arc::clone(&follow)));
    (generation, follow, key)
}

async fn replay(
    directory: &Path,
    broker: &ResolvedBroker,
    models: Arc<ModelScript>,
    order: [Sender; 2],
) {
    let (generation, follow, _) = invited_group(directory).await;
    let mut second = group_message(order[1], REPLY, Some(ROOT));
    if order[1].principal == ALICE.principal {
        second["type"] = json!("app_mention");
    }
    let socket = spawn_socket_mock(vec![
        events_envelope("first", group_message(order[0], ROOT, None)),
        events_envelope("second", second),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url]));
    let mut transport = crate::transport::slack::SlackTransport::new(
        TRANSPORT.to_owned(),
        http.base,
        "xapp-fixture".to_owned(),
        "xoxb-fixture".to_owned(),
        SlackExperience::Classic,
    )
    .unwrap()
    .with_generation(generation.clone());
    let identity = transport.connect().await.unwrap();
    let mut running = Arc::into_inner(runner(broker.clone(), Arc::clone(&models), 4)).unwrap();
    running.follow = Some(follow);
    let gateway = Gateway::serving(
        Arc::new(running),
        generation,
        Arc::new(BTreeMap::from([(TRANSPORT.to_owned(), identity)])),
        Arc::new(BTreeMap::from([(TRANSPORT.to_owned(), transport.driver())])),
    );

    let (send, receive) = dekopon_concurrency::Queue::refusing("gateway.inbound", 2);
    let speak = async move {
        for (index, sender) in order.into_iter().enumerate() {
            let message = next_message(&mut transport).await;
            assert_eq!(
                message.addressed,
                Some(index == 1 && sender.principal == ALICE.principal)
            );
            // A line that is there when the first turn starts would be heard in it.
            yield_until("the turn before has its answer", || {
                models.requests() == 2 * index
            })
            .await;
            send.try_send(TransportEvent::Message(Box::new(message)))
                .unwrap();
        }
    };
    let serve = gateway.serve(receive, std::future::pending(), Duration::from_secs(10));
    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(serve, speak)
    })
    .await
    .expect("gateway drains the two deliveries");
    assert!(
        matches!(outcome, crate::ServeOutcome::TransportsLost),
        "{outcome:?}"
    );
}

fn group_message(sender: Sender, timestamp: &str, thread: Option<&str>) -> Value {
    let mut event = channel_message(sender.user, timestamp, thread, &sender.text());
    event["channel"] = json!(ROOM);
    event["channel_type"] = json!("mpim");
    event
}

#[tokio::test]
async fn a_followed_slack_unfurl_keeps_its_sender_and_an_old_envelope_cannot_join_a_new_invitation()
{
    let directory = temporary();
    let (generation, follow, key) = invited_group(directory.path()).await;
    let mut later = unfurled_forward("image");
    later["channel"] = json!(ROOM);
    later["channel_type"] = json!("mpim");
    later["message"]["user"] = json!(ALICE.user);
    let mut stop_event = group_message(BOB, REPLY, Some(ROOT));
    stop_event["type"] = json!("app_mention");
    stop_event["text"] = json!(format!("<@{BOT_USER}> mute"));
    let socket = spawn_socket_mock(vec![
        events_envelope("original", group_message(ALICE, ROOT, None)),
        events_envelope("unfurl", later),
        events_envelope("stop", stop_event),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url]));
    let mut transport = crate::transport::slack::SlackTransport::new(
        TRANSPORT.into(),
        http.base,
        "app-fixture".into(),
        "bot-fixture".into(),
        SlackExperience::Agent,
    )
    .unwrap()
    .with_generation(generation.clone());
    let identity = transport.connect().await.unwrap();
    let original = next_message(&mut transport).await;
    assert_eq!(original.message_id, MessageId::Native(ROOT.to_owned()));
    assert_eq!(original.addressed, Some(false));
    let TransportEvent::LateForward(late) = transport.next().await.unwrap() else {
        panic!("expected late group attachment");
    };
    assert_eq!(late.subject, original.subject);
    assert_eq!(late.conversation, original.conversation);
    assert_eq!(late.reply, original.reply);
    assert_eq!(late.message_id.native_id(), original.message_id.native_id());
    assert_eq!(late.assets[0].name, "scene.png");

    let stop = next_message(&mut transport).await;
    assert_eq!(stop.addressed, Some(true));
    assert_eq!(stop.message_id, MessageId::Native(REPLY.to_owned()));
    follow.leave(&key).unwrap();
    follow
        .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    let (broker, _) = stub_broker(directory.path(), Vec::new()).await;
    let mut running = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
    running.follow = Some(Arc::clone(&follow));
    let gateway = Gateway::serving(
        Arc::new(running),
        generation,
        Arc::new(BTreeMap::from([(TRANSPORT.into(), identity)])),
        Arc::new(BTreeMap::from([(TRANSPORT.into(), transport.driver())])),
    );
    let mut sessions = tokio::task::JoinSet::new();
    gateway.dispatch(&mut sessions, original);
    gateway.dispatch(&mut sessions, stop);
    assert!(sessions.is_empty());
    assert!(
        follow
            .ticket(&key, SystemTime::now())
            .invitation()
            .is_some()
    );
}

fn assert_broker_decisions(capture: &CaptureLayer, order: [Sender; 2]) {
    let target = "dekopon_broker::audit";
    let decisions = capture.events_where(
        target,
        &[
            ("audit.event", "broker.decision"),
            ("decision.point", "invocation"),
        ],
    );
    assert_eq!(decisions.len(), order.len(), "{decisions:?}");
    let executions = capture.events_where(target, &[("audit.event", "broker.execution")]);
    assert_eq!(executions.len(), order.len());
    for ((sender, timestamp), decision) in order.into_iter().zip([ROOT, REPLY]).zip(decisions) {
        assert_eq!(decision.field("principal"), Some(sender.principal));
        assert_eq!(decision.field("subject"), Some(sender.subject().as_str()));
        assert_eq!(decision.field("capability.id"), Some(sender.capability));
        assert_eq!(decision.field("transport.id"), Some(TRANSPORT));
        assert_eq!(
            decision.field("conversation.kind"),
            Some("groupDirectMessage")
        );
        assert_eq!(decision.field("conversation.container"), Some(TEAM));
        assert_eq!(decision.field("conversation.id"), Some(ROOM));
        assert_eq!(decision.field("conversation.thread"), Some(ROOT));
        assert_eq!(decision.field("delivery.id"), Some(timestamp));
        assert_eq!(decision.field("decision.allowed"), Some("true"));
        assert_eq!(decision.field("secret"), Some(sender.secret().as_str()));
        let invocation = decision.field("invocation.id").unwrap();
        let execution = executions
            .iter()
            .find(|event| event.field("invocation.id") == Some(invocation))
            .unwrap();
        assert_eq!(execution.field("outcome"), Some("Succeeded"));
    }
}

#[tokio::test]
async fn followed_slack_group_messages_use_each_senders_own_credential_in_arrival_order() {
    let upstream = spawn_http_mock(|_, _| json!({"fixture": "ok"}));
    let directory = temporary();
    let (capture, _guard) = capture_spans();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let authority = upstream.base.strip_prefix("http://").unwrap();
    let (broker, task) = start_broker(directory.path(), authority, stopped).await;
    let script = [ALICE, BOB]
        .map(|request| {
            format!(
                "httpprobe {} --uri {}{}",
                request.command,
                upstream.base,
                request.path()
            )
        })
        .join("\n");
    for order in [[ALICE, BOB], [BOB, ALICE]] {
        capture.clear();
        let models = ModelScript::new([
            script_call(&script),
            answer("First reply."),
            script_call(&script),
            answer("Second reply."),
        ]);
        let room = temporary();
        replay(room.path(), &broker, Arc::clone(&models), order).await;
        assert_eq!(
            models.requests(),
            4,
            "each followed message starts its own turn"
        );
        for (index, sender) in order.into_iter().enumerate() {
            let prompt = models.prompt(2 * index);
            let denied = order[1 - index].capability;
            let result = models.prompt(2 * index + 1);
            assert!(
                result.iter().any(|(_, text)| text.contains(&format!(
                    "{denied} isn't granted in this chat. Granted here: {}. `httpprobe --help` shows command syntax.", sender.capability
                ))),
                "{result:?}"
            );
            let users = prompt
                .iter()
                .filter(|(role, _)| role == "user")
                .map(|(_, text)| text.as_str())
                .collect::<Vec<_>>();
            assert_eq!(
                users,
                [format!(
                    "[gateway: authenticated participant: {}]\n{}",
                    sender.principal,
                    sender.text()
                )]
            );
        }
        assert_broker_decisions(&capture, order);
    }
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap();

    let calls = upstream.calls();
    let headers = upstream.headers();
    let expected = [ALICE, BOB, BOB, ALICE];
    assert_eq!(calls.len(), expected.len());
    assert_eq!(headers.len(), expected.len());
    for (((path, body), headers), sender) in calls.iter().zip(&headers).zip(expected) {
        assert_eq!(path, &sender.path());
        assert!(body.is_empty());
        assert_eq!(
            headers.lines().next(),
            Some(format!("{} {} HTTP/1.1", sender.method, sender.path()).as_str())
        );
        let authorization = headers
            .lines()
            .filter_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("authorization")
                    .then(|| value.trim())
            })
            .collect::<Vec<_>>();
        assert_eq!(authorization, [format!("Bearer {}", sender.token())]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_blocks_only_follow_admitted_provider_calls_even_where_leaving_is_forbidden() {
    for explicit in [false, true] {
        let directory = temporary();
        let (entered, first_call) = std::sync::mpsc::sync_channel(1);
        let (release, wait) = std::sync::mpsc::sync_channel(1);
        let wait = Arc::new(std::sync::Mutex::new(wait));
        let counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = Arc::clone(&counter);
        let upstream = spawn_http_mock(move |_, _| {
            if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                entered.send(()).unwrap();
                wait.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }
            json!({"fixture": "ok"})
        });
        let (stop_broker, stopped) = tokio::sync::oneshot::channel();
        let authority = upstream.base.strip_prefix("http://").unwrap();
        let (broker, broker_task) = start_broker(directory.path(), authority, stopped).await;
        let room = temporary();
        let (generation, follow, key) = invited_group(room.path()).await;
        let old = follow.ticket(&key, SystemTime::now()).invitation().unwrap();
        let mut first = group_message(BOB, ROOT, None);
        if explicit {
            first["text"] = json!(format!("<@{BOT_USER}> two calls"));
        }
        let mut stop = group_message(ALICE, "1700000000.000003", None);
        stop["text"] = json!("mute");
        let socket = spawn_socket_mock(vec![
            events_envelope("first", first),
            events_envelope("queued", group_message(BOB, REPLY, None)),
            events_envelope("stop", stop),
        ]);
        let slack_http = spawn_http_mock(slack_handler(vec![socket.url]));
        let mut slack = crate::transport::slack::SlackTransport::new(
            TRANSPORT.into(),
            slack_http.base,
            "app-fixture".into(),
            "bot-fixture".into(),
            SlackExperience::Classic,
        )
        .unwrap()
        .with_generation(generation.clone());
        let identity = slack.connect().await.unwrap();
        let script = format!(
            "httpprobe purge --uri {}{}; httpprobe purge --uri {}{}",
            upstream.base,
            BOB.path(),
            upstream.base,
            BOB.path()
        );
        let models = ModelScript::new([script_call(&script), answer("Done.")]);
        let mut running = Arc::into_inner(runner(broker, models, 2)).unwrap();
        running.follow = Some(Arc::clone(&follow));
        let gateway = Gateway::serving(
            Arc::new(running),
            generation,
            Arc::new(BTreeMap::from([(TRANSPORT.to_owned(), identity)])),
            Arc::new(BTreeMap::from([(
                TRANSPORT.to_owned(),
                Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
            )])),
        );
        let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 8);
        let gateway_task =
            tokio::spawn(gateway.serve(receiver, std::future::pending(), Duration::from_secs(10)));
        let lead = next_message(&mut slack).await;
        assert_eq!(lead.addressed, Some(explicit));
        sender
            .send(TransportEvent::Message(Box::new(lead)))
            .await
            .unwrap();
        tokio::task::spawn_blocking(move || first_call.recv_timeout(Duration::from_secs(10)))
            .await
            .unwrap()
            .unwrap();
        sender
            .send(TransportEvent::Message(Box::new(
                next_message(&mut slack).await,
            )))
            .await
            .unwrap();
        sender
            .send(TransportEvent::Message(Box::new(
                next_message(&mut slack).await,
            )))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while follow.ticket(&key, SystemTime::now()) != crate::follow::FollowTicket::Absent {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the stop ends the invitation");
        follow.wait_for_group_stop(&key).await;
        follow
            .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
            .unwrap();
        assert_ne!(
            follow.ticket(&key, SystemTime::now()).invitation(),
            Some(old)
        );
        release.send(()).unwrap();
        drop(sender);
        tokio::time::timeout(Duration::from_secs(10), gateway_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upstream.calls().len(), if explicit { 2 } else { 1 });
        assert!(
            upstream
                .headers()
                .iter()
                .all(|header| header.contains(&BOB.token()))
        );
        stop_broker.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), broker_task)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_forbidden_to_leave_stays_in_the_chat() {
    let directory = temporary();
    let (stop_broker, stopped) = tokio::sync::oneshot::channel();
    let (broker, broker_task) = start_broker(directory.path(), "127.0.0.1:9", stopped).await;
    let room = temporary();
    let models = ModelScript::new([script_call("follow leave"), answer("Still here.")]);
    let (generation, follow, key) = invited_group(room.path()).await;
    let old = follow.ticket(&key, SystemTime::now()).invitation();
    let mut running = Arc::into_inner(runner(broker, Arc::clone(&models), 1)).unwrap();
    running.follow = Some(Arc::clone(&follow));
    let mut message = message("Please leave.");
    message.transport = TRANSPORT.to_owned();
    message.transport_kind = dekopon_broker_protocol::ChatTransportKind::Slack;
    message.subject = dekopon_core::AttestedSubject::one(BOB.subject().parse().unwrap()).unwrap();
    message.conversation = Conversation {
        kind: ConversationKind::GroupDirectMessage,
        container: Some(TEAM.into()),
        id: ROOM.into(),
        thread: Some(ROOT.into()),
    };
    message.message_id = MessageId::Follow(ROOT.into(), old.unwrap());
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::new(running),
        generation.load().routes.routes()[0].clone(),
        message,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let refusal = tool_message(&models, 1);
    assert!(
        refusal.contains("nothing in follow is granted in this chat"),
        "{refusal}"
    );
    assert_eq!(driver.replies(), ["Still here."]);
    assert_eq!(follow.ticket(&key, SystemTime::now()).invitation(), old);
    stop_broker.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), broker_task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn a_slow_slack_lookup_cannot_bind_a_message_or_reaction_to_a_new_invitation() {
    for reaction in [false, true] {
        let directory = temporary();
        let (generation, table, key) = invited_group(directory.path()).await;
        let (event, lookup) = if reaction {
            (
                json!({
                    "type": "reaction_added", "user": BOB.user, "item_user": BOT_USER, "reaction": "-1",
                    "item": {"type": "message", "channel": ROOM, "ts": ROOT}
                }),
                "/api/reactions.get",
            )
        } else {
            let mut event = group_message(ALICE, ROOT, None);
            event.as_object_mut().unwrap().remove("channel_type");
            (event, "/api/conversations.info")
        };
        let mut original = events_envelope("before-reinvite", event);
        original["payload"]["event_id"] = json!("EvOriginal");
        let mut duplicate = original.clone();
        duplicate["envelope_id"] = json!("redelivered-after-reinvite");
        let socket = spawn_socket_mock(vec![
            original,
            duplicate,
            events_envelope("after-reinvite", group_message(BOB, REPLY, None)),
        ]);
        let standard = slack_handler(vec![socket.url]);
        let renewed = Arc::new(std::sync::OnceLock::new());
        let changed = Arc::clone(&renewed);
        let (follow, room) = (Arc::clone(&table), key.clone());
        let http = spawn_http_mock(move |path, body| {
            if path.starts_with(lookup) && changed.get().is_none() {
                table.leave(&key).unwrap();
                table
                    .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
                    .unwrap();
                let crate::follow::FollowTicket::Active { invitation, .. } =
                    table.ticket(&key, SystemTime::now())
                else {
                    panic!("the replacement invitation is active");
                };
                changed.set(invitation).unwrap();
            }
            match path {
                "/api/reactions.get?channel=g0123abc&timestamp=1700000000.000001" => {
                    json!({"ok":true,"type":"message","channel":ROOM,
                    "message":{"user":BOT_USER,"ts":ROOT}})
                }
                _ => standard(path, body),
            }
        });
        let mut transport = crate::transport::slack::SlackTransport::new(
            TRANSPORT.into(),
            http.base,
            "app-fixture".into(),
            "bot-fixture".into(),
            SlackExperience::Agent,
        )
        .unwrap()
        .with_generation(generation.clone());
        transport.connect().await.unwrap();
        let (broker, _) = stub_broker(directory.path(), Vec::new()).await;
        let mut running = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
        running.follow = Some(Arc::clone(&follow));
        let gate = running.gate.clone();
        let _held = gate
            .admit_probe(("other".to_owned(), "other".to_owned()))
            .expect("the only place is free");
        let gateway = Gateway::serving(
            Arc::new(running),
            generation,
            Arc::default(),
            Arc::new(BTreeMap::from([(TRANSPORT.into(), transport.driver())])),
        );
        let mut sessions = tokio::task::JoinSet::new();
        // Slack's second copy of a reaction is read again, and the gate knows the first one's time.
        let read: &[usize] = if reaction { &[0, 0, 1] } else { &[0, 1] };
        for &waiting in read {
            let event = tokio::time::timeout(Duration::from_secs(5), transport.next())
                .await
                .unwrap()
                .unwrap();
            match event {
                TransportEvent::Message(line) => gateway.dispatch(&mut sessions, *line),
                TransportEvent::FollowLeave {
                    transport,
                    conversation,
                    subject,
                    invitation,
                    received_at,
                    ..
                } => gateway.thumbs_down(
                    &mut sessions,
                    (&transport, &conversation, &subject),
                    invitation,
                    received_at,
                ),
                TransportEvent::Connected { .. }
                | TransportEvent::Catchup { .. }
                | TransportEvent::LateForward(_)
                | TransportEvent::Delivery(..)
                | TransportEvent::CancelRequested(_)
                | TransportEvent::Probe(_)
                | TransportEvent::Question(_) => panic!("neither a line nor a reaction"),
            }
            assert_eq!(gate.untagged_for_test(), waiting, "reaction: {reaction}");
            assert_eq!(
                follow.ticket(&room, SystemTime::now()).invitation(),
                renewed.get().copied()
            );
        }
    }
}
