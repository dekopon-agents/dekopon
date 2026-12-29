use axum::Router;
use dekopon_broker_protocol::gateway_control::ConfirmedKey;
use serde_json::{Value, json};

use crate::{
    config::{LivenessMode, LivenessSettings, ProgressSurface, ResolvedLiveness},
    control::{
        router,
        tests::{AUDIENCE, routes, scope, signing_fixture, stores},
    },
    session::run_session,
    store::{DurableSettings, SyncMode},
    tests::{
        ModelScript, answer, journal_route, model_config, owned_slack_message, principal_listings,
        route, runner, script_call, slack, slack_handler, spawn_http_mock, stub_broker, temporary,
    },
    transport::{ChatTransport as _, InboundMessage, LivenessTarget, MessageId},
};

use super::{
    tests::{json as body_json, patch, send, signed},
    *,
};

const COMMAND: &str = "printf found";
const WORDS: &str = "Searching the code";

struct Gateway {
    store: Arc<DurableStore>,
    router: Router,
    signer: ConfirmedKey,
}

impl Gateway {
    async fn start(root: &std::path::Path) -> Self {
        let store = DurableStore::acquire(&DurableSettings {
            path: root.join("settings.sqlite"),
            sync: SyncMode::Normal,
        })
        .unwrap()
        .store;
        let (signer, verifier) = signing_fixture(root, AUDIENCE).await;
        let router = router(
            routes().await,
            verifier,
            stores(Some(Arc::clone(&store))),
            crate::session::MailRoom::idle(),
            crate::children::tests::idle(),
        );
        Self {
            store,
            router,
            signer,
        }
    }

    async fn patch(&self, place: &Conversation, body: Value) -> (StatusCode, String) {
        let body = body.to_string().into_bytes().leak();
        let response = patch(&self.router, &self.signer, &asked_in(place), body).await;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    async fn save(&self, place: &Conversation, body: Value) -> Value {
        let (status, reply) = self.patch(place, body).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        serde_json::from_str(&reply).unwrap()
    }

    async fn show(&self, place: &Conversation) -> Value {
        let token = signed(&self.signer, SETTINGS_READ_OPERATION, asked_in(place), None);
        let token = token.expose();
        body_json(send(&self.router, Method::GET, token, "application/json", b"").await).await
    }

    // The rows of the last card that a one-command turn drew.
    async fn card(&self, message: InboundMessage, person: &str, agent: &str) -> Vec<String> {
        let directory = temporary();
        let (broker, _requests) =
            stub_broker(directory.path(), principal_listings(&[person])).await;
        let mut call = script_call(COMMAND);
        call.tool_calls[0].function.arguments =
            json!({"doing": WORDS, "command": COMMAND}).to_string();
        let mut runner = runner(broker, ModelScript::new([call, answer("Found it.")]), 4);
        Arc::get_mut(&mut runner).unwrap().durable = Some(Arc::clone(&self.store));
        let mut route = route(model_config());
        route.agent = agent.parse().unwrap();
        for liveness in route.indicators.values_mut() {
            *liveness = Arc::new(ResolvedLiveness {
                settings: LivenessSettings {
                    mode: LivenessMode::Native,
                    progress: ProgressSurface::Card,
                    ..Default::default()
                },
                ..Default::default()
            });
        }
        let http = spawn_http_mock(slack_handler(Vec::new()));
        run_session(runner, route, message, slack(&http.base).driver()).await;
        let card = http
            .calls()
            .into_iter()
            .filter_map(|(_, body)| serde_json::from_str::<Value>(&body).ok())
            .rfind(|body| body["blocks"][0]["type"] == "plan");
        card.map_or_else(Vec::new, |card| {
            card["blocks"][0]["tasks"]
                .as_array()
                .unwrap()
                .iter()
                .map(|task| task["title"].as_str().unwrap().to_owned())
                .collect()
        })
    }
}

fn asked_in(place: &Conversation) -> Scope {
    let mut scope = scope("reviewer", &place.id);
    scope.transport_kind = ChatTransportKind::Slack;
    scope.conversation = place.clone();
    scope
}

fn place(kind: ConversationKind, id: &str, thread: &str) -> Conversation {
    Conversation {
        kind,
        container: Some("t0123abc".to_owned()),
        id: id.to_owned(),
        thread: Some(thread.to_owned()),
    }
}

fn dm() -> Conversation {
    place(
        ConversationKind::DirectMessage,
        "first",
        "1700000000.000001",
    )
}

fn channel(thread: &str) -> Conversation {
    place(ConversationKind::Thread, "first", thread)
}

fn question(place: &Conversation) -> InboundMessage {
    let mut message = owned_slack_message("Where is the total?", false);
    message.transport = "dev".to_owned();
    message.conversation = place.clone();
    message.liveness = Some(LivenessTarget::Slack {
        channel_id: "C0123ABC".to_owned(),
        thread_ts: "1700000000.000001".to_owned(),
        message_ts: "1700000000.000002".to_owned(),
        initiator_user_id: "U9XYZ".to_owned(),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: place.key(),
    });
    message
}

fn job_result(place: &Conversation) -> InboundMessage {
    let mut message = question(place);
    message.message_id = MessageId::Job {
        withdrawn: dekopon_process::CancelSignal::never(),
        origin: crate::session::JobOrigin::live(&journal_route(), &message),
        receipt: None,
        id: dekopon_process::JobId::new(1),
        agent: "reviewer".parse().unwrap(),
        ended: std::time::SystemTime::now(),
        owed: crate::wake::Owed::Turn,
    };
    message
}

fn commands(rows: &[String]) -> bool {
    match rows {
        [row] if row.starts_with(COMMAND) => true,
        [row] if row == WORDS => false,
        rows => panic!("one step draws one row: {rows:?}"),
    }
}

fn detailed() -> Value {
    json!({"set":{"progressDetail":"detailed"}})
}

#[tokio::test]
async fn a_failed_save_points_to_the_current_settings() {
    let directory = temporary();
    let gateway = Gateway::start(directory.path()).await;
    gateway
        .store
        .hold_for_test()
        .execute_batch("PRAGMA query_only = ON")
        .unwrap();
    assert_eq!(
        gateway.patch(&dm(), detailed()).await,
        (
            StatusCode::BAD_GATEWAY,
            "the settings could not be saved; look with `dekopon settings show`".into()
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_choice_made_in_a_direct_message_is_that_persons_and_never_read_in_a_room() {
    let directory = temporary();
    let gateway = Gateway::start(directory.path()).await;
    let saved = gateway.save(&dm(), detailed()).await;
    assert_eq!(saved["effective"]["progressDetail"], "detailed");
    assert_eq!(
        saved["note"],
        "Saved. This chat shows no progress card, so nothing changes here."
    );
    let room = channel("1700000000.000001");
    let group = place(ConversationKind::GroupDirectMessage, "first", "1.1");
    for (message, person, shown) in [
        (question(&dm()), "alice", true),
        (job_result(&dm()), "alice", true),
        (question(&dm()), "bob", false),
        (question(&room), "alice", false),
        (question(&group), "alice", false),
    ] {
        let place = message.conversation.kind;
        let rows = gateway.card(message, person, "reviewer").await;
        assert_eq!(commands(&rows), shown, "{person} in {place:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channels_choice_reaches_everyone_in_every_thread_and_outlives_a_restart() {
    let directory = temporary();
    let asked = channel("1700000000.000001");
    let other_thread = channel("1700000000.000900");
    let gateway = Gateway::start(directory.path()).await;
    let before = gateway.show(&asked).await;
    assert_eq!(before["progressDetail"]["value"], "plain");
    let preview = json!({"preview":true,"set":{"progressDetail":"detailed"}});
    let proposed = gateway.save(&asked, preview).await;
    assert_eq!(proposed["progressDetail"]["value"], "detailed");
    assert_eq!(
        gateway.show(&asked).await,
        before,
        "a preview saves nothing"
    );
    gateway.save(&asked, detailed()).await;
    drop(gateway);

    let gateway = Gateway::start(directory.path()).await;
    let shown = gateway.show(&other_thread).await;
    assert_eq!(shown["progressDetail"]["value"], "detailed");
    assert_eq!(shown["progressDetail"]["default"], "plain");
    assert_eq!(
        shown["progressDetail"]["choices"],
        json!(["off", "plain", "detailed"])
    );
    assert_eq!(
        shown["progressDetail"]["appliesTo"],
        "for everyone in this channel"
    );
    let elsewhere = place(ConversationKind::Thread, "second", "1700000000.000001");
    for (message, person, agent, shown) in [
        (question(&asked), "alice", "reviewer", true),
        (question(&other_thread), "bob", "reviewer", true),
        (job_result(&other_thread), "bob", "reviewer", true),
        (question(&other_thread), "bob", "writer", false),
        (question(&elsewhere), "alice", "reviewer", false),
        (question(&dm()), "alice", "reviewer", false),
    ] {
        let place = message.conversation.key();
        let rows = gateway.card(message, person, agent).await;
        assert_eq!(commands(&rows), shown, "{person} asks {agent} in {place}");
    }

    let reset = json!({"reset":["progressDetail"]});
    let reset = gateway.save(&other_thread, reset).await;
    assert_eq!(reset["progressDetail"]["value"], "plain");
    let rows = gateway.card(question(&asked), "bob", "reviewer").await;
    assert!(!commands(&rows));
}

#[tokio::test(flavor = "multi_thread")]
async fn progress_detail_off_draws_no_card_for_a_person_or_a_room() {
    let directory = temporary();
    let gateway = Gateway::start(directory.path()).await;
    for place in [dm(), channel("1700000000.000001")] {
        let off = json!({"set":{"progressDetail":"off"}});
        gateway.save(&place, off).await;
        let rows = gateway.card(question(&place), "alice", "reviewer").await;
        assert!(rows.is_empty(), "{rows:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_refuses_every_personal_setting_by_name_and_saves_nothing() {
    let directory = temporary();
    let gateway = Gateway::start(directory.path()).await;
    let group = place(ConversationKind::GroupDirectMessage, "first", "1.1");
    for (room, everyone) in [
        (channel("1700000000.000001"), "for everyone in this channel"),
        (group, "for everyone in this group"),
    ] {
        for (body, named) in [
            (json!({"set":{"repeatingWakes":"yes"}}), "repeatingWakes"),
            (json!({"reset":["repeatingWakes"]}), "repeatingWakes"),
            (json!({"set":{"footer":["steps"]}}), "footer"),
            (json!({"set":{"threadModel":"second-model"}}), "threadModel"),
            (
                json!({"set":{"promptInstructions":"Be brief."}}),
                "promptInstructions",
            ),
            (
                json!({"set":{"progressDetail":"detailed","footer":["steps"],"footerTemplate":"x"},"reset":["threadModel"]}),
                "footer, threadModel",
            ),
        ] {
            let (status, reply) = gateway.patch(&room, body).await;
            assert_eq!(status, StatusCode::FORBIDDEN);
            assert_eq!(
                reply,
                format!(
                    "personal, so set only in a Slack direct message with the agent: {named}. Nothing was saved. Here you can set or reset progressDetail and footerTemplate"
                )
            );
        }
        let shown = gateway.show(&room).await;
        assert_eq!(shown["progressDetail"]["value"], "plain");
        assert_eq!(shown["progressDetail"]["appliesTo"], everyone);
        assert!(shown["footerTemplate"].get("template").is_none());
    }
    let saved: u32 = gateway
        .store
        .hold_for_test()
        .query_row(
            "SELECT (SELECT count(*) FROM room_settings) + (SELECT count(*) FROM personal_settings)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(saved, 0);
}
