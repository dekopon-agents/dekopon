use std::time::SystemTime;

use dekopon_broker_protocol::{Conversation, gateway_control::ConfirmedKey};
use dekopon_capability::InvocationOutcome;
use dekopon_test_support::RecordingDriver;
use serde_json::{Value, json};

use crate::{
    control::{
        router,
        tests::{AUDIENCE, scope, signing_fixture, stores},
    },
    follow::{FollowHome, FollowTable},
    gateway::CurrentGeneration,
    routes::RoutingTable,
    session::run_session,
    tests::{
        ModelScript, answer, catalog, document, inspect_agent_config, inspection_responses,
        owned_slack_message, resolved, runner, stub_broker, temporary, tool_message,
    },
};

use super::{
    tests::{json as body_json, send, signed},
    *,
};

const FIELD: &str = "reactionsOnMyAnswersHere";

struct Place {
    kind: ChatTransportKind,
    wakes: bool,
    conversation: Conversation,
    follows: bool,
}

async fn shown_and_inspected(place: Place) -> [Value; 2] {
    let directory = temporary();
    let root = directory.path();
    let mut config = document(root);
    config["transports"][0] = if place.kind == ChatTransportKind::Discord {
        json!({"name":"dev", "kind":"discordGateway", "botTokenEnv":"BOT", "messageContent":true})
    } else {
        json!({"name":"dev", "kind":"slackSocketMode", "appTokenEnv":"APP", "botTokenEnv":"BOT"})
    };
    config["routes"][0] = json!({
        "transport":"dev", "conversation":{"kind":"any"}, "agent":"reviewer",
        "wakeOnThumbsUp":place.wakes, "memory":{"mode":"oneShot"}
    });
    config["sessions"] =
        json!({"memory":{"path":root.join("journal")}, "assets":{"path":root.join("assets")}});
    let config = resolved(root, &config).await;
    let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    let route = routes.routes()[0].clone();
    let follows = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    if place.follows {
        let key = route.follow_key(&place.conversation);
        follows
            .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
            .unwrap();
    }
    let generation = CurrentGeneration::boot(Arc::new(routes), Arc::default());
    generation.set_follow(Some(Arc::clone(&follows)));
    let (signer, verifier) = signing_fixture(root, AUDIENCE).await;
    let router = router(
        generation,
        verifier,
        stores(None),
        crate::session::MailRoom::idle(),
        crate::children::tests::idle(),
    );
    let shown = show(&router, &signer, &place).await;

    let (broker, _requests) =
        stub_broker(root, inspection_responses(InvocationOutcome::Succeeded)).await;
    let models = ModelScript::new([inspect_agent_config(), answer("Done.")]);
    let mut runner = runner(broker, Arc::clone(&models), 1);
    Arc::get_mut(&mut runner).unwrap().follow = Some(follows);
    let mut message = owned_slack_message("inspect", false);
    message.transport = "dev".to_owned();
    message.transport_kind = place.kind;
    message.conversation = place.conversation;
    run_session(runner, route, message, Arc::new(RecordingDriver::default())).await;
    let view: Value = serde_json::from_str(&tool_message(&models, 1)).unwrap();
    assert_eq!(view["agent"]["id"], "reviewer");
    [shown, view].map(|page| page.get(FIELD).cloned().unwrap_or_default())
}

async fn show(router: &axum::Router, signer: &ConfirmedKey, place: &Place) -> Value {
    let mut scope = scope("reviewer", "first");
    scope.transport_kind = place.kind;
    scope.conversation = place.conversation.clone();
    let token = signed(signer, SETTINGS_READ_OPERATION, scope, None);
    let page = send(router, Method::GET, token.expose(), "application/json", b"").await;
    let page = body_json(page).await;
    assert!(page["footerTemplate"].is_object());
    page
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_show_and_the_agents_view_name_only_the_reactions_that_do_something_here() {
    let thread = Conversation {
        kind: ConversationKind::Thread,
        container: Some("t0123abc".to_owned()),
        id: "c0123abc".to_owned(),
        thread: Some("1700000000.000001".to_owned()),
    };
    let direct = Conversation {
        kind: ConversationKind::DirectMessage,
        id: "d0123abc".to_owned(),
        thread: None,
        ..thread.clone()
    };
    let wake = "wakes me to look at that answer again";
    let (rating, leave) = ("saved as a rating", "I leave this chat");
    use ChatTransportKind::{Discord, Slack};
    for (kind, wakes, conversation, follows, expected) in [
        (
            Slack,
            true,
            &thread,
            true,
            json!({"thumbs-up": wake, "heart, fire": rating, "thumbs-down": leave}),
        ),
        (
            Slack,
            true,
            &direct,
            true,
            json!({"thumbs-up": wake, "heart, fire": rating}),
        ),
        (
            Slack,
            true,
            &thread,
            false,
            json!({"thumbs-up": wake, "heart, fire": rating}),
        ),
        (
            Slack,
            false,
            &thread,
            true,
            json!({"heart, fire": rating, "thumbs-down": leave}),
        ),
        (Discord, false, &thread, true, Value::Null),
    ] {
        let place = Place {
            kind,
            wakes,
            conversation: conversation.clone(),
            follows,
        };
        let [shown, inspected] = shown_and_inspected(place).await;
        assert_eq!(shown, expected, "{kind} {:?} {follows}", conversation.kind);
        assert_eq!(inspected, shown);
    }
}
