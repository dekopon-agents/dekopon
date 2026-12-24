use dekopon_broker_protocol::FrameLimits;
use serde_json::json;

use super::{SessionError, SmokeIdentity, StopFlag, smoke_claim};

#[test]
fn synthetic_records_have_live_traces_and_process_scoped_identity() {
    let first_parent = dekopon_agent::session_trace_parent();
    let second_parent = dekopon_agent::session_trace_parent();
    let third_parent = dekopon_agent::session_trace_parent();
    let process_a = SmokeIdentity::new(first_parent.trace_id());
    let process_b = SmokeIdentity::new(third_parent.trace_id());
    let first = process_a.turn(first_parent, "first".into());
    let second = process_a.turn(second_parent, "second".into());
    let other = process_b.turn(third_parent, "other".into());
    assert_eq!(first.trace_parent, first_parent);
    assert_eq!(second.trace_parent, second_parent);
    assert_eq!(other.trace_parent, third_parent);
    assert_ne!(
        first.trace_parent.trace_id(),
        second.trace_parent.trace_id()
    );
    assert_ne!(
        second.trace_parent.trace_id(),
        other.trace_parent.trace_id()
    );
    assert_ne!(first.id, second.id);
    assert_ne!(first.id, other.id);
    let nonce = |turn: &dekopon_broker_protocol::DeliveredTurnRequest| match &turn.delivery {
        dekopon_broker_protocol::DeliveryIdentity::Local { boot_nonce, .. } => boot_nonce.clone(),
        dekopon_broker_protocol::DeliveryIdentity::Fauxlack { .. }
        | dekopon_broker_protocol::DeliveryIdentity::Slack { .. }
        | dekopon_broker_protocol::DeliveryIdentity::Discord { .. }
        | dekopon_broker_protocol::DeliveryIdentity::Telegram { .. }
        | dekopon_broker_protocol::DeliveryIdentity::Whatsapp { .. }
        | dekopon_broker_protocol::DeliveryIdentity::Github { .. } => {
            panic!("record must use Local")
        }
    };
    assert_eq!(nonce(&first), nonce(&second));
    assert_ne!(nonce(&first), nonce(&other));
}

#[test]
fn smoke_claim_is_exact_reserved_literal() {
    assert_eq!(
        serde_json::to_value(smoke_claim()).unwrap(),
        json!({
            "transport": "console-smoke", "kind": "local",
            "conversation": { "kind": "directMessage", "id": "console-smoke" },
            "trigger": "message"
        })
    );
}

#[test]
fn a_stop_cancels_the_bound_broker_leg_and_not_the_next_one() {
    let stop = StopFlag::default();
    let (handle, signal) = dekopon_process::CancelSignal::pair();
    stop.bind_broker(handle);
    stop.clone().request();
    assert!(signal.is_cancelled(), "clones share one binding");
    stop.reset();
    let (handle, next) = dekopon_process::CancelSignal::pair();
    stop.bind_broker(handle);
    assert!(!next.is_cancelled(), "the next command starts uncancelled");
}

#[test]
fn an_unresolved_socket_names_both_ways_out() {
    assert!(
        SessionError::SocketUnresolved
            .to_string()
            .contains("pass --socket or set DEKOPON_BROKER_SOCKET")
    );
}

#[tokio::test]
async fn a_stopped_broker_is_refused_by_the_exact_path_that_was_tried() {
    // The whole point of probing at startup: without it this failure would arrive on the first hop,
    // after the console had taken the screen, as a refusal naming nothing an operator can act on.
    let directory = tempfile::tempdir().expect("temporary directory");
    let absent = directory.path().join("broker.sock");
    let mut options = super::ConsoleOptions::new(
        "drn:slack:user:t0123abc:u9xyz"
            .parse()
            .expect("valid subject fixture"),
        dekopon_test_support::shell_threads(),
    );
    options.socket = Some(absent.clone());

    let refused = super::connect(&options).await;
    let Err(error @ SessionError::NoBroker { .. }) = refused else {
        panic!("an absent socket must be refused: {refused:?}");
    };
    let SessionError::NoBroker { path, tier, .. } = &error else {
        unreachable!("matched above")
    };
    assert_eq!(
        path, &absent,
        "the refusal must name the path it tried, not a candidate it might have tried"
    );
    assert_eq!(*tier, "explicit");

    let message = error.to_string();
    assert!(message.contains("no broker found at"), "got: {message}");
    assert!(
        message.contains(&absent.display().to_string()),
        "got: {message}"
    );
    assert!(message.contains("explicit"), "got: {message}");

    // And the reason the probe has to exist at all: constructing a client against that same absent
    // path succeeds, because `BrokerClient::new` validates a path's ownership and mode rather than
    // connecting. Without one exchange, "no broker" would surface on the first hop instead.
    assert!(
        dekopon_broker_protocol::BrokerClient::new(&absent, 0, FrameLimits::default()).is_ok(),
        "if constructing a client ever starts probing, this test's premise is stale"
    );
}
