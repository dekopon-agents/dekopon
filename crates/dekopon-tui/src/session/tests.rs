use dekopon_broker_protocol::FrameLimits;
use serde_json::json;

use super::{SessionError, StopFlag, smoke_claim};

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
