use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_saturated_gateway_says_so_rather_than_queueing_work() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let models = ModelScript::new([]);
    let runner = runner(broker, Arc::clone(&models), 1);
    let held = runner
        .gate
        .admit_probe(("other".to_owned(), "other".to_owned()))
        .expect("the first session is admitted");
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        Arc::clone(&runner),
        route(model_config()),
        message("Please review https://example.com/owner/repo/pull/42"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(
        driver.replies(),
        [
            "Hands full with another request, and I didn't keep yours. Send the whole thing again in a moment, link included."
        ]
    );
    assert_eq!(models.requests(), 0);
    drop(held);
    assert!(
        runner
            .gate
            .admit_probe(("third".to_owned(), "third".to_owned()))
            .is_some()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saturated_follow_does_not_post_the_busy_reply() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let models = ModelScript::forbidden();
    let runner = runner(broker, Arc::clone(&models), 1);
    let _held = runner
        .gate
        .admit_probe(("other".to_owned(), "other".to_owned()))
        .expect("the first session is admitted");
    let driver = Arc::new(RecordingDriver::default());
    let mut followed = message("ambient");
    followed.message_id = MessageId::Follow("native-id".into(), 0);

    run_session(
        Arc::clone(&runner),
        route(model_config()),
        followed,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert!(
        driver.replies().is_empty(),
        "follow admission is silent even with reply_on_busy enabled"
    );
    assert_eq!(models.requests(), 0);
}

#[tokio::test]
async fn one_conversation_runs_one_session_at_a_time() {
    let gate = SessionGate::new(8);
    let key = ("slack".to_owned(), "c0123abc:1.0".to_owned());

    let first = gate
        .admit_probe(key.clone())
        .expect("the first message is admitted");
    assert!(gate.admit_probe(key.clone()).is_none());
    assert!(
        gate.admit_probe(("slack".to_owned(), "c0123abc:2.0".to_owned()))
            .is_some()
    );

    drop(first);
    assert!(
        gate.admit_probe(key).is_some(),
        "a finished session releases its conversation"
    );
}

#[tokio::test]
async fn refusal_replies_waiting_on_a_chat_service_are_bounded_apart_from_sessions() {
    let gate = SessionGate::new(2);
    let first = gate.refusal().expect("first refusal reply");
    let _second = gate.refusal().expect("second refusal reply");
    assert!(gate.refusal().is_none(), "one past the ceiling is skipped");
    assert!(
        gate.admit_probe(("a".to_owned(), "a".to_owned())).is_some(),
        "pending refusals leave session admission alone"
    );

    drop(first);
    assert!(
        gate.refusal().is_some(),
        "a delivered reply releases its slot"
    );
}
