use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_over_its_budget_replies_with_the_refusal_sentence() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("never asked")]);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        metered_runner(
            broker,
            Arc::new(Arc::clone(&models)) as Arc<dyn ModelFactory>,
            "reviewer",
            10,
        ),
        route(model_config()),
        message("hello"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    let replies = driver.replies();
    assert_eq!(replies.len(), 1);
    assert!(
        replies[0].starts_with("This message needs about")
            && replies[0].ends_with(
                "more than my whole 10-token budget (5-hour rolling window). Too big to run; try a smaller ask."
            ),
        "{replies:?}"
    );
    assert_ne!(replies[0], FAILURE_REPLY);
    assert_eq!(
        models.requests(),
        0,
        "a refused call never reaches the model"
    );
    let text = capture.text();
    assert!(!text.contains("gateway_session_failed"), "{text}");
    assert!(text.contains("gateway_session_refused"), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_without_a_budget_is_never_refused() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("hi there")]);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        metered_runner(
            broker,
            Arc::new(Arc::clone(&models)) as Arc<dyn ModelFactory>,
            "someone-else",
            1,
        ),
        route(model_config()),
        message("hello"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), ["hi there"]);
}
