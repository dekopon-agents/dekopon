use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_saturated_gateway_keeps_the_message_and_answers_it_when_a_place_frees() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("reviewed")]);
    let runner = runner(broker, Arc::clone(&models), 1);
    let held = runner
        .gate
        .admit_probe(("other".to_owned(), "other".to_owned()))
        .expect("the first session is admitted");
    let driver = Arc::new(RecordingDriver::default());

    let waiting = tokio::spawn(run_session(
        Arc::clone(&runner),
        route(model_config()),
        message("Please review https://example.com/owner/repo/pull/42"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    assert!(driver.replies().is_empty());
    assert_eq!(models.requests(), 0);
    drop(held);
    waiting.await.unwrap();
    assert_eq!(driver.replies(), ["reviewed"]);
    assert!(
        models
            .prompt(0)
            .last()
            .unwrap()
            .1
            .contains("https://example.com/owner/repo/pull/42")
    );
    assert!(
        runner
            .gate
            .admit_probe(("third".to_owned(), "third".to_owned()))
            .is_some()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saturated_follow_or_question_does_not_post_the_busy_reply() {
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
    let anchor = crate::wake::Anchor::for_job(&message(""), &journal_route()).unwrap();
    let id = dekopon_process::SubagentId::new(dekopon_process::JobId::new(1), 1);
    let (capture, _subscriber) = capture_spans();
    let sent = dekopon_agent::receipt::Sent::new(
        dekopon_telemetry::TraceContextParts {
            trace_id: [1; 16],
            span_id: [2; 8],
            flags: 1,
        },
        "parent".to_owned(),
    );
    let question = anchor.question_inbound(
        id,
        "which release?".to_owned(),
        None,
        Some(sent),
        CancelSignal::never(),
    );
    let receipt = question.message_id.receipt();
    assert!(receipt.is_some());
    let (landed, answer) = tokio::sync::oneshot::channel();

    for (inbound, asker) in [
        (followed, None),
        (
            question,
            Some(crate::session::Asker::Subagent(landed, receipt)),
        ),
    ] {
        crate::session::run_session_serving(
            Arc::clone(&runner),
            route(model_config()),
            (
                inbound,
                crate::session::Entering {
                    asker,
                    ..Default::default()
                },
            ),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            crate::session::Serving {
                digest: Default::default(),
                calls: None,
                routes: Arc::default(),
            },
            |_, _| None,
        )
        .await;
    }

    assert!(
        answer.await.is_err(),
        "the subagent hears that nobody took it"
    );
    assert!(
        !capture.records().iter().any(|record| matches!(
            record,
            dekopon_test_support::Record::Span {
                name: "agent.message.read",
                ..
            }
        )),
        "a refused question has no reader"
    );
    assert!(
        driver.replies().is_empty(),
        "admission is silent even with reply_on_busy enabled"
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
    let mut held: Vec<_> = std::iter::from_fn(|| gate.refusal()).collect();
    assert_eq!(held.len(), crate::session::MAX_REFUSALS);
    assert!(
        gate.admit_probe(("a".to_owned(), "a".to_owned())).is_some(),
        "pending refusals leave session admission alone"
    );

    drop(held.pop());
    assert!(
        gate.refusal().is_some(),
        "a delivered reply releases its slot"
    );
}
