use super::*;
use crate::routes::BoundRoute;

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
    assert!(!text.contains("gateway.turn.failed"), "{text}");
    assert!(text.contains("gateway.turn.refused"), "{text}");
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

const ROOM: u64 = 1_000_000;

fn spending(output: u64, turn: AssistantTurn) -> AssistantTurn {
    let usage = dekopon_model_token_governor::ModelUsage {
        input_tokens: Some(1_000),
        output_tokens: Some(output),
        ..Default::default()
    };
    AssistantTurn::new(turn.content.clone(), turn.tool_calls.clone(), Some(usage))
}

fn job_that_runs_out() -> [Result<AssistantTurn, InferenceError>; 2] {
    [
        Ok(spending(1_000, script_call("true"))),
        Ok(spending(ROOM - 10_000, script_call("true"))),
    ]
}

async fn asks(
    runner: &Arc<SessionRunner>,
    route: &BoundRoute,
    driver: &Arc<RecordingDriver>,
    text: &str,
) {
    run_session(
        Arc::clone(runner),
        route.clone(),
        message(text),
        Arc::clone(driver) as Arc<dyn ChatDriver>,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_runs_out_of_tokens_answers_and_only_the_next_message_is_refused() {
    for shared in [false, true] {
        job_runs_out(shared).await;
    }
}

async fn job_runs_out(shared: bool) {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let last = Ok(spending(20_000, answer("Two bugs found. Tests not read.")));
    let models = ModelScript::results(job_that_runs_out().into_iter().chain([last]));
    let mut runner = metered_runner(broker, Arc::new(Arc::clone(&models)), "reviewer", ROOM);
    let (near, over) = if shared {
        Arc::get_mut(&mut runner).unwrap().metering = model_limit("local-qwen", ROOM);
        (
            "The model local-qwen is at 99% of its",
            "The model local-qwen has used up its",
        )
    } else {
        ("I'm at 99% of my", "I've used up my")
    };
    let route = persistent_route(model_config(), window());
    let driver = Arc::new(RecordingDriver::default());

    asks(&runner, &route, &driver, "review it").await;
    let replies = driver.replies();
    assert_eq!(replies.len(), 1);
    assert!(
        replies[0].starts_with(&format!(
            "Two bugs found. Tests not read.\n\n{near} token budget (5-hour rolling window): "
        )) && replies[0].contains("Try again in "),
        "{replies:?}"
    );
    assert_eq!(models.requests(), 3);

    asks(&runner, &route, &driver, "and now?").await;
    let replies = driver.replies();
    assert!(
        replies[1].starts_with(&format!("{over} token budget")),
        "{replies:?}"
    );
    assert_eq!(models.requests(), 3, "a refused message reaches no model");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_runs_out_of_steps_answers_above_the_limit_line() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = ModelScript::new([
        script_call("true"),
        script_call("true"),
        answer("Two bugs found. Tests not read."),
    ]);
    let mut route = route(model_config());
    route.limits.max_steps = 2;
    let driver = Arc::new(RecordingDriver::default());
    asks(
        &runner(broker, Arc::clone(&models), 4),
        &route,
        &driver,
        "review it",
    )
    .await;
    assert_eq!(
        driver.replies(),
        [format!(
            "Two bugs found. Tests not read.\n\n{}",
            crate::session::MAX_STEPS_REPLY
        )]
    );
    assert_eq!(models.requests(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_message_does_not_use_up_the_notices_of_a_failed_last_call_and_a_stopped_job() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let [_, last_call] = job_that_runs_out();
    let models = ModelScript::results(
        [Ok(spending(1_000, script_call("sleep 3600 &"))), last_call]
            .into_iter()
            .chain([Err(InferenceError::DeadlineExceeded), Ok(answer("resumed"))]),
    );
    let runner = metered_runner(broker, Arc::new(Arc::clone(&models)), "reviewer", ROOM);
    let route = BoundRoute {
        background_job_max_runtime: Duration::from_secs(3600),
        ..persistent_route(model_config(), window())
    };
    let driver = Arc::new(RecordingDriver::default());

    asks(&runner, &route, &driver, "review it").await;
    let replies = driver.replies();
    assert_eq!(replies.len(), 1);
    assert!(
        replies[0].starts_with("I'm at 99% of my token budget"),
        "{replies:?}"
    );
    let stop = cancel(SUBJECT, CancelVia::Button);
    let (_, untold) = runner
        .jobs
        .cancel_owner_work(&stop, crate::transport::OwnerStop::All);
    runner.jobs.keep_untold_stops(untold);
    asks(&runner, &route, &driver, "too soon").await;
    assert_eq!(models.requests(), 3);

    let meters = [dekopon_model_token_governor::MeterSpec::Rolling {
        limit: dekopon_model_token_governor::Tokens(ROOM * 10),
        period: Duration::from_secs(5 * 3_600),
    }];
    runner
        .metering
        .reload_limits(
            BTreeMap::from([(&"reviewer".parse().unwrap(), meters.as_slice())]),
            &BTreeMap::new(),
        )
        .unwrap();
    asks(&runner, &route, &driver, "carry on").await;
    assert_eq!(driver.replies()[2], "resumed");
    let asked = models.prompt(3).last().unwrap().1.clone();
    assert!(
        asked.contains(
            "[gateway: the previous turn stopped before answering: it reached its token budget. Capability calls already made were not undone.]"
        ),
        "{asked}"
    );
    assert!(
        asked.contains(r#"[gateway: the person stopped job 1 ("sleep 3600")."#),
        "{asked}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_followed_message_that_hits_a_limit_makes_no_last_call_and_stays_silent() {
    for max_steps in [2, 8] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let models = ModelScript::results(
            job_that_runs_out()
                .into_iter()
                .chain([Ok(answer("spoke up"))]),
        );
        let runner = metered_runner(broker, Arc::new(Arc::clone(&models)), "reviewer", ROOM);
        let mut runner = Arc::into_inner(runner).unwrap();
        let mut route = route(model_config());
        route.follow = true;
        route.limits.max_steps = max_steps;
        let mut inbound = message("side talk");
        inbound.message_id = MessageId::Follow("native-id".into(), 0);
        let key = route.follow_key(&inbound.conversation);
        let table = Arc::new(crate::follow::FollowTable::restored(
            None,
            Vec::new(),
            SystemTime::now(),
        ));
        table
            .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
            .unwrap();
        runner.follow = Some(table);
        let runner = Arc::new(runner);
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            Arc::clone(&runner),
            route,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(models.requests(), 2);
        assert!(driver.replies().is_empty(), "{:?}", driver.replies());
        assert!(runner.pending_notices.lock().is_empty());
    }
}
