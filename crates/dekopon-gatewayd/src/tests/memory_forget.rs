use super::*;
use dekopon_agent::memory_tools::Forgetting;

const DECISION: &str = "the Friday deploy is approved";
const KEPT: &str = "the deploy freeze starts Monday";

fn forgetting_route(forgetting: Forgetting) -> crate::routes::BoundRoute {
    let mut route = persistent_route(model_config(), window());
    if let Some(knobs) = route.memory_knobs.as_mut() {
        knobs.forgetting = forgetting;
    }
    route
}

fn find(terms: &[&str]) -> AssistantTurn {
    script_call(&format!("record find '{}'", terms.join("' '")))
}

fn forget(records: &[u64]) -> AssistantTurn {
    let ids = records
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(" ");
    script_call(&format!(
        "record forget --topic 'the Friday deploy decision' {ids}"
    ))
}

fn sent(prompt: &[(String, String)]) -> String {
    prompt
        .iter()
        .map(|(_, content)| content.as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn request(model: &ModelScript, index: usize) -> String {
    let mut text = String::new();
    ModelMessage::transcript_segments(&model.prompts.lock()[index])
        .unwrap()
        .emit(|_, segment| text.push_str(segment))
        .unwrap();
    text
}

async fn say(
    runner: &Arc<SessionRunner>,
    route: &crate::routes::BoundRoute,
    text: &str,
) -> Arc<RecordingDriver> {
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(runner),
        route.clone(),
        message(text),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    driver
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forgotten_record_never_replays_again_even_after_a_restart() {
    let details = ["moonquartz", "copperfinch"];
    let decision = format!("the Friday deploy uses {} and {}", details[0], details[1]);
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(6, &["cli-probe.upper"])).await;
    let model = ModelScript::new([
        answer("noted"),
        answer("noted"),
        answer("noted"),
        find(&details),
        forget(&[1]),
        answer("I forgot the Friday deploy decision."),
        answer("hello"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let route = forgetting_route(Forgetting::On);
    for text in [&decision, "lunch is at noon", KEPT] {
        say(&runner, &route, text).await;
    }
    let driver = say(&runner, &route, "forget the Friday deploy decision").await;
    assert_eq!(driver.replies(), ["I forgot the Friday deploy decision."]);
    for request in 0..model.requests() {
        let tools = model.tool_names(request);
        for old in [
            "read_memory_record",
            "set_memory_pin",
            "clear_memory_pin",
            "find_memory_records",
            "forget_memory_records",
        ] {
            assert!(!tools.iter().any(|name| name == old));
        }
    }
    let found = model.prompt(4);
    let (_, listing) = found.last().unwrap();
    assert!(listing.contains("[memory #1 "), "{listing}");
    for other in ["[memory #2 ", "[memory #3 "] {
        assert!(!listing.contains(other), "{listing}");
    }
    let removed = model.prompt(5);
    let (_, removal) = removed.last().unwrap();
    assert!(removal.contains("Removed 1 records"), "{removal}");
    say(&runner, &route, "what is new?").await;
    let stem =
        private_conversation_key("dev", &message("").conversation.key(), SUBJECT).journal_stem();
    let path = journal.path().join(format!("{stem}.jsonl"));
    let check = |next: String| {
        let stored = std::fs::read_to_string(&path).unwrap();
        for text in [&next, &stored] {
            for detail in details {
                assert!(!text.contains(detail), "retained {detail}");
            }
            assert!(text.contains(KEPT));
            assert!(text.contains("This script used record find"));
            assert!(!text.contains("records mention a term."));
        }
        let messages: Vec<Value> = serde_json::from_str(&next).unwrap();
        let mut arguments = Vec::new();
        for pair in messages.windows(2) {
            if let Some(calls) = pair[0]["tool_calls"].as_array() {
                assert_eq!(calls.len(), 1);
                let call = &calls[0];
                assert_eq!(call["function"]["name"], "bash");
                assert_eq!(pair[1]["role"], "tool");
                assert_eq!(call["id"], pair[1]["tool_call_id"]);
                arguments.push(
                    serde_json::from_str::<Value>(call["function"]["arguments"].as_str().unwrap())
                        .unwrap(),
                );
            }
        }
        assert_eq!(
            arguments,
            [
                json!({}),
                json!({"command": "record forget --topic 'the Friday deploy decision' 1"}),
            ]
        );
    };
    check(request(&model, 6));
    drop(runner);

    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let restarted = ModelScript::new([answer("hello again")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&restarted)), journal.path());
    say(&runner, &route, "and now?").await;
    check(request(&restarted, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_page_of_a_long_record_replays_when_the_turn_forgets_nothing() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let model = ModelScript::new([
        answer(&format!(
            "{}blue door{}",
            "a".repeat(5000),
            "b".repeat(5000)
        )),
        script_call("record read 1 native --range 16384 20480"),
        answer("found it"),
        answer("done"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let route = forgetting_route(Forgetting::On);
    say(&runner, &route, &"x".repeat(12000)).await;
    say(&runner, &route, "read the next page").await;
    say(&runner, &route, "what did you read?").await;
    let page = model.prompt(2).pop().unwrap().1;
    assert!(page.contains("blue door"), "{page}");
    assert_eq!(page.lines().next().unwrap().len(), 4096);
    assert!(
        model
            .prompt(3)
            .iter()
            .any(|(role, result)| role == "tool" && result.contains("blue door"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_record_read_before_it_is_forgotten_leaves_no_copy_in_the_forgetting_turn() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let mut reads = script_call("record read 1 native | cat");
    reads.tool_calls.extend(
        tool_call(
            "range",
            "bash",
            json!({"command":"echo $(record read 1 native --range 32 61)"}),
        )
        .tool_calls,
    );
    let model = ModelScript::new([
        answer("noted"),
        answer("noted"),
        find(&["deploy"]),
        reads,
        forget(&[1]),
        answer("I removed it."),
        answer("hello"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let route = forgetting_route(Forgetting::On);
    for text in [DECISION, "lunch is at noon", "forget that decision"] {
        say(&runner, &route, text).await;
    }
    let checked = model.prompt(4);
    for (role, result) in &checked[checked.len() - 2..] {
        assert_eq!(role, "tool");
        assert!(result.contains(DECISION), "{result}");
    }
    say(&runner, &route, "what is new?").await;
    let next = sent(&model.prompt(6));
    assert!(!next.contains("is approved"), "{next}");
    assert!(next.contains("I removed it."), "{next}");

    let stem =
        private_conversation_key("dev", &message("").conversation.key(), SUBJECT).journal_stem();
    let stored = std::fs::read_to_string(journal.path().join(format!("{stem}.jsonl"))).unwrap();
    assert!(!stored.contains("is approved"), "{stored}");

    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let restarted = ModelScript::new([answer("hello again")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&restarted)), journal.path());
    say(&runner, &route, "and now?").await;
    let after = sent(&restarted.prompt(0));
    assert!(!after.contains("is approved"), "{after}");
    assert!(after.contains("lunch is at noon"), "{after}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forgotten_record_stays_gone_after_an_idle_conversation_is_rebuilt() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let model = ModelScript::new([
        answer("noted"),
        answer("noted"),
        find(&["deploy"]),
        forget(&[1]),
        answer("I removed it."),
        answer("hello"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let route = forgetting_route(Forgetting::On);
    for text in [DECISION, KEPT, "forget that decision"] {
        say(&runner, &route, text).await;
    }
    let mut idle = route.clone();
    if let MemoryPolicy::Persistent(window) = &mut idle.memory {
        window.idle_timeout = Duration::ZERO;
    }
    let (capture, _guard) = capture_spans();
    say(&runner, &idle, "what is new?").await;
    let evicted = capture.events_where(
        "dekopon_gatewayd::conversation",
        &[
            ("message", "gateway.conversation.evicted"),
            ("reason", "idle"),
        ],
    );
    assert_eq!(evicted.len(), 1);
    let rebuilt = sent(&model.prompt(5));
    assert!(!rebuilt.contains(DECISION), "{rebuilt}");
    assert!(rebuilt.contains(KEPT), "{rebuilt}");
}

#[tokio::test(flavor = "multi_thread")]
async fn disabling_forgetting_hides_find_and_forget_and_refuses_both() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let model = ModelScript::new([
        answer("noted"),
        script_call("record --help"),
        find(&["deploy"]),
        forget(&[1]),
        answer("done"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let route = forgetting_route(Forgetting::Off);
    say(&runner, &route, DECISION).await;
    say(&runner, &route, "forget the Friday deploy decision").await;
    let help = model.prompt(2).pop().unwrap().1;
    assert!(
        help.contains("record read")
            && !help.contains("record find")
            && !help.contains("record forget"),
        "{help}"
    );
    for request in [3, 4] {
        let prompt = model.prompt(request);
        let (role, result) = prompt.last().unwrap();
        assert_eq!(role, "tool");
        assert!(result.contains("forgetting is off"), "{result}");
    }
    let stem =
        private_conversation_key("dev", &message("").conversation.key(), SUBJECT).journal_stem();
    let path = journal.path().join(format!("{stem}.jsonl"));
    assert!(std::fs::read_to_string(path).unwrap().contains(DECISION));
}

#[tokio::test(flavor = "multi_thread")]
async fn record_numbers_must_be_found_again_in_each_turn_and_after_a_removal() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(5, &["cli-probe.upper"])).await;
    let model = ModelScript::new([
        answer("noted"),
        answer("noted"),
        find(&["FRIDAY deploy", "never present"]),
        answer("found"),
        forget(&[1]),
        script_call(
            "record find 'Friday deploy' 'deploy freeze'; record read 1 native; record forget --topic Friday 1; record forget --topic Friday 1",
        ),
        answer("done"),
        answer("hello"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let route = forgetting_route(Forgetting::On);
    for text in [
        DECISION,
        KEPT,
        "look it up",
        "forget Friday",
        "what remains?",
    ] {
        say(&runner, &route, text).await;
    }
    let before = model.prompt(5);
    assert!(
        before
            .last()
            .unwrap()
            .1
            .contains("record find did not list record 1")
    );
    let after = model.prompt(6);
    let result = &after.last().unwrap().1;
    assert!(
        result.contains(DECISION)
            && result.contains("Removed 1 records")
            && result.contains("record find did not list record 1"),
        "{result}"
    );
    let kept = request(&model, 7);
    assert!(!kept.contains("FRIDAY deploy"));
    assert!(!kept.contains("record read 1 native"));
    assert_eq!(kept.matches("This script used record find").count(), 2);
    assert!(kept.contains(KEPT) && !kept.contains(DECISION), "{kept}");
    let tools = model.tools.lock();
    let mut guidance = tools.iter().map(|request| {
        &request
            .iter()
            .find(|tool| tool.name == "bash")
            .unwrap()
            .description
    });
    let first = guidance.next().unwrap();
    assert!(first.contains("record --help"));
    assert!(guidance.all(|description| description == first));
}
