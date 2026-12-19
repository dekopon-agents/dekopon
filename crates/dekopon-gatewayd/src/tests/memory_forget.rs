use super::*;
use dekopon_agent::memory_tools::{FIND_TOOL_NAME, FORGET_TOOL_NAME, Forgetting};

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
    tool_call("find", FIND_TOOL_NAME, json!({ "terms": terms }))
}

fn forget(records: &[u64]) -> AssistantTurn {
    tool_call(
        "forget",
        FORGET_TOOL_NAME,
        json!({"topic": "the Friday deploy decision", "recordIds": records}),
    )
}

fn sent(prompt: &[(String, String)]) -> String {
    prompt
        .iter()
        .map(|(_, content)| content.as_str())
        .collect::<Vec<_>>()
        .join("\n")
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
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(6, &["cli-probe.upper"])).await;
    let model = ModelScript::new([
        answer("noted"),
        answer("noted"),
        answer("noted"),
        find(&["deploy"]),
        forget(&[1]),
        answer("I forgot the Friday deploy decision."),
        answer("hello"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let route = forgetting_route(Forgetting::On);
    for text in [DECISION, "lunch is at noon", KEPT] {
        say(&runner, &route, text).await;
    }
    let driver = say(&runner, &route, "forget the Friday deploy decision").await;
    assert_eq!(driver.replies(), ["I forgot the Friday deploy decision."]);
    let tools = model.tool_names(3);
    assert!(tools.iter().any(|name| name == FIND_TOOL_NAME));
    assert!(tools.iter().any(|name| name == FORGET_TOOL_NAME));
    let found = model.prompt(4);
    let (_, listing) = found.last().unwrap();
    assert!(
        listing.contains("[memory #1 ") && listing.contains("[memory #3 "),
        "{listing}"
    );
    assert!(!listing.contains("[memory #2 "), "{listing}");
    let removed = model.prompt(5);
    let (_, removal) = removed.last().unwrap();
    assert!(removal.contains("Removed 1 records"), "{removal}");
    say(&runner, &route, "what is new?").await;
    let next = sent(&model.prompt(6));
    assert!(!next.contains(DECISION), "{next}");
    assert!(next.contains(KEPT), "{next}");
    assert!(
        next.contains("find_memory_records results are not kept"),
        "{next}"
    );

    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let restarted = ModelScript::new([answer("hello again")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&restarted)), journal.path());
    say(&runner, &route, "and now?").await;
    let after = sent(&restarted.prompt(0));
    assert!(!after.contains(DECISION), "{after}");
    assert!(after.contains(KEPT), "{after}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_record_read_before_it_is_forgotten_leaves_no_copy_in_the_forgetting_turn() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let read = |id: &str, arguments: Value| {
        tool_call(id, "read_memory_record", arguments)
            .tool_calls
            .remove(0)
    };
    let reads = AssistantTurn::new(
        None,
        vec![
            read(
                "whole",
                json!({"recordId": 1, "representationId": "native"}),
            ),
            read(
                "range",
                json!({"recordId": 1, "representationId": "native", "range": [32, 61]}),
            ),
        ],
        None,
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
            ("event", "gateway_conversation_evicted"),
            ("reason", "idle"),
        ],
    );
    assert_eq!(evicted.len(), 1);
    let rebuilt = sent(&model.prompt(5));
    assert!(!rebuilt.contains(DECISION), "{rebuilt}");
    assert!(rebuilt.contains(KEPT), "{rebuilt}");
}

#[tokio::test(flavor = "multi_thread")]
async fn without_the_key_neither_tool_is_offered_and_a_direct_call_is_refused() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let model = ModelScript::new([
        answer("noted"),
        find(&["deploy"]),
        forget(&[1]),
        answer("done"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let route = forgetting_route(Forgetting::Off);
    say(&runner, &route, DECISION).await;
    say(&runner, &route, "forget the Friday deploy decision").await;
    let tools = model.tool_names(1);
    assert!(tools.iter().any(|name| name == "read_memory_record"));
    assert!(
        !tools
            .iter()
            .any(|name| name == FIND_TOOL_NAME || name == FORGET_TOOL_NAME)
    );
    for request in [2, 3] {
        let prompt = model.prompt(request);
        let (role, result) = prompt.last().unwrap();
        assert_eq!(role, "tool");
        assert!(result.contains("no tool by that name"), "{result}");
    }
    let stem =
        private_conversation_key("dev", &message("").conversation.key(), SUBJECT).journal_stem();
    let path = journal.path().join(format!("{stem}.jsonl"));
    assert!(std::fs::read_to_string(path).unwrap().contains(DECISION));
}
