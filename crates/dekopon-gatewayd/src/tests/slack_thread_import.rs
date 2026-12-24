use super::*;

const PLAIN: &str = "chat.slack.asset.import";
const THREADS: &str = "chat.slack.threads.import";
const OPEN: &str = "1700000000.000001";
const OTHER: &str = "1700000100.000001";
const REPLY: &str = "1700000100.000002";
const ELSEWHERE: &str = "1700000200.000001";
const HINT: &str = "If it is in another thread of this conversation, add --thread ROOT";

fn posted(ts: &str, thread: Option<&str>, file: &str) -> Value {
    let mut message = json!({"ts": ts, "files": [{
        "id": file,
        "name": "rota.txt",
        "mimetype": "text/plain",
        "size": 9,
        "url_private_download": "https://files.slack.com/files-pri/rota.txt"
    }]});
    if let Some(thread) = thread {
        message["thread_ts"] = json!(thread);
    }
    message
}

fn slack_with_two_threads(channel: &'static str) -> HttpMock {
    spawn_http_mock(move |path, _| {
        if !path.starts_with("/api/conversations.replies?") {
            return json!({"ok": true, "ts": "1700000300.000001"});
        }
        let asked = |name: &str, value: &str| path.contains(&format!("{name}={value}&"));
        let messages = if asked("channel", channel) && asked("ts", OPEN) {
            json!([{"ts": OPEN, "text": "what was in it?"}])
        } else if asked("channel", channel) && asked("ts", OTHER) {
            json!([
                posted(OTHER, Some(OTHER), "F0100"),
                posted(REPLY, Some(OTHER), "F0199")
            ])
        } else if asked("channel", channel) && asked("ts", REPLY) {
            json!([posted(REPLY, Some(OTHER), "F0199")])
        } else if asked("channel", "C0ELSEWHERE") && asked("ts", ELSEWHERE) {
            json!([posted(ELSEWHERE, None, "F0300")])
        } else {
            return json!({"ok": false, "error": "thread_not_found"});
        };
        json!({"ok": true, "messages": messages})
    })
}

fn asked_in(kind: ConversationKind, id: &str, thread: Option<&str>) -> InboundMessage {
    let mut inbound = owned_slack_message("what was in the file?", false);
    inbound.conversation.kind = kind;
    inbound.conversation.id = id.to_owned();
    inbound.conversation.thread = thread.map(str::to_owned);
    inbound.thread_continuation = None;
    inbound.reply = ReplyTarget::Slack {
        channel: id.to_ascii_uppercase(),
        thread_ts: inbound.conversation.thread.clone(),
    };
    inbound
}

fn in_channel() -> InboundMessage {
    asked_in(ConversationKind::Thread, "c0123abc", Some(OPEN))
}

struct Import {
    answer: String,
    lookups: Vec<String>,
}

async fn import(
    inbound: InboundMessage,
    channel: &'static str,
    grants: &[&str],
    (proposed, input): (&str, Value),
    outcome: InvocationOutcome,
) -> Import {
    let slack_api = slack_with_two_threads(channel);
    let directory = temporary();
    let (broker, _requests) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::chat_capabilities(
                grants.iter().map(|grant| capability(grant)).collect(),
                vec!["chat".to_owned()],
                BTreeMap::new(),
                None,
                Some("alice".parse().unwrap()),
            ),
            ResponseEnvelope::command_run(
                serde_json::from_value(json!({
                    "outcome": "proposed", "capability": proposed, "input": input
                }))
                .unwrap(),
            ),
            ResponseEnvelope::invocation(record_result(outcome, None), vec![], vec![], vec![]),
        ],
    )
    .await;
    let models = ModelScript::new([script_call("chat slack import"), answer("done")]);
    run_settled(
        runner(broker, Arc::clone(&models), 4),
        persistent_route(model_config(), window()),
        inbound,
        slack(&slack_api.base).driver(),
    )
    .await;
    Import {
        answer: tool_message(&models, 1),
        lookups: slack_api
            .calls()
            .into_iter()
            .map(|(path, _)| path)
            .filter(|path| path.starts_with("/api/conversations.replies"))
            .collect(),
    }
}

fn named(root: &str, message: &str, file: &str) -> (&'static str, Value) {
    (
        THREADS,
        json!({"thread_ts": root, "message_ts": message, "file_id": file}),
    )
}

fn plain(message: &str, file: &str) -> (&'static str, Value) {
    (PLAIN, json!({"message_ts": message, "file_id": file}))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_in_another_thread_opens_in_every_kind_of_slack_conversation() {
    for (kind, id, channel, thread) in [
        (
            ConversationKind::DirectMessage,
            "d0123abc",
            "D0123ABC",
            Some(OPEN),
        ),
        (
            ConversationKind::DirectMessage,
            "d0123abc",
            "D0123ABC",
            None,
        ),
        (
            ConversationKind::GroupDirectMessage,
            "g0123abc",
            "G0123ABC",
            Some(OPEN),
        ),
        (ConversationKind::Thread, "c0123abc", "C0123ABC", Some(OPEN)),
    ] {
        for (message, file) in [(OTHER, "F0100"), (REPLY, "F0199")] {
            let opened = import(
                asked_in(kind, id, thread),
                channel,
                &[PLAIN, THREADS],
                named(OTHER, message, file),
                InvocationOutcome::Succeeded,
            )
            .await;
            assert!(
                opened.answer.contains("chat-asset:1"),
                "{kind:?} {thread:?} {message}: {}",
                opened.answer
            );
            assert_eq!(
                opened.lookups,
                [format!(
                    "/api/conversations.replies?channel={channel}&ts={OTHER}&oldest={message}&inclusive=true&limit=10"
                )]
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_import_stays_in_its_thread_and_names_the_way_out_only_where_it_is_granted() {
    for (grants, hinted) in [(&[PLAIN][..], false), (&[PLAIN, THREADS][..], true)] {
        let refused = import(
            in_channel(),
            "C0123ABC",
            grants,
            plain(REPLY, "F0199"),
            InvocationOutcome::Succeeded,
        )
        .await;
        assert!(
            refused
                .answer
                .contains("the file is unavailable in this Slack thread."),
            "{}",
            refused.answer
        );
        assert_eq!(
            refused
                .answer
                .contains(&format!("or ask for the file again. {HINT}\n")),
            hinted,
            "{}",
            refused.answer
        );
        assert_eq!(refused.answer.contains("--thread"), hinted);
        assert!(!refused.answer.contains("chat-asset:"));
        assert!(
            refused
                .lookups
                .iter()
                .all(|path| path.contains(&format!("&ts={OPEN}&"))),
            "{:?}",
            refused.lookups
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_import_takes_only_its_own_coordinates_and_neither_takes_a_channel() {
    let (_, with_thread) = named(OTHER, REPLY, "F0199");
    let (_, mut with_channel) = named(ELSEWHERE, ELSEWHERE, "F0300");
    with_channel["channel"] = json!("C0ELSEWHERE");
    let (_, without_thread) = plain(REPLY, "F0199");
    for proposal in [
        (PLAIN, with_thread),
        (THREADS, with_channel),
        (THREADS, without_thread),
    ] {
        let refused = import(
            in_channel(),
            "C0123ABC",
            &[PLAIN, THREADS],
            proposal,
            InvocationOutcome::Succeeded,
        )
        .await;
        assert!(
            refused
                .answer
                .contains("invalid Slack attachment coordinates"),
            "{}",
            refused.answer
        );
        assert!(refused.lookups.is_empty(), "{:?}", refused.lookups);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_from_another_channel_is_refused_and_only_this_channel_is_asked() {
    let refused = import(
        in_channel(),
        "C0123ABC",
        &[PLAIN, THREADS],
        named(ELSEWHERE, ELSEWHERE, "F0300"),
        InvocationOutcome::Succeeded,
    )
    .await;
    assert!(
        refused.answer.contains(&format!(
            "{ELSEWHERE} is not a thread in this conversation."
        )),
        "{}",
        refused.answer
    );
    assert_eq!(refused.lookups.len(), 1);
    assert!(
        refused.lookups[0].contains("?channel=C0123ABC&"),
        "{:?}",
        refused.lookups
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_import_the_broker_refuses_never_reaches_slack() {
    let refused = import(
        in_channel(),
        "C0123ABC",
        &[PLAIN],
        named(OTHER, REPLY, "F0199"),
        InvocationOutcome::Denied,
    )
    .await;
    assert!(
        refused.answer.contains("authorization refused"),
        "{}",
        refused.answer
    );
    assert!(refused.lookups.is_empty(), "{:?}", refused.lookups);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_root_that_is_no_thread_is_refused_by_name() {
    for (root, message, file, lookups) in [
        ("yesterday", REPLY, "F0199", 0),
        ("1700000999.000001", REPLY, "F0199", 1),
        (REPLY, REPLY, "F0199", 1),
        (OTHER, REPLY, "F0999", 1),
    ] {
        let refused = import(
            in_channel(),
            "C0123ABC",
            &[PLAIN, THREADS],
            named(root, message, file),
            InvocationOutcome::Succeeded,
        )
        .await;
        assert!(refused.answer.contains(root), "{root}: {}", refused.answer);
        assert!(!refused.answer.contains("chat-asset:"));
        assert_eq!(refused.lookups.len(), lookups, "{root}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_import_from_a_message_outside_any_thread_points_at_the_thread_option() {
    let refused = import(
        asked_in(ConversationKind::DirectMessage, "d0123abc", None),
        "D0123ABC",
        &[PLAIN, THREADS],
        plain(REPLY, "F0199"),
        InvocationOutcome::Succeeded,
    )
    .await;
    assert!(
        refused.answer.contains(&format!(
            "the current message is not in a Slack thread. {HINT}"
        )),
        "{}",
        refused.answer
    );
    assert!(refused.lookups.is_empty(), "{:?}", refused.lookups);
}
