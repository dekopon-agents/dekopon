use super::subscriptions::{meta, response, stored, wait_event};
use super::*;
use dekopon_gatewayd::fauxlack::Fauxlack;
use dekopon_test_support::LoopbackServer;
use std::time::{SystemTime, UNIX_EPOCH};

const WAIT: Duration = Duration::from_secs(30);
const DAY: u64 = 86_400;

pub(super) fn configure_broker(config: &mut Value, policies: &mut String, api: Option<&str>) {
    config["principals"]["random-space"] =
        json!({"subjects":["drn:fauxlack:channel:acme:crandom"]});
    policies.push_str(&format!(r#"
@id("digest-space-write")
permit(principal == Dekopon::Principal::"team", action == Dekopon::Action::"http-probe.purge", resource == Dekopon::Provider::"http-probe") when {{ context.via == "{GATEWAY_PRINCIPAL}" && context.agent == "{AGENT}" }};
@id("digest-other-space-prompt")
permit(principal == Dekopon::Principal::"random-space", action == Dekopon::Action::"agent.prompt", resource == Dekopon::Agent::"{AGENT}") when {{ context.via == "{GATEWAY_PRINCIPAL}" }};
@id("digest-other-space-read")
permit(principal == Dekopon::Principal::"random-space", action == Dekopon::Action::"cli-probe.upper", resource == Dekopon::Provider::"cli-probe") when {{ context.via == "{GATEWAY_PRINCIPAL}" && context.agent == "{AGENT}" }};
"#));
    if let Some(api) = api {
        config["providers"]
            .as_array_mut()
            .unwrap()
            .push(json!(provider("gh")));
        config["providerSettings"]["gh"] = json!({"baseUrl":format!("{api}/api/v3")});
        let authority = reqwest::Url::parse(api).unwrap().authority().to_owned();
        config["capabilities"]["gh"] = json!({
            "constraints":{"timeoutMs":30000,"http":{"allowedHosts":[authority],"allowedMethods":["GET"],"maxRequests":1,"maxRequestBytes":16384,"maxResponseBytes":65536,"allowPlaintextLoopback":true}},
            "capabilities":{"gh.issue.list":{}}
        });
        for principal in ["alice", "team"] {
            policies.push_str(&format!(r#"
@id("digest-{principal}-read")
permit(principal == Dekopon::Principal::"{principal}", action == Dekopon::Action::"gh.issue.list", resource == Dekopon::Provider::"gh") when {{ context.via == "{GATEWAY_PRINCIPAL}" && context.agent == "{AGENT}" }};
"#));
        }
    }
}

async fn boot_digests(
    chat: &Fauxlack,
    directory: tempfile::TempDir,
    responses: Vec<Value>,
    rows: Vec<Value>,
    api: Option<String>,
) -> Fixture {
    boot_with(
        directory,
        responses,
        "plain",
        false,
        &Timing {
            fauxlack: Some(chat.clone()),
            fauxlack_servers: vec!["acme".into()],
            wakes: Some(rows),
            digest_api: api,
            ..Timing::default()
        },
    )
    .await
}

fn request(action: &str, script: &str) -> String {
    let script = script.replace('\'', "'\\''");
    match action {
        "schedule" => "wake at 'in 10m' 'Waiting on octocat'".into(),
        "watch" => format!(
            "wake when '{script}; test -n \"$PREV\"' --every 10m --for 2d 'Waiting on octocat'"
        ),
        "digest" => format!("wake digest '{script}' --every 1d --for 2d 'Waiting on octocat'"),
        _ => panic!("fixture action"),
    }
}

fn due(row: &mut Value) {
    row["nextAtMs"] = json!(
        u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis()
        )
        .unwrap()
            - 1
    );
    if row["kind"].get("prev").is_some() {
        row["kind"]["prev"] = json!("prior snapshot");
    }
}

fn wake_diagnostics(audit: &Audit) -> Vec<String> {
    audit
        .records()
        .into_iter()
        .filter(|event| {
            event.contains("gateway.session.failed")
                || event.contains("gateway.session.rejected")
                || event.contains("gateway.wake.tick.failed")
                || (event.contains("broker.decision") && event.contains("gateway-actions"))
        })
        .collect()
}

fn assert_space_read(audit: &Audit, capability: &str, trigger: &str, root: &str) {
    let decisions = audit.capture.events_where(
        "dekopon_broker",
        &[
            ("audit.event", "broker.decision"),
            ("capability.id", capability),
            ("decision.point", "invocation"),
            ("turn.started_by", trigger),
        ],
    );
    let decisions = decisions
        .into_iter()
        .filter(|decision| {
            trigger != "probe"
                || decision.field("subject") == Some("drn:fauxlack:channel:acme:cteam")
        })
        .collect::<Vec<_>>();
    assert!(!decisions.is_empty(), "space {trigger} read observed");
    for decision in decisions {
        assert_eq!(decision.field("principal"), Some("team"));
        assert_eq!(decision.field("principal.kind"), Some("space"));
        assert_eq!(decision.field("space.id"), Some("team"));
        assert_eq!(decision.field("participant.handle"), None);
        assert_eq!(decision.field("asker.allowed"), None);
        assert_eq!(decision.field("conversation.thread"), Some(root));
        assert_eq!(decision.field("decision.allowed"), Some("true"));
    }
}

async fn wait_digest(audit: &Audit, operation: &str, previous: usize) {
    tokio::time::timeout(WAIT, async {
        loop {
            if audit
                .capture
                .events_where(
                    "dekopon_gatewayd",
                    &[
                        ("audit.event", "gateway.admission"),
                        ("digest.operation", operation),
                    ],
                )
                .len()
                > previous
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("digest lifecycle observed");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_digest_stores_space_ownership_and_fires_in_its_thread_with_no_person_grants() {
    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let issue = json!([{"number":17,"title":"Unowned issue","state":"open","assignees":[],"created_at":"2026-10-01T00:00:00Z","updated_at":"2026-10-01T00:00:00Z"}]);
    let api = LoopbackServer::sequence([
        response(issue.clone()),
        response(issue.clone()),
        response(issue),
    ]);
    let script = "gh issue list -R acme/widget --json number,title";
    let fixture = boot_digests(
        &chat,
        temporary(),
        vec![
            bash_tool_call("create", &request("digest", script)),
            final_answer("Digest set."),
        ],
        vec![],
        Some(api.url()),
    )
    .await;
    let root = chat
        .server("acme")
        .user("ualice")
        .post("cteam", "<@udekopon> post a daily digest here")
        .await
        .unwrap();
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Digest set."
    );
    let baseline = audit.capture.events_where(
        "dekopon_broker",
        &[
            ("capability.id", "gh.issue.list"),
            ("decision.point", "invocation"),
            ("turn.started_by", "probe"),
            ("principal", "alice"),
        ],
    );
    assert_eq!(baseline.len(), 1);
    assert_eq!(baseline[0].field("space.id"), Some("team"));
    assert_eq!(baseline[0].field("asker.allowed"), Some("true"));
    assert_eq!(baseline[0].field("space.allowed"), Some("true"));
    let directory = fixture.shutdown().await;
    let mut rows = stored(directory.path());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["kind"]["type"], "digest");
    assert_eq!(
        rows[0]["anchor"]["subject"],
        "drn:fauxlack:channel:acme:cteam"
    );
    assert_eq!(rows[0]["anchor"]["conversation"]["thread"], root.id());
    assert_eq!(rows[0]["kind"]["everyMs"], DAY * 1000);
    assert_eq!(
        rows[0]["kind"]["untilMs"].as_u64().unwrap() - rows[0]["nextAtMs"].as_u64().unwrap(),
        DAY * 1000
    );
    due(&mut rows[0]);
    let fixture = boot_digests(
        &chat,
        directory,
        vec![
            bash_tool_call("read", script),
            final_answer("Unowned issue #17 waits for an owner; octocat can help."),
        ],
        rows,
        Some(api.url()),
    )
    .await;
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(8),
            root.thread().next_from("udekopon", WAIT)
        )
        .await
        .unwrap_or_else(|_| panic!("missing digest delivery: {:?}", wake_diagnostics(&audit)))
        .text,
        "Unowned issue #17 waits for an owner; octocat can help."
    );
    assert_space_read(&audit, "gh.issue.list", "probe", root.id());
    assert_eq!(
        root.thread().transcript().authors(),
        ["ualice", "udekopon", "udekopon"]
    );
    let directory = fixture.shutdown().await;
    assert_eq!(
        stored(directory.path()).len(),
        1,
        "a digest survives a fire"
    );
    let calls = api.recorded();
    assert_eq!(calls.len(), 3);
    for call in calls {
        let call = String::from_utf8(call).unwrap();
        assert_eq!(
            call.lines().next(),
            Some("GET /api/v3/repos/acme/widget/issues?state=open&page=1&per_page=100 HTTP/1.1")
        );
        assert!(
            !call
                .lines()
                .any(|line| line.to_ascii_lowercase().starts_with("authorization:"))
        );
    }
    api.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn channel_schedule_and_watch_wakes_run_as_space_while_dm_wakes_remain_personal() {
    let audit = Audit::exclusive().await;
    let script = "probe upper --text waiting | jq -r .text";
    for (action, container) in [
        ("schedule", "cteam"),
        ("watch", "cteam"),
        ("schedule", "dalice"),
        ("watch", "dalice"),
    ] {
        let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
        let before = audit
            .capture
            .events_where(
                "dekopon_broker",
                &[
                    ("capability.id", "cli-probe.upper"),
                    ("turn.started_by", "wake"),
                    ("principal", "alice"),
                ],
            )
            .len();
        let mut responses = vec![bash_tool_call("create", &request(action, script))];
        if container == "dalice" {
            responses.push(bash_tool_call("personal-list", "wake list"));
        }
        responses.push(final_answer("Set."));
        let fixture = boot_digests(&chat, temporary(), responses, vec![], None).await;
        let root = chat
            .server("acme")
            .user("ualice")
            .post(container, "<@udekopon> remind this conversation")
            .await
            .unwrap();
        assert_eq!(
            root.thread().next_from("udekopon", WAIT).await.text,
            "Set.",
            "{action} in {container}: {:?}",
            wake_diagnostics(&audit)
        );
        let personal = (container != "cteam").then(|| fixture.tool_result("personal-list"));
        let directory = fixture.shutdown().await;
        let mut rows = stored(directory.path());
        if container == "cteam" {
            assert_eq!(
                rows[0]["anchor"]["subject"],
                "drn:fauxlack:channel:acme:cteam"
            );
        } else {
            assert_eq!(
                rows[0]["anchor"]["subject"],
                "drn:fauxlack:user:acme:ualice"
            );
            assert!(personal.unwrap().contains("wake 1:"));
        }
        due(&mut rows[0]);
        let fixture = boot_digests(
            &chat,
            directory,
            vec![
                bash_tool_call("read", "probe upper --text fresh | jq -r .text"),
                final_answer("Fresh."),
            ],
            rows,
            None,
        )
        .await;
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(8),
                root.thread().next_from("udekopon", WAIT)
            )
            .await
            .unwrap_or_else(|_| panic!(
                "missing {action} delivery in {container}: {:?}",
                wake_diagnostics(&audit)
            ))
            .text,
            "Fresh."
        );
        if container == "cteam" {
            assert_space_read(&audit, "cli-probe.upper", "wake", root.id());
        } else {
            let decisions = audit.capture.events_where(
                "dekopon_broker",
                &[
                    ("capability.id", "cli-probe.upper"),
                    ("turn.started_by", "wake"),
                    ("principal", "alice"),
                ],
            );
            assert_eq!(decisions.len(), before + 1);
            assert_eq!(
                decisions.last().unwrap().field("principal.kind"),
                Some("person")
            );
            assert_eq!(decisions.last().unwrap().field("space.id"), None);
        }
        let directory = fixture.shutdown().await;
        assert!(
            stored(directory.path()).is_empty(),
            "ordinary watches retire on fire"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_reminders_jobs_run_and_a_late_one_returns_in_a_turn_that_runs_commands() {
    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let create = bash_tool_call("create", &request("schedule", ""));
    let fixture = boot_digests(
        &chat,
        temporary(),
        vec![create, final_answer("Set.")],
        vec![],
        None,
    )
    .await;
    let root = chat
        .server("acme")
        .user("ualice")
        .post("cteam", "<@udekopon> remind this channel")
        .await
        .unwrap();
    assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, "Set.");
    let directory = fixture.shutdown().await;
    let mut rows = stored(directory.path());
    due(&mut rows[0]);
    let read = |text: &str| format!("probe upper --text {text} | jq -r .text");
    let fixture = boot_digests(
        &chat,
        directory,
        vec![
            bash_tool_call(
                "jobs",
                &format!("{} & wait; {{ sleep 2; {}; }} &", read("now"), read("late")),
            ),
            final_answer("Reminded."),
            bash_tool_call("after", &read("after")),
            final_answer("Late job read."),
        ],
        rows,
        None,
    )
    .await;
    for text in ["Reminded.", "Late job read."] {
        assert_eq!(
            root.thread().next_from("udekopon", WAIT).await.text,
            text,
            "{:?}",
            wake_diagnostics(&audit)
        );
    }
    let jobs = fixture.tool_result("jobs");
    assert!(jobs.contains("NOW"), "{jobs}");
    let after = fixture.tool_result("after");
    assert!(after.contains("AFTER"), "{after}");
    assert!(
        fixture
            .model_prompts
            .lock()
            .iter()
            .any(|prompt| prompt.to_string().contains("LATE"))
    );
    assert_space_read(&audit, "cli-probe.upper", "job", root.id());
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn another_mapped_participant_manages_all_channel_wake_actions_but_other_channels_and_dms_cannot()
 {
    let audit = Audit::exclusive().await;
    let manifest = include_str!("team.yaml").replace(
        "members: [ualice, ubob]",
        "members: [ualice, ubob, udekopon]",
    );
    let chat = Fauxlack::from_manifest(&manifest).unwrap();
    let script = "probe upper --text waiting | jq -r .text";
    let mut responses = Vec::new();
    for action in ["schedule", "watch", "digest"] {
        responses.push(bash_tool_call(action, &request(action, script)));
    }
    responses.push(final_answer("Three set."));
    let mut cancels = bash_tool_call("cancel-schedule", "wake cancel 1");
    for (id, call) in [(2, "cancel-watch"), (3, "cancel-digest")] {
        let next = bash_tool_call(call, &format!("wake cancel {id}"));
        cancels["choices"][0]["message"]["tool_calls"]
            .as_array_mut()
            .unwrap()
            .extend(
                next["choices"][0]["message"]["tool_calls"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .cloned(),
            );
    }
    responses.extend([
        bash_tool_call("outside-list", "wake list"),
        bash_tool_call("outside-cancel", "wake cancel 1"),
        final_answer("Outside."),
        bash_tool_call("dm-list", "wake list"),
        bash_tool_call("dm-cancel", "wake cancel 2"),
        final_answer("Private."),
        bash_tool_call("bob-list", "wake list"),
        cancels,
        final_answer("Cancelled."),
    ]);
    let fixture = boot_with(
        temporary(),
        responses,
        "plain",
        false,
        &Timing {
            fauxlack: Some(chat.clone()),
            fauxlack_servers: vec!["acme".into()],
            wakes: Some(vec![]),
            // Each of the four turns can still hold its session permit after its reply is visible.
            max_concurrent_sessions: Some(4),
            ..Timing::default()
        },
    )
    .await;
    let server = chat.server("acme");
    let root = server
        .user("ualice")
        .post("cteam", "<@udekopon> set wakes")
        .await
        .unwrap();
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Three set."
    );
    let outside = server
        .user("ualice")
        .post("crandom", "<@udekopon> list and cancel")
        .await
        .unwrap();
    assert_eq!(
        outside.thread().next_from("udekopon", WAIT).await.text,
        "Outside."
    );
    assert_eq!(
        fixture.tool_result("outside-list"),
        "No pending wakes.\n\nReminders set in other chats aren't listed here.\n[exit code: 0]"
    );
    assert_eq!(
        fixture.tool_result("outside-cancel"),
        "Not done: no pending wake has that id in this scope\nSee wake --help.\n[exit code: 1]"
    );
    let dm = server
        .user("ualice")
        .post("dalice", "list and cancel")
        .await
        .unwrap();
    assert_eq!(
        dm.thread().next_from("udekopon", WAIT).await.text,
        "Private."
    );
    assert_eq!(
        fixture.tool_result("dm-list"),
        "No pending wakes.\n[exit code: 0]"
    );
    assert_eq!(
        fixture.tool_result("dm-cancel"),
        "Not done: no pending wake has that id in this scope\nSee wake --help.\n[exit code: 1]"
    );
    let bob = server
        .user("ubob")
        .post("cteam", "<@udekopon> list and cancel")
        .await
        .unwrap();
    assert_eq!(
        bob.thread().next_from("udekopon", WAIT).await.text,
        "Cancelled."
    );
    assert!(fixture.tool_result("bob-list").contains("wake 1:"));
    assert!(fixture.tool_result("bob-list").contains("wake 2:"));
    assert!(fixture.tool_result("bob-list").contains("wake 3:"));
    assert_eq!(
        audit
            .capture
            .events_where(
                "dekopon_agent",
                &[
                    ("audit.event", "agent.wake.refused"),
                    ("reason", "not-found")
                ]
            )
            .len(),
        2
    );
    assert_eq!(
        audit
            .capture
            .events_where("dekopon_gatewayd", &[("digest.operation", "cancelled")])
            .len(),
        1
    );
    let directory = fixture.shutdown().await;
    assert!(stored(directory.path()).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_digest_in_a_dm_and_a_second_digest_in_one_space_are_refused_before_persistence() {
    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let call = request("digest", "probe upper --text waiting | jq -r .text");
    let fixture = boot_with(
        temporary(),
        vec![
            bash_tool_call("dm", &call),
            final_answer("Channel required."),
            bash_tool_call("first", &call),
            final_answer("Set."),
            bash_tool_call("second", &call),
            final_answer("Already set."),
        ],
        "plain",
        false,
        &Timing {
            fauxlack: Some(chat.clone()),
            fauxlack_servers: vec!["acme".into()],
            wakes: Some(vec![]),
            max_concurrent_sessions: Some(3),
            ..Timing::default()
        },
    )
    .await;
    let server = chat.server("acme");
    let dm = server
        .user("ualice")
        .post("dalice", "post a daily digest here")
        .await
        .unwrap();
    assert_eq!(
        dm.thread().next_from("udekopon", WAIT).await.text,
        "Channel required."
    );
    for (user, answer) in [("ualice", "Set."), ("ubob", "Already set.")] {
        let root = server
            .user(user)
            .post("cteam", "<@udekopon> post a daily digest here")
            .await
            .unwrap();
        assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, answer);
    }
    for reason in ["mapped-channel-required", "digest-exists"] {
        assert_eq!(
            audit
                .capture
                .events_where(
                    "dekopon_agent",
                    &[("audit.event", "agent.wake.refused"), ("reason", reason)]
                )
                .len(),
            1
        );
    }
    let directory = fixture.shutdown().await;
    assert_eq!(stored(directory.path()).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn unchanged_and_empty_digest_probes_start_no_model_turn_and_post_nothing() {
    let audit = Audit::exclusive().await;
    for case in ["unchanged", "empty"] {
        let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
        let script = if case == "empty" {
            "probe upper --text read | jq -r '\"\"'"
        } else {
            "probe upper --text waiting | jq -r .text"
        };
        let fixture = boot_digests(
            &chat,
            temporary(),
            vec![
                bash_tool_call("create", &request("digest", script)),
                final_answer("Set."),
            ],
            vec![],
            None,
        )
        .await;
        let root = chat
            .server("acme")
            .user("ualice")
            .post("cteam", "<@udekopon> daily digest")
            .await
            .unwrap();
        assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, "Set.");
        let directory = fixture.shutdown().await;
        let mut rows = stored(directory.path());
        rows[0]["nextAtMs"] = json!(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
        );
        let operation = "declined";
        let previous = audit
            .capture
            .events_where("dekopon_gatewayd", &[("digest.operation", operation)])
            .len();
        let fixture = boot_digests(&chat, directory, vec![], rows, None).await;
        wait_digest(&audit, operation, previous).await;
        assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 0);
        let directory = fixture.shutdown().await;
        assert_eq!(stored(directory.path()).len(), 1);
        assert_eq!(root.thread().transcript().authors(), ["ualice", "udekopon"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_digest_whose_channel_got_another_agent_says_so_once_and_starts_no_model_turn() {
    let _audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let call = request("digest", "probe upper --text waiting | jq -r .text");
    let fixture = boot_digests(
        &chat,
        temporary(),
        vec![bash_tool_call("create", &call), final_answer("Set.")],
        vec![],
        None,
    )
    .await;
    let root = chat
        .server("acme")
        .user("ualice")
        .post("cteam", "<@udekopon> daily digest")
        .await
        .unwrap();
    assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, "Set.");
    let directory = fixture.shutdown().await;
    let mut rows = stored(directory.path());
    rows[0]["anchor"]["agent"] = json!("earlier-agent");
    let fixture = boot_digests(&chat, directory, vec![], rows, None).await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "This daily digest has ended because this chat got another agent: Waiting on octocat"
    );
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 0);
    let directory = fixture.shutdown().await;
    assert!(stored(directory.path()).is_empty());
    assert_eq!(
        root.thread().transcript().authors(),
        ["ualice", "udekopon", "udekopon"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unattended_digest_cannot_cancel_itself_and_renew_its_fixed_horizon() {
    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let call = request("digest", "probe upper --text waiting | jq -r .text");
    let fixture = boot_digests(
        &chat,
        temporary(),
        vec![bash_tool_call("create", &call), final_answer("Set.")],
        vec![],
        None,
    )
    .await;
    let root = chat
        .server("acme")
        .user("ualice")
        .post("cteam", "<@udekopon> daily digest")
        .await
        .unwrap();
    assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, "Set.");
    let directory = fixture.shutdown().await;
    let mut rows = stored(directory.path());
    let expiry = rows[0]["kind"]["untilMs"].clone();
    due(&mut rows[0]);
    let fixture = boot_digests(
        &chat,
        directory,
        vec![
            bash_tool_call("cancel-self", "wake cancel 1"),
            bash_tool_call("renew-self", &call),
            final_answer("The horizon remains fixed."),
        ],
        rows,
        None,
    )
    .await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "The horizon remains fixed."
    );
    for (call, capability) in [
        ("cancel-self", "cancel-wake"),
        ("renew-self", "schedule-digest"),
    ] {
        assert_eq!(
            fixture.tool_result(call),
            format!(
                "Not authorized: gateway-actions.{capability}. Report this in your reply.\n[exit code: 126]"
            )
        );
    }
    assert_eq!(
        audit
            .capture
            .events_where(
                "dekopon_agent",
                &[
                    ("audit.event", "agent.wake.refused"),
                    ("reason", "not-authorized")
                ]
            )
            .len(),
        2
    );
    let directory = fixture.shutdown().await;
    let rows = stored(directory.path());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["kind"]["untilMs"], expiry);
}

#[derive(Clone, Copy, Debug)]
enum QueuedDigestReload {
    WakesDisabled,
    AgentChanged,
}

async fn wait_gateway_fields(audit: &Audit, fields: &[(&str, &str)]) {
    tokio::time::timeout(WAIT, async {
        while audit
            .capture
            .events_where("dekopon_gatewayd", fields)
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the gateway recorded the structured event");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queued_digest_is_dropped_when_a_reload_disables_wakes_or_changes_its_agent() {
    for change in [
        QueuedDigestReload::WakesDisabled,
        QueuedDigestReload::AgentChanged,
    ] {
        let audit = Audit::exclusive().await;
        let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
        let fixture = boot_digests(
            &chat,
            temporary(),
            vec![
                bash_tool_call(
                    "create",
                    &request("digest", "probe upper --text waiting | jq -r .text"),
                ),
                final_answer("Set."),
            ],
            vec![],
            None,
        )
        .await;
        let alice = chat.server("acme").user("ualice");
        let root = alice
            .post("cteam", "<@udekopon> daily digest")
            .await
            .unwrap();
        assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, "Set.");
        let directory = fixture.shutdown().await;
        let mut rows = stored(directory.path());
        due(&mut rows[0]);
        rows[0]["nextAtMs"] = json!(rows[0]["nextAtMs"].as_u64().unwrap() + 5_000);
        let hold = ModelHold::new();
        let fixture = boot_with(
            directory,
            vec![
                final_answer("Participant finished."),
                final_answer("Unexpected digest."),
            ],
            "plain",
            false,
            &Timing {
                fauxlack: Some(chat.clone()),
                fauxlack_servers: vec!["acme".into()],
                wakes: Some(rows),
                model_hold: Some(hold.clone()),
                ..Timing::default()
            },
        )
        .await;
        alice
            .reply(&root, "<@udekopon> hold this participant turn")
            .await
            .unwrap();
        hold.wait_until_entered().await;
        wait_gateway_fields(
            &audit,
            &[
                ("audit.event", "gateway.admission"),
                ("admission.trigger", "digest"),
                ("outcome", "queued"),
            ],
        )
        .await;
        let path = fixture.directory.path().join("dekopon-gatewayd.json");
        let mut config: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        match change {
            QueuedDigestReload::WakesDisabled => {
                let policies = fixture.directory.path().join("policies.cedar");
                let mut text = fs::read_to_string(&policies).unwrap();
                text.push_str(
                    r#"
@id("revoke-wake-delivery")
forbid(principal, action == Dekopon::Action::"gateway-actions.deliver-wake", resource);"#,
                );
                write_owner_only(&policies, text.as_bytes());
            }
            QueuedDigestReload::AgentChanged => {
                let agent = "replacement-agent";
                write_owner_only(
                    &fixture.directory.path().join("dekopon.yaml"),
                    catalog_text().replace(AGENT, agent).as_bytes(),
                );
                let policies = fixture.directory.path().join("policies.cedar");
                write_owner_only(
                    &policies,
                    fs::read_to_string(&policies)
                        .unwrap()
                        .replace(AGENT, agent)
                        .as_bytes(),
                );
                for route in config["routes"].as_array_mut().unwrap() {
                    route["agent"] = json!(agent);
                }
            }
        }
        write_owner_only(&path, &serde_json::to_vec(&config).unwrap());
        wait_gateway_fields(&audit, &[("event", "gateway_reload_applied")]).await;
        let model_requests = Arc::clone(&fixture.model_requests);
        hold.release();
        fixture.shutdown().await;
        assert_eq!(model_requests.load(Ordering::SeqCst), 1, "{change:?}");
        assert_eq!(
            root.thread().transcript().authors(),
            ["ualice", "udekopon", "ualice", "udekopon"],
            "{change:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fired_digest_cannot_write_and_can_decline_after_reads() {
    use dekopon_broker_protocol::{
        Attestation, BrokerClient, ChatScopeClaim, InvocationOutcome, InvocationRequest,
        TraceParent, Trigger,
    };

    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let script = "probe upper --text waiting | jq -r .text";
    let fixture = boot_digests(
        &chat,
        temporary(),
        vec![
            bash_tool_call("create", &request("digest", script)),
            final_answer("Set."),
        ],
        vec![],
        None,
    )
    .await;
    let root = chat
        .server("acme")
        .user("ualice")
        .post("cteam", "<@udekopon> daily digest")
        .await
        .unwrap();
    assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, "Set.");
    let directory = fixture.shutdown().await;
    let mut rows = stored(directory.path());
    due(&mut rows[0]);
    let anchor = rows[0]["anchor"].clone();
    let fixture = boot_digests(
        &chat,
        directory,
        vec![
            bash_tool_call(
                "read",
                &format!("{script} & {{ httpprobe purge --uri https://example.test/; echo write=$?; }} & wait"),
            ),
            meta("quiet", "decline_chat_reply", json!({})),
        ],
        rows,
        None,
    )
    .await;
    wait_event(&audit, "agent.reply.declined").await;
    assert_space_read(&audit, "cli-probe.upper", "probe", root.id());
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 2);
    let jobs = fixture.tool_result("read");
    assert!(jobs.contains("WAITING"), "{jobs}");
    assert!(
        jobs.contains("write=") && !jobs.contains("write=0"),
        "{jobs}"
    );
    let reads = audit.capture.events_where(
        "dekopon_broker",
        &[
            ("capability.id", "cli-probe.upper"),
            ("decision.point", "invocation"),
            ("principal", "team"),
            ("decision.allowed", "true"),
        ],
    );
    assert_eq!(
        reads.len(),
        2,
        "the scheduled probe and fired digest each read"
    );
    let fired_read = reads.last().expect("the fired digest read succeeded");
    let trigger: Trigger =
        serde_json::from_value(json!(fired_read.field("turn.started_by").unwrap())).unwrap();
    let claim = Attestation::for_chat(
        serde_json::from_value(json!([anchor["subject"]])).unwrap(),
        serde_json::from_value(anchor["agent"].clone()).unwrap(),
        ChatScopeClaim {
            level: None,
            transport: serde_json::from_value(anchor["transport"].clone()).unwrap(),
            kind: serde_json::from_value(anchor["kind"].clone()).unwrap(),
            conversation: serde_json::from_value(anchor["conversation"].clone()).unwrap(),
            trigger,
            delivery: None,
            participant: None,
            github: None,
        },
    );
    let client = BrokerClient::new(
        fixture.directory.path().join("broker.sock"),
        dekopon_brokerd::current_uid(),
        Default::default(),
    )
    .unwrap();
    let mut ordinary = claim.clone();
    ordinary.scope.as_mut().unwrap().trigger = Trigger::Wake;
    let surface = client.session_surface(Some(ordinary)).await.unwrap();
    assert!(
        surface
            .capabilities
            .iter()
            .any(|entry| entry.capability.id.as_str() == "http-probe.purge")
    );
    // Invoke the fired scope directly so surface filtering cannot substitute for the broker ceiling.
    let refused = client
        .invoke(
            Some(claim),
            InvocationRequest {
                id: "digest-write-ceiling".parse().unwrap(),
                capability: "http-probe.purge".parse().unwrap(),
                trace_parent: TraceParent::new([1; 16], [2; 8], 1).unwrap(),
                input: json!({}),
                secret_use: None,
            },
            Default::default(),
            async |_| panic!("a refused write cannot run a provider upcall"),
        )
        .await
        .unwrap();
    assert_eq!(refused.result.outcome, InvocationOutcome::Denied);
    assert_eq!(refused.result.error.as_deref(), Some("probe-write"));
    assert_eq!(trigger, Trigger::Probe);
    assert_eq!(root.thread().transcript().authors(), ["ualice", "udekopon"]);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_repeat_baselines_as_the_space_and_a_reminder_needs_no_script() {
    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let fixture = boot_digests(
        &chat,
        temporary(),
        vec![
            bash_tool_call(
                "check",
                "wake every 10m 'check builds' --script 'probe upper --text waiting | jq -r .text'",
            ),
            bash_tool_call("reminder", "wake every 15m stretch"),
            bash_tool_call("pending", "wake list"),
            final_answer("Set."),
        ],
        vec![],
        None,
    )
    .await;
    let root = chat
        .server("acme")
        .user("ualice")
        .post("cteam", "<@udekopon> check builds and remind us to stretch")
        .await
        .unwrap();
    assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, "Set.");
    assert_space_read(&audit, "cli-probe.upper", "probe", root.id());
    let pending = fixture.tool_result("pending");
    assert!(
        pending.contains(
            "check builds\nrepeats every 600 seconds until cancelled\nlast output:\nWAITING"
        ),
        "{pending}"
    );
    assert!(
        pending.contains("stretch\nrepeats every 900 seconds until cancelled"),
        "{pending}"
    );
    let directory = fixture.shutdown().await;
    let rows = stored(directory.path());
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter()
            .all(|row| row["anchor"]["subject"] == "drn:fauxlack:channel:acme:cteam")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_that_prints_too_much_gets_one_note_and_a_normal_digest_the_next_day() {
    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let issues = |title: &str, count: u32| {
        response(json!((1..=count).map(|number| json!({"number":number,"title":title,"state":"open","assignees":[],"created_at":"2026-10-01T00:00:00Z","updated_at":"2026-10-01T00:00:00Z"})).collect::<Vec<_>>()))
    };
    let api = LoopbackServer::sequence([
        issues("Quiet day", 1),
        issues(&"Busy day ".repeat(25), 50),
        issues("Next day", 1),
    ]);
    let script = "gh issue list -R acme/widget --limit 50 --json number,title";
    let fixture = boot_digests(
        &chat,
        temporary(),
        vec![
            bash_tool_call("create", &request("digest", script)),
            final_answer("Set."),
        ],
        vec![],
        Some(api.url()),
    )
    .await;
    let root = chat
        .server("acme")
        .user("ualice")
        .post("cteam", "<@udekopon> daily digest")
        .await
        .unwrap();
    assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, "Set.");
    let mut directory = fixture.shutdown().await;
    let expiry = stored(directory.path())[0]["kind"]["untilMs"].clone();
    for (heading, report, reply) in [
        (
            "[gateway: daily space digest check failed]",
            "the probe printed more than 8192 bytes",
            "Today's check failed: it printed too much.",
        ),
        (
            "[gateway: daily space digest]",
            "Next day",
            "Issue #1 waits for an owner.",
        ),
    ] {
        let mut rows = stored(directory.path());
        due(&mut rows[0]);
        let fixture = boot_digests(
            &chat,
            directory,
            vec![final_answer(reply)],
            rows,
            Some(api.url()),
        )
        .await;
        let posted = tokio::time::timeout(
            Duration::from_secs(8),
            root.thread().next_from("udekopon", WAIT),
        )
        .await
        .unwrap_or_else(|_| panic!("missing {reply}: {:?}", wake_diagnostics(&audit)));
        assert_eq!(posted.text, reply);
        let prompt = format!("{:?}", fixture.prompt(0));
        assert!(
            prompt.contains(heading) && prompt.contains(report),
            "{prompt}"
        );
        directory = fixture.shutdown().await;
        let rows = stored(directory.path());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["kind"]["untilMs"], expiry);
    }
    assert_eq!(
        root.thread().transcript().authors(),
        ["ualice", "udekopon", "udekopon", "udekopon"]
    );
    let calls = api.recorded();
    assert_eq!(calls.len(), 3);
    for call in calls {
        let call = String::from_utf8(call).unwrap();
        assert!(
            call.starts_with("GET /api/v3/repos/acme/widget/issues?"),
            "{call}"
        );
        assert!(!call.to_ascii_lowercase().contains("\r\nauthorization:"));
    }
    api.join();
}
