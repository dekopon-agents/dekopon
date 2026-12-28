use super::*;
use dekopon_gatewayd::fauxlack::{Fauxlack, Posted};
use hmac::{Hmac, KeyInit as _, Mac as _};
use sha2::Sha256;
use std::{
    net::SocketAddr,
    time::{SystemTime, UNIX_EPOCH},
};

const WAIT: Duration = Duration::from_secs(30);
const COMMIT: &str = "1e7fa203d002b632f0ca1c26f2af23d1abf2f851";
const UNFINISHED_RUN: &str = include_str!(
    "../fixtures/typed-events-deliveries/3850554797256089600-workflow_run-in_progress.json"
);
const MERGED: &str = include_str!(
    "../fixtures/typed-events-deliveries/3850554649260081152-pull_request-closed.json"
);

pub(super) struct Settings {
    address: SocketAddr,
    rows: Option<Vec<Value>>,
    pub(super) subscribe: &'static str,
    pub(super) deliver: &'static str,
    pub(super) policy: &'static str,
}

impl Settings {
    fn new(rows: Vec<Value>) -> Self {
        Self {
            rows: Some(rows),
            ..Self::resumed()
        }
    }

    fn resumed() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        Self {
            address: listener.local_addr().unwrap(),
            rows: None,
            subscribe: "true",
            deliver: "true",
            policy: "",
        }
    }

    pub(super) fn configure_gateway(&self, directory: &Path, config: &mut Value) {
        config["broker"]["connectWindowMs"] = json!(250);
        match &self.rows {
            Some(rows) => configure_wakes(directory, rows, config),
            None => configure_store(directory, config),
        }
        config["transports"].as_array_mut().unwrap().push(
            json!({"name":"github","kind":"githubWebhook","bind":self.address,"secretEnv":"PATH"}),
        );
        config["routes"].as_array_mut().unwrap().push(json!({"transport":"github","agent":"triage","githubEvents":["workflow_run"],"conversation":{"kind":["channel"],"container":"acme","ids":["acme.widget","acme.other"]},"memory":{"mode":"oneShot"}}));
    }
}

pub(super) fn with_route_agent(catalog: String) -> String {
    let triage = catalog.replace(&format!("name: {AGENT}"), "name: triage");
    format!("{catalog}---\n{triage}")
}

fn millis_from_now(ahead: Duration) -> u64 {
    let at = (SystemTime::now() + ahead)
        .duration_since(UNIX_EPOCH)
        .unwrap();
    u64::try_from(at.as_millis()).unwrap()
}

fn subscription(root: &str, number: u64) -> Value {
    let expires = millis_from_now(Duration::from_secs(14 * 24 * 60 * 60));
    json!({"id":1,"anchor":{"transport":"acme-chat","kind":"fauxlack","subject":"drn:fauxlack:channel:acme:cteam","conversation":{"kind":"thread","container":"acme","id":"cteam","thread":root},"reply":{"kind":"fauxlack","server":"acme","container":"cteam","thread":root,"asked":root},"agent":AGENT},"note":"say how it went","nextAtMs":expires,"kind":{"type":"subscription","target":{"repository":"acme/widget","number":number}}})
}

async fn boot_subscriptions(
    chat: &Fauxlack,
    directory: tempfile::TempDir,
    responses: Vec<Value>,
    settings: Settings,
    timing: Timing,
) -> Fixture {
    let address = settings.address;
    let fixture = boot_with(
        directory,
        responses,
        "plain",
        true,
        &Timing {
            fauxlack: Some(chat.clone()),
            fauxlack_servers: vec!["acme".into()],
            subscriptions: Some(settings),
            ..timing
        },
    )
    .await;
    tokio::time::timeout(WAIT, async {
        loop {
            match tokio::net::TcpStream::connect(address).await {
                Ok(socket) => {
                    drop(socket);
                    break;
                }
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Err(error) => panic!("webhook readiness: {error}"),
            }
        }
    })
    .await
    .expect("subscription webhook listener starts");
    fixture
}

async fn anchored(chat: &Fauxlack) -> Posted {
    chat.server("acme")
        .user("ualice")
        .post("cteam", "Review anchor")
        .await
        .unwrap()
}

pub(super) fn stored(directory: &Path) -> Vec<Value> {
    stored_wakes(directory)
}

pub(super) fn meta(id: &str, name: &str, arguments: Value) -> Value {
    json!({"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":id,"type":"function","function":{"name":name,"arguments":arguments.to_string()}}]}}]})
}

fn finished(run: u64, number: u64, conclusion: &str) -> Value {
    let mut delivery: Value = serde_json::from_str(UNFINISHED_RUN).unwrap();
    let mut body = delivery["body"].take();
    set_repository(&mut body, "widget");
    body["action"] = json!("completed");
    let recorded = &mut body["workflow_run"];
    recorded["status"] = json!("completed");
    recorded["conclusion"] = json!(conclusion);
    recorded["id"] = json!(run);
    recorded["run_number"] = json!(run);
    recorded["pull_requests"][0]["number"] = json!(number);
    body
}

fn merged() -> Value {
    let mut delivery: Value = serde_json::from_str(MERGED).unwrap();
    let mut body = delivery["body"].take();
    set_repository(&mut body, "widget");
    body
}

fn set_repository(body: &mut Value, repo: &str) {
    body["repository"]["owner"]["login"] = json!("acme");
    body["repository"]["name"] = json!(repo);
    body["repository"]["full_name"] = json!(format!("acme/{repo}"));
}

async fn deliver(address: SocketAddr, event: &str, body: Value, delivery: &str) {
    let body = body.to_string();
    let mut mac =
        Hmac::<Sha256>::new_from_slice(std::env::var("PATH").unwrap().as_bytes()).unwrap();
    mac.update(body.as_bytes());
    let signature = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let response = reqwest::Client::new()
        .post(format!("http://{address}/webhooks/github"))
        .header("x-github-event", event)
        .header("x-github-delivery", delivery)
        .header("x-hub-signature-256", format!("sha256={signature}"))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
}

pub(super) fn response(body: Value) -> Vec<u8> {
    let body = body.to_string();
    format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).into_bytes()
}

pub(super) async fn wait_event(audit: &Audit, event: &str) {
    tokio::time::timeout(WAIT, async {
        while audit
            .capture
            .events_where("dekopon_agent", &[("audit.event", event)])
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the scripted turn completes");
}

fn text_of(fixture: &Fixture, request: usize) -> String {
    fixture
        .prompt(request)
        .into_iter()
        .map(|(role, content)| format!("{role}: {content}\n"))
        .collect()
}

async fn a_finished_run_wakes(conclusion: &str, channel: &str, restarted: bool) {
    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let setting_up = vec![
        bash_tool_call(
            "follow",
            "wake pr Acme/widget#780 'Say how the checks went.' --asked",
        ),
        final_answer("I will tell you."),
    ];
    let coming_back = vec![
        bash_tool_call("work", "probe upper --text looking"),
        final_answer("The checks are done."),
    ];
    let mut settings = Settings::new(Vec::new());
    if channel == "dalice" {
        settings.subscribe = WIDGET;
        settings.deliver = WIDGET;
    }
    let mut address = settings.address;
    let mut fixture = boot_subscriptions(
        &chat,
        temporary(),
        if restarted {
            setting_up
        } else {
            [setting_up, coming_back.clone()].concat()
        },
        settings,
        Timing::default(),
    )
    .await;
    let mention = if channel == "cteam" {
        "<@udekopon> "
    } else {
        ""
    };
    let asked = chat
        .server("acme")
        .user("ualice")
        .post(
            channel,
            &format!("{mention}Follow the checks on the importer fix"),
        )
        .await
        .unwrap();
    assert_eq!(
        asked.thread().next_from("udekopon", WAIT).await.text,
        "I will tell you."
    );
    assert_eq!(
        fixture.tool_result("follow"),
        "Following acme/widget#780 for 14days, or until it closes. `wake subscriptions cancel 1` stops it.\n\
         You'll wake here when GitHub reports a finished run on its current commit. A run that had already finished doesn't wake you, so look once now: gh pr checks 780 -R acme/widget\n\
         [exit code: 0]"
    );
    let mut woken = 2;
    if restarted {
        let directory = fixture.shutdown().await;
        settings = Settings::resumed();
        address = settings.address;
        fixture =
            boot_subscriptions(&chat, directory, coming_back, settings, Timing::default()).await;
        woken = 0;
    }
    deliver(
        address,
        "workflow_run",
        finished(1782, 780, conclusion),
        "finished",
    )
    .await;
    assert_eq!(
        asked.thread().next_from("udekopon", WAIT).await.text,
        "The checks are done."
    );
    let request = text_of(&fixture, woken);
    for held in [
        "Follow the checks on the importer fix",
        "Say how the checks went.",
        &format!("ci.yml #1782 finished: {conclusion} on commit {COMMIT}"),
    ] {
        assert!(request.contains(held), "{held}: {request}");
    }
    let decisions = audit.capture.events_where(
        "dekopon_broker",
        &[
            ("audit.event", "broker.decision"),
            ("capability.id", "cli-probe.upper"),
            ("decision.point", "invocation"),
        ],
    );
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].field("turn.started_by"), Some("wake"));
    assert_eq!(
        decisions[0].field("principal"),
        Some(if channel == "cteam" { "team" } else { "alice" })
    );
    let directory = fixture.shutdown().await;
    assert_eq!(stored(directory.path()).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_successful_run_wakes_the_conversation_that_follows_its_pull_request() {
    a_finished_run_wakes("success", "cteam", false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_run_wakes_the_conversation_that_follows_its_pull_request() {
    a_finished_run_wakes("failure", "cteam", false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_run_wakes_the_conversation_that_follows_its_pull_request() {
    a_finished_run_wakes("cancelled", "cteam", false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_finished_run_wakes_a_direct_message_as_the_person() {
    a_finished_run_wakes("failure", "dalice", false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_follow_set_before_a_restart_hears_a_run_that_finishes_after_it() {
    a_finished_run_wakes("success", "cteam", true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_new_run_on_the_followed_pull_requests_current_commit_wakes() {
    let _audit = Audit::unread().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let root = anchored(&chat).await;
    let settings = Settings::new(vec![subscription(root.id(), 780)]);
    let address = settings.address;
    let fixture = boot_subscriptions(
        &chat,
        temporary(),
        vec![final_answer("First."), final_answer("Last.")],
        settings,
        Timing {
            max_concurrent_sessions: Some(4),
            ..Timing::default()
        },
    )
    .await;
    deliver(address, "workflow_run", finished(1, 780, "failure"), "one").await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "First."
    );
    let mut elsewhere = finished(2, 780, "failure");
    set_repository(&mut elsewhere, "other");
    let mut superseded = finished(3, 780, "failure");
    superseded["workflow_run"]["pull_requests"][0]["head"]["sha"] = json!("a".repeat(40));
    for (delivery, body) in [
        ("another-pull-request", finished(4, 779, "failure")),
        ("another-repository", elsewhere),
        ("superseded-commit", superseded),
        ("one", finished(1, 780, "failure")),
        ("one-sent-again", finished(1, 780, "failure")),
    ] {
        deliver(address, "workflow_run", body, delivery).await;
    }
    deliver(address, "workflow_run", finished(5, 780, "success"), "five").await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Last."
    );
    let (_, request) = fixture.prompt(1).pop().unwrap();
    assert_eq!(request.matches("finished: ").count(), 1, "{request}");
    assert!(request.contains("ci.yml #5 finished: success"), "{request}");
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 2);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_that_finish_while_the_agent_is_busy_give_one_later_turn_with_both() {
    let _audit = Audit::unread().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let root = anchored(&chat).await;
    let settings = Settings::new(vec![subscription(root.id(), 780)]);
    let address = settings.address;
    let hold = ModelHold::new();
    let fixture = boot_subscriptions(
        &chat,
        temporary(),
        vec![final_answer("First."), final_answer("Both.")],
        settings,
        Timing {
            model_hold: Some(hold.clone()),
            ..Timing::default()
        },
    )
    .await;
    deliver(address, "workflow_run", finished(1, 780, "success"), "one").await;
    hold.wait_until_entered().await;
    deliver(address, "workflow_run", finished(2, 780, "failure"), "two").await;
    deliver(
        address,
        "workflow_run",
        finished(3, 780, "cancelled"),
        "three",
    )
    .await;
    hold.release();
    for reply in ["First.", "Both."] {
        assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, reply);
    }
    let request = text_of(&fixture, 1);
    for run in [
        "ci.yml #2 finished: failure",
        "ci.yml #3 finished: cancelled",
    ] {
        assert!(request.contains(run), "{request}");
    }
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_route_that_lists_only_workflow_runs_still_ends_the_follow_when_the_pull_request_closes()
{
    let _audit = Audit::unread().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let root = anchored(&chat).await;
    let mut settings = Settings::new(vec![subscription(root.id(), 781)]);
    settings.subscribe = r#"context has trigger && context.trigger == "message""#;
    let address = settings.address;
    let fixture = boot_subscriptions(
        &chat,
        temporary(),
        vec![final_answer("Passed."), final_answer("Merged.")],
        settings,
        Timing::default(),
    )
    .await;
    deliver(address, "workflow_run", finished(1, 781, "success"), "run").await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Passed."
    );
    deliver(address, "pull_request", merged(), "merged").await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Merged."
    );
    let request = text_of(&fixture, 1);
    assert!(
        request.contains("It was merged, so you no longer follow it."),
        "{request}"
    );
    deliver(address, "workflow_run", finished(2, 781, "success"), "late").await;
    let directory = fixture.shutdown().await;
    assert!(stored(directory.path()).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_follow_whose_time_runs_out_tells_the_agent_and_ends() {
    let _audit = Audit::unread().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let root = anchored(&chat).await;
    let mut row = subscription(root.id(), 780);
    row["nextAtMs"] = json!(millis_from_now(Duration::ZERO));
    let fixture = boot_subscriptions(
        &chat,
        temporary(),
        vec![final_answer("Time ran out.")],
        Settings::new(vec![row]),
        Timing::default(),
    )
    .await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Time ran out."
    );
    let request = text_of(&fixture, 0);
    assert!(
        request.contains("Time ran out, so you no longer follow it."),
        "{request}"
    );
    let directory = fixture.shutdown().await;
    assert!(stored(directory.path()).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channels_follow_is_listed_and_cancelled_by_anyone_there_and_not_from_a_dm() {
    let _audit = Audit::unread().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let server = chat.server("acme");
    let root = anchored(&chat).await;
    let settings = Settings::new(vec![subscription(root.id(), 780)]);
    let address = settings.address;
    let fixture = boot_subscriptions(
        &chat,
        temporary(),
        vec![
            bash_tool_call("list", "wake subscriptions"),
            final_answer("Listed."),
            bash_tool_call("dm-list", "wake subscriptions"),
            bash_tool_call("dm-cancel", "wake subscriptions cancel 1"),
            final_answer("Use the channel."),
            bash_tool_call("cancel", "wake subscriptions cancel 1"),
            final_answer("Cancelled."),
        ],
        settings,
        Timing {
            max_concurrent_sessions: Some(3),
            ..Timing::default()
        },
    )
    .await;
    for (user, channel, text, reply) in [
        ("ubob", "cteam", "<@udekopon> list them", "Listed."),
        ("ualice", "dalice", "list and cancel", "Use the channel."),
        ("ubob", "cteam", "<@udekopon> cancel 1", "Cancelled."),
    ] {
        let asked = server.user(user).post(channel, text).await.unwrap();
        assert_eq!(asked.thread().next_from("udekopon", WAIT).await.text, reply);
    }
    let listed = fixture.tool_result("list");
    assert!(
        listed.starts_with("subscription 1: acme/widget#780, expires in ")
            && listed.contains("\nnote: say how it went"),
        "{listed}"
    );
    assert_eq!(
        fixture.tool_result("dm-list"),
        "No pull requests followed.\n[exit code: 0]"
    );
    assert!(fixture.tool_result("dm-cancel").contains("[exit code: 1]"));
    assert_eq!(
        fixture.tool_result("cancel"),
        "Cancelled subscription 1.\n[exit code: 0]"
    );
    deliver(address, "workflow_run", finished(1, 780, "success"), "late").await;
    let requests = fixture.model_requests.load(Ordering::SeqCst);
    assert_eq!(requests, 7);
    assert_eq!(root.thread().transcript().authors(), ["ualice"]);
    let directory = fixture.shutdown().await;
    assert!(stored(directory.path()).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_a_channels_follow_started_lists_and_cancels_only_that_channels_follows() {
    let _audit = Audit::unread().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let root = anchored(&chat).await;
    let mut elsewhere = subscription(root.id(), 781);
    elsewhere["id"] = json!(2);
    elsewhere["anchor"]["subject"] = json!("drn:fauxlack:channel:acme:crandom");
    elsewhere["anchor"]["conversation"]["id"] = json!("crandom");
    elsewhere["anchor"]["reply"]["container"] = json!("crandom");
    let mut persons = subscription(root.id(), 782);
    persons["id"] = json!(3);
    persons["anchor"]["subject"] = json!("drn:fauxlack:user:acme:ualice");
    let settings = Settings::new(vec![subscription(root.id(), 780), elsewhere, persons]);
    let address = settings.address;
    let fixture = boot_subscriptions(
        &chat,
        temporary(),
        vec![
            bash_tool_call("list", "wake subscriptions"),
            bash_tool_call("cancel-elsewhere", "wake subscriptions cancel 2"),
            bash_tool_call("cancel-persons", "wake subscriptions cancel 3"),
            bash_tool_call("follow", "wake pr acme/widget#783 'And this one.'"),
            bash_tool_call("cancel", "wake subscriptions cancel 1"),
            bash_tool_call("list-after", "wake subscriptions"),
            final_answer("Stopped following it."),
            final_answer("Yours finished."),
        ],
        settings,
        Timing {
            // The GitHub turns for both pull requests can still hold permits when the chat wake fires.
            max_concurrent_sessions: Some(3),
            ..Timing::default()
        },
    )
    .await;
    deliver(address, "workflow_run", finished(1, 780, "failure"), "one").await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Stopped following it."
    );
    let listed = fixture.tool_result("list");
    assert!(
        listed.starts_with("subscription 1: acme/widget#780, expires in "),
        "{listed}"
    );
    assert_eq!(listed.matches("subscription ").count(), 1, "{listed}");
    for refused in ["cancel-elsewhere", "cancel-persons"] {
        assert_eq!(
            fixture.tool_result(refused),
            "Not done: no pending wake has that id in this scope\nSee wake --help.\n[exit code: 1]"
        );
    }
    assert_eq!(
        fixture.tool_result("follow"),
        "Not done: no buttons here. Ask in your reply and use --asked in the chat when they agree.\nSee wake --help.\n[exit code: 1]"
    );
    assert_eq!(
        fixture.tool_result("cancel"),
        "Subscription 1 won't come again, but its turn has already started and this doesn't stop it.\n[exit code: 0]"
    );
    assert_eq!(
        fixture.tool_result("list-after"),
        "No pull requests followed.\n[exit code: 0]"
    );
    deliver(address, "workflow_run", finished(2, 780, "success"), "two").await;
    deliver(
        address,
        "workflow_run",
        finished(3, 782, "success"),
        "three",
    )
    .await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Yours finished."
    );
    let (_, request) = fixture.prompt(7).pop().unwrap();
    assert_eq!(request.matches("finished: ").count(), 1, "{request}");
    assert!(request.contains("ci.yml #3 finished: success"), "{request}");
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 8);
    let directory = fixture.shutdown().await;
    assert_eq!(
        root.thread().transcript().authors(),
        ["ualice", "udekopon", "udekopon"]
    );
    let mut left = stored(directory.path())
        .iter()
        .map(|row| row["id"].as_u64().unwrap())
        .collect::<Vec<_>>();
    left.sort_unstable();
    assert_eq!(left, [2, 3]);
}

async fn wait_for_denial(audit: &Audit) {
    tokio::time::timeout(WAIT, async {
        while audit
            .capture
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("event", "gateway_session_rejected"),
                    ("reason", "wake-delivery-not-authorized"),
                ],
            )
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the broker refused delivery");
}

const WIDGET: &str = r#"context has event && context.event.source == "github"
    && context.event.owner == "acme" && context.event.repo == "widget"
    && context.event has number && context.event.number == 780"#;

#[tokio::test(flavor = "multi_thread")]
async fn a_repository_permit_offers_wake_and_checks_the_parsed_target_before_consent() {
    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let mut settings = Settings::new(vec![]);
    settings.subscribe = WIDGET;
    settings.policy = r#"@id("only-subscribe")
forbid(principal, action, resource == Dekopon::Provider::"gateway-actions")
unless { action == Dekopon::Action::"gateway-actions.subscribe" };"#;
    let fixture = boot_subscriptions(
        &chat,
        temporary(),
        vec![
            bash_tool_call("other", "wake pr acme/other#780 'acme/widget#780'"),
            bash_tool_call(
                "other-link",
                "wake pr https://github.com/Acme/OTHER/pull/780 review --asked",
            ),
            bash_tool_call("short", "wake pr acme/widget#780 check --asked"),
            bash_tool_call(
                "link",
                "wake pr https://github.com/Acme/WIDGET/pull/780 review --asked",
            ),
            final_answer("Following one."),
        ],
        settings,
        Timing::default(),
    )
    .await;
    let root = chat
        .server("acme")
        .user("ualice")
        .post("cteam", "<@udekopon> follow the checks")
        .await
        .unwrap();
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Following one."
    );
    assert!(
        fixture.model_prompts.lock()[0]["tools"]
            .to_string()
            .contains("wake pr owner/repo#42")
    );
    for id in ["other", "other-link"] {
        assert_eq!(
            fixture.tool_result(id),
            "Not authorized: gateway-actions.subscribe. policy-denied Report this in your reply.\n[exit code: 126]"
        );
    }
    for id in ["short", "link"] {
        let accepted = fixture.tool_result(id);
        assert!(
            accepted.contains("acme/widget#780") && accepted.ends_with("[exit code: 0]"),
            "{accepted}"
        );
    }
    let decisions = audit.capture.events_where(
        "dekopon_broker",
        &[
            ("audit.event", "broker.decision"),
            ("capability.id", "gateway-actions.subscribe"),
            ("decision.point", "invocation"),
        ],
    );
    assert_eq!(decisions.len(), 4);
    let directory = fixture.shutdown().await;
    let rows = stored(directory.path());
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0]["kind"]["target"],
        json!({"repository":"acme/widget","number":780})
    );
    assert_eq!(rows[0]["note"], "review");
}

#[tokio::test(flavor = "multi_thread")]
async fn refusing_news_keeps_the_watch_and_allows_reminders_and_scripts_until_access_returns() {
    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let root = anchored(&chat).await;
    let mut reminder = subscription(root.id(), 780);
    reminder["id"] = json!(2);
    reminder["kind"] = json!({"type":"once"});
    reminder["note"] = json!("water the plants");
    reminder["nextAtMs"] = json!(millis_from_now(Duration::ZERO));
    let mut script = reminder.clone();
    script["id"] = json!(3);
    script["kind"] = json!({"type":"watch","script":"echo ready","prev":"waiting","everyMs":60000,"untilMs":millis_from_now(Duration::from_secs(3600))});
    script["note"] = json!("check the build");
    let mut settings = Settings::new(vec![subscription(root.id(), 780), reminder, script]);
    settings.deliver = "!(context has event)";
    let address = settings.address;
    let fixture = boot_subscriptions(
        &chat,
        temporary(),
        vec![
            final_answer("First."),
            final_answer("Second."),
            final_answer("Unexpected news."),
        ],
        settings,
        Timing::default(),
    )
    .await;
    for reply in ["First.", "Second."] {
        assert_eq!(root.thread().next_from("udekopon", WAIT).await.text, reply);
    }
    let inputs = [
        fixture.prompt(0).pop().unwrap().1,
        fixture.prompt(1).pop().unwrap().1,
    ];
    for note in ["water the plants", "check the build"] {
        assert!(inputs.iter().any(|text| text.contains(note)), "{inputs:?}");
    }
    deliver(
        address,
        "workflow_run",
        finished(101, 780, "failure"),
        "blocked",
    )
    .await;
    wait_for_denial(&audit).await;
    let requests = Arc::clone(&fixture.model_requests);
    let directory = fixture.shutdown().await;
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    assert_eq!(
        root.thread().transcript().authors(),
        ["ualice", "udekopon", "udekopon"]
    );
    let rows = stored(directory.path());
    assert_eq!(rows.len(), 1);
    assert!(rows[0].get("pending").is_none());
    assert!(rows[0]["kind"].get("news").is_none());
    let mut settings = Settings::resumed();
    settings.deliver = WIDGET;
    let address = settings.address;
    let fixture = boot_subscriptions(
        &chat,
        directory,
        vec![final_answer("Passed.")],
        settings,
        Timing::default(),
    )
    .await;
    deliver(
        address,
        "workflow_run",
        finished(102, 780, "success"),
        "allowed",
    )
    .await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Passed."
    );
    let prompt = text_of(&fixture, 0);
    assert!(
        prompt.contains("#102 finished: success") && !prompt.contains("#101 finished"),
        "{prompt}"
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn after_a_broker_outage_each_queued_pull_request_gets_its_own_decision() {
    let audit = Audit::exclusive().await;
    let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
    let root = anchored(&chat).await;
    let mut other = subscription(root.id(), 781);
    other["id"] = json!(2);
    other["kind"]["target"]["repository"] = json!("acme/other");
    other["note"] = json!("private watch");
    let settings = Settings::new(vec![subscription(root.id(), 780), other]);
    let address = settings.address;
    let fixture = boot_subscriptions(
        &chat,
        temporary(),
        vec![final_answer("Unexpected news.")],
        settings,
        Timing::default(),
    )
    .await;
    fixture.stop_broker.send(()).unwrap();
    fixture.broker.await.unwrap().unwrap();
    let mut private = finished(201, 781, "failure");
    set_repository(&mut private, "other");
    deliver(address, "workflow_run", private, "private").await;
    deliver(
        address,
        "workflow_run",
        finished(202, 780, "success"),
        "public",
    )
    .await;
    assert!(audit.wait_for_gateway_event("gateway_session_failed").await);
    fixture.stop_gateway.send(()).unwrap();
    fixture.gateway.await.unwrap().unwrap();
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 0);
    assert_eq!(root.thread().transcript().authors(), ["ualice"]);
    let rows = stored(fixture.directory.path());
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row["pending"].is_object()));
    let mut settings = Settings::resumed();
    settings.policy = r#"@id("watch-two-repositories")
forbid(principal,
       action in [Dekopon::Action::"gateway-actions.subscribe",
                  Dekopon::Action::"gateway-actions.deliver-wake"],
       resource)
when { context has event
    && !(context.event.source == "github" && context.event.owner == "acme"
      && ["widget", "tools"].contains(context.event.repo)) };"#;
    let fixture = boot_subscriptions(
        &chat,
        fixture.directory,
        vec![final_answer("Passed."), final_answer("Unexpected news.")],
        settings,
        Timing::default(),
    )
    .await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Passed."
    );
    wait_for_denial(&audit).await;
    let prompt = text_of(&fixture, 0);
    assert!(prompt.contains("#202 finished: success"), "{prompt}");
    for withheld in ["acme/other", "private watch", "#201 finished"] {
        assert!(!prompt.contains(withheld), "{prompt}");
    }
    let requests = Arc::clone(&fixture.model_requests);
    let directory = fixture.shutdown().await;
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    let rows = stored(directory.path());
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.get("pending").is_none()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_denied_closing_ends_silently_even_when_restored_under_another_agent() {
    let withhold_closure = r#"@id("withhold-closure")
forbid(principal, action == Dekopon::Action::"gateway-actions.deliver-wake", resource)
when { context has event && context.event.repo == "widget"
    && context.event has number && context.event.number == 781 };"#;
    let withhold_all = r#"@id("withhold-all")
forbid(principal, action == Dekopon::Action::"gateway-actions.deliver-wake", resource);"#;
    for (agent, policy) in [
        (AGENT, withhold_all),
        (AGENT, withhold_closure),
        ("previous-agent", withhold_closure),
    ] {
        let audit = Audit::exclusive().await;
        let chat = Fauxlack::from_manifest(include_str!("team.yaml")).unwrap();
        let root = anchored(&chat).await;
        let mut row = subscription(root.id(), 781);
        row["anchor"]["agent"] = json!(agent);
        row["kind"]["news"] = json!([{"type":"closed","merged":true}]);
        row["kind"]["told"] = json!(1);
        row["pending"] = json!({"text":"merged","notice":"acme/widget#781 merged"});
        let mut settings = Settings::new(vec![row]);
        settings.policy = policy;
        let fixture = boot_subscriptions(
            &chat,
            temporary(),
            vec![final_answer("Unexpected closing.")],
            settings,
            Timing::default(),
        )
        .await;
        wait_for_denial(&audit).await;
        let requests = Arc::clone(&fixture.model_requests);
        let directory = fixture.shutdown().await;
        assert_eq!(requests.load(Ordering::SeqCst), 0);
        assert_eq!(root.thread().transcript().authors(), ["ualice"]);
        assert!(stored(directory.path()).is_empty());
    }
}
