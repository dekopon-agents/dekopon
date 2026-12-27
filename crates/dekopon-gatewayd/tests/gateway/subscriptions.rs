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
        }
    }

    pub(super) fn configure_gateway(&self, directory: &Path, config: &mut Value) {
        match &self.rows {
            Some(rows) => configure_wakes(directory, rows, config),
            None => configure_store(directory, config),
        }
        config["transports"].as_array_mut().unwrap().push(
            json!({"name":"github","kind":"githubWebhook","bind":self.address,"secretEnv":"PATH"}),
        );
        config["routes"].as_array_mut().unwrap().push(json!({"transport":"github","agent":"triage","githubEvents":["workflow_run"],"conversation":{"kind":["channel"],"container":"dekopon-agents","ids":["dekopon-agents.dekopon","dekopon-agents.other"]},"memory":{"mode":"oneShot"}}));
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
    json!({"id":1,"anchor":{"transport":"acme-chat","kind":"fauxlack","subject":"drn:fauxlack:channel:acme:cteam","conversation":{"kind":"thread","container":"acme","id":"cteam","thread":root},"reply":{"kind":"fauxlack","server":"acme","container":"cteam","thread":root,"asked":root},"agent":AGENT},"note":"say how it went","nextAtMs":expires,"kind":{"type":"subscription","target":{"repository":"dekopon-agents/dekopon","number":number}}})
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
    delivery["body"].take()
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
            "wake pr Dekopon-Agents/dekopon#780 'Say how the checks went.' --asked",
        ),
        final_answer("I will tell you."),
    ];
    let coming_back = vec![
        bash_tool_call("work", "probe upper --text looking"),
        final_answer("The checks are done."),
    ];
    let mut settings = Settings::new(Vec::new());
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
        "Following dekopon-agents/dekopon#780 for 14days, or until it closes. `wake subscriptions cancel 1` stops it.\n\
         You'll wake here when GitHub reports a finished run on its current commit. A run that had already finished doesn't wake you, so look once now: gh pr checks 780 -R dekopon-agents/dekopon\n\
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
        Timing::default(),
    )
    .await;
    deliver(address, "workflow_run", finished(1, 780, "failure"), "one").await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "First."
    );
    let mut elsewhere = finished(2, 780, "failure");
    elsewhere["repository"]["name"] = json!("other");
    elsewhere["repository"]["full_name"] = json!("dekopon-agents/other");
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
    let settings = Settings::new(vec![subscription(root.id(), 781)]);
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
        listed.starts_with("subscription 1: dekopon-agents/dekopon#780, expires in ")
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
            bash_tool_call(
                "follow",
                "wake pr dekopon-agents/dekopon#783 'And this one.'",
            ),
            bash_tool_call("cancel", "wake subscriptions cancel 1"),
            bash_tool_call("list-after", "wake subscriptions"),
            final_answer("Stopped following it."),
            final_answer("Yours finished."),
        ],
        settings,
        Timing::default(),
    )
    .await;
    deliver(address, "workflow_run", finished(1, 780, "failure"), "one").await;
    assert_eq!(
        root.thread().next_from("udekopon", WAIT).await.text,
        "Stopped following it."
    );
    let listed = fixture.tool_result("list");
    assert!(
        listed.starts_with("subscription 1: dekopon-agents/dekopon#780, expires in "),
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
    assert!(request.contains("ci.yml #3 finished: success"), "{request}");
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 8);
    let directory = fixture.shutdown().await;
    let mut left = stored(directory.path())
        .iter()
        .map(|row| row["id"].as_u64().unwrap())
        .collect::<Vec<_>>();
    left.sort_unstable();
    assert_eq!(left, [2, 3]);
}
