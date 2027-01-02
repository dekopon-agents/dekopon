use super::*;
use crate::{
    progress::{
        ProgressAdapter, ProgressInputs, ProgressPolicy, StopCause, Terminal, Visibility,
        note_event,
    },
    session::SessionCancellation,
};
use dekopon_agent::{CancelSource, FailureClass, ProgressEvent, ProgressSink};
use tokio::sync::Notify;

const ROOT: &str = "1700000000.000001";
const POST: &str = "1700000000.000100";
const START: &str = "plan: Read | Compare | Write";
const ANSWER: &str = "Here is the result.\n\nThe two versions agree.";

fn inbound() -> InboundMessage {
    let mut inbound = owned_slack_message("Compare the versions", false);
    inbound.liveness = Some(LivenessTarget::Slack {
        channel_id: inbound.conversation.id.clone(),
        thread_ts: ROOT.into(),
        message_ts: "1700000000.000002".into(),
        initiator_user_id: "u9xyz".into(),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: inbound.conversation.key(),
    });
    inbound
}

fn chat_calls(http: &HttpMock) -> Vec<(String, Value)> {
    http.calls()
        .into_iter()
        .filter(|(path, _)| path.starts_with("/api/chat."))
        .map(|(path, body)| (path, serde_json::from_str(&body).unwrap()))
        .collect()
}

fn assert_plan(body: &Value, states: [&str; 3], elapsed: &[u64]) {
    assert_tasks(body, ["Read", "Compare", "Write"], states, elapsed);
}

fn assert_tasks(body: &Value, titles: [&str; 3], states: [&str; 3], elapsed: &[u64]) {
    assert_eq!(body["channel"], "c0123abc");
    assert_eq!(body["blocks"][0]["type"], "plan");
    let mut titles = titles.map(str::to_owned);
    for (title, seconds) in titles.iter_mut().zip(elapsed) {
        title.push_str(&format!(" · {seconds}s"));
    }
    assert_eq!(
        body["blocks"][0]["tasks"],
        json!([
            {"task_id":"1","title":titles[0],"status":states[0]},
            {"task_id":"2","title":titles[1],"status":states[1]},
            {"task_id":"3","title":titles[2],"status":states[2]},
        ])
    );
}

async fn shown(signal: &Notify) {
    tokio::time::timeout(Duration::from_secs(10), signal.notified())
        .await
        .expect("Slack received a plan");
}

struct Fixture {
    http: HttpMock,
    policy: ProgressPolicy,
    sink: Arc<ProgressAdapter>,
    signal: Arc<Notify>,
    cancellation: SessionCancellation,
    primitive: &'static str,
    capture: dekopon_test_support::CaptureLayer,
    _subscriber: tracing::subscriber::DefaultGuard,
}

impl Fixture {
    fn start() -> Self {
        Self::with_progress(ProgressSurface::Off)
    }

    fn with_progress(progress: ProgressSurface) -> Self {
        let (capture, subscriber) = capture_spans();
        let signal = Arc::new(Notify::new());
        let observed = Arc::clone(&signal);
        let http = spawn_http_mock(move |path, _| {
            if path.starts_with("/api/chat.") {
                observed.notify_one();
            }
            json!({"ok":true, "channel":"c0123abc", "ts":POST})
        });
        let message = inbound();
        let cancellation = SessionCancellation::new();
        let (policy, sink) = ProgressPolicy::start(ProgressInputs {
            turn: std::sync::Arc::default(),
            driver: slack(&http.base).driver(),
            target: message.liveness,
            reply: message.reply,
            transport: message.transport,
            detail: ProgressDetail::Plain,
            settings: LivenessSettings {
                progress,
                ..Default::default()
            },
            cancellation: cancellation.clone(),
            max_duration: None,
            visibility: Visibility::Normal,
            sign: None,
        });
        sink.emit(ProgressEvent::Started {
            agent: "tester".into(),
            max_steps: 8,
        });
        Self {
            http,
            policy,
            sink,
            signal,
            cancellation,
            primitive: match progress {
                ProgressSurface::Card => "card",
                ProgressSurface::Off => "progress",
            },
            capture,
            _subscriber: subscriber,
        }
    }

    async fn past_edit_floor(&self, rendered: usize) {
        wait_for_events(
            &self.capture,
            &[
                ("message", "gateway.progress.rendered"),
                ("primitive", self.primitive),
                ("outcome", "ok"),
            ],
            rendered,
        )
        .await;
        step_clock(Duration::from_secs(3)).await;
    }

    async fn show_first_two_steps(&self) {
        self.sink.emit(note_event(START, None).await);
        shown(&self.signal).await;
        self.sink.emit(note_event("plan: 2", None).await);
        self.past_edit_floor(1).await;
        shown(&self.signal).await;
    }
}

#[tokio::test]
async fn one_slack_plan_tracks_each_step_then_the_whole_answer_follows() {
    let fixture = Fixture::start();
    for (rendered, note) in [START, "plan: 2", "plan: 3"].into_iter().enumerate() {
        if rendered == 2 {
            fixture.sink.emit(ProgressEvent::Steered { step: 1 });
        }
        fixture.sink.emit(note_event(note, None).await);
        fixture.sink.emit(ProgressEvent::ModelStep {
            step: rendered as u32 + 2,
            of: 8,
        });
        if rendered > 0 {
            fixture.past_edit_floor(rendered).await;
        }
        shown(&fixture.signal).await;
    }
    let Fixture {
        http,
        mut policy,
        sink,
        ..
    } = fixture;
    sink.emit(note_event("plan: done", None).await);
    assert!(
        policy
            .terminal(Terminal::Answered(OutboundReply::text(ANSWER)))
            .await
            .accepted()
    );
    assert_eq!(policy.accepted_text().as_deref(), Some(ANSWER));
    let calls = chat_calls(&http);
    assert_eq!(calls.len(), 5, "{calls:?}");
    assert_eq!(calls[0].0, "/api/chat.postMessage");
    assert_eq!(calls[0].1["thread_ts"], ROOT);
    for (path, body) in &calls[1..4] {
        assert_eq!(path, "/api/chat.update");
        assert_eq!(body["ts"], POST);
    }
    for (_, body) in &calls[..3] {
        assert_eq!(body["blocks"][0]["title"], "Plan");
        assert_eq!(body["blocks"].as_array().unwrap().len(), 1);
    }
    assert_plan(&calls[0].1, ["in_progress", "pending", "pending"], &[]);
    assert_plan(&calls[1].1, ["complete", "in_progress", "pending"], &[0]);
    assert_plan(
        &calls[2].1,
        ["complete", "complete", "in_progress"],
        &[0, 3],
    );
    assert_plan(&calls[3].1, ["complete"; 3], &[0, 3, 3]);
    assert_eq!(calls[3].1["blocks"][0]["title"], "Plan complete");
    assert_eq!(calls[3].1["blocks"].as_array().unwrap().len(), 1);
    assert_eq!(calls[4].0, "/api/chat.postMessage");
    assert_eq!(calls[4].1["text"], ANSWER);
    assert_eq!(calls[4].1["thread_ts"], ROOT);
}

#[tokio::test]
async fn an_early_done_completes_the_slack_plan_once_the_turn_answers_or_asks() {
    let message = inbound();
    let question = Terminal::Question(Box::new(crate::transport::slack::question::Pending {
        question: dekopon_agent::prompt::Question {
            kind: dekopon_shell::QuestionKind::Ask,
            question: ANSWER.into(),
            choices: vec!["Text".into(), "JSON".into()],
            snippet: None,
            diff_url: None,
        },
        request_name: None,
        request: message.text.clone(),
        agent: "reviewer".parse().unwrap(),
        received: crate::follow::BidTime::now(),
        conversation: message.conversation.clone(),
        subject: message.subject.name().clone(),
        user_id: None,
        room: false,
        private_follow: false,
    }));
    for ending in [Terminal::Answered(OutboundReply::text(ANSWER)), question] {
        let fixture = Fixture::start();
        fixture.show_first_two_steps().await;
        let Fixture {
            http,
            mut policy,
            sink,
            ..
        } = fixture;
        sink.emit(note_event("plan: done", None).await);
        assert!(policy.terminal(ending).await.accepted());
        let calls = chat_calls(&http);
        assert_eq!(calls.len(), 4, "{calls:?}");
        assert_plan(&calls[1].1, ["complete", "in_progress", "pending"], &[0]);
        assert_eq!(calls[2].0, "/api/chat.update");
        assert_eq!(calls[2].1["ts"], POST);
        assert_eq!(calls[2].1["blocks"][0]["title"], "Plan complete");
        assert_plan(&calls[2].1, ["complete"; 3], &[0, 3]);
        assert_eq!(calls[3].0, "/api/chat.postMessage");
        assert!(calls[3].1["text"].as_str().unwrap().contains(ANSWER));
    }
}

#[tokio::test]
async fn an_answer_without_done_or_after_a_failure_stops_the_slack_plan() {
    let failed = ProgressEvent::Failed {
        class: FailureClass::StepBudget,
    };
    for last in [None, Some(failed)] {
        let fixture = Fixture::start();
        fixture.show_first_two_steps().await;
        let Fixture {
            http,
            mut policy,
            sink,
            ..
        } = fixture;
        if let Some(failed) = last {
            sink.emit(note_event("plan: done", None).await);
            sink.emit(failed);
        }
        assert!(
            policy
                .terminal(Terminal::Answered(OutboundReply::text(ANSWER)))
                .await
                .accepted()
        );
        let calls = chat_calls(&http);
        assert_eq!(calls.len(), 4, "{calls:?}");
        assert_eq!(calls[2].1["blocks"][0]["title"], "Plan stopped");
        assert_plan(&calls[2].1, ["complete", "error", "error"], &[0, 3]);
        assert_eq!(calls[3].1["text"], ANSWER);
    }
}

#[tokio::test]
async fn stopping_or_failing_a_slack_plan_keeps_only_finished_steps_checked() {
    for ending in [
        None,
        Some(Terminal::Stopped(StopCause::MaxSteps)),
        Some(Terminal::Failed("Could not continue.".to_owned())),
    ] {
        let Fixture {
            http,
            mut policy,
            sink,
            signal,
            cancellation,
            ..
        } = Fixture::start();
        // Built first: building a note yields, and the steer and these steps must still be queued when the ending arrives.
        let queued = [
            note_event("plan: 2", None).await,
            note_event("plan: 2", None).await,
            note_event("plan: done", None).await,
        ];
        sink.emit(note_event(START, None).await);
        shown(&signal).await;
        sink.emit(ProgressEvent::Steered { step: 1 });
        for note in queued {
            sink.emit(note);
        }
        if let Some(terminal) = ending {
            assert!(policy.terminal(terminal).await.accepted());
        } else {
            assert!(cancellation.cancel(CancelSource::User {
                via: CancelVia::NativeStop
            }));
            shown(&signal).await;
            policy.terminal(Terminal::Silent).await;
        }
        let calls = chat_calls(&http);
        assert_eq!(calls.len(), 3, "{calls:?}");
        assert_eq!(calls[1].0, "/api/chat.update");
        assert_eq!(calls[1].1["ts"], POST);
        assert_eq!(calls[1].1["blocks"][0]["title"], "Plan stopped");
        assert_plan(&calls[1].1, ["complete", "error", "error"], &[0, 0]);
        assert_eq!(calls[2].0, "/api/chat.postMessage");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_slack_plan_does_not_interrupt_the_script_or_answer() {
    let directory = temporary();
    let (broker, _requests) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::capabilities(
                vec![capability("gateway-actions.progress")],
                vec!["chat-progress".into()],
                BTreeMap::new(),
            ),
            invoked("gateway-actions.progress", json!({"text": START})),
            ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
        ],
    )
    .await;
    let model = InterruptibleModel::at_request(
        [
            script_call(&format!("chat-progress '{START}'; printf continued")),
            answer(ANSWER),
        ],
        2,
    );
    let signal = Arc::new(Notify::new());
    let observed = Arc::clone(&signal);
    let http = spawn_http_mock(move |path, body| {
        if path == "/api/chat.postMessage"
            && serde_json::from_str::<Value>(body).unwrap()["blocks"][0]["type"] == "plan"
        {
            observed.notify_one();
            return json!({"ok":false, "error":"invalid_blocks"});
        }
        json!({"ok":true, "channel":"c0123abc", "ts":POST})
    });
    let transport = slack(&http.base);
    let session = tokio::spawn(run_session(
        runner_with(broker, Arc::new(Arc::clone(&model)), 4),
        route(model_config()),
        inbound(),
        transport.driver(),
    ));
    model.wait_until_entered().await;
    assert!(
        model
            .prompt(1)
            .iter()
            .any(|(role, text)| role == "tool" && text.contains("continued"))
    );
    shown(&signal).await;
    model.release();
    session.await.unwrap();
    let calls = chat_calls(&http);
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_plan(&calls[0].1, ["in_progress", "pending", "pending"], &[]);
    assert_eq!(calls[1].0, "/api/chat.postMessage");
    assert_eq!(calls[1].1["text"], ANSWER);
}

#[tokio::test]
async fn abandoning_a_slack_plan_stops_it_without_posting_an_answer() {
    let fixture = Fixture::start();
    fixture.sink.emit(note_event(START, None).await);
    shown(&fixture.signal).await;
    drop(fixture.policy);
    shown(&fixture.signal).await;
    let calls = chat_calls(&fixture.http);
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].0, "/api/chat.update");
    assert_eq!(calls[1].1["ts"], POST);
    assert_plan(&calls[1].1, ["error"; 3], &[0]);
    assert_eq!(calls[1].1["blocks"].as_array().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_slack_answer_skips_the_plan_and_the_system_prompt_is_the_operators_text() {
    let directory = temporary();
    let listing = ResponseEnvelope::capabilities(
        vec![
            capability("gateway-actions.progress"),
            capability("chat.slack.message.post"),
        ],
        vec!["chat".into(), "chat-progress".into()],
        BTreeMap::new(),
    );
    let (broker, _requests) = stub_broker(directory.path(), vec![listing]).await;
    let model = ModelScript::new([answer("Yes.")]);
    let http = spawn_http_mock(|_, _| json!({"ok":true,"channel":"c0123abc","ts":POST}));
    let transport = slack(&http.base);
    run_session(
        runner(broker, Arc::clone(&model), 4),
        route(model_config()),
        inbound(),
        transport.driver(),
    )
    .await;
    let prompt = model.prompt(0);
    assert_eq!(
        prompt[0],
        ("system".to_owned(), "Answer briefly.".to_owned())
    );
    for command in ["chat-progress", "chat slack message post"] {
        assert!(!prompt.iter().any(|(_, text)| text.contains(command)));
    }
    let calls = chat_calls(&http);
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].1["blocks"][0]["type"], "markdown");
    assert_eq!(calls[0].1["text"], "Yes.");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_checklist_is_explained_once_on_its_commands_own_page() {
    let directory = temporary();
    let root = directory.path().canonicalize().unwrap();
    let config = json!({
        "providers": [private_provider(&root, "gateway-actions-provider.wasm")],
        "principals": {"alice": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]}},
        "capabilities": {"gateway-actions": {"constraints": {"timeoutMs": 30000},
            "capabilities": {"gateway-actions.progress": {}}}}
    });
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, task) = start_chat_broker(
        &root,
        r#"@id("all") permit(principal, action, resource);"#,
        config,
        stopped,
    )
    .await;
    let model = ModelScript::new([script_call("chat-progress --help"), answer(ANSWER)]);
    let http = spawn_http_mock(|_, _| json!({"ok":true,"channel":"c0123abc","ts":POST}));
    let transport = slack(&http.base);
    run_session(
        runner(broker, Arc::clone(&model), 4),
        route(model_config()),
        inbound(),
        transport.driver(),
    )
    .await;
    stop.send(()).unwrap();
    task.await.unwrap();

    let printed = tool_message(&model, 1);
    let (page, _) = printed
        .split_once("\n[exit code: 0]")
        .expect("help exits 0");
    assert!(page.len() < 2_048, "{} bytes", page.len());
    let tools = model.tools.lock();
    let shell = tools[0].iter().find(|tool| tool.name == "bash").unwrap();
    assert!(
        shell
            .description
            .contains(&format!("--help for `chat-progress`:\n{page}")),
        "{}",
        shell.description
    );
    for said in [
        "chat-progress 'plan: Read | Compare | Write'",
        "chat-progress 'plan: done'",
        "Where notes can show but checklists cannot, a plan appears as a plain note. A note that isn't shown says why on stderr and still exits 0. A script can show 8 plain notes and a turn 24. Checklists don't count.",
    ] {
        assert_eq!(shell.description.matches(said).count(), 1, "{said}");
        let prompt = model.prompt(0);
        assert!(!prompt.iter().any(|(_, text)| text.contains(said)));
    }
}

pub(super) fn progress_responses(notes: &[&str]) -> Vec<ResponseEnvelope> {
    let mut responses = vec![ResponseEnvelope::capabilities(
        vec![capability("gateway-actions.progress")],
        vec!["chat-progress".into()],
        BTreeMap::new(),
    )];
    responses.extend(
        notes
            .iter()
            .map(|note| invoked("gateway-actions.progress", json!({"text": note}))),
    );
    responses
}

#[tokio::test(flavor = "multi_thread")]
async fn chat_progress_reports_each_drop_and_resets_only_the_script_limit() {
    let directory = temporary();
    let mut notes = vec!["<@>", START];
    notes.extend(["reading"; 26]);
    notes.push("plan: 2");
    let (broker, _requests) = host_action_responses(
        directory.path(),
        progress_responses(&notes),
        &[crate::wake::DELIVER_WAKE_CAPABILITY],
    )
    .await;
    let eight = "chat-progress reading >/dev/null; ".repeat(8);
    let model = ModelScript::new([
        script_call(&format!(
            "set -e; chat-progress '<@>' >/dev/null; chat-progress '{START}'; {eight}chat-progress reading >/dev/null; echo done"
        )),
        script_call(&format!("set -e; {eight}echo done")),
        script_call(&format!("set -e; {eight}echo done")),
        script_call("set -e; chat-progress reading >/dev/null; chat-progress 'plan: 2'; echo done"),
        answer(ANSWER),
    ]);
    let http = spawn_http_mock(|_, _| json!({"ok":true,"channel":"c0123abc","ts":POST}));
    let mut route = route(model_config());
    route.limits.max_capability_calls = 32;
    route.limits.max_steps = 6;
    route.progress_detail = ProgressDetail::Plain;
    run_session(
        runner(broker, Arc::clone(&model), 4),
        route,
        inbound(),
        slack(&http.base).driver(),
    )
    .await;
    for (index, feedback) in [
        (
            1,
            "not shown: the note is empty\nnot shown: this script has already shown 8 notes\n",
        ),
        (2, ""),
        (3, ""),
        (4, "not shown: this turn has already shown 24 notes\n"),
    ] {
        assert_eq!(
            tool_message(&model, index),
            format!("{feedback}done\n[exit code: 0]")
        );
    }
}

async fn told_after_each_note(
    message: InboundMessage,
    settings: LivenessSettings,
    detail: ProgressDetail,
    notes: &[&str],
) -> (String, Vec<(String, Value)>) {
    let http = spawn_http_mock(|_, _| json!({"ok":true, "channel":"c0123abc", "ts":POST}));
    let transport = slack(&http.base);
    let printed = note_script(message, transport.driver(), settings, detail, notes).await;
    (printed, chat_calls(&http))
}

pub(super) async fn note_script(
    message: InboundMessage,
    driver: Arc<dyn ChatDriver>,
    settings: LivenessSettings,
    detail: ProgressDetail,
    notes: &[&str],
) -> String {
    let directory = temporary();
    let (broker, _requests) = host_action_responses(
        directory.path(),
        progress_responses(notes),
        &[crate::wake::DELIVER_WAKE_CAPABILITY],
    )
    .await;
    let script: String = notes
        .iter()
        .map(|note| format!("chat-progress '{note}' >/dev/null; echo \"= $?\"\n"))
        .collect();
    let model = ModelScript::new([script_call(&script), answer(ANSWER)]);
    let mut route = route(model_config());
    route.limits.max_capability_calls = 32;
    route.progress_detail = detail;
    for liveness in route.indicators.values_mut() {
        *liveness = Arc::new(ResolvedLiveness {
            settings,
            ..Default::default()
        });
    }
    run_session(
        runner(broker, Arc::clone(&model), 4),
        route,
        message,
        driver,
    )
    .await;
    let printed = tool_message(&model, 1);
    let (printed, _) = printed
        .split_once("\n[exit code: 0]")
        .unwrap_or_else(|| panic!("the script exits 0: {printed}"));
    printed.to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_checklist_note_that_moves_nothing_says_what_shows_and_what_moves_it() {
    const NONE: &str = "no checklist is showing; start one with 2 or more steps: `chat-progress 'plan: Read | Compare'`";
    const FIRST: &str =
        "the checklist still shows step 1 of 3, \"Read\"; send `plan: 2` when it's done";
    const SECOND: &str =
        "the checklist still shows step 2 of 3, \"Compare\"; send `plan: 3` when it's done";
    const THIRD: &str =
        "the checklist still shows step 3 of 3, \"Write\"; send `plan: done` when it's done";
    const COMPLETE: &str = "the checklist is complete; nothing more moves it";
    let cases = [
        ("Looking", None),
        ("plan: 2", Some(NONE)),
        ("plan: done", Some(NONE)),
        ("plan: Read", Some(NONE)),
        ("plan: Read | ", Some(NONE)),
        ("plan:", Some(NONE)),
        (START, None),
        ("plan: 3", Some(FIRST)),
        ("plan: 1", Some(FIRST)),
        (START, Some(FIRST)),
        ("plan: Read", Some(FIRST)),
        ("plan: ", Some(FIRST)),
        ("Looking", None),
        ("plan: 2", None),
        ("plan: 2", Some(SECOND)),
        ("plan: done", None),
        ("plan: done", Some(SECOND)),
        ("plan:3", None),
        ("plan: 4", Some(THIRD)),
        ("plan: done", None),
        ("plan: 2", Some(COMPLETE)),
        (START, Some(COMPLETE)),
    ];
    let notes = cases.map(|(note, _)| note);
    let expected: Vec<_> = cases
        .iter()
        .flat_map(|(_, line)| line.iter().copied().chain(["= 0"]))
        .collect();
    for progress in [ProgressSurface::Card, ProgressSurface::Off] {
        let settings = LivenessSettings {
            progress,
            ..Default::default()
        };
        let (printed, calls) =
            told_after_each_note(inbound(), settings, ProgressDetail::Plain, &notes).await;
        assert_eq!(
            printed.lines().collect::<Vec<_>>(),
            expected,
            "{progress:?}"
        );
        assert!(
            calls.iter().any(|(_, body)| body["text"]
                .as_str()
                .is_some_and(|text| text.starts_with("Plan complete")
                    && body.to_string().contains("Compare"))),
            "{progress:?}: {calls:?}"
        );
    }
}

fn long_plan() -> String {
    format!("plan: Sort | {} | Pack", "箱".repeat(110))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_checklist_guides_a_skip_then_accepts_each_move_through_done() {
    let start = long_plan();
    let notes = [
        start.as_str(),
        "plan: 3",
        "plan: 2",
        "plan: 3",
        "plan: done",
    ];
    for progress in [ProgressSurface::Card, ProgressSurface::Off] {
        let settings = LivenessSettings {
            progress,
            ..Default::default()
        };
        let (printed, _) =
            told_after_each_note(inbound(), settings, ProgressDetail::Plain, &notes).await;
        assert_eq!(
            printed.lines().collect::<Vec<_>>(),
            [
                "= 0",
                "the checklist still shows step 1 of 3, \"Sort\"; send `plan: 2` when it's done",
                "= 0",
                "= 0",
                "= 0",
                "= 0",
            ],
            "{progress:?}"
        );
    }
}

#[tokio::test]
async fn both_checklists_show_every_title_and_activate_the_last_before_completion() {
    let middle = format!("{}…", "箱".repeat(100));
    let titles = ["Sort", middle.as_str(), "Pack"];
    let start = note_event(&long_plan(), None).await;
    let second = note_event("plan: 2", None).await;
    let third = note_event("plan: 3", None).await;
    let done = note_event("plan: done", None).await;
    for progress in [ProgressSurface::Card, ProgressSurface::Off] {
        let mut fixture = Fixture::with_progress(progress);
        for (index, (event, states)) in [
            (&start, ["in_progress", "pending", "pending"]),
            (&second, ["complete", "in_progress", "pending"]),
            (&third, ["complete", "complete", "in_progress"]),
        ]
        .into_iter()
        .enumerate()
        {
            if index > 0 {
                fixture.past_edit_floor(index).await;
            }
            fixture.sink.emit(event.clone());
            shown(&fixture.signal).await;
            let calls = chat_calls(&fixture.http);
            assert_tasks(&calls[index].1, titles, states, &[3, 3][..index]);
        }
        fixture.sink.emit(done.clone());
        assert!(
            fixture
                .policy
                .terminal(Terminal::Answered(OutboundReply::text(ANSWER)))
                .await
                .accepted()
        );
        let calls = chat_calls(&fixture.http);
        assert_tasks(&calls[3].1, titles, ["complete"; 3], &[3, 3, 0]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn hidden_notes_explain_why_nothing_shows_and_still_exit_zero() {
    use crate::{store::CheckState, wake::WakeOrigin};
    use ProgressDetail::{Off, Plain};
    use ProgressSurface::Card;

    let wake = |origin| InboundMessage {
        liveness: None,
        thread_continuation: None,
        message_id: MessageId::Wake {
            due: SystemTime::now(),
            id: dekopon_agent::wake::WakeId(1),
            notice: "scheduled".into(),
            origin,
            owed: crate::wake::Owed::Turn,
            turn: crate::wake::WakeTurn::default(),
        },
        ..inbound()
    };
    let watch = WakeOrigin::Repeat(Some(CheckState::Ready));
    for (message, progress, detail) in [
        (wake(WakeOrigin::Scheduled), ProgressSurface::Off, Plain),
        (wake(watch), Card, Plain),
        (inbound(), Card, Off),
    ] {
        let settings = LivenessSettings {
            progress,
            ..Default::default()
        };
        let (printed, calls) =
            told_after_each_note(message, settings, detail, &["Looking", START, "plan: 2"]).await;
        assert_eq!(
            printed,
            [NOT_SHOWN, "= 0"].repeat(3).join("\n"),
            "{progress:?}"
        );
        assert_eq!(calls.len(), 1, "{calls:?}");
        assert_eq!(calls[0].1["text"], ANSWER);
    }
}

#[tokio::test]
async fn a_missing_status_scope_hides_plain_notes_but_leaves_checklists_available() {
    let http = spawn_http_mock(|path, _| {
        if path.ends_with("assistant.threads.setStatus") {
            json!({"ok":false, "error":"missing_scope"})
        } else {
            json!({"ok":true, "channel":"c0123abc", "ts":POST})
        }
    });
    let driver = slack(&http.base).driver();
    let message = inbound();
    driver
        .status_text()
        .unwrap()
        .show(
            message.liveness.as_ref().unwrap(),
            &ProgressText::for_test("Looking"),
        )
        .await
        .unwrap_err();
    let printed = note_script(
        message,
        driver,
        LivenessSettings::default(),
        ProgressDetail::Plain,
        &["Looking", START],
    )
    .await;
    assert_eq!(printed, format!("{NOT_SHOWN}\n= 0\n= 0"));
}

pub(super) const NOT_SHOWN: &str = "not shown: this turn shows no progress in the chat";
