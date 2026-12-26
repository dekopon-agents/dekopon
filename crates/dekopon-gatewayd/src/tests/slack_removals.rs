use super::*;
use crate::{
    progress::{ProgressInputs, ProgressPolicy, Terminal, Visibility},
    session::SessionCancellation,
    transport::TransportError,
};
use dekopon_agent::{ProgressEvent, ProgressSink as _};

const ROOT: &str = "1700000000.000001";
const POSTED: &str = "1700000000.000100";
pub(super) const PAUSE: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub(super) enum Reply {
    Taken,
    TakenOnRelease(Arc<tokio::sync::Notify>),
    Throttled,
    ThrottledOnRelease(Arc<tokio::sync::Notify>, Duration),
    Refused(&'static str),
    Says(Value),
    Never,
}

fn throttled(wait: Duration) -> String {
    format!(
        "429 Too Many Requests\r\nRetry-After: {}\r\n",
        wait.as_secs()
    )
}

pub(super) struct ScriptedSlack {
    pub(super) base: String,
    pub(super) calls: Arc<Mutex<Vec<(String, Value)>>>,
    taken: Arc<Mutex<Vec<(String, Value, String)>>>,
}

impl ScriptedSlack {
    // `script` answers the nth call of a method, counted from one.
    pub(super) fn start(script: impl Fn(&str, usize) -> Reply + Send + Sync + 'static) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("mock endpoint binds");
        listener
            .set_nonblocking(true)
            .expect("mock endpoint is pollable");
        let base = format!("http://{}", listener.local_addr().expect("mock address"));
        let listener = tokio::net::TcpListener::from_std(listener).expect("mock endpoint adopts");
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&calls);
        let taken = Arc::new(Mutex::new(Vec::new()));
        let kept = Arc::clone(&taken);
        let script = Arc::new(script);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let (recorded, script) = (Arc::clone(&recorded), Arc::clone(&script));
                let kept = Arc::clone(&kept);
                tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt as _;
                    let Some((path, _, body)) = read_http_request_parts(&mut stream).await else {
                        return;
                    };
                    let method = path
                        .trim_start_matches("/api/")
                        .split('?')
                        .next()
                        .expect("a split has a first part")
                        .to_owned();
                    let body = serde_json::from_str::<Value>(&body).unwrap_or(Value::Null);
                    let nth = {
                        let mut calls = recorded.lock();
                        calls.push((method.clone(), body.clone()));
                        calls.iter().filter(|(called, _)| *called == method).count()
                    };
                    let mut reply = script(&method, nth);
                    if let Reply::Taken | Reply::TakenOnRelease(_) = reply
                        && let Some(code) = slack_size_error(&method, &body)
                    {
                        reply = Reply::Refused(code);
                    }
                    let (head, answer) = match reply {
                        reply @ (Reply::Taken | Reply::TakenOnRelease(_)) => {
                            if let Reply::TakenOnRelease(released) = reply {
                                released.notified().await;
                            }
                            let second = if method == "chat.startStream" { 1 } else { 0 };
                            let ts = format!("170000000{second}.{:06}", 99 + nth);
                            kept.lock().push((method, body.clone(), ts.clone()));
                            (
                                "200 OK\r\n".to_owned(),
                                json!({
                                    "ok": true, "channel": body["channel"], "messages": [],
                                    "ts": ts,
                                }),
                            )
                        }
                        Reply::Throttled => (throttled(PAUSE), Value::Null),
                        Reply::ThrottledOnRelease(released, wait) => {
                            released.notified().await;
                            (throttled(wait), Value::Null)
                        }
                        Reply::Refused(code) => (
                            "200 OK\r\n".to_owned(),
                            json!({ "ok": false, "error": code }),
                        ),
                        Reply::Says(body) => ("200 OK\r\n".to_owned(), body),
                        Reply::Never => std::future::pending().await,
                    };
                    let answer = answer.to_string();
                    let response = format!(
                        "HTTP/1.1 {head}Content-Length: {}\r\nConnection: close\r\n\r\n{answer}",
                        answer.len()
                    );
                    stream
                        .write_all(response.as_bytes())
                        .await
                        .expect("the answer is sent");
                });
            }
        });
        Self { base, calls, taken }
    }

    // The thread as a reader sees it, from the calls Slack took.
    pub(super) fn thread(&self) -> Vec<Value> {
        let mut shown: Vec<(String, Value)> = Vec::new();
        for (method, body, posted) in self.taken.lock().iter() {
            let ts = body["ts"].as_str().unwrap_or_default();
            let more = body["markdown_text"].as_str().unwrap_or_default();
            match method.as_str() {
                "chat.postMessage" => shown.push((posted.clone(), body.clone())),
                "chat.startStream" => shown.push((posted.clone(), json!({ "text": more }))),
                "chat.appendStream" | "chat.stopStream" => {
                    for (_, message) in shown.iter_mut().filter(|(id, _)| id == ts) {
                        let text = message["text"].as_str().unwrap_or_default();
                        message["text"] = json!(format!("{text}{more}"));
                    }
                }
                "chat.update" => {
                    for (_, message) in shown.iter_mut().filter(|(id, _)| id == ts) {
                        *message = body.clone();
                    }
                }
                "chat.delete" => shown.retain(|(id, _)| id != ts),
                _ => {}
            }
        }
        shown.into_iter().map(|(_, message)| message).collect()
    }

    pub(super) fn of(&self, method: &str) -> Vec<Value> {
        self.calls
            .lock()
            .iter()
            .filter(|(called, _)| called == method)
            .map(|(_, body)| body.clone())
            .collect()
    }

    pub(super) async fn reached(&self, method: &str, count: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while self.of(method).len() < count {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap_or_else(|_elapsed| panic!("{method} is called {count} times: {:?}", self.calls));
    }
}

#[tokio::test]
async fn oversized_edits_get_the_scripted_refusal_or_slacks_default() {
    let slack = ScriptedSlack::start(|_, nth| match nth {
        3 => Reply::Refused("cant_update_message"),
        _ => Reply::Taken,
    });
    let expanded =
        "&amp;&lt;&gt;:white_check_mark::smiling_face_with_smiling_eyes_and_hand_covering_mouth:";
    let limit = format!("{}&<>✅🤭", "é".repeat(4_000 - expanded.len()));
    let client = reqwest::Client::new();
    for (suffix, error) in [
        ("", None),
        ("x", Some("msg_too_long")),
        ("x", Some("cant_update_message")),
    ] {
        let response = client
            .post(format!("{}/api/chat.update", slack.base))
            .body(json!({"text": format!("{limit}{suffix}")}).to_string())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let reply: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(reply["ok"], error.is_none());
        assert_eq!(reply["error"], json!(error));
    }
    assert_eq!(slack.taken.lock().len(), 1);
}

pub(super) async fn pass(time: Duration) {
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
}

// Long enough for a call that was going to be made to reach the mock.
pub(super) async fn settle() {
    tokio::time::sleep(Duration::from_millis(200)).await;
}

pub(super) fn target(channel: &str) -> LivenessTarget {
    LivenessTarget::Slack {
        channel_id: channel.to_owned(),
        thread_ts: ROOT.to_owned(),
        message_ts: ROOT.to_owned(),
        initiator_user_id: "u9xyz".to_owned(),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: format!("{channel}:{ROOT}"),
    }
}

fn progress_message(channel: &str) -> crate::transport::MessageRef {
    crate::transport::MessageRef {
        target: target(channel),
        id: POSTED.to_owned(),
    }
}

fn begin(
    driver: &Arc<dyn ChatDriver>,
    channel: &str,
) -> (ProgressPolicy, Arc<crate::progress::ProgressAdapter>) {
    let liveness = Arc::clone(&fixture_liveness()[&ConversationKind::DirectMessage]);
    let (policy, sink) = ProgressPolicy::start(ProgressInputs {
        turn: std::sync::Arc::default(),
        driver: Arc::clone(driver),
        target: Some(target(channel)),
        reply: ReplyTarget::Slack {
            channel: channel.to_owned(),
            thread_ts: Some(ROOT.to_owned()),
        },
        transport: "scientist-slack".to_owned(),
        detail: ProgressDetail::Plain,
        settings: liveness.settings,
        keep_alive: liveness.keep_alive.clone(),
        liveness,
        cancellation: SessionCancellation::new(),
        max_duration: None,
        visibility: Visibility::Normal,
        answer: crate::progress::AnswerPlace::Progress,
        sign: None,
    });
    sink.emit(ProgressEvent::Started {
        agent: "tester".to_owned(),
        max_steps: 8,
    });
    sink.emit(ProgressEvent::Answered {
        turn: 1,
        tool_calls: 1,
        duration: Duration::ZERO,
        first_delta: None,
    });
    (policy, sink)
}

// Returning is what frees the turn's place: the next turn waits for this acknowledgment.
async fn answer_turn(mut policy: ProgressPolicy) {
    assert!(
        policy
            .terminal(Terminal::Answered(OutboundReply::text("All good.")))
            .await
            .accepted()
    );
}

// Refusing the edit that would turn the progress message into the answer makes the turn delete it.
fn answer_is_posted(method: &str) -> Reply {
    if method == "chat.update" {
        Reply::Refused("cant_update_message")
    } else {
        Reply::Taken
    }
}

#[tokio::test]
async fn a_throttled_edit_in_one_chat_holds_back_no_other_kind_of_call_in_another() {
    let slack_api = ScriptedSlack::start(|method, _| match method {
        "chat.update" => Reply::Throttled,
        _ => Reply::Taken,
    });
    let driver = slack_with(
        &slack_api.base,
        SlackExperience::Agent,
        LivenessConfig::default(),
    )
    .driver();
    let progress = driver.progress().expect("Slack edits its progress");
    let line = fixture_liveness()[&ConversationKind::DirectMessage]
        .templates
        .working(ProgressDetail::Plain, &Default::default());
    progress
        .edit(&progress_message("d0123abc"), &line, false)
        .await
        .expect_err("Slack asks for a pause");

    let other = target("d0456def");
    driver
        .status()
        .expect("the agent experience has a status")
        .set(&other, Status::Working)
        .await
        .expect("the status goes through");
    driver
        .reaction()
        .expect("Slack takes reactions")
        .set(&other, true)
        .await
        .expect("the reaction goes through");
    let mut conversation = message("hello").conversation;
    conversation.id = "d0456def".to_owned();
    conversation.thread = Some(ROOT.to_owned());
    driver
        .history()
        .expect("Slack has history")
        .attachment(&conversation, ROOT, "F0123")
        .await
        .expect("the history read goes through");
    let held = progress
        .edit(&progress_message("d0456def"), &line, false)
        .await;

    assert!(
        matches!(held, Err(TransportError::ProgressCooldown)),
        "the throttled method waits: {held:?}"
    );
    assert_eq!(slack_api.of("chat.update").len(), 1);
    assert_eq!(slack_api.of("conversations.replies").len(), 1);
}

#[tokio::test]
async fn two_refused_calls_pause_their_method_until_the_later_wait_ends() {
    let short = Duration::from_secs(1);
    for waits in [[PAUSE, short], [short, PAUSE]] {
        let (capture, _guard) = capture_spans();
        let refusals = waits.map(|wait| (Arc::new(tokio::sync::Notify::new()), wait));
        let releases = refusals.clone().map(|(release, _)| release);
        let slack_api = ScriptedSlack::start(move |_, nth| match refusals.get(nth - 1) {
            Some((release, wait)) => Reply::ThrottledOnRelease(Arc::clone(release), *wait),
            None => Reply::Taken,
        });
        let driver = slack(&slack_api.base).driver();
        let progress = driver.progress().expect("Slack edits its progress");
        let line = fixture_liveness()[&ConversationKind::DirectMessage]
            .templates
            .working(ProgressDetail::Plain, &Default::default());
        let (first, second) = (progress_message("d0123abc"), progress_message("d0456def"));

        // Both calls are out before either answer, and the first answer is handled before the second.
        tokio::join!(
            async {
                progress
                    .edit(&first, &line, false)
                    .await
                    .expect_err("Slack asks for a pause");
                releases[1].notify_one();
            },
            async {
                slack_api.reached("chat.update", 1).await;
                progress
                    .edit(&second, &line, false)
                    .await
                    .expect_err("Slack asks for a pause");
            },
            async {
                slack_api.reached("chat.update", 2).await;
                releases[0].notify_one();
            },
        );
        let started = capture.events_where(
            "dekopon_gatewayd",
            &[
                ("event", "gateway_slack_cooldown_started"),
                ("slack.method", "chat.update"),
            ],
        );
        assert_eq!(
            started
                .iter()
                .map(|event| event.field("cooldown_ms").map(str::to_owned))
                .collect::<Vec<_>>(),
            waits.map(|wait| Some(wait.as_millis().to_string()))
        );

        pass(Duration::from_secs(2)).await;
        let held = progress.edit(&first, &line, false).await;
        assert!(
            matches!(held, Err(TransportError::ProgressCooldown)),
            "the longer wait holds after {waits:?}: {held:?}"
        );
        assert_eq!(slack_api.of("chat.update").len(), 2);

        pass(PAUSE).await;
        progress
            .edit(&first, &line, false)
            .await
            .expect("the pause has ended");
    }
}

#[tokio::test]
async fn throttled_marks_are_removed_after_the_pause_by_a_turn_that_already_ended() {
    let slack_api = ScriptedSlack::start(|method, nth| match (method, nth) {
        ("chat.delete" | "reactions.remove", 1) => Reply::Throttled,
        _ => answer_is_posted(method),
    });
    let driver = slack(&slack_api.base).driver();
    let (policy, _sink) = begin(&driver, "d0123abc");
    slack_api.reached("chat.postMessage", 1).await;
    answer_turn(policy).await;
    settle().await;
    for method in ["chat.delete", "reactions.remove"] {
        assert_eq!(
            slack_api.of(method).len(),
            1,
            "{method} waits for its pause"
        );
    }

    pass(PAUSE).await;
    for method in ["chat.delete", "reactions.remove"] {
        slack_api.reached(method, 2).await;
        let calls = slack_api.of(method);
        assert_eq!(calls[0], calls[1], "{method}");
    }
}

#[tokio::test]
async fn a_mark_held_back_by_another_chats_pause_is_removed_once_it_ends() {
    let slack_api = ScriptedSlack::start(|method, nth| match (method, nth) {
        ("chat.delete", 1) => Reply::Throttled,
        _ => answer_is_posted(method),
    });
    let driver = slack(&slack_api.base).driver();
    driver
        .progress()
        .expect("Slack deletes its progress")
        .delete(&progress_message("d0456def"))
        .await
        .expect_err("Slack asks for a pause");
    let (policy, _sink) = begin(&driver, "d0123abc");
    slack_api.reached("chat.postMessage", 1).await;
    answer_turn(policy).await;
    settle().await;
    assert_eq!(slack_api.of("chat.delete").len(), 1, "the pause holds");

    pass(PAUSE).await;
    slack_api.reached("chat.delete", 3).await;
    let mut channels = slack_api.of("chat.delete")[1..]
        .iter()
        .map(|call| call["channel"].clone())
        .collect::<Vec<_>>();
    channels.sort_by_key(Value::to_string);
    assert_eq!(channels, ["d0123abc", "d0456def"]);
}

#[tokio::test]
async fn marks_whose_calls_never_answer_are_still_removed() {
    let slack_api = ScriptedSlack::start(|method, nth| match (method, nth) {
        ("reactions.add" | "chat.delete" | "reactions.remove", 1) => Reply::Never,
        _ => answer_is_posted(method),
    });
    let driver = slack(&slack_api.base).driver();
    let (policy, _sink) = begin(&driver, "d0123abc");
    slack_api.reached("reactions.add", 1).await;
    pass(Duration::from_secs(2)).await;
    slack_api.reached("chat.postMessage", 1).await;
    tokio::join!(answer_turn(policy), async {
        for method in ["chat.delete", "reactions.remove"] {
            slack_api.reached(method, 1).await;
            pass(Duration::from_secs(2)).await;
        }
    });
    slack_api.reached("chat.delete", 2).await;
    slack_api.reached("reactions.remove", 2).await;
}

#[tokio::test]
async fn a_dropped_call_neither_forgets_its_reaction_nor_loses_its_second_try() {
    let slack_api = ScriptedSlack::start(|_, nth| match nth {
        1 => Reply::Never,
        _ => Reply::Taken,
    });
    let driver = slack(&slack_api.base).driver();
    let reaction = driver.reaction().expect("Slack takes reactions");
    let target = target("d0123abc");
    for (method, present) in [("reactions.add", true), ("reactions.remove", false)] {
        tokio::select! {
            ended = reaction.set(&target, present) => panic!("nobody answers: {ended:?}"),
            () = slack_api.reached(method, 1) => {}
        }
    }
    slack_api.reached("reactions.remove", 2).await;
}

#[tokio::test]
async fn a_mark_refused_twice_is_left_and_said_so_once() {
    let (capture, _guard) = capture_spans();
    let slack_api = ScriptedSlack::start(|_, nth| match nth {
        1 => Reply::Throttled,
        _ => Reply::Refused("cant_delete_message"),
    });
    let driver = slack(&slack_api.base).driver();
    driver
        .progress()
        .expect("Slack deletes its progress")
        .delete(&progress_message("d0123abc"))
        .await
        .expect_err("Slack asks for a pause");
    pass(PAUSE).await;
    slack_api.reached("chat.delete", 2).await;
    pass(PAUSE).await;
    settle().await;
    assert_eq!(slack_api.of("chat.delete").len(), 2);
    let left = capture.events_where("dekopon_gatewayd", &[("event", "gateway_slack_mark_left")]);
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].field("slack.method"), Some("chat.delete"));
}

#[tokio::test]
async fn a_second_try_ends_with_the_driver() {
    let slack_api = ScriptedSlack::start(|_, _| Reply::Throttled);
    let transport = slack(&slack_api.base);
    let driver = transport.driver();
    driver
        .progress()
        .expect("Slack deletes its progress")
        .delete(&progress_message("d0123abc"))
        .await
        .expect_err("Slack asks for a pause");
    drop(driver);
    drop(transport);
    pass(PAUSE).await;
    settle().await;
    assert_eq!(slack_api.of("chat.delete").len(), 1);
}

#[tokio::test]
async fn an_idle_status_is_tried_again_unless_the_thread_is_working_by_then() {
    for (next_turn, expected) in [(false, 2), (true, 1)] {
        let slack_api = ScriptedSlack::start(|_, nth| match nth {
            1 => Reply::Throttled,
            _ => Reply::Taken,
        });
        let driver = slack_with(
            &slack_api.base,
            SlackExperience::Agent,
            LivenessConfig::default(),
        )
        .driver();
        let status = driver.status().expect("the agent experience has a status");
        let target = target("d0123abc");
        status
            .set(&target, Status::Idle)
            .await
            .expect_err("Slack asks for a pause");
        if next_turn {
            status
                .set(&target, Status::Working)
                .await
                .expect_err("the pause holds it back");
        }
        pass(PAUSE).await;
        settle().await;
        let calls = slack_api.of("agents.sessions.setStatus");
        assert_eq!(calls.len(), expected, "{calls:?}");
        assert!(calls.iter().all(|call| call["status"] == "active"));
    }
}

#[tokio::test]
async fn a_reaction_slack_refused_to_add_is_ours_only_if_it_was_before() {
    for (ours, removals) in [(false, 0), (true, 1)] {
        let slack_api = ScriptedSlack::start(move |method, nth| match (method, nth) {
            ("reactions.add", 1) if ours => Reply::Taken,
            ("reactions.add", _) => Reply::Refused("already_reacted"),
            _ => Reply::Taken,
        });
        let driver = slack(&slack_api.base).driver();
        let reaction = driver.reaction().expect("Slack takes reactions");
        let target = target("d0123abc");
        for present in [true, true, false] {
            reaction
                .set(&target, present)
                .await
                .expect("the reaction is as asked");
        }
        assert_eq!(slack_api.of("reactions.remove").len(), removals);
    }
}

#[tokio::test]
async fn a_second_try_joins_the_turns_trace_without_holding_its_span_open() {
    use tracing::Instrument as _;

    let (provider, exported, _guard) = slack_requests::exporting();
    let slack_api = ScriptedSlack::start(|_, nth| match nth {
        1 => Reply::Throttled,
        _ => Reply::Taken,
    });
    let driver = slack(&slack_api.base).driver();
    async {
        driver
            .progress()
            .expect("Slack deletes its progress")
            .delete(&progress_message("d0123abc"))
            .await
            .expect_err("Slack asks for a pause");
    }
    .instrument(tracing::info_span!("turn"))
    .await;
    provider.force_flush().unwrap();
    let turn = exported
        .0
        .lock()
        .iter()
        .find(|span| span.name == "turn")
        .expect("the turn's span ends while its second try waits")
        .span_context
        .trace_id();

    pass(PAUSE).await;
    slack_api.reached("chat.delete", 2).await;
    settle().await;
    provider.force_flush().unwrap();
    let traces = slack_requests::requests(&exported)
        .iter()
        .map(|call| call.span_context.trace_id())
        .collect::<Vec<_>>();
    assert_eq!(traces, [turn, turn]);
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn only_so_many_second_tries_wait_and_the_next_says_its_mark_is_left() {
    let (capture, _guard) = capture_spans();
    let slack_api = ScriptedSlack::start(|_, _| Reply::Throttled);
    let driver = slack(&slack_api.base).driver();
    let progress = driver.progress().expect("Slack deletes its progress");
    let left = || {
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("event", "gateway_slack_mark_left"), ("error.type", "full")],
            )
            .len()
    };
    for _ in 0..64 {
        progress
            .delete(&progress_message("d0123abc"))
            .await
            .expect_err("the pause holds it back");
    }
    assert_eq!(left(), 0);
    progress
        .delete(&progress_message("d0123abc"))
        .await
        .expect_err("the pause holds it back");
    assert_eq!(left(), 1);
}
