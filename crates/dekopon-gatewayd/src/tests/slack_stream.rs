use super::{
    failover::{answer_events, chain, dropped_after, streaming_settings, turn},
    jobs_e2e::{finished, job_route, job_routes, runner_with_jobs, settled},
    reply_attachments::{post_listing, post_proposal},
    slack_removals::{PAUSE, Reply, ScriptedSlack, pass, settle, target},
    slack_requests::{exporting, field, requests},
    *,
};
use crate::{
    progress::{
        Footer, ProgressAdapter, ProgressInputs, ProgressPolicy, StopCause, Terminal, Visibility,
        note_event,
    },
    session::SessionCancellation,
    transport::slack::notification_length,
};
use dekopon_agent::{
    CancelSource, CancelVia, ProgressEvent, ProgressNote, ProgressSink as _, StepOutcome,
};
use dekopon_model::TurnEvent;
use tokio::time::Instant;

const CHANNEL: &str = "c0123abc";
const ROOT: &str = "1700000000.000001";
const CLOSED: &str = "message_not_in_streaming_state";
const STREAMING: [&str; 3] = ["chat.startStream", "chat.appendStream", "chat.stopStream"];

struct Turn {
    policy: ProgressPolicy,
    sink: Arc<ProgressAdapter>,
    cancellation: SessionCancellation,
}

impl Turn {
    fn start(slack: &ScriptedSlack) -> Self {
        Self::with(slack, ProgressSurface::Off, true)
    }

    fn with(slack: &ScriptedSlack, progress: ProgressSurface, stream: bool) -> Self {
        Self::on(slack, progress, stream, Some(ROOT))
    }

    fn on(
        slack: &ScriptedSlack,
        progress: ProgressSurface,
        stream: bool,
        thread: Option<&str>,
    ) -> Self {
        let cancellation = SessionCancellation::new();
        let driver = crate::tests::slack(&slack.base).driver();
        let (policy, sink) = ProgressPolicy::start(ProgressInputs {
            turn: std::sync::Arc::default(),
            driver,
            target: Some(target(CHANNEL)),
            reply: ReplyTarget::Slack {
                channel: CHANNEL.to_owned(),
                thread_ts: thread.map(str::to_owned),
            },
            transport: "workspace-slack".to_owned(),
            detail: ProgressDetail::Plain,
            settings: LivenessSettings {
                progress,
                stream,
                ..Default::default()
            },
            cancellation: cancellation.clone(),
            max_duration: None,
            visibility: Visibility::Normal,
            sign: None,
        });
        sink.emit(ProgressEvent::Started {
            agent: "tester".to_owned(),
            max_steps: 100,
        });
        Self {
            policy,
            sink,
            cancellation,
        }
    }

    fn write(&self, step: u32, text: &str) {
        let delta = dekopon_test_support::scripted_text(&[delta(text)]);
        self.sink.emit(ProgressEvent::TextDelta {
            step,
            cumulative_chars: text.chars().count(),
            text: delta,
        });
    }

    fn command(&self, step: u32) {
        self.sink.emit(ProgressEvent::Answered {
            step,
            tool_calls: 1,
            duration: Duration::ZERO,
            first_delta: None,
        });
        self.sink.emit(ProgressEvent::StepStarted {
            remark: None,
            doing: Some(ProgressNote::working(&format!("Step {step}"))),
            command: None,
        });
        self.sink.emit(ProgressEvent::StepFinished {
            outcome: StepOutcome::Finished,
        });
    }

    async fn write_all(&self, slack: &ScriptedSlack, step: u32, pieces: &[String]) {
        for (index, piece) in pieces.iter().enumerate() {
            self.write(step, piece);
            match index {
                0 => slack.reached("chat.startStream", 1).await,
                _ => {
                    pass(Duration::from_secs(3)).await;
                    slack.reached("chat.appendStream", index).await;
                }
            }
            settle().await;
        }
    }

    async fn end(mut self, terminal: Terminal) -> crate::progress::Delivery {
        self.policy.terminal(terminal).await
    }

    fn answering(self, text: &str) -> tokio::task::JoinHandle<()> {
        let text = text.to_owned();
        tokio::spawn(async move { self.answer(&text).await })
    }

    async fn answer(self, text: &str) {
        assert!(self.end(Terminal::Answered(signed(text))).await.accepted());
    }
}

pub(super) fn delta(text: &str) -> TurnEvent {
    let chunk = json!({"choices": [{"index": 0, "delta": {"content": text}}]});
    dekopon_model::events_from_transcript(
        &format!("data: {chunk}\n\ndata: [DONE]\n\n"),
        dekopon_model::TranscriptDialect::ChatCompletions,
    )
    .expect("the transcript parses")
    .into_iter()
    .find(|event| matches!(event, TurnEvent::TextDelta(_)))
    .expect("the transcript holds text")
}

fn signed(text: &str) -> OutboundReply {
    let footer = Footer::new(&["model".to_owned()], 1, Duration::from_secs(4));
    OutboundReply::text(text).with_footer(Some(footer))
}

fn words(prefix: &str, count: usize) -> String {
    (0..count)
        .map(|number| format!("{prefix}{number:03}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn pieces(count: usize, chars: usize) -> Vec<String> {
    let text = words("w", count * chars / 5 + 1);
    let cut: Vec<char> = text.chars().take(count * chars).collect();
    cut.chunks(chars)
        .map(|piece| piece.iter().collect())
        .collect()
}

fn taken() -> ScriptedSlack {
    ScriptedSlack::start(|_, _| Reply::Taken)
}

fn slack_taking_files(
    script: impl Fn(&str, usize) -> Reply + Send + Sync + 'static,
) -> ScriptedSlack {
    let base = Arc::new(Mutex::new(String::new()));
    let uploads = Arc::clone(&base);
    let slack = ScriptedSlack::start(move |method, nth| match method {
        "files.getUploadURLExternal" => Reply::Says(json!({
            "ok": true, "file_id": "f1", "upload_url": format!("{}/upload", uploads.lock()),
        })),
        "files.completeUploadExternal" => {
            Reply::Says(json!({ "ok": true, "files": [{ "id": "f1" }] }))
        }
        "files.info" => Reply::Says(json!({ "ok": true, "file": { "shares": { "public": {
            CHANNEL: [{ "ts": "1700000002.000001", "thread_ts": ROOT }]
        } } } })),
        _ => script(method, nth),
    });
    base.lock().clone_from(&slack.base);
    slack
}

fn blocks(message: &Value) -> Value {
    let mut blocks = message["blocks"].clone();
    for block in blocks.as_array_mut().expect("the message has blocks") {
        block.as_object_mut().unwrap().remove("block_id");
    }
    blocks
}

async fn sent_whole(text: &str) -> Value {
    let slack = taken();
    let turn = Turn::with(&slack, ProgressSurface::Off, false);
    turn.write(1, text);
    settle().await;
    turn.answer(text).await;
    assert_eq!(methods(&slack), ["chat.postMessage"], "nothing streams");
    slack.thread().remove(0)
}

fn methods(slack: &ScriptedSlack) -> Vec<String> {
    let calls = slack.calls.lock();
    calls
        .iter()
        .map(|(method, _)| method.clone())
        .filter(|method| method.starts_with("chat."))
        .collect()
}

async fn assert_whole_and_once(slack: &ScriptedSlack, text: &str) {
    settle().await;
    let thread = slack.thread();
    assert_eq!(thread.len(), 1, "{thread:?}");
    assert_eq!(blocks(&thread[0]), blocks(&sent_whole(text).await));
}

fn plan_rows(message: &Value) -> usize {
    message["blocks"][0]["tasks"].as_array().map_or(0, Vec::len)
}

#[tokio::test]
async fn an_answer_appears_as_it_is_written_and_ends_as_the_same_answer_sent_whole() {
    let slack = taken();
    let turn = Turn::start(&slack);
    let pieces = pieces(6, 230);
    let answer = pieces.concat();
    turn.write_all(&slack, 1, &pieces).await;
    turn.answer(&answer).await;

    let mut expected = vec!["chat.startStream"];
    expected.extend(["chat.appendStream"; 5]);
    expected.extend(["chat.stopStream", "chat.update"]);
    assert_eq!(methods(&slack), expected);
    let start = slack.of("chat.startStream").remove(0);
    assert_eq!(start["thread_ts"], ROOT);
    assert_eq!(start["recipient_user_id"], "u9xyz");
    assert_eq!(start["recipient_team_id"], "T0123ABC");
    let sent: Vec<String> = STREAMING
        .iter()
        .flat_map(|method| slack.of(method))
        .filter_map(|body| body["markdown_text"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(sent.concat(), answer, "nothing is lost or sent twice");
    for piece in &sent[..sent.len() - 1] {
        assert!(piece.ends_with(' '), "{piece:?}");
        assert!(!piece.starts_with(' '), "{piece:?}");
    }
    assert_whole_and_once(&slack, &answer).await;
    assert_eq!(slack.of("chat.update")[0]["text"], answer);
}

fn repeated(text: &str, chars: usize) -> String {
    text.chars().cycle().take(chars).collect()
}

fn assert_shortened_preview(update: &Value, answer: &str) {
    let shown = update["text"].as_str().unwrap();
    let prefix = shown
        .strip_suffix("\n\nPreview shortened. See the message blocks for the full text.")
        .expect("a shortened preview points to the full text");
    assert!(
        !prefix.is_empty() && answer.starts_with(prefix),
        "{prefix:?}"
    );
    assert!(notification_length(shown) <= 3_000);
}

#[tokio::test]
async fn an_answer_past_an_edits_text_limit_as_slack_counts_it_still_ends_in_place() {
    for answer in [
        pieces(3, 2_000).concat(),
        format!("> `a > b` & more ✅\n\n{}", words("w", 1_000)),
        repeated("a < b & c > d ✅ ", 5_000),
        repeated("🤭", 5_000),
    ] {
        let slack = taken();
        let turn = Turn::start(&slack);
        turn.write(1, &answer);
        slack.reached("chat.startStream", 1).await;
        turn.answer(&answer).await;
        assert_whole_and_once(&slack, &answer).await;
        assert!(slack.of("chat.delete").is_empty());
        assert!(slack.of("chat.postMessage").is_empty());
        let end = slack.of("chat.update").remove(0);
        assert_eq!(end["blocks"][0]["text"], answer);
        assert_shortened_preview(&end, &answer);
    }
}

#[tokio::test]
async fn every_edit_that_fits_a_message_keeps_its_text_within_slacks_count() {
    let slack = taken();
    let driver = crate::tests::slack(&slack.base).driver();
    let thread = ReplyTarget::Slack {
        channel: CHANNEL.to_owned(),
        thread_ts: Some(ROOT.to_owned()),
    };
    driver
        .reply(&thread, OutboundReply::text("hello"))
        .await
        .expect("the post is taken");
    let posted = crate::transport::MessageRef {
        target: target(CHANNEL),
        id: "1700000000.000100".to_owned(),
    };
    let text = repeated("a < b & c > d ✅ ", 4_000);
    let progress = driver.progress().expect("Slack edits its progress");
    let line = crate::progress::ProgressText::for_test(&text);
    progress
        .edit(&posted, &line)
        .await
        .expect("the live line is taken");
    let context = crate::transport::slack::PostContext::reply(thread);
    let at_limit = "✅".repeat(50);
    assert_eq!(notification_length(&at_limit), 3_000);
    let over_limit = format!("{at_limit}x");
    let answers = [&text, &at_limit, &over_limit];
    for answer in answers {
        driver
            .slack()
            .expect("a Slack driver")
            .act_on_message(
                &context,
                dekopon_agent::attachment::MessageAction::Edit {
                    ts: &posted.id,
                    text: answer,
                },
            )
            .await
            .expect("the agent's own edit is taken");
    }
    let edits = slack.of("chat.update");
    assert_eq!(edits.len(), 1 + answers.len());
    assert_eq!(edits[0]["blocks"][0]["text"], text);
    assert!(text.starts_with(edits[0]["text"].as_str().unwrap()));
    for (edit, answer) in edits[1..].iter().zip(answers) {
        assert_eq!(edit["blocks"][0]["text"], *answer);
        if notification_length(answer) <= 3_000 {
            assert_eq!(edit["text"], *answer);
        } else {
            assert_shortened_preview(edit, answer);
        }
    }
}

#[tokio::test]
async fn a_refused_last_edit_leaves_slacks_code_in_the_trace_and_the_answer_is_posted() {
    let (provider, exported, _guard) = exporting();
    let slack = ScriptedSlack::start(|method, _| match method {
        "chat.update" => Reply::Refused("cant_update_message"),
        _ => Reply::Taken,
    });
    let turn = Turn::start(&slack);
    let answer = words("w", 90);
    turn.write(1, &answer);
    slack.reached("chat.startStream", 1).await;
    turn.answer(&answer).await;
    assert_eq!(slack.of("chat.delete").len(), 1);
    assert_eq!(slack.of("chat.postMessage").len(), 1);
    provider.force_flush().unwrap();
    let refused: Vec<_> = requests(&exported)
        .iter()
        .filter(|span| field(&span.attributes, "slack.method").as_deref() == Some("chat.update"))
        .map(|span| field(&span.attributes, "slack.error"))
        .collect();
    assert_eq!(refused, [Some("cant_update_message".to_owned())]);
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn an_answer_over_twelve_thousand_characters_arrives_whole_and_once() {
    let slack = taken();
    let turn = Turn::start(&slack);
    let pieces = pieces(5, 3_000);
    let answer = pieces.concat();
    turn.write_all(&slack, 1, &pieces[..3]).await;
    for piece in &pieces[3..] {
        turn.write(1, piece);
        pass(Duration::from_secs(3)).await;
        settle().await;
    }
    turn.answer(&answer).await;
    settle().await;
    let streamed: usize = STREAMING
        .iter()
        .flat_map(|method| slack.of(method))
        .filter_map(|body| Some(body["markdown_text"].as_str()?.chars().count()))
        .sum();
    assert!(streamed <= 12_000, "{streamed}");
    let whole = taken();
    Turn::with(&whole, ProgressSurface::Off, false)
        .answer(&answer)
        .await;
    let parts = |slack: &ScriptedSlack| slack.thread().iter().map(blocks).collect::<Vec<_>>();
    assert_eq!(parts(&slack).len(), 2, "two parts and no partial");
    assert_eq!(parts(&slack), parts(&whole));
}

#[tokio::test]
async fn an_answer_that_takes_over_ten_minutes_arrives_whole_and_once() {
    let started = Arc::new(Mutex::new(None));
    let slack = ScriptedSlack::start(move |method, _| {
        let mut started = started.lock();
        let age = started.get_or_insert_with(Instant::now).elapsed();
        let streams = matches!(method, "chat.appendStream" | "chat.stopStream");
        if streams && age > Duration::from_mins(10) {
            Reply::Refused(CLOSED)
        } else {
            Reply::Taken
        }
    });
    let turn = Turn::start(&slack);
    let pieces = pieces(4, 230);
    let answer = pieces.concat();
    turn.write_all(&slack, 1, &pieces[..2]).await;
    pass(Duration::from_mins(11)).await;
    for piece in &pieces[2..] {
        turn.write(1, piece);
        pass(Duration::from_secs(3)).await;
        settle().await;
    }
    turn.answer(&answer).await;
    assert_eq!(slack.of("chat.appendStream").len(), 2, "one is refused");
    assert_eq!(slack.of("chat.postMessage").len(), 1);
    assert_whole_and_once(&slack, &answer).await;
}

#[tokio::test]
async fn a_throttled_start_or_append_waits_and_then_sends_what_it_missed_together() {
    for (throttled, starts, appends) in [("chat.startStream", 2, 0), ("chat.appendStream", 1, 2)] {
        let slack = ScriptedSlack::start(move |method, nth| {
            if method == throttled && nth == 1 {
                Reply::Throttled
            } else {
                Reply::Taken
            }
        });
        let turn = Turn::start(&slack);
        let pieces = pieces(5, 230);
        let answer = pieces.concat();
        for piece in &pieces {
            turn.write(1, piece);
            settle().await;
            pass(Duration::from_secs(3)).await;
            settle().await;
        }
        assert_eq!(slack.of(throttled).len(), 1, "{throttled} waits");
        pass(PAUSE).await;
        slack.reached(throttled, 2).await;
        settle().await;
        assert_eq!(slack.of("chat.startStream").len(), starts);
        assert_eq!(slack.of("chat.appendStream").len(), appends);
        let shown = slack.thread().remove(0)["text"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(answer.starts_with(&shown) && answer.len() - shown.len() < 6);
        turn.answer(&answer).await;
        assert_whole_and_once(&slack, &answer).await;
    }
}

#[tokio::test]
async fn whatever_slack_refuses_the_answer_arrives_whole_and_once() {
    for (method, refused) in [
        (
            "chat.startStream",
            Reply::Refused("missing_recipient_team_id"),
        ),
        ("chat.appendStream", Reply::Refused(CLOSED)),
        ("chat.appendStream", Reply::Refused("internal_error")),
        ("chat.stopStream", Reply::Refused(CLOSED)),
        ("chat.stopStream", Reply::Refused("internal_error")),
        ("chat.update", Reply::Refused("cant_update_message")),
        ("chat.update", Reply::Throttled),
    ] {
        let waits = matches!(refused, Reply::Throttled);
        let slack = ScriptedSlack::start(move |called, _| {
            if called == method {
                refused.clone()
            } else {
                Reply::Taken
            }
        });
        let turn = Turn::start(&slack);
        let pieces = pieces(2, 230);
        let answer = pieces.concat();
        for piece in &pieces {
            turn.write(1, piece);
            settle().await;
            pass(Duration::from_secs(3)).await;
            settle().await;
        }
        if waits {
            let answering = turn.answering(&answer);
            slack.reached(method, 1).await;
            settle().await;
            pass(PAUSE).await;
            answering.await.expect("the answer is accepted");
        } else {
            turn.answer(&answer).await;
        }
        assert_whole_and_once(&slack, &answer).await;
        assert!(slack.of("chat.startStream").len() <= 1, "{method}");
    }
}

#[tokio::test]
async fn a_throttled_stop_or_last_edit_is_waited_out_and_the_answer_never_shows_twice() {
    for throttled in ["chat.stopStream", "chat.update"] {
        let slack = ScriptedSlack::start(move |method, nth| {
            if method == throttled && nth == 1 {
                Reply::Throttled
            } else {
                Reply::Taken
            }
        });
        let turn = Turn::start(&slack);
        // The first piece of a text without spaces already holds all of it.
        let answer = "\u{5b57}".repeat(200);
        turn.write_all(&slack, 1, std::slice::from_ref(&answer))
            .await;
        let answering = turn.answering(&answer);
        slack.reached(throttled, 1).await;
        settle().await;
        assert_eq!(slack.thread().len(), 1, "{throttled}");
        assert!(!answering.is_finished(), "{throttled}");
        pass(PAUSE).await;
        answering.await.expect("the answer is accepted");
        assert!(slack.of("chat.postMessage").is_empty(), "{throttled}");
        assert!(slack.of("chat.delete").is_empty(), "{throttled}");
        assert_whole_and_once(&slack, &answer).await;
    }
}

#[tokio::test]
async fn what_replaces_a_partial_waits_until_the_partial_is_gone() {
    enum Left {
        TooLong,
        Refused,
        Reset,
    }
    for left in [Left::TooLong, Left::Refused, Left::Reset] {
        let refuses = matches!(left, Left::Refused);
        let slack = ScriptedSlack::start(move |method, nth| match (method, nth) {
            ("chat.delete", 1) => Reply::Throttled,
            ("chat.update", _) if refuses => Reply::Refused("cant_update_message"),
            _ => Reply::Taken,
        });
        let turn = Turn::start(&slack);
        let pieces = pieces(5, 3_000);
        turn.write_all(&slack, 1, &pieces[..1]).await;
        let answer = match left {
            Left::TooLong => pieces.concat(),
            Left::Refused => pieces[0].clone(),
            Left::Reset => {
                turn.command(1);
                slack.reached("chat.delete", 1).await;
                settle().await;
                let next = words("next", 80);
                turn.write(2, &next);
                pass(Duration::from_secs(3)).await;
                settle().await;
                assert_eq!(slack.of("chat.startStream").len(), 1, "the old one shows");
                next
            }
        };
        let answering = turn.answering(&answer);
        slack.reached("chat.delete", 1).await;
        settle().await;
        assert!(slack.of("chat.postMessage").is_empty());
        assert_eq!(slack.thread().len(), 1);
        pass(PAUSE).await;
        answering.await.expect("the answer is accepted");
        let whole = taken();
        Turn::with(&whole, ProgressSurface::Off, false)
            .answer(&answer)
            .await;
        let parts = |slack: &ScriptedSlack| slack.thread().iter().map(blocks).collect::<Vec<_>>();
        assert_eq!(parts(&slack), parts(&whole));
    }
}

#[tokio::test]
async fn a_stop_before_the_whole_answer_is_posted_leaves_the_text_that_was_showing() {
    #[derive(Debug)]
    enum Left {
        TooLong,
        WideTable,
        LastEditRefused,
        StreamClosed,
    }
    let off = ProgressSurface::Off;
    for (held, left, files, progress) in [
        ("chat.delete", Left::TooLong, 0, off),
        ("chat.delete", Left::TooLong, 1, off),
        ("chat.postMessage", Left::TooLong, 0, off),
        ("chat.delete", Left::WideTable, 0, off),
        ("chat.delete", Left::LastEditRefused, 0, off),
        ("chat.delete", Left::LastEditRefused, 1, off),
        ("chat.postMessage", Left::LastEditRefused, 0, off),
        ("chat.delete", Left::StreamClosed, 0, off),
        ("chat.postMessage", Left::StreamClosed, 0, off),
    ] {
        let case = format!("{held}, {left:?}, {files} files, {progress:?}");
        let (edit, stop) = match left {
            Left::TooLong | Left::WideTable => (Reply::Taken, Reply::Taken),
            Left::LastEditRefused => (Reply::Refused("cant_update_message"), Reply::Taken),
            Left::StreamClosed => (Reply::Taken, Reply::Refused(CLOSED)),
        };
        let slack = ScriptedSlack::start(move |method, nth| match (method, nth) {
            _ if method == held && nth == 1 => Reply::Throttled,
            ("chat.update", _) => edit.clone(),
            ("chat.stopStream", _) => stop.clone(),
            _ => Reply::Taken,
        });
        let mut turn = Turn::with(&slack, progress, true);
        let written = pieces(1, 3_000).remove(0);
        turn.write_all(&slack, 1, std::slice::from_ref(&written))
            .await;
        let before = slack.thread();
        let beside = before.len() - 1;
        assert_eq!(beside, 0, "{case}");
        let partial = before[beside]["text"].as_str().unwrap().to_owned();
        let mut reply = signed(&written);
        reply.images = generated_images(files);
        let shown = match left {
            Left::TooLong => {
                reply.text.push_str(&words(" more", 2_000));
                partial.trim_end()
            }
            Left::WideTable => {
                let columns = 21;
                let row = |cell: &str| format!("|{}", format!("{cell}|").repeat(columns));
                let table = [row("a"), row("-"), row("1")].join("\n");
                reply.text.push_str(&format!("\n\n{table}\n"));
                partial.trim_end()
            }
            Left::LastEditRefused => &written,
            Left::StreamClosed => {
                reply.text.push_str(" and words nobody has seen");
                partial.trim_end()
            }
        };
        let cancellation = turn.cancellation.clone();
        assert!(cancellation.complete(), "only the answer is left");
        let answering = tokio::spawn(async move {
            let delivery = turn.policy.terminal(Terminal::Answered(reply)).await;
            (delivery, turn.policy.accepted_text())
        });
        slack.reached(held, 1).await;
        settle().await;
        let stop = CancelSource::User {
            via: CancelVia::NativeStop,
        };
        assert!(cancellation.cancel(stop), "{case}: the Stop counts");
        settle().await;
        if held == "chat.delete" {
            let showing = slack.thread().len();
            assert_eq!(showing, before.len(), "{case}: it shows until it can go");
        }
        pass(PAUSE).await;
        let (delivery, accepted) = answering.await.expect("the turn ends");
        settle().await;
        let thread = slack.thread();
        assert_eq!(thread.len(), 1, "{case}: {thread:?}");
        let stopped = crate::session::STOPPED_REPLY;
        let whole = format!("{shown}\n\n{stopped}");
        assert_eq!(thread[0]["blocks"][0]["text"], whole, "{case}");
        assert_eq!(thread[0]["thread_ts"], ROOT, "{case}");
        assert!(
            slack.of("files.completeUploadExternal").is_empty(),
            "{case}"
        );
        assert_eq!(accepted.as_deref(), Some(shown), "{case}");
        assert!(
            matches!(delivery.words, crate::progress::Words::Stopped { confirmed } if confirmed == shown.len()),
            "{case}: {delivery:?}"
        );
    }
}

#[tokio::test]
async fn a_reader_stop_at_the_last_write_keeps_only_the_preview_and_sends_no_files() {
    for (stop_at, extra) in [
        (1, " unseen".to_owned()),
        (1, words(" more", 2_000)),
        (2, " unseen".to_owned()),
    ] {
        let slack = slack_taking_files(move |method, nth| match method {
            "chat.stopStream" if nth == stop_at => Reply::Refused("stopped_by_user"),
            "chat.stopStream" => Reply::Refused(CLOSED),
            _ => Reply::Taken,
        });
        let mut turn = Turn::start(&slack);
        let pieces = pieces(2, 300);
        turn.write_all(&slack, 1, &pieces).await;
        let shown = slack.thread()[0]["text"]
            .as_str()
            .unwrap()
            .trim_end()
            .to_owned();
        let mut reply = signed(&format!("{}{extra}", pieces.concat()));
        reply.images = generated_images(1);
        assert!(turn.cancellation.complete());
        let delivery = turn.policy.terminal(Terminal::Answered(reply)).await;
        let stops = slack.of("chat.stopStream");
        assert_eq!(stops.len(), stop_at);
        assert_eq!(stops[0]["markdown_text"].is_string(), extra == " unseen");
        assert!(slack.of("files.getUploadURLExternal").is_empty());
        assert_eq!(
            turn.cancellation.source(),
            Some(CancelSource::User {
                via: CancelVia::NativeStop
            })
        );
        assert_eq!(
            delivery.words,
            crate::progress::Words::Stopped {
                confirmed: shown.len()
            }
        );
        assert_eq!(turn.policy.accepted_text().as_deref(), Some(shown.as_str()));
        assert_stopped_once(
            &slack,
            &format!("{shown}\n\n{}", crate::session::STOPPED_REPLY),
        );
    }
}

#[tokio::test]
async fn a_reader_stop_on_the_removal_retry_prevents_replacement_and_upload() {
    let slack = slack_taking_files(|method, nth| match (method, nth) {
        ("chat.stopStream", 1) => Reply::Refused("internal_error"),
        ("chat.stopStream", 2) => Reply::Refused("stopped_by_user"),
        _ => Reply::Taken,
    });
    let turn = Turn::start(&slack);
    let preview = pieces(1, 300);
    turn.write_all(&slack, 1, &preview).await;
    let shown = slack.thread()[0]["text"]
        .as_str()
        .unwrap()
        .trim_end()
        .to_owned();
    let mut reply = signed(&format!("{}{}", preview[0], words(" more", 2_000)));
    reply.images = generated_images(1);
    assert!(turn.cancellation.complete());
    let delivery = turn.end(Terminal::Answered(reply)).await;
    assert_eq!(slack.of("chat.stopStream").len(), 2);
    assert!(slack.of("files.getUploadURLExternal").is_empty());
    assert_eq!(
        delivery.words,
        crate::progress::Words::Stopped {
            confirmed: shown.len()
        }
    );
    assert_stopped_once(
        &slack,
        &format!("{shown}\n\n{}", crate::session::STOPPED_REPLY),
    );
}

#[tokio::test]
async fn a_stopped_preview_is_never_reposted_when_the_edit_is_uncertain_or_refused() {
    let short = || vec![format!("short preview {}", "x".repeat(300))];
    for (preview, update) in [
        (short(), Reply::Never),
        (short(), Reply::Refused("internal_error")),
        (short(), Reply::Refused("cant_update_message")),
        (pieces(1, 5_000), Reply::Taken),
    ] {
        let times_out = matches!(update, Reply::Never);
        let refused = matches!(update, Reply::Refused("cant_update_message"));
        let slack = ScriptedSlack::start(move |method, _| match method {
            "chat.stopStream" => Reply::Refused("stopped_by_user"),
            "chat.update" => update.clone(),
            "chat.delete" => Reply::Refused("cant_delete_message"),
            _ => Reply::Taken,
        });
        let turn = Turn::start(&slack);
        turn.write_all(&slack, 1, &preview).await;
        let shown = slack.thread()[0]["text"]
            .as_str()
            .unwrap()
            .trim_end()
            .to_owned();
        assert!(turn.cancellation.complete());
        let finish = tokio::spawn(turn.end(Terminal::Answered(signed(&format!(
            "{} unseen",
            preview[0]
        )))));
        if times_out {
            slack.reached("chat.update", 1).await;
            pass(Duration::from_secs(90)).await;
        }
        let delivery = finish.await.unwrap();
        assert_eq!(
            delivery.words,
            crate::progress::Words::Stopped {
                confirmed: shown.len()
            }
        );
        let edits = slack.of("chat.update");
        assert_eq!(edits.len(), 1);
        assert_eq!(
            delivery.reply_id.as_deref(),
            Some(edits[0]["ts"].as_str().unwrap())
        );
        assert_eq!(
            delivery.retained_excerpt,
            Some(crate::summary::excerpt(&shown))
        );
        assert_eq!(
            edits[0]["blocks"][0]["text"],
            format!("{shown}\n\n{}", crate::session::STOPPED_REPLY)
        );
        assert!(slack.of("chat.delete").is_empty());
        let posts = slack.of("chat.postMessage");
        assert_eq!(posts.len(), usize::from(refused));
        for post in posts {
            assert_eq!(post["text"], crate::session::STOPPED_REPLY);
        }
    }
}

#[tokio::test]
async fn a_stop_already_being_shown_never_restarts_the_stream_on_an_uncertain_edit() {
    let slack = ScriptedSlack::start(|method, _| match method {
        "chat.stopStream" => Reply::Refused("stopped_by_user"),
        "chat.update" => Reply::Refused("internal_error"),
        _ => Reply::Taken,
    });
    let turn = Turn::start(&slack);
    let draft = words("w", 80);
    turn.write_all(&slack, 1, std::slice::from_ref(&draft))
        .await;
    let cause = StopCause::Cancelled(CancelSource::User {
        via: CancelVia::NativeStop,
    });
    let delivery = turn.end(Terminal::Stopped(cause)).await;
    assert!(!delivery.accepted() && delivery.may_have_landed());
    assert_eq!(delivery.reply_id, None);
    assert_eq!(
        methods(&slack),
        ["chat.startStream", "chat.stopStream", "chat.update"]
    );
    assert_eq!(
        slack.of("chat.update")[0]["blocks"][0]["text"],
        format!("{draft}\n\n{}", crate::session::STOPPED_REPLY)
    );
}

#[tokio::test]
async fn a_refused_edit_after_a_reader_stop_still_posts_the_restart_instruction() {
    let slack = ScriptedSlack::start(|method, _| match method {
        "chat.stopStream" => Reply::Refused("stopped_by_user"),
        "chat.update" => Reply::Refused("cant_update_message"),
        _ => Reply::Taken,
    });
    let turn = Turn::start(&slack);
    turn.write_all(&slack, 1, &pieces(1, 300)).await;
    assert!(turn.cancellation.cancel(CancelSource::Restart));
    let line = crate::session::PickUp::WhenTold;
    let delivery = turn
        .end(Terminal::Stopped(StopCause::Restarted(line)))
        .await;
    assert!(delivery.accepted());
    let posts = slack.of("chat.postMessage");
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["text"], line.line());
}

fn assert_stopped_once(slack: &ScriptedSlack, expected: &str) {
    let writes: Vec<_> = ["chat.postMessage", "chat.update"]
        .into_iter()
        .flat_map(|method| slack.of(method))
        .collect();
    assert!(slack.of("chat.delete").is_empty());
    assert_eq!(writes.len(), 1, "{writes:?}");
    assert_eq!(writes[0]["text"], expected);
    assert_eq!(writes[0]["blocks"][0]["text"], expected);
    let thread = slack.thread();
    assert_eq!(thread.len(), 1, "{thread:?}");
    assert_eq!(thread[0]["text"], expected);
}

#[tokio::test]
async fn a_reader_stop_while_removing_a_preview_ends_the_turn_before_its_replacement() {
    let slack = ScriptedSlack::start(|method, _| match method {
        "chat.stopStream" => Reply::Refused("stopped_by_user"),
        _ => Reply::Taken,
    });
    let turn = Turn::start(&slack);
    turn.write_all(&slack, 1, &pieces(1, 300)).await;
    turn.sink.emit(ProgressEvent::Steered { step: 2 });
    let replacement = words("next", 80);
    turn.write(2, &replacement);
    slack.reached("chat.stopStream", 1).await;
    tokio::time::timeout(Duration::from_secs(5), turn.cancellation.cancelled())
        .await
        .expect("removing the preview stops the turn");
    let source = turn
        .cancellation
        .source()
        .expect("the reader stopped the turn");
    turn.end(Terminal::Stopped(StopCause::Cancelled(source)))
        .await;
    assert_eq!(slack.of("chat.startStream").len(), 1);
    assert_eq!(slack.of("chat.stopStream").len(), 1);
    assert_stopped_once(
        &slack,
        &format!("{replacement}\n\n{}", crate::session::STOPPED_REPLY),
    );
}

#[tokio::test]
async fn a_stop_is_refused_once_the_whole_answer_is_on_its_way_into_the_chat() {
    for held in ["chat.stopStream", "chat.update"] {
        let slack = ScriptedSlack::start(move |method, nth| {
            if method == held && nth == 1 {
                Reply::Throttled
            } else {
                Reply::Taken
            }
        });
        let mut turn = Turn::start(&slack);
        let answer = pieces(1, 300).remove(0);
        turn.write_all(&slack, 1, std::slice::from_ref(&answer))
            .await;
        let mut reply = signed(&answer);
        reply.images = generated_images(1);
        let cancellation = turn.cancellation.clone();
        assert!(cancellation.complete(), "only the answer is left");
        let answering =
            tokio::spawn(async move { turn.policy.terminal(Terminal::Answered(reply)).await });
        slack.reached(held, 1).await;
        settle().await;
        let stop = CancelSource::User {
            via: CancelVia::NativeStop,
        };
        assert!(!cancellation.cancel(stop), "{held}");
        pass(PAUSE).await;
        let delivery = answering.await.expect("the turn ends");
        assert!(
            !matches!(delivery.words, crate::progress::Words::Stopped { .. }),
            "{delivery:?}"
        );
        for message in slack.thread() {
            let text = message["text"].as_str().unwrap();
            assert!(!text.contains(crate::session::STOPPED_REPLY), "{text}");
        }
    }
}

#[derive(Clone)]
pub(super) struct PostsThenStreams {
    pub(super) script: Arc<ModelScript>,
    pub(super) written: BTreeMap<usize, Vec<String>>,
    pub(super) showing: Arc<Mutex<std::sync::mpsc::Receiver<()>>>,
}

impl ModelFactory for PostsThenStreams {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::new(self.clone()))
    }
}

impl ChatModel for PostsThenStreams {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        for written in self
            .written
            .get(&self.script.requests())
            .into_iter()
            .flatten()
        {
            assert!(on_event(delta(written)).is_continue());
            self.showing
                .lock()
                .recv_timeout(Duration::from_secs(10))
                .expect("the text shows");
        }
        ScriptedModel(Arc::clone(&self.script)).complete(messages, tools, options, on_event)
    }
}

#[tokio::test]
async fn text_put_back_after_a_stop_shows_below_the_turns_own_post_and_the_next_turn_knows() {
    let directory = temporary();
    let (broker, _) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(post_listing()),
            plain_response(post_proposal("first batch")),
            plain_response(ResponseEnvelope::invocation(
                record_success(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            )),
            plain_response(post_listing()),
        ],
    )
    .await;
    let written = pieces(1, 3_000).remove(0);
    let script = ModelScript::new([
        script_call("chat slack message post 'first batch'"),
        answer(&format!("{written}{}", words(" more", 2_000))),
        answer("Next."),
    ]);
    let (show, showing) = std::sync::mpsc::channel();
    let model = PostsThenStreams {
        script: Arc::clone(&script),
        written: BTreeMap::from([(1, vec![written.clone()])]),
        showing: Arc::new(Mutex::new(showing)),
    };
    let journal = temporary();
    let runner = journaled_runner(broker, Arc::new(model), journal.path());
    let route = streaming(persistent_route(model_config(), window()));
    let slack = ScriptedSlack::start(|method, nth| match (method, nth) {
        ("chat.postMessage", 2) => Reply::Throttled,
        _ => Reply::Taken,
    });
    let driver = crate::tests::slack(&slack.base).driver();
    let inbound = asked_in_a_thread();
    let stop = crate::transport::CancelRequest::of(&inbound);
    let mut next = inbound.clone();
    next.message_id = MessageId::Native("next".into());
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        inbound,
        Arc::clone(&driver),
    ));
    slack.reached("chat.startStream", 1).await;
    settle().await;
    let shown = slack.thread()[1]["text"].as_str().unwrap().to_owned();
    show.send(()).expect("the model waits");
    let replier = driver.slack().expect("a Slack driver");
    tokio::time::timeout(Duration::from_secs(10), replier.waiting_on_pause())
        .await
        .expect("the answer waits to retry");
    let until = replier
        .paused_until("chat.postMessage")
        .expect("the second post started a cooldown");
    assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
    tokio::time::timeout_at(until, replier.waiting_on_pause())
        .await
        .expect("the stopped preview waits on the same cooldown");
    pass(until - Instant::now()).await;
    session.await.unwrap();
    let thread = slack.thread();
    let texts: Vec<_> = thread.iter().map(|message| &message["text"]).collect();
    let stopped = crate::session::STOPPED_REPLY;
    let kept = format!("{}\n\n{stopped}", shown.trim_end());
    assert_eq!(texts, ["first batch", kept.as_str()]);

    run_session(runner, route, next, driver).await;
    let prompt = script.prompt(2);
    assert!(
        prompt
            .iter()
            .any(|(_, text)| text.contains(shown.trim_end())),
        "{prompt:?}"
    );
    let opening = &prompt.last().unwrap().1;
    assert!(
        opening.contains("The person saw only the part kept above."),
        "{opening}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_streamed_answer_a_message_held_back_ends_above_the_next_one_with_one_copy_of_each() {
    for (removal, streams) in [
        (Reply::Taken, 2),
        (Reply::Refused("cant_delete_message"), 1),
    ] {
        assert_one_copy_of_each(removal, streams).await;
    }
}

async fn assert_one_copy_of_each(removal: Reply, streams: usize) {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let report = words("report", 80);
    let aside = words("aside", 80);
    let (show, showing) = std::sync::mpsc::channel();
    let model = PostsThenStreams {
        script: ModelScript::new([answer(&report), answer(&aside)]),
        written: BTreeMap::from([(0, vec![report.clone()]), (1, vec![aside.clone()])]),
        showing: Arc::new(Mutex::new(showing)),
    };
    let runner = runner_with(broker, Arc::new(model), 4);
    let slack = ScriptedSlack::start(move |method, nth| match (method, nth) {
        ("chat.delete", 1) => removal.clone(),
        _ => Reply::Taken,
    });
    let driver = crate::tests::slack(&slack.base).driver();
    let mut route = streaming_route();
    route.steering = crate::config::Steering::Boundary;
    let inbound = asked_in_a_thread();
    let mut next = inbound.clone();
    next.message_id = MessageId::Native("next".into());
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        inbound,
        Arc::clone(&driver),
    ));
    slack.reached("chat.startStream", 1).await;
    run_session(runner, route, next, driver).await;
    show.send(()).expect("the first answer waits");
    slack.reached("chat.delete", 1).await;
    slack.reached("chat.startStream", streams).await;
    show.send(()).expect("the second answer waits");
    session.await.unwrap();
    settle().await;
    let thread = slack.thread();
    assert_eq!(thread.len(), 1, "{thread:?}");
    assert_eq!(
        thread[0]["blocks"][0]["text"],
        format!("{report}\n\n{aside}")
    );
}

#[tokio::test]
async fn a_streamed_message_slack_will_not_delete_becomes_the_start_of_the_reply() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Case {
        OneMessage,
        SeveralMessages,
        WithAFile,
        SameAnswer,
        EditRefused,
    }
    for case in [
        Case::OneMessage,
        Case::SeveralMessages,
        Case::WithAFile,
        Case::SameAnswer,
        Case::EditRefused,
    ] {
        let slack = slack_taking_files(move |method, nth| match (method, nth) {
            ("chat.delete", 1) => Reply::Refused("cant_delete_message"),
            ("chat.stopStream", _) if case == Case::SameAnswer => Reply::Refused("internal_error"),
            ("chat.update", _) if case == Case::EditRefused => {
                Reply::Refused("cant_update_message")
            }
            _ => Reply::Taken,
        });
        let turn = Turn::start(&slack);
        let report = if case == Case::SeveralMessages {
            pieces(5, 3_000)
        } else {
            pieces(1, 300)
        };
        turn.write_all(&slack, 1, &report[..1]).await;
        let mut text = report.concat();
        if case != Case::SameAnswer {
            turn.sink.emit(ProgressEvent::Steered { step: 2 });
            slack.reached("chat.delete", 1).await;
            settle().await;
            let aside = words("aside", 80);
            turn.write(2, &aside);
            pass(Duration::from_secs(3)).await;
            settle().await;
            text = format!("{text}\n\n{aside}");
        }
        let mut reply = signed(&text);
        if case == Case::WithAFile {
            reply.images = generated_images(1);
        }
        let delivery = turn.end(Terminal::Answered(reply)).await;
        assert!(delivery.accepted(), "{case:?}");
        settle().await;
        assert_eq!(slack.of("chat.startStream").len(), 1, "{case:?}");
        assert_eq!(
            slack.of("files.completeUploadExternal").len(),
            usize::from(case == Case::WithAFile)
        );
        let whole = taken();
        Turn::with(&whole, ProgressSurface::Off, false)
            .answer(&text)
            .await;
        let mut shown = slack.thread();
        if case == Case::SeveralMessages {
            assert_shortened_preview(&slack.of("chat.update")[0], &text);
        }
        if case == Case::EditRefused {
            let left = shown.remove(0);
            assert!(text.starts_with(left["text"].as_str().unwrap()));
        }
        let parts = |thread: Vec<Value>| thread.iter().map(blocks).collect::<Vec<_>>();
        assert_eq!(parts(shown), parts(whole.thread()), "{case:?}");
    }
}

#[tokio::test]
async fn an_edit_of_a_kept_message_that_may_have_landed_is_not_followed_by_a_second_copy() {
    let slack = ScriptedSlack::start(|method, nth| match (method, nth) {
        ("chat.delete", 1) => Reply::Refused("cant_delete_message"),
        ("chat.update", _) => Reply::Refused("internal_error"),
        _ => Reply::Taken,
    });
    let turn = Turn::start(&slack);
    let report = pieces(1, 300).remove(0);
    turn.write_all(&slack, 1, std::slice::from_ref(&report))
        .await;
    turn.sink.emit(ProgressEvent::Steered { step: 2 });
    slack.reached("chat.delete", 1).await;
    settle().await;
    let reply = signed(&format!("{report}\n\nAside."));
    let delivery = turn.end(Terminal::Answered(reply)).await;
    assert!(
        matches!(
            delivery.words,
            crate::progress::Words::Lost {
                answer: crate::progress::UndeliveredAnswer {
                    fate: crate::transport::PostFate::Unconfirmed,
                    ..
                },
                ..
            }
        ),
        "{delivery:?}"
    );
    assert_eq!(slack.of("chat.update").len(), 1);
    assert!(
        !slack
            .of("chat.postMessage")
            .iter()
            .any(|post| post["text"].as_str().unwrap().contains(&report))
    );
}

#[tokio::test]
async fn an_answer_already_on_screen_is_not_posted_again_when_its_last_edit_goes_unanswered() {
    let slack = ScriptedSlack::start(|method, _| match method {
        "chat.update" => Reply::Refused("internal_error"),
        _ => Reply::Taken,
    });
    let turn = Turn::start(&slack);
    let pieces = pieces(1, 300);
    turn.write_all(&slack, 1, &pieces).await;
    turn.answer(&pieces[0]).await;
    settle().await;
    let thread = slack.thread();
    assert_eq!(thread.len(), 1, "{thread:?}");
    assert_eq!(thread[0]["text"], pieces[0].as_str());
}

#[tokio::test]
async fn a_line_before_each_command_never_shows_and_only_the_answer_streams() {
    let slack = taken();
    let turn = Turn::start(&slack);
    for number in 1..=10 {
        turn.write(number, "I'll check the log first.");
        settle().await;
        pass(Duration::from_secs(3)).await;
        turn.command(number);
        settle().await;
    }
    assert!(methods(&slack).is_empty());
    let answer = words("w", 200);
    turn.write_all(&slack, 11, std::slice::from_ref(&answer))
        .await;
    turn.answer(&answer).await;
    assert_eq!(slack.of("chat.startStream").len(), 1);
    assert_whole_and_once(&slack, &answer).await;
}

#[tokio::test]
async fn a_long_text_before_a_command_is_gone_as_soon_as_the_command_runs() {
    {
        let slack = taken();
        let turn = Turn::on(&slack, ProgressSurface::Off, true, Some(ROOT));
        turn.write_all(&slack, 1, &pieces(2, 300)).await;
        turn.command(1);
        slack.reached("chat.delete", 1).await;
        settle().await;
        assert!(slack.thread().is_empty());
        let stop = slack.of("chat.stopStream").remove(0);
        assert_eq!(stop["session_status"], "processing");
        turn.answer("Done.").await;
        assert_whole_and_once(&slack, "Done.").await;
    }
}

#[tokio::test]
async fn an_answer_held_back_for_a_new_message_is_replaced_by_the_next_one() {
    let slack = taken();
    let turn = Turn::start(&slack);
    turn.write_all(&slack, 1, &pieces(1, 300)).await;
    turn.sink.emit(ProgressEvent::Steered { step: 2 });
    slack.reached("chat.delete", 1).await;
    let answer = words("next", 80);
    turn.write(2, &answer);
    pass(Duration::from_secs(3)).await;
    slack.reached("chat.startStream", 2).await;
    settle().await;
    turn.answer(&answer).await;
    assert_whole_and_once(&slack, &answer).await;
}

#[tokio::test]
async fn a_turn_that_breaks_off_keeps_its_text_and_says_why() {
    let text = words("w", 100);
    let failed = "The model stopped answering.";
    let by_reader = StopCause::Cancelled(CancelSource::User {
        via: CancelVia::NativeStop,
    });
    for closed in [false, true] {
        for (ending, line) in [
            (Terminal::Failed(failed.to_owned()), failed),
            (Terminal::Stopped(by_reader), crate::session::STOPPED_REPLY),
            (
                Terminal::Stopped(StopCause::EmptyAnswer),
                crate::session::EMPTY_ANSWER_REPLY,
            ),
        ] {
            let slack = ScriptedSlack::start(move |method, _| match method {
                "chat.stopStream" if closed => Reply::Refused(CLOSED),
                _ => Reply::Taken,
            });
            let turn = Turn::start(&slack);
            turn.write_all(&slack, 1, std::slice::from_ref(&text)).await;
            turn.end(ending).await;
            assert!(slack.of("chat.delete").is_empty(), "the text stays put");
            let thread = slack.thread();
            assert_eq!(thread.len(), 1, "{thread:?}");
            assert_eq!(thread[0]["text"], format!("{text}\n\n{line}"));
        }
    }
}

#[tokio::test]
async fn a_turn_that_breaks_off_keeps_its_text_when_no_stream_opened() {
    enum Held {
        Start(Reply),
        Card,
    }
    let failed = "The model stopped answering.";
    let ending = |fails: bool| {
        if fails {
            (Terminal::Failed(failed.to_owned()), failed)
        } else {
            let source = CancelSource::User {
                via: CancelVia::NativeStop,
            };
            let stopped = Terminal::Stopped(StopCause::Cancelled(source));
            (stopped, crate::session::STOPPED_REPLY)
        }
    };
    let text = words("w", 100);
    for (held, fails) in [
        (Held::Start(Reply::Throttled), true),
        (Held::Start(Reply::Throttled), false),
        (Held::Start(Reply::Refused("missing_scope")), true),
        (Held::Start(Reply::Refused("missing_scope")), false),
        (Held::Card, true),
    ] {
        let (surface, method, reply) = match held {
            Held::Start(reply) => (ProgressSurface::Off, "chat.startStream", reply),
            Held::Card => (ProgressSurface::Card, "chat.postMessage", Reply::Throttled),
        };
        let slack = ScriptedSlack::start(move |called, nth| {
            if called == method && nth == 1 {
                reply.clone()
            } else {
                Reply::Taken
            }
        });
        let turn = Turn::with(&slack, surface, true);
        if method == "chat.postMessage" {
            turn.command(1);
        }
        turn.write(2, &text);
        slack.reached(method, 1).await;
        settle().await;
        let (ending, line) = ending(fails);
        let ended = tokio::spawn(turn.end(ending));
        settle().await;
        pass(PAUSE).await;
        ended.await.expect("the turn ends");
        let thread = slack.thread();
        let last = thread.last().expect("the ending is posted");
        assert_eq!(last["text"], format!("{text}\n\n{line}"), "{thread:?}");
    }

    for led_to_a_command in [false, true] {
        let slack = ScriptedSlack::start(|method, _| match method {
            "chat.startStream" => Reply::Refused("missing_scope"),
            _ => Reply::Taken,
        });
        let turn = Turn::start(&slack);
        if led_to_a_command {
            turn.write(1, &text);
            turn.command(1);
        } else {
            turn.write(1, "I'll check the log first.");
        }
        settle().await;
        let (ending, line) = ending(true);
        turn.end(ending).await;
        let thread = slack.thread();
        assert_eq!(thread.len(), 1, "{thread:?}");
        assert_eq!(thread[0]["text"], line);
    }
}

fn streaming_route() -> crate::routes::BoundRoute {
    streaming(route(model_config()))
}

fn streaming(mut route: crate::routes::BoundRoute) -> crate::routes::BoundRoute {
    for liveness in route.indicators.values_mut() {
        *liveness = Arc::new(ResolvedLiveness {
            settings: LivenessSettings {
                progress: ProgressSurface::Off,
                stream: true,
                ..LivenessSettings::default()
            },
            ..ResolvedLiveness::default()
        });
    }
    route
}

fn asked_in_a_thread() -> InboundMessage {
    let mut inbound = owned_slack_message("Where is it?", false);
    inbound.liveness = Some(target(&inbound.conversation.id));
    inbound
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Ending {
    LastWrite,
    SessionStop(Notice),
    WorkerStop(Notice),
    ModelFailure,
    Answer,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Notice {
    InPlace,
    EditRefused,
    TooLong,
}

#[test]
fn a_stop_on_the_last_write_summarizes_the_retained_preview_without_delivering_the_answer() {
    check_stream_summary(Ending::LastWrite);
    check_stream_summary(Ending::Answer);
}

#[test]
fn a_stop_summarizes_the_visible_answer_whichever_side_finishes_first() {
    check_stream_summary(Ending::WorkerStop(Notice::InPlace));
    check_stream_summary(Ending::SessionStop(Notice::InPlace));
}

#[test]
fn a_worker_stop_with_a_separate_notice_summarizes_the_preview() {
    check_stream_summary(Ending::WorkerStop(Notice::EditRefused));
    check_stream_summary(Ending::WorkerStop(Notice::TooLong));
}

#[test]
fn a_session_stop_with_a_separate_notice_summarizes_the_preview() {
    check_stream_summary(Ending::SessionStop(Notice::EditRefused));
    check_stream_summary(Ending::SessionStop(Notice::TooLong));
}

#[test]
fn a_model_failure_summarizes_the_visible_answer_before_the_explanation() {
    check_stream_summary(Ending::ModelFailure);
}

fn check_stream_summary(ending: Ending) {
    use super::message_traces::{field, summary};
    use crate::session::{MODEL_DEADLINE_REPLY, STOPPED_REPLY};

    const STREAM_ID: &str = "1700000001.000100";
    let notice = match ending {
        Ending::SessionStop(notice) | Ending::WorkerStop(notice) => notice,
        Ending::LastWrite | Ending::ModelFailure | Ending::Answer => Notice::InPlace,
    };
    let separate = notice != Notice::InPlace;
    let preview = "é".repeat(160);
    let tail = if notice == Notice::TooLong {
        12_000
    } else {
        80
    };
    let written = format!("{preview} {}", "x".repeat(tail));
    let full = format!("{written} unseen");
    let (outcome, retained) = match ending {
        Ending::LastWrite => ("cancelled", format!("{preview}\n\n{STOPPED_REPLY}")),
        Ending::SessionStop(_) | Ending::WorkerStop(_) if separate => ("cancelled", preview),
        Ending::SessionStop(_) | Ending::WorkerStop(_) => {
            ("cancelled", format!("{written}\n\n{STOPPED_REPLY}"))
        }
        Ending::ModelFailure => ("failed", format!("{written}\n\n{MODEL_DEADLINE_REPLY}")),
        Ending::Answer => ("answered", full.clone()),
    };
    let spans = traced(async {
        let directory = temporary();
        let (broker, _) = stub_broker_assets(
            directory.path(),
            vec![
                plain_response(probe_listing()),
                plain_response(upper_proposal("create")),
                asset_response(b"notes", "text/plain"),
                plain_response(upper_proposal("send")),
                queued_response(1),
            ],
        )
        .await;
        let (show, showing) = std::sync::mpsc::channel();
        let model = PostsThenStreams {
            script: ModelScript::results([
                Ok(script_call("probe upper --text create")),
                Ok(script_call("probe upper --text send")),
                if ending == Ending::ModelFailure {
                    Err(InferenceError::DeadlineExceeded)
                } else {
                    Ok(answer(&full))
                },
            ]),
            written: BTreeMap::from([(2, vec![written])]),
            showing: Arc::new(Mutex::new(showing)),
        };
        let release = Arc::new(tokio::sync::Notify::new());
        let waiting = Arc::clone(&release);
        let slack = slack_taking_files(move |method, _| match (method, ending) {
            ("chat.startStream", Ending::SessionStop(_)) => {
                Reply::TakenOnRelease(Arc::clone(&waiting))
            }
            ("chat.stopStream", _) if ending == Ending::LastWrite || separate => {
                Reply::Refused("stopped_by_user")
            }
            ("chat.update", _) if notice == Notice::EditRefused => {
                Reply::Refused("cant_update_message")
            }
            _ => Reply::Taken,
        });
        let runner = runner_with(broker, Arc::new(model), 4);
        let inbound = asked_in_a_thread();
        let stop = crate::transport::CancelRequest::of(&inbound);
        let session = run_session(
            Arc::clone(&runner),
            streaming_route(),
            inbound,
            crate::tests::slack(&slack.base).driver(),
        );
        tokio::join!(session, async {
            slack.reached("chat.startStream", 1).await;
            if matches!(ending, Ending::WorkerStop(_) | Ending::SessionStop(_)) {
                assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
                if let Ending::WorkerStop(_) = ending {
                    let method = if separate {
                        "chat.postMessage"
                    } else {
                        "chat.update"
                    };
                    slack.reached(method, 1).await;
                }
            }
            show.send(()).unwrap();
            if let Ending::SessionStop(_) = ending {
                yield_until("the session records the Stop", || {
                    !runner.pending_notices.lock().is_empty()
                })
                .await;
                release.notify_one();
            }
        });
        runner.thread_owner.drain().await;
        let stops = slack.of("chat.stopStream");
        assert_eq!(stops.len(), 1);
        assert_eq!(stops[0]["ts"], STREAM_ID);
        assert_eq!(
            slack.of("files.getUploadURLExternal").len(),
            usize::from(ending == Ending::Answer)
        );
        assert_eq!(slack.of("chat.postMessage").len(), usize::from(separate));
        assert_eq!(
            slack.of("chat.update").len(),
            usize::from(notice != Notice::TooLong)
        );
        let thread = slack.thread();
        if separate {
            assert_eq!(thread.len(), 2);
            assert_eq!(thread[0]["text"].as_str().unwrap().trim_end(), retained);
            assert_eq!(thread[1]["text"], STOPPED_REPLY);
        } else {
            assert_eq!(thread.len(), 1);
            assert_eq!(thread[0]["blocks"][0]["text"], retained);
            assert_eq!(thread[0]["ts"], STREAM_ID);
        }
    });
    let delivered = ending != Ending::LastWrite;
    let audits = spans
        .iter()
        .flat_map(|span| span.events.iter())
        .filter(|event| event.name == "reply.delivered")
        .map(|event| field(event, "outcome").unwrap().to_string());
    assert!(audits.eq(delivered.then_some(outcome)), "{ending:?}");
    let messages = Messages::of(spans);
    let [message] = messages.named("gateway.message")[..] else {
        panic!("expected one message");
    };
    let row = summary(message);
    assert_eq!(field(row, "summary.outcome"), Some(&outcome.into()));
    assert_eq!(field(row, "summary.delivered"), Some(&delivered.into()));
    assert_eq!(field(row, "summary.reply_id"), Some(&STREAM_ID.into()));
    let expected = if separate {
        retained
    } else {
        let prefix: String = retained.replace('\n', " ").chars().take(199).collect();
        format!("{prefix}…")
    };
    assert_eq!(
        field(row, "summary.answered"),
        Some(&expected.into()),
        "{ending:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_answer_keeps_growing_and_a_stop_keeps_all_that_the_model_wrote() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let pieces = pieces(5, 3_000);
    let model = Arc::new(dekopon_test_support::ScriptedStreamModel::scripted(
        pieces.iter().map(|piece| delta(piece)).collect(),
        answer(&pieces.concat()),
    ));
    let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 4);
    let slack = taken();
    let inbound = asked_in_a_thread();
    let stop = crate::transport::CancelRequest::of(&inbound);
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        streaming_route(),
        inbound,
        crate::tests::slack(&slack.base).driver(),
    ));
    let written = pieces[..3].concat();
    for index in 0..3 {
        model.release_next();
        tokio::time::timeout(Duration::from_secs(5), model.wait_for_event())
            .await
            .expect("the text is written");
        match index {
            0 => slack.reached("chat.startStream", 1).await,
            _ => slack.reached("chat.appendStream", index).await,
        }
    }
    settle().await;
    let shown = slack.thread().remove(0)["text"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(written.starts_with(&shown) && written.len() - shown.len() < 6);
    runner.gate.cancel(&stop);
    slack.reached("chat.update", 1).await;
    model.release_next();
    session.await.unwrap();
    settle().await;
    let thread = slack.thread();
    assert_eq!(thread.len(), 1, "{thread:?}");
    let stopped = crate::session::STOPPED_REPLY;
    assert_eq!(
        thread[0]["blocks"][0]["text"],
        format!("{written}\n\n{stopped}")
    );
}

async fn running_job(broker: ResolvedBroker) -> Arc<SessionRunner> {
    let models = ModelScript::new([script_call("sleep 60 &"), answer("Started.")]);
    let first = runner_with_jobs(broker, models, 1, 2);
    let minute = Duration::from_secs(60);
    run_session(
        Arc::clone(&first),
        job_route(minute, minute),
        asked_in_a_thread(),
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )
    .await;
    let owner = crate::jobs::JobOwner::of(&asked_in_a_thread());
    let state = |jobs: &crate::jobs::Jobs| jobs.list(&owner)[0].state;
    assert!(matches!(
        state(&first.jobs),
        dekopon_process::JobState::Running { .. }
    ));

    first
}

fn stop_event(user: &str) -> Value {
    events_envelope(
        user,
        json!({
            "type": "agent_session_stopped", "channel": CHANNEL,
            "thread_ts": ROOT, "user": user,
        }),
    )
}

async fn next_stop(transport: &mut dyn ChatTransport) -> crate::transport::CancelRequest {
    let event = tokio::time::timeout(Duration::from_secs(5), transport.next())
        .await
        .expect("the Stop arrives")
        .expect("the Stop is read");
    let TransportEvent::CancelRequested(request) = event else {
        panic!("a Stop is a control event");
    };
    request
}

#[derive(Clone, Copy, PartialEq)]
enum Signal {
    EventFirst,
    RefusalFirst,
    RefusalOnly,
    Removal,
    Timeout,
    RefusedEdit,
    PendingAppend,
    PendingAppendWithoutEvent,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_during_the_last_write_spares_the_next_request_and_says_so_once() {
    check_last_write([
        Signal::EventFirst,
        Signal::RefusalFirst,
        Signal::RefusalOnly,
        Signal::Removal,
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_on_removal_after_a_timeout_spares_the_next_request() {
    check_last_write([Signal::Timeout]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_on_removal_after_a_refused_edit_spares_the_next_request() {
    check_last_write([Signal::RefusedEdit]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_while_the_last_append_is_pending_spares_the_next_request_and_says_so_once() {
    check_last_write([Signal::PendingAppendWithoutEvent, Signal::PendingAppend]).await;
}

async fn seal_during_append(
    slack: &ScriptedSlack,
    show: &std::sync::mpsc::Sender<()>,
    gate: &SessionGate,
) {
    slack.reached("chat.appendStream", 1).await;
    show.send(()).unwrap();
    let message = asked_in_a_thread();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !gate.completing_for_test(&message) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the model finishes during the append");
    assert!(slack.of("chat.stopStream").is_empty());
}

async fn check_last_write(signals: impl IntoIterator<Item = Signal>) {
    for signal in signals {
        let pending = matches!(
            signal,
            Signal::PendingAppend | Signal::PendingAppendWithoutEvent
        );
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(8, &["cli-probe.upper"])).await;
        let first = running_job(broker.clone()).await;
        let (socket, feed) = spawn_fed_socket_mock();
        let url = socket.url.clone();
        let release = Arc::new(tokio::sync::Notify::new());
        let waiting = Arc::clone(&release);
        let finish = Arc::new(tokio::sync::Notify::new());
        let editing = Arc::clone(&finish);
        let slack = ScriptedSlack::start(move |method, nth| match (method, nth) {
            ("chat.appendStream", 1) if pending => Reply::TakenOnRelease(Arc::clone(&waiting)),
            ("chat.update", 1) if signal == Signal::RefusedEdit => {
                Reply::Refused("cant_update_message")
            }
            ("chat.update", _) => Reply::TakenOnRelease(Arc::clone(&editing)),
            ("auth.test", _) => {
                Reply::Says(json!({ "ok": true, "user_id": BOT_USER, "team_id": TEAM }))
            }
            ("apps.connections.open", _) => Reply::Says(json!({ "ok": true, "url": url })),
            ("chat.stopStream", 1) if signal == Signal::Timeout => Reply::Never,
            ("chat.stopStream", 1) if signal == Signal::RefusedEdit => {
                Reply::TakenOnRelease(Arc::clone(&waiting))
            }
            ("chat.stopStream", 1) if !pending => {
                Reply::ThrottledOnRelease(Arc::clone(&waiting), Duration::from_secs(1))
            }
            ("chat.stopStream", _) => Reply::Refused("stopped_by_user"),
            _ => Reply::Taken,
        });
        let mut transport = crate::tests::slack(&slack.base);
        transport.connect().await.unwrap();
        let preview = pieces(if pending { 2 } else { 1 }, 300);
        let tail = if signal == Signal::Removal {
            words(" more", 2_000)
        } else {
            " unseen".to_owned()
        };
        let script = ModelScript::new([
            answer(&format!("{}{tail}", preview.concat())),
            answer("Next answer."),
        ]);
        let (show, showing) = std::sync::mpsc::channel();
        let model = PostsThenStreams {
            script: Arc::clone(&script),
            written: BTreeMap::from([(0, preview)]),
            showing: Arc::new(Mutex::new(showing)),
        };
        let mut runner = Arc::into_inner(runner_with(broker, Arc::new(model), 4)).unwrap();
        runner.jobs = Arc::clone(&first.jobs);
        let runner = Arc::new(runner);
        let routes = job_routes(directory.path(), None).await;
        let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(BTreeMap::from([(
            asked_in_a_thread().transport,
            transport.driver(),
        )]));
        let session = tokio::spawn(run_session(
            Arc::clone(&runner),
            streaming_route(),
            asked_in_a_thread(),
            transport.driver(),
        ));
        slack.reached("chat.startStream", 1).await;
        show.send(()).unwrap();
        if pending {
            seal_during_append(&slack, &show, &runner.gate).await;
        } else {
            slack.reached("chat.stopStream", 1).await;
        }
        let event_first = matches!(signal, Signal::EventFirst | Signal::PendingAppend);
        if event_first {
            feed.send(stop_event("u9xyz")).unwrap();
            dispatcher.press_stop(&next_stop(&mut transport).await);
        }
        if signal == Signal::RefusalFirst {
            release.notify_one();
            slack.reached("chat.update", 1).await;
            dispatcher.press_stop(&next_stop(&mut transport).await);
        }
        let mut next = asked_in_a_thread();
        next.message_id = MessageId::Native("1700000000.000003".into());
        next.text = "Next request".into();
        run_session(
            Arc::clone(&runner),
            streaming_route(),
            next,
            transport.driver(),
        )
        .await;
        if signal == Signal::RefusalFirst {
            feed.send(stop_event("u9xyz")).unwrap();
        } else {
            release.notify_one();
            let edits = 1 + usize::from(signal == Signal::RefusedEdit);
            slack.reached("chat.update", edits).await;
        }
        feed.send(stop_event("uother")).unwrap();
        let mut remaining = 0;
        loop {
            let request = next_stop(&mut transport).await;
            if request.subject.ends_with(":uother") {
                break;
            }
            dispatcher.press_stop(&request);
            remaining += 1;
        }
        finish.notify_one();
        session.await.unwrap();
        dispatcher.finish_sessions().await;
        let owner = crate::jobs::JobOwner::of(&asked_in_a_thread());
        let rows = settled(&runner.jobs, &owner, Duration::from_secs(5)).await;
        assert_eq!(finished(&rows[0]).0, dekopon_process::JobOutcome::Cancelled);
        assert_eq!(script.requests(), 2);
        assert_eq!(remaining, usize::from(!event_first));
        if matches!(signal, Signal::Timeout | Signal::RefusedEdit) {
            let stops = slack.of("chat.stopStream");
            assert_eq!(stops.len(), 2);
            assert!(stops[1]["markdown_text"].is_null());
        }
        assert_eq!(
            slack.of("chat.stopStream")[0]["markdown_text"].is_null(),
            signal == Signal::Removal
        );
        let thread = slack.thread();
        assert_eq!(thread.len(), 2, "{thread:?}");
        if pending {
            assert_eq!(slack.of("chat.stopStream").len(), 1);
            let text = thread[0]["text"].as_str().unwrap();
            assert!(text.contains("w118") && !text.contains("unseen"), "{text}");
        }
        assert!(
            thread[0]["text"]
                .as_str()
                .unwrap()
                .ends_with(crate::session::STOPPED_REPLY)
        );
        assert_eq!(thread[1]["text"], "Next answer.");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_inside_the_stream_ends_the_persons_other_work_as_the_stop_button_does() {
    for (refused, slack_says_so_too) in [
        ("chat.stopStream", false),
        ("chat.stopStream", true),
        ("chat.appendStream", false),
        ("chat.appendStream", true),
    ] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(8, &["cli-probe.upper"])).await;
        let first = running_job(broker.clone()).await;
        let owner = crate::jobs::JobOwner::of(&asked_in_a_thread());
        let (socket, feed) = spawn_fed_socket_mock();
        let url = socket.url.clone();
        let slack = ScriptedSlack::start(move |method, _| match method {
            "auth.test" => Reply::Says(json!({ "ok": true, "user_id": BOT_USER, "team_id": TEAM })),
            "apps.connections.open" => Reply::Says(json!({ "ok": true, "url": url })),
            _ if method == refused => Reply::Refused("stopped_by_user"),
            "chat.stopStream" => Reply::Refused(CLOSED),
            _ => Reply::Taken,
        });
        let mut transport = crate::tests::slack(&slack.base);
        transport.connect().await.expect("Slack connects");
        let pieces = pieces(2, 300);
        let model = Arc::new(dekopon_test_support::ScriptedStreamModel::scripted(
            pieces.iter().map(|piece| delta(piece)).collect(),
            answer(&pieces.concat()),
        ));
        let mut runner = Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&model)), 4))
            .expect("a fresh runner has one owner");
        runner.jobs = Arc::clone(&first.jobs);
        let runner = Arc::new(runner);
        let session = tokio::spawn(run_session(
            Arc::clone(&runner),
            streaming_route(),
            asked_in_a_thread(),
            transport.driver(),
        ));
        model.release_next();
        slack.reached("chat.startStream", 1).await;
        model.release_next();

        let routes = job_routes(directory.path(), None).await;
        let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(BTreeMap::from([(
            asked_in_a_thread().transport,
            transport.driver(),
        )]));
        slack.reached("chat.appendStream", 1).await;
        settle().await;
        let finishing = refused == "chat.stopStream";
        let expected = if finishing {
            let shown = slack.thread()[0]["text"]
                .as_str()
                .unwrap()
                .trim_end()
                .to_owned();
            assert_ne!(shown, pieces.concat());
            model.release_next();
            slack.reached("chat.stopStream", 1).await;
            shown
        } else {
            pieces.concat()
        };
        if slack_says_so_too {
            feed.send(stop_event("u9xyz")).unwrap();
        }
        let stopped = format!("{expected}\n\n{}", crate::session::STOPPED_REPLY);
        if !finishing {
            model.release_next();
        }
        session.await.unwrap();
        for _ in 0..=usize::from(slack_says_so_too) {
            let request = next_stop(&mut transport).await;
            dispatcher.press_stop(&request);
        }
        dispatcher.finish_sessions().await;
        let rows = settled(&runner.jobs, &owner, Duration::from_secs(5)).await;
        assert_eq!(finished(&rows[0]).0, dekopon_process::JobOutcome::Cancelled);
        assert_stopped_once(&slack, &stopped);
    }
}

#[tokio::test]
async fn a_reader_who_stops_the_stream_stops_the_turn_even_when_the_connection_is_gone() {
    let slack = ScriptedSlack::start(|method, _| match method {
        "chat.appendStream" => Reply::Refused("stopped_by_user"),
        "chat.stopStream" => Reply::Refused(CLOSED),
        _ => Reply::Taken,
    });
    let turn = Turn::start(&slack);
    let pieces = pieces(2, 300);
    turn.write_all(&slack, 1, &pieces).await;
    tokio::time::timeout(Duration::from_secs(5), turn.cancellation.cancelled())
        .await
        .expect("the turn is stopped");
    let source = CancelSource::User {
        via: CancelVia::NativeStop,
    };
    assert_eq!(turn.cancellation.source(), Some(source));
    slack.reached("chat.update", 1).await;
    settle().await;
    assert_eq!(slack.of("chat.appendStream").len(), 1);
    let thread = slack.thread();
    assert_eq!(thread.len(), 1, "{thread:?}");
    let stopped = crate::session::STOPPED_REPLY;
    assert_eq!(
        thread[0]["text"],
        format!("{}\n\n{stopped}", pieces.concat())
    );
}

#[tokio::test]
async fn the_card_and_the_streamed_answer_below_it_both_show() {
    let slack = taken();
    let turn = Turn::with(&slack, ProgressSurface::Card, true);
    for number in 1..=3 {
        turn.command(number);
    }
    let pieces = pieces(6, 230);
    let answer = pieces.concat();
    turn.write_all(&slack, 4, &pieces).await;
    turn.answer(&answer).await;
    let thread = slack.thread();
    assert_eq!(thread.len(), 2, "{thread:?}");
    assert_eq!(plan_rows(&thread[0]), 1);
    assert_eq!(
        thread[0]["blocks"][0]["tasks"][0]["title"],
        "Step 3 is working on it"
    );
    for task in thread[0]["blocks"][0]["tasks"].as_array().unwrap() {
        assert_eq!(task["status"], "complete");
    }
    assert_eq!(slack.of("chat.startStream").len(), 1);
    assert_eq!(slack.of("chat.appendStream").len(), 5);
    assert_eq!(blocks(&thread[1]), blocks(&sent_whole(&answer).await));
}

#[tokio::test]
async fn no_answer_opens_above_a_card_that_slack_is_holding_back() {
    let slack = ScriptedSlack::start(|method, nth| match (method, nth) {
        ("chat.postMessage", 1) => Reply::Throttled,
        _ => Reply::Taken,
    });
    let turn = Turn::with(&slack, ProgressSurface::Card, true);
    turn.command(1);
    let answer = words("w", 100);
    turn.write(2, &answer);
    slack.reached("chat.postMessage", 1).await;
    settle().await;
    pass(Duration::from_secs(3)).await;
    settle().await;
    assert!(slack.of("chat.startStream").is_empty());
    pass(PAUSE).await;
    slack.reached("chat.startStream", 1).await;
    settle().await;
    turn.answer(&answer).await;
    let thread = slack.thread();
    assert_eq!(thread.len(), 2, "{thread:?}");
    assert_eq!(plan_rows(&thread[0]), 1);
    assert_eq!(blocks(&thread[1]), blocks(&sent_whole(&answer).await));
}

#[tokio::test]
async fn a_checklist_keeps_its_own_message_beside_a_streamed_answer() {
    let slack = taken();
    let turn = Turn::start(&slack);
    turn.sink
        .emit(note_event("plan: Read | Compare", None).await);
    slack.reached("chat.postMessage", 1).await;
    settle().await;
    let answer = words("w", 100);
    turn.write_all(&slack, 1, std::slice::from_ref(&answer))
        .await;
    turn.answer(&answer).await;
    let thread = slack.thread();
    assert_eq!(thread.len(), 2, "{thread:?}");
    assert_eq!(plan_rows(&thread[0]), 2, "{thread:?}");
    assert_eq!(blocks(&thread[1]), blocks(&sent_whole(&answer).await));
}

#[tokio::test]
async fn files_follow_the_streamed_answer_and_a_question_or_a_quiet_ending_removes_it() {
    let answer = words("w", 100);
    let slack = slack_taking_files(|_, _| Reply::Taken);
    let turn = Turn::start(&slack);
    turn.write_all(&slack, 1, std::slice::from_ref(&answer))
        .await;
    let mut reply = signed(&answer);
    reply.images = generated_images(1);
    let delivery = turn.end(Terminal::Answered(reply)).await;
    assert!(delivery.accepted());
    assert_eq!(delivery.reply_id.as_deref(), Some("1700000001.000100"));
    let shares = slack.of("files.completeUploadExternal");
    assert_eq!(shares.len(), 1);
    assert_eq!(shares[0]["channel_id"], CHANNEL);
    assert_eq!(shares[0]["thread_ts"], ROOT);
    assert_eq!(
        blocks(&slack.thread()[0]),
        blocks(&sent_whole(&answer).await)
    );

    let asking = owned_slack_message("Export it", false);
    let question = crate::transport::slack::question::Pending {
        question: dekopon_agent::prompt::Question {
            kind: dekopon_shell::QuestionKind::Ask,
            question: "Which format?".into(),
            choices: vec!["Text".into(), "JSON".into()],
            snippet: None,
            diff_url: None,
        },
        request_name: None,
        request: asking.text,
        agent: "reviewer".parse().unwrap(),
        received: crate::follow::BidTime::now(),
        room: false,
        private_follow: false,
        subject: asking.subject.name().clone(),
        user_id: None,
        conversation: asking.conversation,
    };
    let asked = question.question.text();
    for (ending, left) in [
        (Terminal::Silent, vec![]),
        (Terminal::Question(Box::new(question)), vec![asked]),
    ] {
        let slack = taken();
        let turn = Turn::start(&slack);
        turn.write_all(&slack, 1, std::slice::from_ref(&answer))
            .await;
        turn.end(ending).await;
        settle().await;
        let thread = slack.thread();
        let shown: Vec<_> = thread.iter().map(|message| &message["text"]).collect();
        assert_eq!(shown, left.iter().collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn an_answer_outside_any_thread_goes_out_whole() {
    let slack = taken();
    let turn = Turn::on(&slack, ProgressSurface::Off, true, None);
    let answer = words("w", 100);
    turn.write(1, &answer);
    settle().await;
    turn.answer(&answer).await;
    assert_eq!(methods(&slack), ["chat.postMessage"]);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Asked {
    ByMention,
    InTheirThread,
    ByTrigger,
    ByJob,
    ByFinishedJob,
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_turn_somebody_addressed_streams() {
    for asked in [
        Asked::ByMention,
        Asked::InTheirThread,
        Asked::ByTrigger,
        Asked::ByJob,
        Asked::ByFinishedJob,
    ] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let text = words("w", 100);
        let model = Arc::new(dekopon_test_support::ScriptedStreamModel::scripted(
            vec![delta(&text)],
            answer(&text),
        ));
        let route = streaming_route();
        let mut inbound = owned_slack_message("Where is it?", asked == Asked::InTheirThread);
        inbound.liveness = Some(target(&inbound.conversation.id));
        match asked {
            Asked::ByMention | Asked::InTheirThread => {}
            Asked::ByTrigger => {
                inbound.trigger_instructions = Some(
                    crate::transport::slack::SlackTrigger::Message("matched".to_owned()),
                );
            }
            Asked::ByJob => {
                inbound = crate::wake::Anchor::for_job(&inbound, &route)
                    .unwrap()
                    .question_inbound(
                        dekopon_process::SubagentId::new(dekopon_process::JobId::new(1), 1),
                        "which?".into(),
                        None,
                        None,
                        CancelSignal::never(),
                    );
            }
            Asked::ByFinishedJob => {
                inbound = crate::wake::Anchor::for_job(&inbound, &route)
                    .unwrap()
                    .job_inbound(dekopon_process::JobId::new(1), "finished".into(), None);
            }
        }
        let slack = taken();
        let session = tokio::spawn(run_session(
            runner_with(broker, Arc::new(Arc::clone(&model)), 4),
            route,
            inbound,
            crate::tests::slack(&slack.base).driver(),
        ));
        model.release_next();
        tokio::time::timeout(Duration::from_secs(5), model.wait_for_event())
            .await
            .expect("the text is written");
        settle().await;
        let starts = slack.of("chat.startStream").len();
        assert_eq!(starts, usize::from(asked == Asked::ByMention), "{asked:?}");
        model.release_next();
        session.await.unwrap();
        settle().await;
        let thread = slack.thread();
        assert_eq!(thread.len(), 1, "{asked:?}: {thread:?}");
        assert_eq!(thread[0]["blocks"][0]["text"], text.as_str());
    }
}

enum Interruption {
    ShortBody,
    CleanEof,
    CleanEofAfterStart,
}

async fn stream_turn(
    interruption: Interruption,
    line: &str,
    drops: usize,
    answer: &str,
    calls: &[&str],
) -> ScriptedSlack {
    use tokio::io::AsyncWriteExt as _;
    let slack = taken();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let mut settings = streaming_settings(&base);
    settings["models"]["second"]["stream"] = json!(true);
    let mut route = chain(settings);
    route.indicators = streaming_route().indicators;
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let runner = runner_with(
        broker,
        Arc::new(crate::session::ConfiguredModels::default()),
        4,
    );
    let driver = crate::tests::slack(&slack.base).driver();
    let mut asked = Vec::new();
    let serve = async {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (_, _, body) = read_http_request_parts(&mut stream).await.unwrap();
            let request: Value = serde_json::from_str(&body).unwrap();
            asked.push(request["model"].clone());
            let interrupted = asked.len() <= drops;
            let events = answer_events(if interrupted { line } else { answer });
            if interrupted && let Interruption::ShortBody = interruption {
                stream.write_all(&dropped_after(&events)).await.unwrap();
                continue;
            }
            let head =
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(events.as_bytes()).await.unwrap();
            if interrupted && let Interruption::CleanEof = interruption {
                continue;
            }
            slack.reached("chat.startStream", 1).await;
            if !interrupted {
                let end = json!({"choices": [{"delta": {}, "finish_reason": "stop"}]});
                let end = format!("data: {end}\n\ndata: [DONE]\n\n");
                stream.write_all(end.as_bytes()).await.unwrap();
            }
        }
    };
    tokio::select! {
        () = serve => unreachable!(),
        () = turn(&runner, &route, asked_in_a_thread(), driver) => {}
    }
    assert_eq!(asked, calls);
    assert_eq!(slack.thread().len(), 1, "{:?}", slack.thread());
    slack
}

const SHORT_LINE: &str = "I will check all the tests now";
const LOST_CONNECTION: &str = "Stopped: I lost the connection to the model mid-answer. Not your fault. Try again. Anything I already did was not undone.";

#[tokio::test]
async fn missing_terminal_keeps_the_visible_answer_and_explains_the_stop() {
    let line = format!("{}.", words("w", 50));
    assert_eq!(line.chars().count(), 250);
    let slack = stream_turn(Interruption::CleanEofAfterStart, &line, 1, "", &["first"]).await;
    assert_eq!(slack.of("chat.startStream").len(), 1);
    assert_stopped_once(&slack, &format!("{line}\n\n{LOST_CONNECTION}"));
}

#[tokio::test]
async fn missing_terminal_before_visibility_only_reports_the_final_outcome() {
    assert_eq!(SHORT_LINE.chars().count(), 30);
    let answer = words("w", 60);
    for (drops, calls, expected) in [
        (
            3,
            &["first", "first", "first", "second"][..],
            answer.as_str(),
        ),
        (
            6,
            &["first", "first", "first", "second", "second", "second"],
            LOST_CONNECTION,
        ),
    ] {
        let slack = stream_turn(Interruption::CleanEof, SHORT_LINE, drops, &answer, calls).await;
        assert_eq!(
            slack.of("chat.startStream").len(),
            usize::from(drops < calls.len())
        );
        let thread = slack.thread();
        assert_eq!(thread[0]["text"], expected);
        assert_eq!(thread[0]["blocks"][0]["text"], expected);
    }
}

#[tokio::test]
async fn a_call_that_breaks_off_is_asked_again_only_below_the_length_slack_shows() {
    let answer = words("w", 60);
    let longest_unseen = "\u{e9}".repeat(199);
    for (line, drops, calls) in [
        (SHORT_LINE, 1, &["first", "first"][..]),
        (SHORT_LINE, 3, &["first", "first", "first", "second"]),
        (&longest_unseen, 3, &["first", "first", "first", "second"]),
        (&"\u{e9}".repeat(200), 1, &["first"]),
        (&words("w", 50), 1, &["first"]),
    ] {
        let slack = stream_turn(Interruption::ShortBody, line, drops, &answer, calls).await;
        let thread = slack.thread();
        if calls.len() > drops {
            let starts = slack.of("chat.startStream");
            assert_eq!(starts.len(), 1, "{thread:?}");
            assert!(answer.starts_with(starts[0]["markdown_text"].as_str().unwrap()));
            assert_eq!(thread[0]["blocks"][0]["text"], answer.as_str());
        } else {
            let failed = crate::session::MODEL_PROVIDER_REPLY;
            assert_eq!(thread[0]["text"], format!("{line}\n\n{failed}"));
        }
    }
}

#[tokio::test]
async fn stream_refusal_retires_the_job_before_editing_even_without_the_socket() {
    let dir = temporary();
    let (broker, _) = stub_broker(dir.path(), listings(1, &["cli-probe.upper"])).await;
    let slack = ScriptedSlack::start(|method, _| match method {
        "chat.appendStream" => Reply::Refused("stopped_by_user"),
        "chat.stopStream" => Reply::Refused(CLOSED),
        _ => Reply::Taken,
    });
    let pieces = pieces(2, 300);
    let model = Arc::new(dekopon_test_support::ScriptedStreamModel::scripted(
        pieces.iter().map(|piece| delta(piece)).collect(),
        answer(&pieces.concat()),
    ));
    let mut runner = Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&model)), 1)).unwrap();
    let store = durable_store(dir.path());
    let folder = crate::session::Folder::new(Some(Arc::clone(&store)));
    runner.jobs = Arc::new(
        crate::jobs::Jobs::new(1, Arc::clone(&runner.thread_owner)).with_folder(folder, None),
    );
    let msg = asked_in_a_thread();
    let job = runner
        .jobs
        .admit(
            (crate::jobs::JobOwner::of(&msg), msg.received_at.into_std()),
            crate::wake::Anchor::for_job(&msg, &journal_route()).unwrap(),
            None,
            Arc::from("check"),
            &runner.shell_threads,
        )
        .unwrap();
    assert_eq!(store.names("job-*").len(), 1);
    let session = tokio::spawn(run_session(
        Arc::new(runner),
        streaming_route(),
        msg,
        crate::tests::slack(&slack.base).driver(),
    ));
    model.release_next();
    slack.reached("chat.startStream", 1).await;
    while_locked(&store, crate::store::DurableStore::hold_for_test, async {
        model.release_next();
        slack.reached("chat.appendStream", 1).await;
        model.release_next();
        super::jobs_e2e::until(Duration::from_secs(5), || job.signal.is_cancelled()).await;
        assert!(slack.of("chat.update").is_empty());
        assert!(slack.of("chat.postMessage").is_empty());
    })
    .await;
    session.await.unwrap();
    assert_stopped_once(
        &slack,
        &format!("{}\n\n{}", pieces.concat(), crate::session::STOPPED_REPLY),
    );
    assert!(store.names("job-*").is_empty());
}
