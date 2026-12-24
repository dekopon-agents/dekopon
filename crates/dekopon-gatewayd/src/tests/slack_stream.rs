use super::{
    slack_removals::{PAUSE, Reply, ScriptedSlack, pass, settle, target},
    *,
};
use crate::{
    progress::{
        AnswerPlace, Footer, ProgressAdapter, ProgressInputs, ProgressPolicy, StopCause, Terminal,
        Visibility, note_event,
    },
    session::SessionCancellation,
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
    driver: Arc<dyn ChatDriver>,
    policy: ProgressPolicy,
    sink: Arc<ProgressAdapter>,
    cancellation: SessionCancellation,
}

impl Turn {
    fn start(slack: &ScriptedSlack) -> Self {
        Self::with(slack, ProgressSurface::Off, true)
    }

    fn with(slack: &ScriptedSlack, progress: ProgressSurface, stream: bool) -> Self {
        Self::on(
            slack,
            SlackExperience::Classic,
            progress,
            stream,
            Some(ROOT),
        )
    }

    fn on(
        slack: &ScriptedSlack,
        experience: SlackExperience,
        progress: ProgressSurface,
        stream: bool,
        thread: Option<&str>,
    ) -> Self {
        let cancellation = SessionCancellation::new();
        let driver = slack_with(&slack.base, experience, LivenessConfig::default()).driver();
        let (policy, sink) = ProgressPolicy::start(ProgressInputs {
            tracking: Default::default(),
            driver: Arc::clone(&driver),
            target: Some(target(CHANNEL)),
            reply: ReplyTarget::Slack {
                channel: CHANNEL.to_owned(),
                thread_ts: thread.map(str::to_owned),
            },
            transport: "scientist-slack".to_owned(),
            detail: ProgressDetail::Plain,
            settings: LivenessSettings {
                mode: LivenessMode::Native,
                progress,
                stream,
                ..Default::default()
            },
            keep_alive: KeepAlive::default(),
            liveness: Arc::default(),
            cancellation: cancellation.clone(),
            max_duration: None,
            visibility: Visibility::Normal,
            answer: AnswerPlace::Progress,
            sign: None,
        });
        sink.emit(ProgressEvent::Started {
            agent: "tester".to_owned(),
            max_steps: 100,
        });
        Self {
            driver,
            policy,
            sink,
            cancellation,
        }
    }

    fn write(&self, turn: u32, text: &str) {
        let delta = dekopon_test_support::scripted_text(&[delta(text)]);
        self.sink.emit(ProgressEvent::TextDelta {
            turn,
            cumulative_chars: text.chars().count(),
            text: delta,
        });
    }

    fn command(&self, turn: u32) {
        self.sink.emit(ProgressEvent::Answered {
            turn,
            tool_calls: 1,
            duration: Duration::ZERO,
            first_delta: None,
        });
        self.sink.emit(ProgressEvent::StepStarted {
            doing: Some(ProgressNote::working(&format!("Step {turn}"))),
            command: None,
        });
        self.sink.emit(ProgressEvent::StepFinished {
            outcome: StepOutcome::Finished,
        });
    }

    // Writes the pieces one at a time and waits for Slack to be sent each.
    async fn write_all(&self, slack: &ScriptedSlack, turn: u32, pieces: &[String]) {
        for (index, piece) in pieces.iter().enumerate() {
            self.write(turn, piece);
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

    async fn answer(self, text: &str) {
        assert!(self.end(Terminal::Answered(signed(text))).await.accepted());
    }
}

fn delta(text: &str) -> TurnEvent {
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

// Pieces cut inside words and right before spaces, the way a model's deltas fall.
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

fn blocks(message: &Value) -> Value {
    let mut blocks = message["blocks"].clone();
    for block in blocks.as_array_mut().expect("the message has blocks") {
        block.as_object_mut().unwrap().remove("block_id");
    }
    blocks
}

async fn sent_whole(text: &str) -> Value {
    let slack = taken();
    Turn::with(&slack, ProgressSurface::Off, false)
        .answer(text)
        .await;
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
}

#[tokio::test]
async fn an_answer_past_a_messages_plain_text_limit_still_ends_in_place() {
    let slack = taken();
    let turn = Turn::start(&slack);
    let pieces = pieces(3, 2_000);
    let answer = pieces.concat();
    turn.write_all(&slack, 1, &pieces).await;
    turn.answer(&answer).await;
    assert!(slack.of("chat.postMessage").is_empty());
    let end = slack.of("chat.update").remove(0);
    assert_eq!(end["text"].as_str().unwrap().chars().count(), 4_000);
    assert_whole_and_once(&slack, &answer).await;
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
        turn.answer(&answer).await;
        assert_whole_and_once(&slack, &answer).await;
        assert!(slack.of("chat.startStream").len() <= 1, "{method}");
    }
}

#[tokio::test]
async fn an_answer_is_not_held_up_by_a_throttled_stop_and_the_partial_goes_after_the_wait() {
    let slack = ScriptedSlack::start(|method, nth| match (method, nth) {
        ("chat.stopStream", 1) => Reply::Throttled,
        _ => Reply::Taken,
    });
    let turn = Turn::start(&slack);
    let pieces = pieces(1, 300);
    turn.write_all(&slack, 1, &pieces).await;
    let driver = Arc::clone(&turn.driver);
    let asked = Instant::now();
    turn.answer(&pieces[0]).await;
    assert!(asked.elapsed() < Duration::from_secs(10));
    assert_eq!(slack.of("chat.postMessage").len(), 1);
    assert_eq!(slack.thread().len(), 2);
    pass(PAUSE).await;
    slack.reached("chat.delete", 1).await;
    assert_whole_and_once(&slack, &pieces[0]).await;
    drop(driver);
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
    for experience in [SlackExperience::Classic, SlackExperience::Agent] {
        let slack = taken();
        let turn = Turn::on(&slack, experience, ProgressSurface::Off, true, Some(ROOT));
        turn.write_all(&slack, 1, &pieces(2, 300)).await;
        turn.command(1);
        slack.reached("chat.delete", 1).await;
        settle().await;
        assert!(slack.thread().is_empty());
        let stop = slack.of("chat.stopStream").remove(0);
        match experience {
            SlackExperience::Agent => assert_eq!(stop["session_status"], "processing"),
            SlackExperience::Classic => assert!(stop.get("session_status").is_none()),
        }
        turn.answer("Done.").await;
        assert_whole_and_once(&slack, "Done.").await;
    }
}

#[tokio::test]
async fn an_answer_held_back_for_a_new_message_is_replaced_by_the_next_one() {
    let slack = taken();
    let turn = Turn::start(&slack);
    turn.write_all(&slack, 1, &pieces(1, 300)).await;
    turn.sink.emit(ProgressEvent::Steered { turn: 2 });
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
async fn a_reader_who_stops_the_stream_stops_the_turn_once() {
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
    assert_eq!(plan_rows(&thread[0]), 3);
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
    for progress in [ProgressSurface::Auto, ProgressSurface::Message] {
        let slack = taken();
        let turn = Turn::with(&slack, progress, true);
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
}

#[tokio::test]
async fn a_progress_message_goes_when_the_streamed_answer_is_done() {
    let slack = taken();
    let turn = Turn::with(&slack, ProgressSurface::Message, true);
    let answer = words("w", 100);
    turn.write_all(&slack, 1, std::slice::from_ref(&answer))
        .await;
    assert_eq!(slack.of("chat.postMessage").len(), 1);
    turn.answer(&answer).await;
    assert_whole_and_once(&slack, &answer).await;
}

#[tokio::test]
async fn files_follow_the_streamed_answer_and_a_question_or_a_quiet_ending_removes_it() {
    let answer = words("w", 100);
    let slack = taken();
    let turn = Turn::start(&slack);
    turn.write_all(&slack, 1, std::slice::from_ref(&answer))
        .await;
    let mut reply = signed(&answer);
    reply.images = generated_images(1);
    turn.end(Terminal::Answered(reply)).await;
    assert_eq!(slack.of("files.getUploadURLExternal").len(), 1);
    assert_eq!(
        blocks(&slack.thread()[0]),
        blocks(&sent_whole(&answer).await)
    );

    let asking = owned_slack_message("Export it", false);
    let question = crate::transport::slack::question::Pending {
        question: dekopon_agent::prompt::Question {
            question: "Which format?".into(),
            choices: vec!["Text".into(), "JSON".into()],
            snippet: None,
            diff_url: None,
        },
        request: asking.text,
        agent: "reviewer".parse().unwrap(),
        received: std::time::Instant::now(),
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
    let turn = Turn::on(
        &slack,
        SlackExperience::Classic,
        ProgressSurface::Off,
        true,
        None,
    );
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
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_turn_somebody_addressed_streams() {
    for asked in [
        Asked::ByMention,
        Asked::InTheirThread,
        Asked::ByTrigger,
        Asked::ByJob,
    ] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let text = words("w", 100);
        let model = Arc::new(dekopon_test_support::ScriptedStreamModel::scripted(
            vec![delta(&text)],
            answer(&text),
        ));
        let mut route = route(model_config());
        for liveness in route.indicators.values_mut() {
            *liveness = Arc::new(ResolvedLiveness {
                settings: LivenessSettings {
                    mode: LivenessMode::Native,
                    progress: ProgressSurface::Off,
                    stream: true,
                    ..LivenessSettings::default()
                },
                ..ResolvedLiveness::default()
            });
        }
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
                        CancelSignal::never(),
                    );
            }
        }
        let slack = taken();
        let session = tokio::spawn(run_session(
            runner_with(broker, Arc::new(Arc::clone(&model)), 4),
            route,
            inbound,
            slack_with(
                &slack.base,
                SlackExperience::Classic,
                LivenessConfig::default(),
            )
            .driver(),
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
