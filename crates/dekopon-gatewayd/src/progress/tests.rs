use super::StopCause;
use parking_lot::Mutex;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use dekopon_agent::{
    BudgetLimit, CancelSource, CancelVia, ProgressEvent, ProgressSink, SessionOutcome,
};
use dekopon_model::ModelText;

use crate::{
    config::{LivenessSettings, ProgressSurface, ResolvedLiveness},
    progress::{
        ProgressDetail, ProgressInputs, ProgressPolicy, Terminal,
        adapter::{EVENT_QUEUE, ProgressAdapter, QueuedEvent},
        cancel_label,
        chat::CALL_DEADLINE,
    },
    session::{
        FAILURE_REPLY, MODEL_DECLINED_REPLY, STOPPED_REPLY, SessionCancellation, WALL_CLOCK_REPLY,
    },
    transport::{
        ChatDriver, InboundReaction, LivenessTarget, MessageRef, NativeStatus, OutboundReply,
        ProgressLimits, ProgressMessage, ReplyTarget, Status, StatusText, StreamLimits,
        StreamedText, TextStream, TransportError, TypingLease,
    },
};

#[derive(Clone, Debug, Eq, PartialEq)]
enum Call {
    Reaction(bool),
    Typing,
    Status(Status),
    StatusText(String),
    ClearStatusText,
    Post(String),
    Edit(String),
    Delete,

    Stream(String),
    StreamFinalize(String),
    StreamDiscard,
    Reply(String),

    SlackReply(Sent),
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Sent {
    text: String,
    footer: Option<String>,
    images: usize,
    thread_ts: Option<String>,
}

impl Sent {
    fn of(reply: &OutboundReply, thread_ts: Option<&str>) -> Self {
        Self {
            text: reply.text.clone(),
            footer: reply.footer.as_ref().map(|footer| footer.line().to_owned()),
            images: reply.images.len(),
            thread_ts: thread_ts.map(str::to_owned),
        }
    }
}

const STALL: Duration = Duration::from_secs(60);

#[derive(Debug, Default)]
struct Recorder {
    calls: Mutex<Vec<Call>>,
    reaction_targets: Mutex<Vec<LivenessTarget>>,
    refuse_progress: AtomicU32,
    refuse_status: AtomicU32,
    refuse_typing: AtomicU32,
    refuse_status_text: AtomicU32,
    refuse_reaction: AtomicU32,
    discard_error: Mutex<Option<TransportError>>,
    hold_discard: AtomicU32,
    hold_progress: AtomicU32,
    hold_status: AtomicU32,
    hold_status_text: AtomicU32,
    hold_reaction: AtomicU32,
    finalize_error: Mutex<Option<TransportError>>,
    stall_progress: AtomicU32,
    stall_finalize: AtomicU32,
    stall_status: AtomicU32,
    stall_reaction: AtomicU32,
    stall_reply: AtomicU32,
    slow_post: AtomicU32,
    post_attempts: AtomicU32,
    posts: AtomicU32,
    refuse_reply: Mutex<Option<TransportError>>,
    reported_missing: Mutex<Option<usize>>,
}

impl Recorder {
    fn push(&self, call: Call) {
        self.calls.lock().push(call);
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().clone()
    }

    fn texts(&self) -> Vec<String> {
        self.calls()
            .into_iter()
            .filter_map(|call| match call {
                Call::Post(text) | Call::Edit(text) | Call::Stream(text) => Some(text),
                Call::Reaction(_)
                | Call::Typing
                | Call::Status(_)
                | Call::StatusText(_)
                | Call::ClearStatusText
                | Call::Delete
                | Call::StreamFinalize(_)
                | Call::StreamDiscard
                | Call::Reply(_)
                | Call::SlackReply(_) => None,
            })
            .collect()
    }

    fn counted(&self, counter: &AtomicU32) -> bool {
        counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
    }

    fn held(&self, counter: &AtomicU32) -> Result<(), TransportError> {
        if self.counted(counter) {
            return Err(TransportError::ProgressCooldown);
        }
        Ok(())
    }

    async fn stalled(&self, counter: &AtomicU32) {
        self.stalled_for(counter, STALL).await;
    }

    async fn stalled_for(&self, counter: &AtomicU32, duration: Duration) {
        if self.counted(counter) {
            tokio::time::sleep(duration).await;
        }
    }

    async fn finalize(&self, call: Call) -> Result<(), TransportError> {
        self.push(call);
        self.stalled(&self.stall_finalize).await;
        self.finalize_error.lock().take().map_or(Ok(()), Err)
    }

    fn writes(&self) -> Vec<Call> {
        self.calls()
            .into_iter()
            .filter(|call| {
                !matches!(
                    call,
                    Call::Reaction(_) | Call::Typing | Call::Status(_) | Call::StreamDiscard
                )
            })
            .collect()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Surface {
    Typing,
    Status,
    StatusText,
    Renewal,
    Reaction,
    Stream,
    Slack,
}

#[derive(Clone, Copy, Debug)]
struct Offers(&'static [Surface]);

impl Default for Offers {
    fn default() -> Self {
        Self(&[Surface::Typing, Surface::Status, Surface::Reaction])
    }
}
impl Offers {
    fn has(self, surface: Surface) -> bool {
        self.0.contains(&surface)
    }
}

use crate::transport::slack::PROGRESS_MAX_CHARS as SLACK_MAX_CHARS;
const SLACK_CHANNEL: &str = "D0123ABC";
const SLACK_THREAD: &str = "1700000000.000001";

struct Surfaces {
    recorder: Arc<Recorder>,
    min_edit_interval: Duration,
    min_stream_interval: Duration,
    slack: bool,
}

#[async_trait]
impl TypingLease for Surfaces {
    fn renew_every(&self) -> Duration {
        Duration::from_secs(8)
    }

    async fn renew(&self, _target: &LivenessTarget) -> Result<(), TransportError> {
        self.recorder.push(Call::Typing);
        if self.recorder.counted(&self.recorder.refuse_typing) {
            return Err(refusal());
        }
        Ok(())
    }
}

#[async_trait]
impl NativeStatus for Surfaces {
    async fn set(&self, _target: &LivenessTarget, status: Status) -> Result<(), TransportError> {
        self.recorder
            .stalled_for(&self.recorder.stall_status, Duration::from_millis(500))
            .await;
        self.recorder.held(&self.recorder.hold_status)?;
        self.recorder.push(Call::Status(status));
        if self.recorder.counted(&self.recorder.refuse_status) {
            return Err(refusal());
        }
        Ok(())
    }
}

#[async_trait]
impl StatusText for Surfaces {
    fn min_interval(&self) -> Duration {
        self.min_edit_interval
    }

    async fn show(
        &self,
        _target: &LivenessTarget,
        text: &crate::progress::ProgressText,
    ) -> Result<(), TransportError> {
        self.recorder.stalled(&self.recorder.stall_progress).await;
        self.recorder.held(&self.recorder.hold_status_text)?;
        self.recorder
            .push(Call::StatusText(text.as_str().to_owned()));
        if self.recorder.counted(&self.recorder.refuse_status_text) {
            return Err(refusal());
        }
        Ok(())
    }

    async fn clear(&self, _target: &LivenessTarget) -> Result<(), TransportError> {
        self.recorder.push(Call::ClearStatusText);
        Ok(())
    }
}

#[async_trait]
impl InboundReaction for Surfaces {
    async fn set(&self, target: &LivenessTarget, present: bool) -> Result<(), TransportError> {
        self.recorder.held(&self.recorder.hold_reaction)?;
        self.recorder.reaction_targets.lock().push(target.clone());
        self.recorder.push(Call::Reaction(present));
        self.recorder.stalled(&self.recorder.stall_reaction).await;
        if self.recorder.counted(&self.recorder.refuse_reaction) {
            return Err(refusal());
        }
        Ok(())
    }
}

#[async_trait]
impl ProgressMessage for Surfaces {
    fn limits(&self) -> ProgressLimits {
        ProgressLimits {
            max_chars: if self.slack { SLACK_MAX_CHARS } else { 2_000 },
            min_edit_interval: self.min_edit_interval,
        }
    }

    async fn post(
        &self,
        target: &LivenessTarget,
        text: &crate::progress::ProgressText,
    ) -> Result<MessageRef, TransportError> {
        self.recorder
            .stalled_for(&self.recorder.slow_post, Duration::from_millis(500))
            .await;
        self.recorder.post_attempts.fetch_add(1, Ordering::Relaxed);
        self.recorder.stalled(&self.recorder.stall_progress).await;
        self.recorder.held(&self.recorder.hold_progress)?;
        if self.recorder.counted(&self.recorder.refuse_progress) {
            return Err(refusal());
        }
        self.recorder.push(Call::Post(text.as_str().to_owned()));
        let posts = self.recorder.posts.fetch_add(1, Ordering::Relaxed);
        Ok(MessageRef {
            target: target.clone(),
            id: format!("m{posts}"),
        })
    }

    async fn edit(
        &self,
        _message: &MessageRef,
        text: &crate::progress::ProgressText,
    ) -> Result<(), TransportError> {
        self.recorder.stalled(&self.recorder.stall_progress).await;
        self.recorder.held(&self.recorder.hold_progress)?;
        if self.recorder.counted(&self.recorder.refuse_progress) {
            return Err(refusal());
        }
        self.recorder.push(Call::Edit(text.as_str().to_owned()));
        Ok(())
    }

    async fn delete(&self, _message: &MessageRef) -> Result<(), TransportError> {
        self.recorder.push(Call::Delete);
        Ok(())
    }
}

const STREAM_CEILING: usize = 16;

const TRUNCATION_MARKER: &str = "…";

#[async_trait]
impl TextStream for Surfaces {
    fn limits(&self) -> StreamLimits {
        StreamLimits {
            min_interval: self.min_stream_interval,
            max_chars: STREAM_CEILING,
        }
    }

    async fn show(
        &self,
        target: &LivenessTarget,
        message: Option<&MessageRef>,
        text: &StreamedText,
    ) -> Result<MessageRef, TransportError> {
        self.recorder
            .stalled_for(&self.recorder.slow_post, Duration::from_millis(500))
            .await;
        let mut rendered = text.text.as_str().to_owned();
        if text.truncated {
            rendered.push_str(TRUNCATION_MARKER);
        }
        self.recorder.push(Call::Stream(rendered));
        Ok(message.cloned().unwrap_or_else(|| {
            let posts = self.recorder.posts.fetch_add(1, Ordering::Relaxed);
            MessageRef {
                target: target.clone(),
                id: format!("s{posts}"),
            }
        }))
    }

    async fn discard(&self, message: &MessageRef) -> Result<(), TransportError> {
        assert_eq!(message.id, "s0");
        if let Some(error) = self.recorder.discard_error.lock().take() {
            return Err(error);
        }
        self.recorder.held(&self.recorder.hold_discard)?;
        self.recorder.push(Call::StreamDiscard);
        Ok(())
    }

    async fn finalize(
        &self,
        _message: &MessageRef,
        reply: &OutboundReply,
        _generation: u64,
    ) -> Result<(), TransportError> {
        self.recorder
            .finalize(Call::StreamFinalize(reply.text.clone()))
            .await
    }
}

struct TestDriver {
    recorder: Arc<Recorder>,
    surfaces: Surfaces,
    offers: Offers,
}

#[async_trait]
impl ChatDriver for TestDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            10,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        self.recorder.stalled(&self.recorder.stall_reply).await;
        if !self.offers.has(Surface::Slack) {
            assert_eq!(target, &crate::tests::pretend_reply(1));
            self.recorder.push(Call::Reply(reply.text));
            return Ok(());
        }
        let thread_ts = match target {
            ReplyTarget::Slack { channel, thread_ts } => {
                assert_eq!(channel, SLACK_CHANNEL);
                thread_ts
            }
            ReplyTarget::Fauxlack { .. }
            | ReplyTarget::Discord { .. }
            | ReplyTarget::Telegram { .. }
            | ReplyTarget::WhatsApp { .. }
            | ReplyTarget::GithubTrace
            | ReplyTarget::Check => {
                panic!("a Slack reply goes to a Slack target: {target:?}")
            }
        };
        self.recorder
            .push(Call::SlackReply(Sent::of(&reply, thread_ts.as_deref())));
        self.recorder.refuse_reply.lock().take().map_or(Ok(()), Err)
    }

    async fn send(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
        receipt: &mut crate::transport::receipt::Receipt,
    ) -> Result<(), TransportError> {
        use crate::transport::receipt::{Attempt, Part};
        if let Some(index) = self.recorder.reported_missing.lock().take() {
            receipt
                .sending(Part::File {
                    index,
                    caption: None,
                })
                .mark(Attempt::Refused);
            receipt.refusals_reported();
        }
        let mut sending = receipt.sending(Part::Batch(reply.text.len()));
        sending.mark(Attempt::Unconfirmed);
        sending.finish(self.reply(target, reply).await)
    }

    fn typing(&self) -> Option<&dyn TypingLease> {
        self.offers
            .has(Surface::Typing)
            .then_some(&self.surfaces as &dyn TypingLease)
    }

    fn status(&self) -> Option<&dyn NativeStatus> {
        self.offers
            .has(Surface::Status)
            .then_some(&self.surfaces as &dyn NativeStatus)
    }

    fn session_status_renewal(&self) -> Option<Duration> {
        (self.offers.has(Surface::StatusText) || self.offers.has(Surface::Renewal))
            .then_some(crate::transport::slack::SESSION_STATUS_RENEWAL)
    }

    fn status_text(&self) -> Option<&dyn StatusText> {
        self.offers
            .has(Surface::StatusText)
            .then_some(&self.surfaces as &dyn StatusText)
    }

    fn progress(&self) -> Option<&dyn ProgressMessage> {
        Some(&self.surfaces)
    }

    fn stream(&self) -> Option<&dyn TextStream> {
        self.offers
            .has(Surface::Stream)
            .then_some(&self.surfaces as &dyn TextStream)
    }

    fn reaction(&self) -> Option<&dyn InboundReaction> {
        self.offers
            .has(Surface::Reaction)
            .then_some(&self.surfaces as &dyn InboundReaction)
    }
}

fn additive(mut liveness: Arc<ResolvedLiveness>) -> Arc<ResolvedLiveness> {
    Arc::get_mut(&mut liveness)
        .expect("fresh fixture")
        .settings
        .working = crate::config::WorkingReaction::On;
    liveness
}

fn liveness(stream: bool) -> Arc<ResolvedLiveness> {
    Arc::new(ResolvedLiveness {
        settings: LivenessSettings {
            working: crate::config::WorkingReaction::Auto,
            stream,
            ..LivenessSettings::default()
        },
        strangers: crate::config::StrangerReply::default(),
    })
}

struct Harness {
    policy: ProgressPolicy,
    sink: Arc<ProgressAdapter>,
    recorder: Arc<Recorder>,
    cancellation: SessionCancellation,
}

fn start(offers: Offers, detail: ProgressDetail, liveness: Arc<ResolvedLiveness>) -> Harness {
    start_with(offers, detail, liveness, Duration::from_secs(3), None)
}

fn start_with(
    offers: Offers,
    detail: ProgressDetail,
    liveness: Arc<ResolvedLiveness>,
    min_edit_interval: Duration,
    max_duration: Option<Duration>,
) -> Harness {
    let (recorder, driver) = test_driver(offers, min_edit_interval);
    let cancellation = SessionCancellation::new();
    let (policy, sink) = ProgressPolicy::start(inputs(
        driver,
        detail,
        liveness,
        cancellation.clone(),
        max_duration,
    ));
    Harness {
        policy,
        sink,
        recorder,
        cancellation,
    }
}

fn test_driver(
    offers: Offers,
    min_edit_interval: Duration,
) -> (Arc<Recorder>, Arc<dyn ChatDriver>) {
    let recorder = Arc::new(Recorder::default());
    let driver = Arc::new(TestDriver {
        recorder: Arc::clone(&recorder),
        surfaces: Surfaces {
            recorder: Arc::clone(&recorder),
            min_edit_interval,
            min_stream_interval: Duration::from_secs(2),
            slack: offers.has(Surface::Slack),
        },
        offers,
    });
    (recorder, driver)
}

fn inputs(
    driver: Arc<dyn ChatDriver>,
    detail: ProgressDetail,
    liveness: Arc<ResolvedLiveness>,
    cancellation: SessionCancellation,
    max_duration: Option<Duration>,
) -> ProgressInputs {
    ProgressInputs {
        turn: std::sync::Arc::default(),
        driver,
        target: Some(crate::tests::pretend_target(1)),
        reply: crate::tests::pretend_reply(1),
        transport: "fauxlack".to_owned(),
        detail,
        settings: liveness.settings,
        cancellation,
        max_duration,
        visibility: crate::progress::Visibility::Normal,
        sign: None,
    }
}

fn capture() -> (
    dekopon_test_support::CaptureLayer,
    tracing::subscriber::DefaultGuard,
) {
    use tracing_subscriber::prelude::*;

    let capture = dekopon_test_support::CaptureLayer::workspace();
    let guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    (capture, guard)
}

fn events_named(capture: &dekopon_test_support::CaptureLayer, event: &str) -> Vec<String> {
    let rendered = format!("message={event}");
    capture
        .events()
        .into_iter()
        .map(|(fields, _)| fields)
        .filter(|fields| fields.contains(&rendered))
        .collect()
}

async fn settle() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

async fn advance(duration: Duration) {
    tokio::time::advance(duration).await;
    settle().await;
}

fn recorded_delta() -> ModelText {
    let events = dekopon_model::events_from_transcript(
        dekopon_test_support::OPENAI_CHAT_COMPLETIONS_TWO_DELTAS,
        dekopon_model::TranscriptDialect::ChatCompletions,
    )
    .expect("the recorded transcript parses");
    dekopon_test_support::scripted_text(&events)
}

pub(crate) async fn note_event(text: &str, eta: Option<Duration>) -> ProgressEvent {
    producer_events(text, eta, None).await.pop().unwrap()
}

pub(crate) async fn producer_events(
    text: &str,
    eta: Option<Duration>,
    command: Option<&str>,
) -> Vec<ProgressEvent> {
    use dekopon_agent::BrokerLeg;
    use dekopon_broker_protocol::{BrokerClient, FrameLimits, ResponseEnvelope};
    use dekopon_shell::CapabilityInvoker;
    use std::os::unix::fs::PermissionsExt;

    #[derive(Default)]
    struct Notes(Mutex<Vec<ProgressEvent>>);
    impl ProgressSink for Notes {
        fn emit(&self, event: ProgressEvent) {
            self.0.lock().push(event);
        }
    }
    let directory = tempfile::tempdir().unwrap();
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut responses = vec![ResponseEnvelope::capabilities(
        Vec::new(),
        command.into_iter().map(str::to_owned).collect(),
        BTreeMap::new(),
    )];
    if command.is_some() {
        responses.push(ResponseEnvelope::error("denied", "fixture refusal"));
    }
    let broker = dekopon_test_support::BrokerFixture::answering(directory.path(), responses);
    let client = BrokerClient::new(
        broker.socket(),
        crate::current_uid(),
        FrameLimits::default(),
    )
    .unwrap();
    let notes = Arc::new(Notes::default());
    let sink = Arc::clone(&notes) as Arc<dyn ProgressSink>;
    let leg = BrokerLeg::connect(client, None)
        .await
        .unwrap()
        .with_progress(sink, dekopon_process::CallBudget::new(1))
        .with_progress_notes();
    leg.note(text, eta);
    if let Some(word) = command {
        let word = word.to_owned();
        tokio::task::spawn_blocking(move || {
            let (writer, _reader) = std::os::unix::net::UnixStream::pair().unwrap();
            let tree = dekopon_process::TreeContext::new(
                dekopon_process::Limits::default(),
                dekopon_process::CallBudget::new(1),
                dekopon_test_support::shell_threads(),
            );
            let _result = leg.run(
                dekopon_shell::RunCall { word, argv: vec![] },
                dekopon_shell::Streams {
                    stdin: None,
                    stdout: writer.into(),
                },
                &tree,
            );
        })
        .await
        .unwrap();
    }
    std::mem::take(&mut *notes.0.lock())
}

#[tokio::test]
async fn notes_expire_only_at_a_keep_alive_tick_without_counting_down() {
    let eta_note = note_event("rendering the image", Some(Duration::from_secs(10))).await;
    let plain_note = note_event("rendering the image", None).await;
    tokio::time::pause();
    for (note, ticks, live) in [
        (eta_note, vec![16, 47], "rendering the image (~10 s)…"),
        (plain_note, vec![16, 47, 108, 169], "rendering the image…"),
    ] {
        let mut harness = status_harness();
        harness.sink.emit(started());
        harness.sink.emit(note);
        settle().await;
        let mut previous = 0;
        for &tick in &ticks {
            advance(Duration::from_secs(tick - previous)).await;
            previous = tick;
            let expected = if Some(&tick) == ticks.last() {
                Call::ClearStatusText
            } else {
                Call::StatusText(live.to_owned())
            };
            assert_eq!(harness.recorder.writes().last(), Some(&expected));
        }
        harness.policy.terminal(Terminal::Silent).await;
    }
}

fn status_harness() -> Harness {
    let config = liveness(false);
    start(
        Offers(&[Surface::Status, Surface::Reaction, Surface::StatusText]),
        ProgressDetail::Plain,
        config,
    )
}

#[tokio::test]
async fn status_text_keeps_working_and_the_latest_note_across_model_steps() {
    let first = note_event("rendering", Some(Duration::from_secs(40))).await;
    let later = note_event("uploading", None).await;
    tokio::time::pause();
    let mut harness = status_harness();
    harness.sink.emit(started());
    harness.sink.emit(answered_with_tool(1));
    settle().await;
    assert_eq!(harness.recorder.calls(), [Call::Status(Status::Working)]);
    harness.sink.emit(first);
    settle().await;
    assert_eq!(
        harness.recorder.calls(),
        [
            Call::Status(Status::Working),
            Call::StatusText("rendering (~40 s)…".to_owned())
        ]
    );
    let text = recorded_delta();
    harness.sink.emit(ProgressEvent::TextDelta {
        step: 1,
        cumulative_chars: text.as_str().chars().count(),
        text,
    });
    harness.sink.emit(later);
    settle().await;
    assert_eq!(harness.recorder.calls().len(), 2);
    advance(Duration::from_secs(4)).await;
    assert_eq!(
        harness.recorder.calls().last(),
        Some(&Call::StatusText("uploading…".to_owned()))
    );
    advance(Duration::from_secs(12)).await;
    assert_eq!(
        harness
            .recorder
            .calls()
            .iter()
            .filter(|call| matches!(call, Call::StatusText(_)))
            .count(),
        3
    );
    advance(Duration::from_secs(4)).await;
    harness
        .sink
        .emit(ProgressEvent::ModelStep { step: 2, of: 8 });
    settle().await;
    assert_eq!(
        harness.recorder.calls().last(),
        Some(&Call::StatusText("uploading…".to_owned()))
    );
    assert!(harness.recorder.texts().is_empty());
    harness.policy.terminal(Terminal::Silent).await;
}

#[tokio::test]
async fn every_terminal_clears_status_text_before_delivery_and_native_cleanup() {
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    for (terminal, answer) in [
        (
            Terminal::Answered(OutboundReply::text("done")),
            Some("done"),
        ),
        (
            Terminal::Failed(FAILURE_REPLY.to_owned()),
            Some(FAILURE_REPLY),
        ),
        (
            Terminal::Stopped(StopCause::Cancelled(CancelSource::Budget {
                limit: BudgetLimit::WallClock,
            })),
            Some(WALL_CLOCK_REPLY),
        ),
        (Terminal::Silent, None),
    ] {
        let mut harness = status_harness();
        harness.sink.emit(started());
        harness.sink.emit(note.clone());
        settle().await;
        harness.policy.terminal(terminal).await;
        settle().await;
        let mut expected = vec![
            Call::Status(Status::Working),
            Call::StatusText("waiting…".to_owned()),
            Call::ClearStatusText,
        ];
        expected.extend(answer.map(|answer| Call::Reply(answer.to_owned())));
        expected.push(Call::Status(Status::Idle));
        assert_eq!(harness.recorder.calls(), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn a_delivered_answers_idle_write_precedes_the_next_runs_working_status() {
    let (recorder, driver) = test_driver(Offers::default(), Duration::from_secs(3));
    let run = || {
        ProgressPolicy::start(inputs(
            Arc::clone(&driver),
            ProgressDetail::Plain,
            liveness(false),
            SessionCancellation::new(),
            None,
        ))
    };

    let (mut run_a, sink_a) = run();
    sink_a.emit(started());
    settle().await;
    recorder.stall_status.store(1, Ordering::Relaxed);
    let delivered = run_a
        .terminal(Terminal::Answered(OutboundReply::text("done")))
        .await;
    assert!(delivered.accepted(), "the answer still reaches the person");

    let (mut run_b, sink_b) = run();
    sink_b.emit(started());
    settle().await;
    advance(Duration::from_secs(1)).await;

    let statuses: Vec<Status> = recorder
        .calls()
        .into_iter()
        .filter_map(|call| match call {
            Call::Status(status) => Some(status),
            Call::Reaction(_)
            | Call::Typing
            | Call::StatusText(_)
            | Call::ClearStatusText
            | Call::Delete
            | Call::Post(_)
            | Call::Edit(_)
            | Call::Stream(_)
            | Call::StreamFinalize(_)
            | Call::StreamDiscard
            | Call::Reply(_)
            | Call::SlackReply(_) => None,
        })
        .collect();
    assert_eq!(
        statuses,
        [Status::Working, Status::Idle, Status::Working],
        "run A's delayed idle cleanup must land before, not after, run B's working status"
    );
    run_b.terminal(Terminal::Silent).await;
}

#[tokio::test]
async fn a_stop_during_a_note_clears_status_text_before_the_stopped_reply() {
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    let mut harness = status_harness();
    harness.sink.emit(started());
    harness.sink.emit(note);
    settle().await;
    assert!(harness.cancellation.cancel(CancelSource::User {
        via: CancelVia::StopReply
    }));
    settle().await;
    assert_eq!(
        &harness.recorder.calls()[2..],
        [
            Call::ClearStatusText,
            Call::Reply(STOPPED_REPLY.to_owned()),
            Call::Status(Status::Idle)
        ]
    );
    assert!(!harness.policy.terminal(Terminal::Silent).await.accepted());
}

#[tokio::test]
async fn failed_or_exhausted_note_updates_leave_native_working_alone() {
    let note = note_event("waiting", None).await;
    let (capture, _guard) = capture();
    tokio::time::pause();
    for (failures, quiet) in [(2, 31), (0, 120)] {
        let mut harness = status_harness();
        harness
            .recorder
            .refuse_status_text
            .store(failures, Ordering::Relaxed);
        harness.sink.emit(started());
        harness.sink.emit(note.clone());
        settle().await;
        advance(Duration::from_secs(16)).await;
        let calls = harness.recorder.calls();
        assert_eq!(
            calls,
            [
                Call::Status(Status::Working),
                Call::StatusText("waiting…".to_owned()),
                Call::StatusText("waiting…".to_owned()),
            ],
            "failures: {failures}"
        );
        advance(Duration::from_secs(quiet)).await;
        if failures > 0 {
            assert_eq!(harness.recorder.calls(), calls);
            let degraded = events_named(&capture, "gateway.progress.degraded");
            assert_eq!(degraded.len(), 1);
            assert!(
                degraded[0].contains("primitive=\"status_text\"")
                    && degraded[0].contains("category=\"service\"")
            );
        } else {
            assert_eq!(
                harness.recorder.calls().last(),
                Some(&Call::ClearStatusText)
            );
            harness.sink.emit(note.clone());
            settle().await;
            assert_eq!(harness.recorder.calls().len(), calls.len() + 2);
            assert_eq!(
                harness.recorder.calls().last(),
                Some(&Call::StatusText("waiting…".to_owned()))
            );
        }
        harness.policy.terminal(Terminal::Silent).await;
    }
}

#[tokio::test]
async fn exhausting_status_edits_does_not_interrupt_native_working() {
    let note = note_event("waiting", Some(Duration::from_secs(180))).await;
    tokio::time::pause();
    let mut harness = status_harness();
    harness.sink.emit(started());
    harness.sink.emit(note);
    settle().await;
    for step in 1..60 {
        advance(Duration::from_secs(4)).await;
        harness
            .sink
            .emit(ProgressEvent::ModelStep { step, of: 100 });
        settle().await;
    }
    assert_eq!(
        harness
            .recorder
            .calls()
            .iter()
            .filter(|call| matches!(call, Call::StatusText(_)))
            .count(),
        60
    );
    let calls = harness.recorder.calls();
    assert_eq!(calls.first(), Some(&Call::Status(Status::Working)));
    assert!(
        calls[1..]
            .iter()
            .all(|call| *call == Call::StatusText("waiting (~180 s)…".to_owned()))
    );
    harness
        .sink
        .emit(ProgressEvent::ModelStep { step: 60, of: 100 });
    settle().await;
    advance(Duration::from_secs(4)).await;
    assert_eq!(harness.recorder.calls(), calls);
    advance(Duration::from_secs(600)).await;
    assert_eq!(
        harness.recorder.calls().last(),
        Some(&Call::ClearStatusText)
    );
    harness.policy.terminal(Terminal::Silent).await;
}

#[tokio::test]
async fn abandoning_the_policy_clears_its_owned_status_text() {
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    let harness = status_harness();
    harness.sink.emit(started());
    harness.sink.emit(note);
    settle().await;
    drop(harness.policy);
    settle().await;
    assert_eq!(
        &harness.recorder.calls()[2..],
        [Call::ClearStatusText, Call::Status(Status::Idle)]
    );
}

fn note_adapter() -> (
    ProgressAdapter,
    dekopon_concurrency::Receiver<QueuedEvent>,
    Arc<super::adapter::ProgressCounters>,
) {
    let (events, receiver) =
        dekopon_concurrency::Queue::refusing("progress.events", super::adapter::EVENT_QUEUE);
    let (text, _receiver) = tokio::sync::watch::channel(StreamedText::default());
    let counters = Arc::new(super::adapter::ProgressCounters::default());
    (
        ProgressAdapter::new(
            "fauxlack".to_owned(),
            super::adapter::CallLines {
                driver: Arc::new(crate::tests::RecordingDriver::default()),
                reply: ReplyTarget::Check,
                trace: dekopon_agent::session_trace_parent().trace(),
            },
            events,
            text,
            Arc::clone(&counters),
        ),
        receiver,
        counters,
    )
}

#[tokio::test]
async fn a_note_record_has_each_payload_field_exactly_once() {
    let note = note_event("rendering the image", Some(Duration::from_secs(40))).await;
    let (capture, _guard) = capture();
    let (adapter, mut events, _) = note_adapter();
    adapter.emit(note);
    assert!(matches!(
        events.try_recv().unwrap().event,
        ProgressEvent::Note { .. }
    ));
    let records = events_named(&capture, "gateway.progress");
    assert_eq!(records.len(), 1);
    let record = &records[0];
    for field in [" kind=", " note=", " note.eta_s="] {
        assert_eq!(record.matches(field).count(), 1, "{record}");
    }
    assert!(record.contains(" kind=\"note\""));
    assert!(record.contains(" note=\"rendering the image\""));
    assert!(record.contains(" note.eta_s=40"));
}

#[tokio::test]
async fn the_twenty_fifth_note_is_neither_recorded_nor_queued() {
    let note = dekopon_agent::ProgressNote::working("helper");
    let (capture, _guard) = capture();
    let (adapter, mut events, counters) = note_adapter();
    adapter.child_started("helper");
    for _ in 1..24 {
        adapter.note(note.clone(), None);
    }
    assert_eq!(
        adapter.note(note.clone(), None).as_deref(),
        Some("not shown: this turn has already shown 24 notes")
    );
    let mut queued = 0;
    while events.try_recv().is_ok() {
        queued += 1;
    }
    assert_eq!(queued, 24);
    assert_eq!(events_named(&capture, "gateway.progress").len(), 24);
    assert_eq!(counters.notes_dropped.load(Ordering::Relaxed), 1);
    assert_eq!(counters.dropped.load(Ordering::Relaxed), 0);

    let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
    for _ in 0..25 {
        harness.sink.note(note.clone(), None);
    }
    assert!(!harness.policy.terminal(Terminal::Silent).await.accepted());
    let terminals = events_named(&capture, "gateway.progress")
        .into_iter()
        .filter(|record| record.contains(" kind=\"terminal_silent\""))
        .collect::<Vec<_>>();
    assert_eq!(terminals.len(), 1);
    assert_eq!(terminals[0].matches(" progress.notes_dropped=").count(), 1);
    assert!(terminals[0].contains(" progress.notes_dropped=1"));
}

fn started() -> ProgressEvent {
    ProgressEvent::Started {
        agent: "tester".to_owned(),
        max_steps: 8,
    }
}

fn answered_with_tool(step: u32) -> ProgressEvent {
    ProgressEvent::Answered {
        step,
        tool_calls: 1,
        duration: Duration::from_millis(400),
        first_delta: None,
    }
}

fn step_started() -> ProgressEvent {
    ProgressEvent::StepStarted {
        remark: None,
        doing: None,
        command: None,
    }
}

fn finished() -> ProgressEvent {
    ProgressEvent::Finished {
        models: vec!["model-a".to_owned()],
        outcome: SessionOutcome::Answered,
        elapsed: Duration::from_millis(900),
        steps: 1,
        tool_calls: 1,
    }
}

#[tokio::test(start_paused = true)]
async fn retry_progress_uses_the_configured_surface_and_shorter_turn_deadline() {
    for status_text in [false, true] {
        let config = liveness(false);
        let mut harness = start_with(
            if status_text {
                Offers(&[
                    Surface::Typing,
                    Surface::Status,
                    Surface::Reaction,
                    Surface::StatusText,
                ])
            } else {
                Offers::default()
            },
            ProgressDetail::Plain,
            config,
            Duration::from_secs(3),
            Some(Duration::from_secs(30)),
        );
        harness.sink.emit(started());
        harness.sink.emit(ProgressEvent::Retrying {
            deadline: tokio::time::Instant::now() + Duration::from_secs(80),
        });
        settle().await;
        let notice =
            "The model provider is having trouble. Retrying, hang tight. Giving up in 30 seconds."
                .to_owned();
        assert_eq!(
            harness.recorder.writes(),
            if status_text {
                vec![Call::StatusText(notice)]
            } else {
                vec![]
            }
        );
        advance(Duration::from_secs(14)).await;
        assert_eq!(harness.recorder.writes().len(), usize::from(status_text));
        advance(Duration::from_secs(1)).await;
        if status_text {
            assert_eq!(harness.recorder.writes().last(),Some(&Call::StatusText(
                "The model provider is having trouble. Retrying, hang tight. Giving up in 15 seconds.".into()
            )));
        } else {
            assert!(harness.recorder.writes().is_empty());
        }
        harness.policy.terminal(Terminal::Silent).await;
    }
}

#[tokio::test(start_paused = true)]
async fn retries_leave_disabled_progress_silent() {
    let mut harness = start(Offers::default(), ProgressDetail::Off, liveness(false));
    harness.sink.emit(started());
    harness.sink.emit(ProgressEvent::Retrying {
        deadline: tokio::time::Instant::now() + Duration::from_secs(80),
    });
    settle().await;
    advance(Duration::from_secs(20)).await;
    harness
        .policy
        .terminal(Terminal::Answered(OutboundReply::text("done")))
        .await;
    assert_eq!(harness.recorder.writes(), [Call::Reply("done".into())]);
}

#[tokio::test(start_paused = true)]
async fn a_one_step_answer_posts_no_progress_message() {
    let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
    harness.sink.emit(started());
    settle().await;
    harness
        .sink
        .emit(ProgressEvent::ModelStep { step: 1, of: 8 });
    harness.sink.emit(ProgressEvent::Answered {
        step: 1,
        tool_calls: 0,
        duration: Duration::from_millis(400),
        first_delta: None,
    });
    settle().await;

    assert!(
        !harness
            .recorder
            .calls()
            .iter()
            .any(|call| matches!(call, Call::Post(_))),
        "a fast one-step answer must not post a message the reply immediately obsoletes: {:?}",
        harness.recorder.calls()
    );

    let delivered = harness
        .policy
        .terminal(Terminal::Answered(OutboundReply::text("done")))
        .await;
    assert!(delivered.accepted());
    assert!(
        harness
            .recorder
            .calls()
            .contains(&Call::Reply("done".to_owned())),
        "with no surface to finalize, the answer is a plain reply: {:?}",
        harness.recorder.calls()
    );
}

async fn pending_reaction() -> Harness {
    let harness = start(
        Offers(&[Surface::Typing, Surface::Reaction]),
        ProgressDetail::Plain,
        additive(liveness(false)),
    );
    harness.recorder.stall_reaction.store(1, Ordering::Relaxed);
    harness.sink.emit(started());
    settle().await;
    assert_eq!(
        harness.recorder.calls(),
        [Call::Reaction(true), Call::Typing]
    );
    harness
}

#[tokio::test(start_paused = true)]
async fn a_pending_reaction_does_not_hold_up_a_stop() {
    let mut harness = pending_reaction().await;
    assert!(harness.cancellation.cancel(CancelSource::Operator));
    settle().await;
    assert_eq!(
        harness.recorder.writes(),
        [Call::Reply(STOPPED_REPLY.to_owned())]
    );
    advance(CALL_DEADLINE).await;
    assert!(!harness.policy.terminal(Terminal::Silent).await.accepted());
    assert_eq!(
        harness.recorder.calls().last(),
        Some(&Call::Reaction(false))
    );
}

#[tokio::test(start_paused = true)]
async fn a_pending_reaction_does_not_hold_up_typing_or_the_answer() {
    let mut harness = pending_reaction().await;
    let delivery = harness
        .policy
        .terminal(Terminal::Answered(OutboundReply::text("done")));
    tokio::pin!(delivery);
    tokio::select! {
        biased;
        result = &mut delivery => panic!("cleanup overtook the pending reaction: {result:?}"),
        () = settle() => {}
    }
    assert_eq!(harness.recorder.writes(), [Call::Reply("done".to_owned())]);
    advance(CALL_DEADLINE).await;
    assert!(delivery.await.accepted());
    assert_eq!(
        harness.recorder.calls().last(),
        Some(&Call::Reaction(false))
    );
}

#[tokio::test(start_paused = true)]
async fn answer_streaming_is_independent_of_progress_and_detail() {
    for (progress, detail) in [
        (ProgressSurface::Card, ProgressDetail::Off),
        (ProgressSurface::Off, ProgressDetail::Off),
        (ProgressSurface::Off, ProgressDetail::Plain),
    ] {
        let case = format!("{progress:?}/{detail:?}");
        let mut config = liveness(true);
        Arc::get_mut(&mut config)
            .expect("unshared fixture")
            .settings
            .progress = progress;
        let (capture, _guard) = capture();
        let mut harness = start(
            Offers(&[
                Surface::Typing,
                Surface::Status,
                Surface::Reaction,
                Surface::Stream,
            ]),
            detail,
            config,
        );
        harness.sink.emit(started());
        harness.sink.emit(answered_with_tool(1));
        settle().await;
        assert!(harness.recorder.writes().is_empty(), "{case}");
        let text = recorded_delta().truncated(4);
        harness.sink.emit(ProgressEvent::TextDelta {
            step: 1,
            cumulative_chars: text.as_str().chars().count(),
            text: text.clone(),
        });
        settle().await;
        assert_eq!(
            harness.recorder.writes(),
            vec![Call::Stream(text.as_str().to_owned())],
            "{case}"
        );
        let whole = text.as_str().repeat(2);
        harness.sink.emit(ProgressEvent::TextDelta {
            step: 1,
            cumulative_chars: whole.chars().count(),
            text: text.clone(),
        });
        advance(Duration::from_secs(3)).await;
        assert_eq!(
            harness.recorder.writes(),
            vec![
                Call::Stream(text.as_str().into()),
                Call::Stream(whole.clone())
            ],
            "{case}"
        );
        let rendered = events_named(&capture, "gateway.progress.rendered");
        assert!(
            rendered
                .iter()
                .any(|event| event.contains(&format!("chars={}", whole.chars().count()))),
            "{rendered:?}"
        );
        harness.policy.seal();
        assert!(
            harness
                .policy
                .terminal(Terminal::Answered(OutboundReply::text("done")))
                .await
                .accepted(),
            "{case}"
        );
        assert_eq!(
            harness.recorder.writes().last(),
            Some(&Call::StreamFinalize("done".to_owned())),
            "{case}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn steering_clears_pending_text_and_restarts_the_same_numbered_step() {
    let mut harness = start(
        Offers(&[
            Surface::Typing,
            Surface::Status,
            Surface::Reaction,
            Surface::Stream,
        ]),
        ProgressDetail::Off,
        liveness(true),
    );
    harness.sink.emit(started());
    let text = recorded_delta();
    let delta = || ProgressEvent::TextDelta {
        step: 1,
        cumulative_chars: text.as_str().chars().count(),
        text: text.clone(),
    };
    harness.sink.emit(delta());
    settle().await;
    harness.sink.emit(delta());
    settle().await;
    harness.sink.emit(ProgressEvent::Steered { step: 1 });
    settle().await;
    advance(Duration::from_secs(2)).await;
    assert_eq!(
        harness.recorder.writes(),
        [Call::Stream(text.as_str().to_owned())]
    );
    harness
        .sink
        .emit(ProgressEvent::ModelStep { step: 1, of: 1 });
    harness.sink.emit(delta());
    settle().await;
    assert_eq!(
        harness.recorder.writes(),
        [
            Call::Stream(text.as_str().to_owned()),
            Call::Stream(text.as_str().to_owned())
        ]
    );
    assert!(
        harness
            .policy
            .terminal(Terminal::Answered(OutboundReply::text("done")))
            .await
            .accepted()
    );
}

#[tokio::test(start_paused = true)]
async fn a_silent_terminal_after_steering_never_sends_an_empty_edit() {
    let mut harness = start(
        Offers(&[
            Surface::Typing,
            Surface::Status,
            Surface::Reaction,
            Surface::Stream,
        ]),
        ProgressDetail::Off,
        liveness(true),
    );
    harness.sink.emit(started());
    let text = recorded_delta();
    harness.sink.emit(ProgressEvent::TextDelta {
        step: 1,
        cumulative_chars: text.as_str().chars().count(),
        text: text.clone(),
    });
    settle().await;
    harness.sink.emit(ProgressEvent::Steered { step: 1 });
    assert!(!harness.policy.terminal(Terminal::Silent).await.accepted());
    assert_eq!(
        harness.recorder.writes(),
        [Call::Stream(text.as_str().to_owned())]
    );
}

#[tokio::test(start_paused = true)]
async fn a_stream_past_the_surface_ceiling_is_cut_and_marked() {
    let offers = Offers(&[
        Surface::Typing,
        Surface::Status,
        Surface::Reaction,
        Surface::Stream,
    ]);
    let harness = start(offers, ProgressDetail::Plain, liveness(true));
    harness.sink.emit(started());

    let delta = recorded_delta();
    let mut whole = ModelText::default();
    for _ in 0..2 {
        whole.push(&delta);
        harness.sink.emit(ProgressEvent::TextDelta {
            step: 1,
            text: delta.clone(),
            cumulative_chars: whole.as_str().chars().count(),
        });
    }
    settle().await;
    assert!(
        whole.as_str().chars().count() > STREAM_CEILING,
        "the fixture has to overflow the ceiling for this test to mean anything"
    );

    assert_eq!(
        harness.recorder.texts(),
        vec![format!(
            "{}{TRUNCATION_MARKER}",
            whole.truncated(STREAM_CEILING).as_str()
        )],
        "the ceiling cuts the text and `truncated` is the only thing that says so: {:?}",
        harness.recorder.calls()
    );
}

#[tokio::test(start_paused = true)]
async fn a_steer_after_the_stream_began_discards_it_before_delivering_the_answer() {
    let text = recorded_delta();
    let streamed = Call::Stream(text.as_str().to_owned());
    let reply = Call::Reply("done".to_owned());
    for (in_flight, expected) in [
        (
            true,
            vec![streamed.clone(), Call::StreamDiscard, reply.clone()],
        ),
        (
            false,
            vec![
                streamed.clone(),
                Call::StreamDiscard,
                streamed.clone(),
                Call::StreamFinalize("done".into()),
            ],
        ),
    ] {
        let offers = if in_flight {
            Offers(&[Surface::Stream])
        } else {
            Offers(&[
                Surface::Typing,
                Surface::Status,
                Surface::Reaction,
                Surface::Stream,
            ])
        };
        let mut harness = start(offers, ProgressDetail::Off, liveness(true));
        if in_flight {
            harness.recorder.slow_post.store(1, Ordering::Relaxed);
        }
        harness.sink.emit(started());
        let delta = || ProgressEvent::TextDelta {
            step: 1,
            text: text.clone(),
            cumulative_chars: text.as_str().chars().count(),
        };
        harness.sink.emit(delta());
        settle().await;
        harness.sink.emit(ProgressEvent::Steered { step: 1 });
        if in_flight {
            advance(Duration::from_millis(500)).await;
        } else {
            harness.sink.emit(delta());
            advance(Duration::from_secs(2)).await;
        }
        assert!(
            harness
                .policy
                .terminal(Terminal::Answered(OutboundReply::text("done")))
                .await
                .accepted(),
            "stream post in flight: {in_flight}"
        );
        let calls: Vec<_> = harness
            .recorder
            .calls()
            .into_iter()
            .filter(|call| !matches!(call, Call::Reaction(_) | Call::Typing | Call::Status(_)))
            .collect();
        assert_eq!(calls, expected, "stream post in flight: {in_flight}");
        assert_eq!(
            harness.recorder.posts.load(Ordering::Relaxed),
            if in_flight { 1 } else { 2 }
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_finalize_deletes_the_surface_but_one_that_missed_its_deadline_does_not() {
    for error in [
        Some(refusal()),
        Some(TransportError::ProgressCooldown),
        Some(TransportError::Misaddressed),
        None,
    ] {
        let refused = error.is_some();
        let (delivery, writes) = failed_edit(
            crate::tests::pretend_target(1),
            error,
            Terminal::Answered(OutboundReply::text("the answer")),
        )
        .await;
        assert_eq!(delivery.accepted(), refused, "{delivery:?}");
        assert_eq!(writes[0], Call::StreamFinalize("the answer".into()));
        if refused {
            assert_eq!(
                writes[1..],
                [Call::StreamDiscard, Call::Reply("the answer".into())]
            );
        } else {
            assert_eq!(delivery.failure(), Some("deadline"));
            assert_eq!(
                writes[1..],
                [Call::Reply("I may not have delivered my answer.".into())]
            );
        }
    }
}

fn refusal() -> TransportError {
    TransportError::ReplyRefused {
        status: 403,
        service_code: None,
    }
}

async fn failed_edit(
    target: LivenessTarget,
    error: Option<TransportError>,
    terminal: Terminal,
) -> (super::Delivery, Vec<Call>) {
    let (recorder, driver) = test_driver(
        Offers(&[
            Surface::Typing,
            Surface::Status,
            Surface::Reaction,
            Surface::Stream,
        ]),
        Duration::from_secs(3),
    );
    let mut input = inputs(
        driver,
        ProgressDetail::Plain,
        liveness(true),
        SessionCancellation::new(),
        None,
    );
    input.target = Some(target);
    let (mut policy, sink) = ProgressPolicy::start(input);
    sink.emit(started());
    sink.emit(ProgressEvent::TextDelta {
        step: 1,
        text: recorded_delta(),
        cumulative_chars: 1,
    });
    settle().await;
    if error.is_none() {
        recorder.stall_finalize.store(1, Ordering::Relaxed);
    }
    *recorder.finalize_error.lock() = error;
    let delivery = policy.terminal(terminal).await;
    let mut writes: Vec<_> = recorder
        .calls()
        .into_iter()
        .filter(|call| !matches!(call, Call::Typing | Call::Status(_) | Call::Reaction(_)))
        .collect();
    assert!(matches!(writes.remove(0), Call::Stream(_)));
    (delivery, writes)
}

fn discord_target() -> LivenessTarget {
    LivenessTarget::Discord {
        channel_id: "100".into(),
        message_id: "200".into(),
        conversation_id: "100".into(),
    }
}

#[tokio::test]
async fn unusable_edit_ids_and_misdirected_replies_are_refused_before_sending() {
    use crate::{tests, transport::ChatTransport as _};

    let api = tests::spawn_http_mock(|_, _| serde_json::Value::Null);
    let answer = || OutboundReply::text("done");
    for (driver, target, bad_reply) in [
        (
            tests::discord(&api.base).driver(),
            discord_target(),
            ReplyTarget::Discord {
                channel_id: "100".into(),
                reply_to: Some("bad".into()),
            },
        ),
        (
            tests::telegram(&api.base).driver(),
            telegram_target(),
            ReplyTarget::Telegram {
                chat_id: 42,
                reply_to: Some(0),
                message_thread_id: None,
            },
        ),
        (
            tests::slack(&api.base).driver(),
            slack_target(),
            ReplyTarget::Slack {
                channel: SLACK_CHANNEL.into(),
                thread_ts: Some("bad".into()),
            },
        ),
    ] {
        let message = MessageRef {
            target,
            id: "bad".into(),
        };
        let error = if let Some(stream) = driver.stream() {
            stream.finalize(&message, &answer(), 1).await.unwrap_err()
        } else {
            driver
                .progress()
                .unwrap()
                .delete(&message)
                .await
                .unwrap_err()
        };
        assert!(matches!(error, TransportError::Misaddressed), "{error:?}");
        for reply in [bad_reply, tests::pretend_reply(1)] {
            let error = driver.reply(&reply, answer()).await.unwrap_err();
            assert!(
                matches!(error, TransportError::Misaddressed),
                "{reply:?}: {error:?}"
            );
        }
    }
    let whatsapp =
        tests::whatsapp_transport("wa", "127.0.0.1:0".parse().unwrap(), &api.base, "test");
    let recipient = ReplyTarget::WhatsApp {
        recipient: "bad".into(),
    };
    let error = whatsapp
        .driver()
        .reply(&recipient, answer())
        .await
        .unwrap_err();
    assert!(matches!(error, TransportError::Misaddressed), "{error:?}");
    assert!(api.calls().is_empty());
}

fn telegram_target() -> LivenessTarget {
    LivenessTarget::Telegram {
        chat_id: 42,
        message_thread_id: None,
        message_id: 7,
    }
}

#[derive(Clone, Copy, Debug)]
enum TelegramEdit {
    Disconnect,
    Withhold,
    UnconfirmedWithDelay,
    Reply(u16, &'static str),
}

async fn telegram_turn(edit: TelegramEdit, terminal: Terminal) -> (super::Delivery, Vec<Call>) {
    use crate::transport::ChatTransport as _;
    use tokio::io::AsyncWriteExt as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let driver = crate::tests::telegram(&base).driver();
    let mut input = inputs(
        Arc::clone(&driver),
        ProgressDetail::Plain,
        liveness(true),
        SessionCancellation::new(),
        None,
    );
    input.target = Some(telegram_target());
    input.reply = ReplyTarget::Telegram {
        chat_id: 42,
        reply_to: Some(7),
        message_thread_id: None,
    };
    let (mut policy, sink) = ProgressPolicy::start(input);
    sink.emit(started());
    let text = recorded_delta();
    sink.emit(ProgressEvent::TextDelta {
        step: 1,
        cumulative_chars: text.as_str().chars().count(),
        text,
    });

    let posted = tokio::sync::Notify::new();
    let mut writes = Vec::new();
    let serve = async {
        let mut withheld = None;
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (path, _, body) = crate::tests::read_http_request_parts(&mut socket)
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_str(&body).unwrap();
            let text = || body["text"].as_str().unwrap().to_owned();
            let (status, response) = match path.rsplit('/').next().unwrap() {
                "sendMessage" => {
                    if writes.is_empty() {
                        writes.push(Call::Post(text()));
                        posted.notify_one();
                    } else {
                        writes.push(Call::Reply(text()));
                    }
                    (
                        200,
                        r#"{"ok":true,"result":{"message_id":9,"chat":{"id":42}}}"#,
                    )
                }
                "editMessageText" => {
                    assert_eq!(body["message_id"], 9);
                    writes.push(Call::Edit(text()));
                    match edit {
                        TelegramEdit::Disconnect => continue,
                        TelegramEdit::Withhold => {
                            assert!(withheld.replace(socket).is_none());
                            tokio::time::pause();
                            tokio::time::advance(CALL_DEADLINE).await;
                            tokio::time::resume();
                            continue;
                        }
                        TelegramEdit::UnconfirmedWithDelay => (
                            503,
                            r#"{"ok":false,"error_code":503,"parameters":{"retry_after":2}}"#,
                        ),
                        TelegramEdit::Reply(status, body) => (status, body),
                    }
                }
                "deleteMessage" => {
                    writes.push(Call::Delete);
                    (200, r#"{"ok":true,"result":true}"#)
                }
                "sendChatAction" | "setMessageReaction" => (200, r#"{"ok":true,"result":true}"#),
                _ => panic!("unexpected Telegram request"),
            };
            socket
                .write_all(
                    format!("HTTP/1.1 {status} Test\r\nConnection: close\r\n\r\n{response}")
                        .as_bytes(),
                )
                .await
                .unwrap();
        }
    };
    let finish = async {
        posted.notified().await;
        let delivery = policy.terminal(terminal).await;
        if let TelegramEdit::UnconfirmedWithDelay = edit {
            let typing = driver.typing().unwrap();
            crate::tests::step_clock(Duration::from_secs(1)).await;
            let skipped = typing.renew(&telegram_target()).await.unwrap_err();
            assert_eq!(skipped.fate(), crate::transport::PostFate::Refused);
            crate::tests::step_clock(Duration::from_secs(1)).await;
            typing.renew(&telegram_target()).await.unwrap();
        }
        delivery
    };
    let delivery = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            result = finish => result,
            () = serve => unreachable!(),
        }
    })
    .await
    .expect("Telegram turn ends");
    let expected = recorded_delta().as_str().to_owned();
    assert_eq!(writes.remove(0), Call::Post(expected));
    (delivery, writes)
}

#[tokio::test]
async fn an_uncertain_telegram_final_edit_leaves_the_message_and_never_reposts_the_answer() {
    use TelegramEdit::{Disconnect, Reply, Withhold};
    for (edit, causes) in [
        (Disconnect, &["request"][..]),
        (Withhold, &["deadline", "request"]),
        (Reply(200, "{"), &["malformed-response"]),
        (Reply(200, "{}"), &["response"]),
        (TelegramEdit::UnconfirmedWithDelay, &["service"]),
        (Reply(503, r#"{"ok":false,"error_code":503}"#), &["service"]),
    ] {
        let (delivery, writes) =
            telegram_turn(edit, Terminal::Answered(OutboundReply::text("finished"))).await;
        assert_eq!(
            writes,
            [
                Call::Edit("finished".into()),
                Call::Reply("I may not have delivered my answer.".into()),
            ]
        );
        assert!(
            matches!(
                delivery.words,
                super::Words::Lost {
                    confirmed: 0,
                    cause,
                    answer: super::UndeliveredAnswer {
                        fate: crate::transport::PostFate::Unconfirmed,
                        ..
                    },
                    ..
                } if causes.contains(&cause)
            ),
            "{edit:?}: {delivery:?}"
        );
    }
}

#[tokio::test]
async fn telegram_replies_normally_when_an_edit_is_refused_or_cannot_fit() {
    use TelegramEdit::Reply;
    for refusal in [
        Reply(400, "bad request"),
        Reply(
            200,
            r#"{"ok":false,"description":"message to edit not found"}"#,
        ),
    ] {
        let (delivery, writes) =
            telegram_turn(refusal, Terminal::Answered(OutboundReply::text("finished"))).await;
        assert!(delivery.accepted());
        assert_eq!(
            writes,
            [
                Call::Edit("finished".into()),
                Call::Delete,
                Call::Reply("finished".into()),
            ]
        );
    }
    let long = "x".repeat(4096);
    let (delivery, writes) = telegram_turn(
        TelegramEdit::Disconnect,
        Terminal::Answered(OutboundReply::text(format!("{long}y"))),
    )
    .await;
    assert!(delivery.accepted());
    assert_eq!(
        writes,
        [Call::Delete, Call::Reply(long), Call::Reply("y".into())]
    );
}

#[tokio::test]
async fn telegram_treats_an_unchanged_final_edit_as_delivered() {
    let unchanged = TelegramEdit::Reply(
        400,
        r#"{"ok":false,"description":"Bad Request: message is not modified"}"#,
    );
    let (delivery, writes) = telegram_turn(
        unchanged,
        Terminal::Answered(OutboundReply::text("finished")),
    )
    .await;
    assert!(delivery.accepted());
    assert_eq!(writes, [Call::Edit("finished".into())]);
}

#[tokio::test]
async fn an_uncertain_telegram_stop_edit_still_sends_the_stopped_line() {
    let stop = Terminal::Stopped(StopCause::Cancelled(CancelSource::Operator));
    let (delivery, writes) = telegram_turn(TelegramEdit::Disconnect, stop).await;
    let stopped = format!("{}\n\n{STOPPED_REPLY}", recorded_delta().as_str());
    assert!(delivery.accepted());
    assert_eq!(
        writes,
        [
            Call::Edit(stopped.clone()),
            Call::Delete,
            Call::Reply(stopped),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_telegram_stop_edit_past_its_deadline_posts_the_stopped_line_without_deleting() {
    let stop = Terminal::Stopped(StopCause::Cancelled(CancelSource::Operator));
    let (delivery, writes) = failed_edit(telegram_target(), None, stop).await;
    let stopped = format!("{}\n\n{STOPPED_REPLY}", recorded_delta().as_str());
    assert!(delivery.accepted());
    assert_eq!(
        writes,
        [Call::StreamFinalize(stopped.clone()), Call::Reply(stopped)]
    );
}

#[tokio::test(start_paused = true)]
async fn uncertain_final_edits_and_missed_deadlines_never_repost_the_answer_on_any_service() {
    for target in [
        discord_target(),
        telegram_target(),
        slack_target(),
        crate::tests::pretend_target(1),
    ] {
        for (error, cause) in [
            (
                Some(TransportError::Request(Box::new(std::io::Error::from(
                    std::io::ErrorKind::UnexpectedEof,
                )))),
                "request",
            ),
            (
                Some(TransportError::Unclear(Box::new(refusal()))),
                "service",
            ),
            (None, "deadline"),
        ] {
            let (delivery, writes) = failed_edit(
                target.clone(),
                error,
                Terminal::Answered(OutboundReply::text("the answer")),
            )
            .await;
            assert_eq!(delivery.failure(), Some(cause), "{target:?}: {delivery:?}");
            assert_eq!(
                writes,
                [
                    Call::StreamFinalize("the answer".into()),
                    Call::Reply("I may not have delivered my answer.".into()),
                ],
                "{target:?}: {cause}"
            );
        }
    }
}

#[tokio::test]
async fn the_status_text_goes_on_after_a_pause_held_back_two_updates() {
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    let harness = status_harness();
    harness
        .recorder
        .hold_status_text
        .store(2, Ordering::Relaxed);
    harness.sink.emit(started());
    harness.sink.emit(note);
    settle().await;
    advance(Duration::from_secs(16)).await;
    assert_eq!(harness.recorder.hold_status_text.load(Ordering::Relaxed), 0);
    assert_eq!(harness.recorder.calls(), [Call::Status(Status::Working)]);
    advance(Duration::from_secs(31)).await;
    assert_eq!(
        harness.recorder.calls(),
        [
            Call::Status(Status::Working),
            Call::StatusText("waiting…".to_owned()),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn only_refused_status_and_reaction_calls_degrade_them() {
    for held in [true, false] {
        let (capture, _guard) = capture();
        let mut harness = start(
            Offers::default(),
            ProgressDetail::Plain,
            additive(liveness(false)),
        );
        let recorder = &harness.recorder;
        let answers = if held {
            [&recorder.hold_status, &recorder.hold_reaction]
        } else {
            [&recorder.refuse_status, &recorder.refuse_reaction]
        };
        for answer in answers {
            answer.store(2, Ordering::Relaxed);
        }
        harness.sink.emit(started());
        settle().await;
        harness.policy.terminal(Terminal::Silent).await;
        for answer in answers {
            assert_eq!(answer.load(Ordering::Relaxed), 0, "held: {held}");
        }
        let degraded = events_named(&capture, "gateway.progress.degraded");
        for primitive in ["primitive=\"status\"", "primitive=\"reaction\""] {
            assert_eq!(
                degraded
                    .iter()
                    .filter(|event| event.contains(primitive))
                    .count(),
                usize::from(!held),
                "held: {held}: {degraded:?}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_streamed_session_closes_the_stream_under_the_partial_answer() {
    let offers = Offers(&[
        Surface::Typing,
        Surface::Status,
        Surface::Reaction,
        Surface::Stream,
    ]);
    let mut harness = start(offers, ProgressDetail::Plain, liveness(true));
    harness.sink.emit(started());
    let delta = recorded_delta();
    harness.sink.emit(ProgressEvent::TextDelta {
        step: 1,
        text: delta.clone(),
        cumulative_chars: delta.as_str().chars().count(),
    });
    settle().await;
    assert!(
        !harness.recorder.texts().is_empty(),
        "the stream has to be the surface for this to be about closing it: {:?}",
        harness.recorder.calls()
    );

    let delivered = harness
        .policy
        .terminal(Terminal::Failed(FAILURE_REPLY.to_owned()))
        .await;

    assert!(delivered.accepted());
    let writes = harness.recorder.writes();
    assert_eq!(
        writes.last(),
        Some(&Call::StreamFinalize(format!(
            "{}\n\n{FAILURE_REPLY}",
            delta.as_str()
        ))),
        "the stream ends on what was read with the failure under it: {writes:?}"
    );
    assert!(
        !writes.iter().any(|call| matches!(call, Call::Reply(_))),
        "the failure must not arrive as a second message beside a stream left open: {writes:?}"
    );
}

#[test]
fn a_stop_word_cancel_reports_the_affordance_that_won_the_race() {
    let cancellation = SessionCancellation::new();
    assert_eq!(
        dekopon_agent::prompt::CancellationProbe::cancel_source(&cancellation),
        None,
        "a running session has no origin yet"
    );
    assert!(cancellation.cancel(CancelSource::User {
        via: CancelVia::StopReply
    }));
    assert_eq!(
        dekopon_agent::prompt::CancellationProbe::cancel_source(&cancellation),
        Some(CancelSource::User {
            via: CancelVia::StopReply
        })
    );
    assert_eq!(
        cancel_label(CancelSource::User {
            via: CancelVia::StopReply
        }),
        "user:stop-reply"
    );

    let shutdown = SessionCancellation::new();
    assert!(shutdown.cancel(CancelSource::Budget {
        limit: BudgetLimit::WallClock
    }));
    assert!(!shutdown.cancel(CancelSource::Operator));
    assert_eq!(
        dekopon_agent::prompt::CancellationProbe::cancel_source(&shutdown),
        Some(CancelSource::Budget {
            limit: BudgetLimit::WallClock
        })
    );
}

#[tokio::test(start_paused = true)]
async fn a_cancel_renders_the_stopped_line_before_the_session_unwinds() {
    let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
    harness.sink.emit(started());
    harness.sink.emit(answered_with_tool(1));
    settle().await;

    assert!(harness.cancellation.cancel(CancelSource::User {
        via: CancelVia::StopReply
    }));
    settle().await;
    assert_eq!(
        harness
            .recorder
            .calls()
            .iter()
            .filter(|call| matches!(call, Call::Reply(_)))
            .collect::<Vec<_>>(),
        vec![&Call::Reply(STOPPED_REPLY.to_owned())],
        "the surface became the stopped line without waiting for the session: {:?}",
        harness.recorder.calls()
    );

    let delivered = harness
        .policy
        .terminal(Terminal::Stopped(StopCause::Cancelled(
            CancelSource::User {
                via: CancelVia::StopReply,
            },
        )))
        .await;
    assert!(!delivered.accepted(), "the ending had already been written");
    assert_eq!(
        harness
            .recorder
            .calls()
            .iter()
            .filter(|call| matches!(call, Call::StreamFinalize(_) | Call::Reply(_)))
            .count(),
        1,
        "exactly one terminal write: {:?}",
        harness.recorder.calls()
    );
}

#[tokio::test(start_paused = true)]
async fn a_stop_after_the_loop_sealed_leaves_the_answer_as_the_only_terminal_write() {
    const ANSWER: &str = "The capability echoed hi.";

    let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
    harness.sink.emit(started());
    harness.sink.emit(answered_with_tool(1));
    settle().await;
    assert_eq!(
        crate::session::SessionGate::new(1).seal(
            &("fauxlack".to_owned(), "c".to_owned()),
            &harness.cancellation
        ),
        dekopon_agent::prompt::Seal::Sealed { leftover: 0 }
    );
    harness.sink.emit(finished());

    assert!(
        !harness.cancellation.cancel(CancelSource::User {
            via: CancelVia::StopReply
        }),
        "the answer already exists, so a stop word has nothing left to stop"
    );
    settle().await;
    assert!(
        !harness
            .recorder
            .writes()
            .iter()
            .any(|call| matches!(call, Call::StreamFinalize(_) | Call::Reply(_))),
        "the refused stop wrote no ending of its own: {:?}",
        harness.recorder.calls()
    );

    let delivered = harness
        .policy
        .terminal(Terminal::Answered(OutboundReply::text(ANSWER.to_owned())))
        .await;
    assert!(
        delivered.accepted(),
        "the session's answer still reaches the person"
    );
    assert_eq!(
        harness
            .recorder
            .writes()
            .into_iter()
            .filter(|call| matches!(call, Call::StreamFinalize(_) | Call::Reply(_)))
            .collect::<Vec<_>>(),
        vec![Call::Reply(ANSWER.to_owned())],
        "one terminal write, and it is the answer rather than a stopped line: {:?}",
        harness.recorder.calls()
    );
}

#[tokio::test(start_paused = true)]
async fn the_wall_clock_budget_cancels_the_session_from_the_first_started() {
    for restarted in [false, true] {
        let harness = start_with(
            Offers::default(),
            ProgressDetail::Plain,
            liveness(false),
            Duration::from_secs(3),
            Some(Duration::from_secs(30)),
        );
        harness.sink.emit(started());
        settle().await;

        advance(Duration::from_secs(20)).await;
        assert!(
            harness.cancellation.source().is_none(),
            "restarted: {restarted}: the budget must not fire before it is spent"
        );
        if restarted {
            harness.sink.emit(started());
            settle().await;
        }

        advance(Duration::from_secs(11)).await;
        assert_eq!(
            harness.cancellation.source(),
            Some(CancelSource::Budget {
                limit: BudgetLimit::WallClock
            }),
            "restarted: {restarted}: the original deadline has fired by 31 seconds"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_retry_refresh_cannot_delay_the_turn_deadline() {
    let mut harness = start_with(
        Offers(&[
            Surface::Typing,
            Surface::Status,
            Surface::Reaction,
            Surface::StatusText,
        ]),
        ProgressDetail::Plain,
        liveness(false),
        Duration::from_secs(3),
        Some(Duration::from_secs(16)),
    );
    harness.sink.emit(started());
    harness.sink.emit(ProgressEvent::Retrying {
        deadline: tokio::time::Instant::now() + Duration::from_secs(80),
    });
    settle().await;
    harness.recorder.stall_progress.store(1, Ordering::Relaxed);
    advance(Duration::from_secs(15)).await;
    assert_eq!(harness.recorder.stall_progress.load(Ordering::Relaxed), 0);
    advance(Duration::from_secs(1)).await;
    assert_eq!(
        harness.cancellation.source(),
        Some(CancelSource::Budget {
            limit: BudgetLimit::WallClock
        })
    );
    advance(Duration::from_secs(1)).await;
    harness.policy.terminal(Terminal::Silent).await;
}

#[tokio::test(start_paused = true)]
async fn an_answer_one_millisecond_before_the_deadline_writes_no_stop() {
    const ANSWER: &str = "Answered in time.";

    let mut harness = start_with(
        Offers::default(),
        ProgressDetail::Plain,
        liveness(false),
        Duration::from_secs(3),
        Some(Duration::from_secs(30)),
    );
    harness.sink.emit(started());
    settle().await;

    advance(Duration::from_millis(29_999)).await;
    let delivered = harness
        .policy
        .terminal(Terminal::Answered(OutboundReply::text(ANSWER.to_owned())))
        .await;
    assert!(
        delivered.accepted(),
        "the answer beat the deadline and reached the person"
    );

    advance(Duration::from_secs(5)).await;
    assert_eq!(
        harness.cancellation.source(),
        None,
        "a deadline passing after the answer cancels nothing"
    );
    assert_eq!(
        harness
            .recorder
            .writes()
            .into_iter()
            .filter(|call| matches!(call, Call::StreamFinalize(_) | Call::Reply(_)))
            .collect::<Vec<_>>(),
        vec![Call::Reply(ANSWER.to_owned())],
        "the answer is the only terminal write: {:?}",
        harness.recorder.calls()
    );
}

#[tokio::test(start_paused = true)]
async fn detail_off_renders_typing_status_and_reaction_and_nothing_else() {
    let harness = start(
        Offers::default(),
        ProgressDetail::Off,
        additive(liveness(false)),
    );
    harness.sink.emit(started());
    harness.sink.emit(answered_with_tool(1));
    settle().await;
    advance(Duration::from_secs(60)).await;

    assert!(
        harness.recorder.texts().is_empty(),
        "off posts and edits nothing: {:?}",
        harness.recorder.calls()
    );
    assert!(
        harness.recorder.calls().contains(&Call::Reaction(true))
            && harness.recorder.calls().contains(&Call::Typing)
            && harness
                .recorder
                .calls()
                .contains(&Call::Status(Status::Working)),
        "the service's own indicators still run: {:?}",
        harness.recorder.calls()
    );
}

#[test]
fn a_switch_names_the_answering_model_and_children_and_keeps_the_attempted_models_in_progress() {
    let (adapter, mut events, _) = note_adapter();
    adapter.child_answered("child");
    adapter.switched("model-a", "model-b");
    adapter.child_answered("model-b");
    adapter.emit(finished());
    assert_eq!(
        adapter.take_footer().unwrap().line(),
        "model-b (switched from model-a) + child · 1 s"
    );
    let ProgressEvent::Finished { models, .. } = events.try_recv().unwrap().event else {
        panic!("expected the completed turn")
    };
    assert_eq!(models, ["model-a", "model-b", "child"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_names_its_model_once_and_joins_the_parents_footer() {
    use crate::children::tests::{Fixture, claim, direct, task};

    let fixture = Fixture::new(false, Vec::new(), 1).await;
    let (adapter, mut events, _) = note_adapter();
    let adapter = Arc::new(adapter);
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register_reporting(
        &claim(
            "writer",
            dekopon_broker_protocol::ChatTransportKind::Local,
            direct("second"),
            None,
        ),
        &tree,
        Some(Arc::clone(&adapter) as Arc<dyn ProgressSink>),
    );
    fixture
        .children
        .run(fixture.call(&parent), "local-qwen", task("say hi"))
        .await
        .unwrap();

    let ProgressEvent::Note { text, .. } = events.try_recv().unwrap().event else {
        panic!("expected the child's note")
    };
    assert_eq!(text.as_str(), "local-qwen is working on it");
    assert!(events.try_recv().is_err());
    adapter.emit(finished());
    assert_eq!(
        adapter.take_footer().unwrap().line(),
        "model-a + child-upstream · 1 s"
    );
}

#[test]
fn a_finished_footer_survives_a_full_progress_queue() {
    let (adapter, _events, counters) = note_adapter();
    for _ in 0..EVENT_QUEUE {
        adapter.emit(started());
    }
    adapter.emit(step_started());
    adapter.emit(finished());
    assert_eq!(counters.dropped.load(Ordering::Relaxed), 1);
    assert_eq!(
        adapter.take_footer().unwrap().line(),
        "model-a · 1 step · 1 s"
    );
    assert!(adapter.take_footer().is_none());
}

#[test]
fn cancelled_failed_and_declined_turns_have_no_footer() {
    for event in [
        ProgressEvent::Cancelled {
            by: CancelSource::Operator,
        },
        ProgressEvent::Failed {
            class: dekopon_agent::FailureClass::Model,
        },
        ProgressEvent::Finished {
            models: vec!["model".into()],
            outcome: SessionOutcome::Declined,
            elapsed: Duration::ZERO,
            steps: 1,
            tool_calls: 0,
        },
    ] {
        let (adapter, _events, _) = note_adapter();
        adapter.emit(step_started());
        adapter.emit(event);
        assert!(adapter.take_footer().is_none());
    }
}

#[test]
fn a_finished_audit_record_carries_a_scoped_structured_model_list() {
    use tracing_subscriber::prelude::*;
    #[derive(Clone, Default)]
    struct Arrays(Arc<Mutex<Vec<Option<Vec<String>>>>>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Arrays {
        fn on_event(&self, _: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
            self.0.lock().push(
                opentelemetry::Context::current()
                    .get::<dekopon_telemetry::EventStringArray>()
                    .map(|array| {
                        assert_eq!(array.name, "models");
                        array.values.clone()
                    }),
            );
        }
    }
    let arrays = Arrays::default();
    let _guard = tracing_subscriber::registry()
        .with(arrays.clone())
        .set_default();
    super::trace::audit(&finished(), false);
    super::trace::audit(&started(), false);
    assert_eq!(*arrays.0.lock(), [Some(vec!["model-a".to_owned()]), None]);
}

#[tokio::test]
async fn a_follow_activity_surface_stays_quiet_until_a_tool_or_three_seconds() {
    let tool_start = producer_events("note", None, Some("probe"))
        .await
        .into_iter()
        .find(|event| matches!(event, ProgressEvent::ToolStarted { .. }))
        .expect("tool-start event from the real producer");
    tokio::time::pause();
    for tool in [true, false] {
        let (recorder, driver) = test_driver(Offers::default(), Duration::from_millis(20));
        let mut input = inputs(
            driver,
            ProgressDetail::Plain,
            liveness(false),
            SessionCancellation::new(),
            None,
        );
        input.visibility = crate::progress::Visibility::FollowActivity;
        let (mut policy, sink) = ProgressPolicy::start(input);
        sink.emit(started());
        let delta = recorded_delta();
        sink.emit(ProgressEvent::TextDelta {
            step: 1,
            cumulative_chars: delta.as_str().chars().count(),
            text: delta,
        });
        sink.emit(answered_with_tool(1));
        settle().await;
        advance(Duration::from_secs(2)).await;
        assert!(recorder.calls().is_empty());
        if tool {
            sink.emit(tool_start.clone());
            settle().await;
            assert!(recorder.calls().contains(&Call::Status(Status::Working)));
        } else {
            // Tokio's timer wheel rounds a non-aligned start up to the next millisecond.
            advance(Duration::from_millis(1_001)).await;
            assert!(recorder.calls().contains(&Call::Status(Status::Working)));
        }
        policy.seal();
        assert!(
            policy
                .terminal(Terminal::Failed("Couldn't finish.".into()))
                .await
                .accepted()
        );
        assert_eq!(
            recorder.writes().last(),
            Some(&Call::Reply("Couldn't finish.".into()))
        );
        assert_eq!(recorder.posts.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_follow_activity_timer_does_not_post_after_an_earlier_terminal_event() {
    for budget in [None, Some(Duration::from_secs(3))] {
        let (recorder, driver) = test_driver(Offers::default(), Duration::from_millis(20));
        let mut input = inputs(
            driver,
            ProgressDetail::Plain,
            liveness(false),
            SessionCancellation::new(),
            budget,
        );
        input.visibility = crate::progress::Visibility::FollowActivity;
        let cancellation = input.cancellation.clone();
        let (mut policy, sink) = ProgressPolicy::start(input);
        sink.emit(started());
        settle().await;
        if budget.is_some() {
            advance(Duration::from_millis(3_001)).await;
            assert_eq!(
                cancellation.source(),
                Some(CancelSource::Budget {
                    limit: BudgetLimit::WallClock
                })
            );
            assert!(
                recorder.calls().is_empty(),
                "a timeout before activity is silent"
            );
        }
        assert!(!policy.terminal(Terminal::Silent).await.accepted());
        assert_eq!(recorder.posts.load(Ordering::Relaxed), 0);
        assert!(recorder.calls().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn slow_follow_declines_clear_activity_and_visible_stops_end_it() {
    for stop in [false, true] {
        let (recorder, driver) = test_driver(Offers::default(), Duration::from_millis(20));
        let mut input = inputs(
            driver,
            ProgressDetail::Plain,
            liveness(false),
            SessionCancellation::new(),
            None,
        );
        input.visibility = crate::progress::Visibility::FollowActivity;
        let (mut policy, sink) = ProgressPolicy::start(input);
        sink.emit(started());
        settle().await;
        advance(Duration::from_millis(3_001)).await;
        assert!(recorder.calls().contains(&Call::Status(Status::Working)));
        let terminal = if stop {
            Terminal::Stopped(StopCause::Cancelled(CancelSource::User {
                via: CancelVia::NativeStop,
            }))
        } else {
            Terminal::Silent
        };
        assert_eq!(policy.terminal(terminal).await.accepted(), stop);
        assert_eq!(
            policy.accepted_text().as_deref(),
            stop.then_some(STOPPED_REPLY)
        );
        let expected = stop.then(|| Call::Reply(STOPPED_REPLY.into()));
        assert_eq!(recorder.writes(), expected.into_iter().collect::<Vec<_>>());
        assert_eq!(recorder.calls().last(), Some(&Call::Status(Status::Idle)));
    }
}

#[tokio::test(start_paused = true)]
async fn an_autonomous_follow_stop_reports_its_delivered_text_once() {
    let (recorder, driver) = test_driver(Offers::default(), Duration::from_millis(20));
    let mut input = inputs(
        driver,
        ProgressDetail::Plain,
        liveness(false),
        SessionCancellation::new(),
        None,
    );
    input.visibility = crate::progress::Visibility::FollowActivity;
    let cancellation = input.cancellation.clone();
    let (mut policy, sink) = ProgressPolicy::start(input);
    sink.emit(started());
    settle().await;
    advance(Duration::from_millis(3_001)).await;
    assert!(recorder.calls().contains(&Call::Status(Status::Working)));
    assert!(cancellation.cancel(CancelSource::User {
        via: CancelVia::NativeStop,
    }));
    settle().await;
    let requested = policy
        .terminal(Terminal::Stopped(StopCause::Cancelled(
            CancelSource::User {
                via: CancelVia::NativeStop,
            },
        )))
        .await;
    assert!(!requested.accepted(), "the worker already sent the stop");
    assert_eq!(policy.accepted_text().as_deref(), Some(STOPPED_REPLY));
    assert_eq!(
        recorder.writes().last(),
        Some(&Call::Reply(STOPPED_REPLY.into()))
    );
    assert_eq!(recorder.posts.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn accepted_follows_renew_working_past_an_hour_until_answer_or_stop() {
    let considering = producer_events("checking", None, Some("probe"))
        .await
        .into_iter()
        .find(|event| matches!(event, ProgressEvent::ToolStarted { .. }))
        .unwrap();
    tokio::time::pause();
    for (visibility, stop) in [
        (crate::progress::Visibility::FollowWork, false),
        (crate::progress::Visibility::QuietFollowWork, true),
    ] {
        let (recorder, driver) = test_driver(
            Offers(&[Surface::Status, Surface::Reaction, Surface::StatusText]),
            Duration::from_secs(3),
        );
        let mut input = inputs(
            driver,
            ProgressDetail::Plain,
            liveness(false),
            SessionCancellation::new(),
            None,
        );
        input.visibility = visibility;
        let cancellation = input.cancellation.clone();
        let (mut policy, sink) = ProgressPolicy::start(input);
        sink.emit(started());
        sink.emit(considering.clone());
        sink.emit(ProgressEvent::Retrying {
            deadline: tokio::time::Instant::now() + Duration::from_secs(10),
        });
        settle().await;
        advance(Duration::from_secs(20)).await;
        assert!(recorder.calls().is_empty());
        sink.emit(ProgressEvent::ModelStep { step: 2, of: 8 });
        for _ in 0..EVENT_QUEUE {
            sink.emit(answered_with_tool(2));
        }
        sink.work_started();
        settle().await;
        let mut expected = vec![Call::Status(Status::Working)];
        assert_eq!(recorder.calls(), expected);
        for _ in 0..2 {
            advance(Duration::from_secs(1_801)).await;
            expected.push(Call::Status(Status::Working));
            assert_eq!(recorder.calls(), expected);
        }
        if stop {
            assert!(cancellation.cancel(CancelSource::User {
                via: CancelVia::NativeStop
            }));
            settle().await;
            assert!(!policy.terminal(Terminal::Silent).await.accepted());
        } else {
            advance(Duration::from_secs(1_770)).await;
            recorder.stall_reply.store(1, Ordering::Relaxed);
            expected.push(Call::Status(Status::Working));
            assert!(
                policy
                    .terminal(Terminal::Answered(OutboundReply::text("done")))
                    .await
                    .accepted()
            );
            expected.push(Call::Reply("done".into()));
        }
        expected.push(Call::Status(Status::Idle));
        advance(Duration::from_secs(3_600)).await;
        assert_eq!(recorder.calls(), expected);
    }
}

#[tokio::test]
async fn native_working_retires_retry_messages_and_steered_notes() {
    let note = note_event("checking dates", None).await;
    tokio::time::pause();
    let mut harness = start(
        Offers(&[Surface::Status, Surface::Reaction, Surface::StatusText]),
        ProgressDetail::Plain,
        liveness(false),
    );
    harness.sink.emit(started());
    harness.sink.emit(ProgressEvent::Retrying {
        deadline: tokio::time::Instant::now() + Duration::from_secs(60),
    });
    settle().await;
    harness.sink.emit(ProgressEvent::RetryAnswered);
    settle().await;
    let mut expected = vec![
        Call::Status(Status::Working),
        Call::StatusText(
            "The model provider is having trouble. Retrying, hang tight. Giving up in 60 seconds."
                .into(),
        ),
        Call::ClearStatusText,
    ];
    assert_eq!(harness.recorder.calls(), expected);
    harness.sink.emit(note);
    settle().await;
    harness.sink.emit(ProgressEvent::Steered { step: 1 });
    settle().await;
    expected.extend([
        Call::StatusText("checking dates…".into()),
        Call::ClearStatusText,
    ]);
    assert_eq!(harness.recorder.calls(), expected);
    advance(Duration::from_secs(600)).await;
    assert_eq!(harness.recorder.calls(), expected);
    harness
        .policy
        .terminal(Terminal::Answered(OutboundReply::text("done")))
        .await;
    expected.extend([Call::Reply("done".into()), Call::Status(Status::Idle)]);
    assert_eq!(harness.recorder.calls(), expected);
}

#[tokio::test(start_paused = true)]
async fn a_failed_working_write_retries_during_work_and_delivery() {
    for deliver_now in [false, true] {
        let mut harness = start(
            Offers(&[Surface::Status, Surface::StatusText]),
            ProgressDetail::Plain,
            liveness(false),
        );
        harness.recorder.refuse_status.store(1, Ordering::Relaxed);
        harness.sink.emit(started());
        settle().await;
        let working = || Call::Status(Status::Working);
        assert_eq!(harness.recorder.calls(), [working()]);
        let mut expected = vec![working(), working()];
        if !deliver_now {
            advance(Duration::from_secs(15)).await;
            assert_eq!(harness.recorder.calls(), expected);
            advance(Duration::from_secs(1_770)).await;
            harness.recorder.refuse_status.store(1, Ordering::Relaxed);
            harness.recorder.stall_reply.store(1, Ordering::Relaxed);
            expected.extend([working(), working()]);
        }
        harness
            .policy
            .terminal(Terminal::Answered(OutboundReply::text("done")))
            .await;
        expected.extend([Call::Reply("done".into()), Call::Status(Status::Idle)]);
        assert_eq!(harness.recorder.calls(), expected);
    }
}

#[tokio::test]
async fn native_working_never_posts_activity_or_edits_a_note_back_to_activity() {
    let note = note_event("checking dates", Some(Duration::from_secs(120))).await;
    tokio::time::pause();
    let mut harness = start(
        Offers(&[Surface::Status, Surface::Reaction, Surface::StatusText]),
        ProgressDetail::Plain,
        liveness(false),
    );
    harness.sink.emit(started());
    harness.sink.emit(answered_with_tool(1));
    harness.sink.child_started("child");
    settle().await;
    advance(Duration::from_secs(16)).await;
    assert_eq!(harness.recorder.calls(), [Call::Status(Status::Working)]);
    harness.sink.emit(note);
    harness
        .sink
        .emit(ProgressEvent::ModelStep { step: 2, of: 8 });
    settle().await;
    advance(Duration::from_secs(4)).await;
    advance(Duration::from_secs(130)).await;
    let calls = harness.recorder.calls();
    assert_eq!(
        calls[1],
        Call::StatusText("checking dates (~120 s)…".into())
    );
    assert!(
        calls[2..]
            .iter()
            .all(|call| *call == Call::StatusText("checking dates (~120 s)…".into()))
    );
    harness
        .policy
        .terminal(Terminal::Answered(OutboundReply::text("done")))
        .await;
    assert_eq!(
        &harness.recorder.calls()[calls.len()..],
        [
            Call::ClearStatusText,
            Call::Reply("done".into()),
            Call::Status(Status::Idle)
        ]
    );
}

#[tokio::test]
async fn a_note_gated_follow_only_opens_one_surface_after_acceptance() {
    let first = note_event("checking sources", None).await;
    let next = note_event("checking dates", None).await;
    let considering = producer_events("checking", None, Some("probe"))
        .await
        .into_iter()
        .find(|event| matches!(event, ProgressEvent::ToolStarted { .. }))
        .expect("tool-start event");
    tokio::time::pause();
    for visibility in [
        crate::progress::Visibility::FollowWork,
        crate::progress::Visibility::QuietFollowWork,
    ] {
        for accepted in [false, true] {
            let (recorder, driver) = test_driver(
                Offers(&[
                    Surface::Typing,
                    Surface::Status,
                    Surface::Reaction,
                    Surface::StatusText,
                ]),
                Duration::from_millis(20),
            );
            let mut input = inputs(
                driver,
                ProgressDetail::Plain,
                liveness(false),
                SessionCancellation::new(),
                None,
            );
            input.visibility = visibility;
            let (mut policy, sink) = ProgressPolicy::start(input);
            sink.emit(started());
            sink.emit(considering.clone());
            settle().await;
            advance(Duration::from_secs(20)).await;
            assert!(recorder.calls().is_empty(), "considering is quiet");
            if accepted {
                sink.emit(first.clone());
                settle().await;
                assert_eq!(
                    recorder.writes(),
                    [Call::StatusText("checking sources…".into())]
                );
                advance(Duration::from_millis(21)).await;
                sink.emit(next.clone());
                settle().await;
                assert_eq!(
                    recorder.writes().last(),
                    Some(&Call::StatusText("checking dates…".into()))
                );
                let delivered = policy
                    .terminal(Terminal::Answered(OutboundReply::text("done")))
                    .await;
                assert!(delivered.accepted());
                assert_eq!(recorder.writes().last(), Some(&Call::Reply("done".into())));
                assert_eq!(recorder.posts.load(Ordering::Relaxed), 0);
            } else {
                assert!(!policy.terminal(Terminal::Silent).await.accepted());
                assert!(recorder.calls().is_empty(), "declining is quiet");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn every_cumulative_copy_goes_through_one_counted_site_once_per_render_and_terminal() {
    let offers = Offers(&[
        Surface::Typing,
        Surface::Status,
        Surface::Reaction,
        Surface::Stream,
    ]);
    let mut harness = start(offers, ProgressDetail::Plain, liveness(true));
    harness.sink.emit(started());
    let byte = recorded_delta().truncated(1);
    assert_eq!(byte.len(), 1, "the fixture has to be one byte per delta");
    super::answer::CUMULATIVE_COPIES.with(|copies| copies.set(0));
    let mut whole = ModelText::default();
    let mut expected = Vec::new();
    for delta in 1..=8192 {
        whole.push(&byte);
        harness.sink.emit(ProgressEvent::TextDelta {
            step: 1,
            text: byte.clone(),
            cumulative_chars: whole.len(),
        });
        settle().await;
        if delta == 1 {
            expected.push(whole.as_str().to_owned());
        }
        if delta % 1024 == 0 {
            advance(Duration::from_secs(2)).await;
            expected.push(format!(
                "{}{TRUNCATION_MARKER}",
                whole.truncated(STREAM_CEILING).as_str()
            ));
        }
    }

    assert_eq!(
        harness.recorder.texts(),
        expected,
        "8,192 observed deltas render nine times, once per cooldown"
    );
    assert!(
        harness
            .policy
            .terminal(Terminal::Failed(FAILURE_REPLY.to_owned()))
            .await
            .accepted()
    );
    assert_eq!(
        harness.recorder.writes().last(),
        Some(&Call::StreamFinalize(format!(
            "{}\n\n{FAILURE_REPLY}",
            whole.as_str()
        ))),
        "the terminal edit carries the whole answer"
    );
    assert_eq!(
        super::answer::CUMULATIVE_COPIES.with(std::cell::Cell::get),
        expected.len() + 1,
        "8,192 observed deltas copy the cumulative text once per render and once at the terminal"
    );
}

#[test]
fn stopped_turns_keep_specific_model_failures_and_the_default_reply() {
    use dekopon_model::error::{
        AuthError, AwsAuthError, InferenceError, ProtocolFailure, ProviderFailure, RateLimitError,
        RequestError, TransportFailure,
    };
    use dekopon_model_token_governor::{MeterKind, Refusal, Retry, Tokens};

    let mut declined = ProviderFailure::new(400, "blocked");
    declined.code = Some("content_filter".to_owned());
    for error in [
        InferenceError::InvalidRequest(RequestError::EmptyModel),
        InferenceError::Provider(ProviderFailure::new(400, "bad request")),
        InferenceError::Transport(TransportFailure::Body(
            std::io::ErrorKind::UnexpectedEof.into(),
        )),
        InferenceError::Protocol(ProtocolFailure::NoChoices),
        InferenceError::Protocol(ProtocolFailure::RetryAfter {
            delay: Duration::ZERO,
            source: Box::new(ProtocolFailure::Decode(
                serde_json::from_str::<serde_json::Value>("{").unwrap_err(),
            )),
        }),
        InferenceError::Attachment(dekopon_model::asset::BlobError::Unknown),
        InferenceError::Cancelled,
        InferenceError::OverBudget(Refusal {
            owner: dekopon_model_token_governor::BudgetOwner::Agent("reviewer".parse().unwrap()),
            meter: MeterKind::Credit,
            limit: Tokens(10),
            remaining: 0,
            requested: Tokens(11),
            retry: Retry::Never,
        }),
    ] {
        let cause = StopCause::model(&error);
        assert_eq!(cause.line(), FAILURE_REPLY);
    }
    use dekopon_broker_protocol::aws::AwsRefusal;
    for reason in [
        AwsRefusal::Host,
        AwsRefusal::Agent,
        AwsRefusal::Path,
        AwsRefusal::Region,
        AwsRefusal::Service,
        AwsRefusal::Refused,
        AwsRefusal::Invalid,
        AwsRefusal::Unavailable,
        AwsRefusal::Timeout,
    ] {
        let error = InferenceError::Authentication(AuthError::Aws(AwsAuthError::Refused(reason)));
        assert_eq!(StopCause::model(&error).line(), reason.advice());
    }
    let broker = |error| {
        StopCause::model(&InferenceError::Authentication(AuthError::Aws(
            AwsAuthError::Broker(Box::new(error)),
        )))
    };
    for (cause, expected) in [
        (
            broker(dekopon_broker_protocol::ClientError::ConnectTimeout),
            "Stopped: I couldn't get a signature from the broker. Try again in a few minutes. Anything I already did was not undone.",
        ),
        (
            broker(dekopon_broker_protocol::ClientError::UnsafeSocket),
            "Stopped: the broker couldn't sign my model request. Ask the operator to check the broker connection and permissions.",
        ),
        (
            StopCause::model(&InferenceError::Provider(declined)),
            MODEL_DECLINED_REPLY,
        ),
        (
            StopCause::model(&InferenceError::Authentication(AuthError::Provider(
                ProviderFailure::new(401, "unauthorized"),
            ))),
            "Stopped: my model credentials didn't work, and trying again won't help until my operator fixes them. Anything I already did was not undone.",
        ),
        (
            StopCause::model(&InferenceError::RateLimited(RateLimitError(
                ProviderFailure::new(429, "busy"),
            ))),
            "Stopped: the model provider is rate-limiting me. That's not something you did. Try again in a few minutes. Anything I already did was not undone.",
        ),
        (
            StopCause::model(&InferenceError::DeadlineExceeded),
            "Stopped: the model took too long to answer. That's on the provider's side. Try again, or ask for a smaller piece. Anything I already did was not undone.",
        ),
        (
            StopCause::EmptyAnswer,
            "Stopped: the model came back with nothing. That's not something you did. Ask again. Anything I already did was not undone.",
        ),
        (
            StopCause::MaxSteps,
            "Stopped: this needed more steps than I get per message. Ask me to carry on, or split it up. Anything I already did was not undone.",
        ),
        (
            StopCause::SessionTask,
            "Stopped: I lost track of this session on my side. That's not something you did. Ask again. Anything I already did was not undone.",
        ),
        (
            StopCause::Cancelled(CancelSource::Budget {
                limit: BudgetLimit::WallClock,
            }),
            "I went over my time limit and stopped. Say continue if you want me to keep going. Anything I already did was not undone.",
        ),
        (
            StopCause::Cancelled(CancelSource::User {
                via: CancelVia::Button,
            }),
            "Stopped. Anything I already did was not undone.",
        ),
    ] {
        assert_eq!(cause.line(), expected);
    }
}

fn slack_target() -> LivenessTarget {
    LivenessTarget::Slack {
        channel_id: SLACK_CHANNEL.to_owned(),
        thread_ts: SLACK_THREAD.to_owned(),
        message_ts: SLACK_THREAD.to_owned(),
        initiator_user_id: "U9XYZ".to_owned(),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: "d0123abc".to_owned(),
    }
}

fn start_slack() -> (ProgressPolicy, Arc<ProgressAdapter>, Arc<Recorder>) {
    let offers = Offers(&[
        Surface::Typing,
        Surface::Status,
        Surface::Reaction,
        Surface::Slack,
    ]);
    let (recorder, driver) = test_driver(offers, Duration::from_secs(3));
    let mut input = inputs(
        driver,
        ProgressDetail::Plain,
        liveness(false),
        SessionCancellation::new(),
        None,
    );
    input.target = Some(slack_target());
    input.reply = ReplyTarget::Slack {
        channel: SLACK_CHANNEL.to_owned(),
        thread_ts: None,
    };
    "slack".clone_into(&mut input.transport);
    let (policy, sink) = ProgressPolicy::start(input);
    (policy, sink, recorder)
}

#[tokio::test(start_paused = true)]
async fn a_failure_line_slack_refuses_is_not_reported_as_an_undelivered_answer() {
    let (mut policy, _sink, recorder) = start_slack();
    *recorder.refuse_reply.lock() = Some(TransportError::Service {
        code: "msg_too_long".into(),
    });
    let delivered = policy
        .terminal(Terminal::Failed("the failure line".to_owned()))
        .await;
    assert!(!delivered.accepted());
    let writes = recorder.writes();
    assert_eq!(
        writes.len(),
        1,
        "one try of the line, no second line: {writes:?}"
    );
}

fn listed(fields: &str) -> super::CustomFooter {
    super::CustomFooter {
        fields: Some(serde_json::from_str(fields).unwrap()),
        template: None,
        timing: super::TurnTiming::start(tokio::time::Instant::now(), None),
        tally: Arc::default(),
    }
}

fn templated(source: &str) -> super::CustomFooter {
    let templates = Arc::new(super::FooterTemplates::new(1));
    templates.set("first".to_owned(), source.to_owned().try_into().unwrap());
    super::CustomFooter {
        fields: None,
        template: Some(super::TemplateSlot {
            templates,
            conversation: "first".to_owned(),
        }),
        timing: super::TurnTiming::start(tokio::time::Instant::now(), None),
        tally: Arc::default(),
    }
}

#[test]
fn a_template_wins_over_a_saved_list_which_returns_when_it_fails_or_is_cleared() {
    let (capture, _guard) = crate::tests::capture_spans();
    for (source, cleared, line, failed) in [
        ("templated {{ steps }}", false, "templated 1", false),
        ("templated {{ steps }}", true, "1 step", false),
        (
            "{% if steps == 1 %}{{ model + 1 }}{% endif %}",
            false,
            "1 step",
            true,
        ),
    ] {
        capture.clear();
        let (adapter, _events, _) = note_adapter();
        let footer = templated(source);
        if cleared && let Some(slot) = &footer.template {
            slot.templates.clear("first");
        }
        adapter.custom_footer(super::CustomFooter {
            fields: listed(r#"["steps"]"#).fields,
            ..footer
        });
        adapter.emit(step_started());
        adapter.emit(finished());
        assert_eq!(adapter.take_footer().unwrap().line(), line, "{source}");
        let failures: Vec<_> = capture
            .records()
            .into_iter()
            .filter(|record| record.field("message") == Some("footer.template.failed"))
            .collect();
        assert_eq!(failures.len(), usize::from(failed), "{source}");
        if let Some(failure) = failures.first() {
            assert_eq!(failure.field("error.type"), Some("engine"));
            assert!(
                failure
                    .field("error")
                    .unwrap()
                    .contains("invalid operation")
            );
        }
    }
}

fn untimed() -> dekopon_model::inference::AttemptTiming {
    dekopon_model::inference::AttemptTiming {
        request_started: None,
        first_content: None,
        duration: Duration::ZERO,
    }
}

#[test]
fn the_first_call_stays_cold_and_long_model_names_cannot_overrun_the_trailer() {
    use dekopon_model::inference::AttemptOutcome;
    use dekopon_model_token_governor::ModelUsage;

    for name in ["a".repeat(1100), "two\nlines".to_owned()] {
        let (adapter, _events, _) = note_adapter();
        adapter.custom_footer(listed(r#"["cache","model","tokens"]"#));
        for cached in [0, 100] {
            adapter.attempt(
                AttemptOutcome::Succeeded(Some(ModelUsage {
                    cached_input_tokens: Some(cached),
                    total_tokens: Some(120),
                    ..ModelUsage::default()
                })),
                untimed(),
                None,
                None,
            );
        }
        let mut event = finished();
        if let ProgressEvent::Finished { models, .. } = &mut event {
            models[0] = name;
        }
        adapter.emit(event);
        assert_eq!(adapter.take_footer().unwrap().line(), "☃️ · ? · 240 tokens");
    }
}

#[test]
fn was_hot_uses_only_the_first_answer_attempt_and_cache_keeps_the_retry() {
    use dekopon_model::inference::AttemptOutcome::{Failed, Succeeded};
    use dekopon_model_token_governor::ModelUsage;

    let usage = |cached_input_tokens| {
        Some(ModelUsage {
            cached_input_tokens,
            ..ModelUsage::default()
        })
    };
    let hit = usage(Some(1));
    let miss = usage(Some(0));
    for (attempts, expected) in [
        (Some((miss, hit)), "cold start False ☃️ (retry 🔥)"),
        (Some((hit, miss)), "hit True 🔥 (retry ☃️)"),
        (Some((usage(None), hit)), "unknown ? ? (retry 🔥)"),
        (Some((None, hit)), "unknown ? ? (retry 🔥)"),
        (None, "unknown ? ?"),
    ] {
        let (adapter, _events, _) = note_adapter();
        adapter.custom_footer(templated(
            "{% if was_hot is undefined %}unknown{% elif was_hot %}hit{% else %}cold start{% endif %} \
             {{ was_hot|default('?') }} {{ cache }}",
        ));
        if let Some((first, retry)) = attempts {
            adapter.listened(Succeeded(hit), untimed());
            adapter.attempt(Failed(first), untimed(), None, None);
            adapter.attempt(
                Succeeded(retry),
                untimed(),
                Some(Duration::from_secs(1)),
                None,
            );
        }
        adapter.emit(finished());
        assert_eq!(adapter.take_footer().unwrap().line(), expected);
    }
}

#[test]
fn footer_counts_usage_once_and_keeps_first_attempt_cache_separate_from_retries() {
    use dekopon_core::Effort;
    use dekopon_model::inference::AttemptOutcome;
    use dekopon_model_token_governor::ModelUsage;

    let usage = |cached, total| {
        Some(ModelUsage {
            input_tokens: Some(20),
            output_tokens: Some(5),
            cached_input_tokens: cached,
            total_tokens: total,
            ..ModelUsage::default()
        })
    };
    for (first, expected) in [(Some(0), "☃️"), (Some(4), "🔥"), (None, "?")] {
        let (adapter, _events, _) = note_adapter();
        adapter.custom_footer(listed(
            r#"["cache","tokens","model","effort","steps","failedAttempts","retries","retryWait"]"#,
        ));
        let effort = Some(Effort::High);
        adapter.attempt(
            AttemptOutcome::Failed(usage(first, Some(22))),
            untimed(),
            None,
            effort,
        );
        adapter.attempt(
            AttemptOutcome::Failed(usage(Some(0), Some(3))),
            untimed(),
            Some(Duration::from_secs(2)),
            effort,
        );
        adapter.attempt(
            AttemptOutcome::Succeeded(usage(Some(9), None)),
            untimed(),
            Some(Duration::from_secs(5)),
            effort,
        );
        adapter.attempt(
            AttemptOutcome::Cancelled(usage(Some(8), Some(7))),
            untimed(),
            None,
            effort,
        );
        adapter.attempt(
            AttemptOutcome::Succeeded(usage(Some(15), Some(31))),
            untimed(),
            None,
            effort,
        );
        adapter.emit(finished());
        assert_eq!(
            adapter.take_footer().unwrap().line(),
            format!(
                "{expected} (retry ☃️) · 88 tokens · model-a · effort high · failed 2 · retries 2 · retry wait 7 s"
            )
        );
    }
}

fn priced(dollars: f64) -> Option<dekopon_model_token_governor::ModelUsage> {
    Some(dekopon_model_token_governor::ModelUsage {
        cost: dekopon_model_token_governor::Cost::from_dollars(dollars),
        ..Default::default()
    })
}

#[test]
fn an_unreported_attempt_leaves_a_gap_only_if_it_began_answering_or_succeeded() {
    use dekopon_model::inference::AttemptOutcome::{Cancelled, Failed, Succeeded};
    let mut began = untimed();
    began.first_content = Some(tokio::time::Instant::now());
    for (outcome, timing, total) in [
        (Failed(None), untimed(), Some(42)),
        (Cancelled(None), untimed(), Some(42)),
        (Failed(None), began, None),
        (Cancelled(None), began, None),
        (Succeeded(None), untimed(), None),
    ] {
        let tally = super::Tally::default();
        tally.admitted();
        tally.call(outcome, timing);
        assert!(!tally.usage().pending);
        assert_eq!(tally.usage().tokens, None);
        tally.call(
            Succeeded(Some(dekopon_model_token_governor::ModelUsage {
                total_tokens: Some(42),
                ..Default::default()
            })),
            untimed(),
        );
        assert_eq!(tally.usage().tokens, total);
    }
}

#[test]
fn failed_attempts_count_their_price_and_a_paid_call_without_one_makes_a_floor() {
    use dekopon_model::inference::{
        AttemptOutcome::{self, Cancelled, Failed, Succeeded},
        AttemptTiming,
    };

    let began = || AttemptTiming {
        first_content: Some(tokio::time::Instant::now()),
        ..untimed()
    };
    let tokens = || Some(Default::default());
    type Calls = Vec<(AttemptOutcome, AttemptTiming)>;
    let cases: [(Calls, &str, &str); 9] = [
        (
            vec![
                (Succeeded(priced(0.01)), untimed()),
                (Succeeded(priced(0.02)), untimed()),
            ],
            "1 step · $0.03",
            "0.03",
        ),
        (
            vec![
                (Failed(priced(0.01)), untimed()),
                (Cancelled(priced(0.03)), untimed()),
                (Succeeded(priced(0.02)), untimed()),
            ],
            "1 step · $0.06",
            "0.06",
        ),
        (
            vec![
                (Failed(None), untimed()),
                (Cancelled(None), untimed()),
                (Succeeded(priced(0.02)), untimed()),
            ],
            "1 step · $0.02",
            "0.02",
        ),
        (
            vec![
                (Failed(None), began()),
                (Succeeded(priced(0.02)), untimed()),
            ],
            "1 step · $0.02+",
            "0.02",
        ),
        (
            vec![
                (Cancelled(tokens()), untimed()),
                (Succeeded(priced(0.02)), untimed()),
            ],
            "1 step · $0.02+",
            "0.02",
        ),
        (
            vec![
                (Succeeded(None), untimed()),
                (Succeeded(priced(0.02)), untimed()),
            ],
            "1 step · $0.02+",
            "0.02",
        ),
        (vec![(Succeeded(tokens()), untimed())], "1 step", "?"),
        (
            vec![(Succeeded(priced(0.0)), untimed())],
            "1 step · $0.00",
            "0.0",
        ),
        (
            vec![(Succeeded(priced(0.003_21)), untimed())],
            "1 step · $0.0032",
            "0.00321",
        ),
    ];
    for (calls, line, variable) in cases {
        for (footer, expected) in [
            (listed(r#"["steps","cost"]"#), line.to_owned()),
            (
                templated("{{ cost|default('?') }} {{ helper_cost|default('?') }}"),
                format!("{variable} ?"),
            ),
        ] {
            let (adapter, _events, _) = note_adapter();
            adapter.custom_footer(footer);
            adapter.emit(step_started());
            for (outcome, timing) in &calls {
                adapter.attempt(*outcome, *timing, None, None);
            }
            adapter.emit(finished());
            assert_eq!(adapter.take_footer().unwrap().line(), expected, "{calls:?}");
        }
    }
}

#[test]
fn a_list_of_only_the_cost_prints_no_line_without_a_price_and_the_model_still_reads_unknown() {
    for (fields, models, line) in [
        (r#"["cost"]"#, vec!["model-a".to_owned()], None),
        (r#"["cost"]"#, Vec::new(), None),
        (r#"["model","cost"]"#, Vec::new(), Some("?")),
    ] {
        let (adapter, _events, _) = note_adapter();
        adapter.custom_footer(listed(fields));
        let mut event = finished();
        if let ProgressEvent::Finished { models: named, .. } = &mut event {
            *named = models;
        }
        adapter.emit(event);
        assert_eq!(
            adapter.take_footer().as_ref().map(super::Footer::line),
            line,
            "{fields}"
        );
    }
}

#[test]
fn a_helper_that_ends_before_its_own_helper_makes_a_floor() {
    use dekopon_model::inference::AttemptOutcome::Succeeded;

    let (adapter, _events, _) = note_adapter();
    let footer = listed(r#"["cost"]"#);
    let tally = Arc::clone(&footer.tally);
    adapter.custom_footer(footer);
    let helper = tally.helper();
    let mut usage = priced(0.09).unwrap();
    usage.total_tokens = Some(7);
    helper.tally.call(Succeeded(Some(usage)), untimed());
    let _nested = helper.tally.helper();
    drop(helper);
    adapter.emit(finished());
    assert_eq!(
        adapter.take_footer().unwrap().line(),
        "$0.09+, subagents $0.09+"
    );
    let activity = tally.summary();
    assert_eq!(activity.tokens, Some(7));
    assert_eq!(activity.cost, Some(0.09));
    assert!(activity.incomplete);
}

#[test]
fn a_nested_helper_finishing_after_its_parent_still_counts_in_the_open_trace() {
    let message = Arc::new(super::Tally::default());
    let job = message.job();
    let outer = job.helper();
    let nested = outer.tally.helper();
    nested.tally.update(|activity| {
        activity.steps = 2;
        activity.tools = 1;
    });
    drop(outer);
    drop(nested);
    let activity = job.summary();
    assert_eq!((activity.steps, activity.tools), (2, 1));
    let starter = message.summary();
    assert_eq!((starter.steps, starter.tools), (0, 0));
}

#[test]
fn jobs_contribute_usage_only_when_finished() {
    use dekopon_model::inference::AttemptOutcome::Succeeded;

    let parent = Arc::new(super::Tally::default());
    let job = parent.job();
    let helper = job.helper();
    let mut usage = priced(0.25).unwrap();
    usage.total_tokens = Some(7);
    helper.tally.call(Succeeded(Some(usage)), untimed());
    drop(helper);
    job.admitted();
    assert_eq!(parent.bill().total.dollars(), Some(0.25));
    let early = parent.summary();
    assert!(!early.incomplete);
    assert_eq!(early.cost, None);
    job.call(Succeeded(None), untimed());
    let finished = job.summary();
    assert_eq!(finished.cost, Some(0.25));
    assert_eq!(parent.bill().total.dollars(), Some(0.25));
    let late = parent.summary();
    assert!(late.incomplete);
    assert_eq!(late.tokens, Some(7));
    assert_eq!(late.cost, Some(0.25));
}

#[test]
fn a_listening_models_price_joins_the_cost_and_not_the_helpers() {
    use crate::metering::{ChatProviderGovernor, Reports};
    use dekopon_model::model::{AssistantTurn, CompletionOptions, ModelMessage};

    let mut heard = AssistantTurn::new(Some("a cat".to_owned()), Vec::new(), None);
    heard.usage = priced(0.02);
    let (adapter, _events, _) = note_adapter();
    let adapter = Arc::new(adapter);
    adapter.custom_footer(listed(r#"["steps","cost"]"#));
    let listener = ChatProviderGovernor::wrap(
        Arc::new(crate::tests::ScriptedModel(crate::tests::ModelScript::new(
            [heard],
        ))),
        &Arc::new(dekopon_model_token_governor::Metering::new(
            Vec::new(),
            dekopon_model_token_governor::Metering::system_clock(),
        )),
        &"reviewer".parse().unwrap(),
        &crate::tests::model_config(),
        Some(Reports::Listening(Arc::clone(&adapter))),
    );
    listener
        .complete(
            &[ModelMessage::user("listen")],
            &[],
            &CompletionOptions::default(),
            &mut |_| std::ops::ControlFlow::Continue(()),
        )
        .unwrap();
    adapter.attempt(
        dekopon_model::inference::AttemptOutcome::Succeeded(priced(0.01)),
        untimed(),
        None,
        None,
    );
    adapter.emit(finished());
    assert_eq!(adapter.take_footer().unwrap().line(), "$0.03");
}

#[tokio::test]
async fn a_template_reads_exact_waits_without_retry_waits_or_double_counted_tools() {
    use dekopon_model::inference::{AttemptOutcome, AttemptTiming};
    use tokio::time::{Instant, advance};

    let events = producer_events("note", None, Some("probe")).await;
    tokio::time::pause();
    let recorded = |wanted: fn(&ProgressEvent) -> bool| events.iter().find(|e| wanted(e)).unwrap();
    let started = recorded(|event| matches!(event, ProgressEvent::ToolStarted { .. }));
    let ended = recorded(|event| matches!(event, ProgressEvent::ToolFinished { .. }));
    let source = "{{ prepare }} {{ first_token }} {{ model_time }} {{ tool_time }} {{ retry_wait }} {{ work_time }} {{ arrival|default('?') }} {{ total|default('?') }}";
    let (adapter, _events, _) = note_adapter();
    adapter.custom_footer(templated(source));
    let attempt = async |first: Option<u64>, rest: u64, outcome, wait| {
        let start = Instant::now();
        advance(Duration::from_millis(first.unwrap_or_default())).await;
        let first_content = first.map(|_| Instant::now());
        advance(Duration::from_millis(rest)).await;
        adapter.attempt(
            outcome,
            AttemptTiming {
                request_started: Some(start),
                first_content,
                duration: start.elapsed(),
            },
            wait,
            None,
        );
    };
    advance(Duration::from_millis(1200)).await;
    attempt(None, 500, AttemptOutcome::Failed(None), None).await;
    advance(Duration::from_secs(7)).await;
    attempt(
        Some(300),
        700,
        AttemptOutcome::Succeeded(None),
        Some(Duration::from_secs(7)),
    )
    .await;
    adapter.emit(answered_with_tool(1));
    adapter.emit(started.clone());
    adapter.emit(started.clone());
    advance(Duration::from_secs(2)).await;
    adapter.emit(ended.clone());
    adapter.tools_done();
    advance(Duration::from_millis(500)).await;
    adapter.emit(ended.clone());
    advance(Duration::from_secs(4)).await;
    adapter.emit(ProgressEvent::ModelStep { step: 2, of: 9 });
    adapter.helper_model(Duration::from_secs(10));
    attempt(Some(0), 1000, AttemptOutcome::Succeeded(None), None).await;
    adapter.emit(finished());
    assert_eq!(
        adapter.take_footer().unwrap().line(),
        "1.2 7.8 12.5 2.5 7.0 17.2 ? ?"
    );
}

#[tokio::test(start_paused = true)]
async fn unaddressed_stops_and_failures_remove_the_partial_answer() {
    for terminal in [
        Terminal::Stopped(StopCause::Cancelled(CancelSource::Operator)),
        Terminal::Failed(FAILURE_REPLY.into()),
    ] {
        let (recorder, driver) = test_driver(Offers(&[Surface::Stream]), Duration::from_secs(3));
        let mut input = inputs(
            driver,
            ProgressDetail::Plain,
            liveness(true),
            SessionCancellation::new(),
            None,
        );
        input.visibility = super::Visibility::Quiet;
        let (mut policy, sink) = ProgressPolicy::start(input);
        sink.emit(started());
        let text = recorded_delta();
        sink.emit(ProgressEvent::TextDelta {
            step: 1,
            cumulative_chars: text.as_str().chars().count(),
            text: text.clone(),
        });
        settle().await;
        assert_eq!(recorder.calls(), [Call::Stream(text.as_str().to_owned())]);
        assert_eq!(policy.terminal(terminal).await.words, super::Words::Unsaid);
        assert_eq!(
            recorder.calls(),
            [Call::Stream(text.as_str().to_owned()), Call::StreamDiscard]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn auto_reacts_when_the_native_indicator_is_refused() {
    for (offers, call) in [
        (
            Offers(&[Surface::Status, Surface::Reaction]),
            Call::Status(Status::Working),
        ),
        (Offers(&[Surface::Typing, Surface::Reaction]), Call::Typing),
    ] {
        let mut harness = start(offers, ProgressDetail::Plain, liveness(false));
        harness.recorder.refuse_status.store(1, Ordering::Relaxed);
        harness.recorder.refuse_typing.store(1, Ordering::Relaxed);
        harness.sink.emit(started());
        settle().await;
        assert_eq!(harness.recorder.calls(), [call, Call::Reaction(true)]);
        harness.policy.terminal(Terminal::Silent).await;
        assert_eq!(
            harness.recorder.calls().last(),
            Some(&Call::Reaction(false))
        );
    }
}

#[tokio::test]
async fn an_unconfirmed_slack_edit_of_a_partial_answer_does_not_confirm_the_whole_answer() {
    use serde_json::json;
    let started_stream = Arc::new(tokio::sync::Notify::new());
    let signal = Arc::clone(&started_stream);
    let api = crate::tests::spawn_http_mock(move |path, _| {
        if path.ends_with("chat.startStream") {
            signal.notify_one();
        }
        if path.ends_with("chat.update") {
            return json!({"ok":false,"error":"internal_error"});
        }
        json!({"ok":true,"channel":SLACK_CHANNEL,"ts":"1700000000.000002"})
    });
    let (mut policy, sink) = ProgressPolicy::start(slack_input(&api.base));
    sink.emit(started());
    sink.emit(long_delta());
    tokio::time::timeout(Duration::from_secs(5), started_stream.notified())
        .await
        .unwrap();
    let delivered = policy
        .terminal(Terminal::Answered(OutboundReply::text(
            "a different answer",
        )))
        .await;
    assert!(
        matches!(
            delivered.words,
            super::Words::Lost {
                confirmed: 0,
                answer: super::UndeliveredAnswer {
                    fate: crate::transport::PostFate::Unconfirmed,
                    ..
                },
                ..
            }
        ),
        "{delivered:?}"
    );
    assert_eq!(policy.shown_answer(), None);
    let calls = api.calls();
    assert_eq!(
        calls
            .iter()
            .filter(|(path, _)| path.ends_with("chat.update"))
            .count(),
        1
    );
    let posts: Vec<_> = calls
        .iter()
        .filter(|(path, _)| path.ends_with("chat.postMessage"))
        .map(|(_, body)| serde_json::from_str::<serde_json::Value>(body).unwrap()["text"].clone())
        .collect();
    assert_eq!(posts, [json!("I may not have delivered my answer.")]);
}

#[tokio::test(start_paused = true)]
async fn an_idle_turn_wakes_at_most_twice_in_fifteen_seconds() {
    let (_, driver) = test_driver(
        Offers(&[Surface::Status, Surface::Reaction]),
        Duration::ZERO,
    );
    let chat = super::Chat::new(
        inputs(
            driver,
            ProgressDetail::Plain,
            liveness(false),
            SessionCancellation::new(),
            None,
        ),
        Arc::default(),
    );
    let (events, rx) = dekopon_concurrency::Queue::refusing("progress.events", EVENT_QUEUE);
    let (_text, text_rx) = tokio::sync::watch::channel(StreamedText::default());
    let (end, done) = tokio::sync::oneshot::channel();
    assert!(
        events
            .try_send(QueuedEvent {
                event: started(),
                note_generation: 0
            })
            .is_ok()
    );
    let polls = Arc::new(AtomicU32::new(0));
    let count = Arc::clone(&polls);
    let worker = tokio::spawn(async move {
        let tally = super::Tally::default();
        let run = super::turn::run(&chat, &tally, rx, text_rx, done, None);
        tokio::pin!(run);
        std::future::poll_fn(|cx| {
            count.fetch_add(1, Ordering::Relaxed);
            run.as_mut().poll(cx)
        })
        .await
    });
    settle().await;
    assert!(polls.swap(0, Ordering::Relaxed) > 0);
    for _ in 0..150 {
        tokio::time::advance(Duration::from_millis(100)).await;
    }
    let wakes = polls.load(Ordering::Relaxed);
    assert!(wakes <= 2, "{wakes} wakeups");
    assert!(end.send(Terminal::Silent).is_ok());
    worker.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_pending_working_light_does_not_hold_up_stop() {
    let mut harness = status_harness();
    harness.recorder.stall_status.store(1, Ordering::Relaxed);
    harness.sink.emit(started());
    settle().await;
    assert_eq!(harness.recorder.stall_status.load(Ordering::Relaxed), 0);
    assert!(harness.cancellation.cancel(CancelSource::Operator));
    settle().await;
    assert_eq!(
        harness.recorder.calls(),
        [Call::Reply(STOPPED_REPLY.into())]
    );
    advance(Duration::from_millis(500)).await;
    harness.policy.terminal(Terminal::Silent).await;
    assert_eq!(
        harness.recorder.calls(),
        [
            Call::Reply(STOPPED_REPLY.into()),
            Call::Status(Status::Working),
            Call::Status(Status::Idle),
        ]
    );
}

fn long_delta() -> ProgressEvent {
    let delta = recorded_delta();
    let mut text = delta.clone();
    while text.as_str().len() < 300 {
        text.push(&delta)
    }
    ProgressEvent::TextDelta {
        step: 1,
        cumulative_chars: text.as_str().chars().count(),
        text,
    }
}

#[tokio::test(start_paused = true)]
async fn a_steered_stream_waits_for_discard_before_replacement_even_at_the_end() {
    for (redraw, skips) in [(false, 2), (true, 2), (false, u32::MAX)] {
        check_stream_discard(redraw, skips, None).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_rate_limited_delete_precedes_stream_redraw() {
    for code in ["http-429", "retry-after"] {
        check_stream_discard(true, 1, Some(code)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_rate_limited_delete_precedes_final_delivery() {
    for code in ["http-429", "retry-after"] {
        check_stream_discard(false, 1, Some(code)).await;
    }
}

async fn check_stream_discard(redraw: bool, skips: u32, refusal: Option<&'static str>) {
    let mut h = start(
        Offers(&[Surface::Stream]),
        ProgressDetail::Plain,
        liveness(true),
    );
    let text = recorded_delta();
    let delta = ProgressEvent::TextDelta {
        step: 1,
        cumulative_chars: text.as_str().chars().count(),
        text: text.clone(),
    };
    h.sink.emit(started());
    h.sink.emit(delta.clone());
    settle().await;
    *h.recorder.discard_error.lock() =
        refusal.map(|code| TransportError::Service { code: code.into() });
    h.recorder.hold_discard.store(skips, Ordering::Relaxed);
    h.sink.emit(ProgressEvent::Steered { step: 1 });
    if redraw || refusal.is_none() {
        h.sink.emit(delta);
        advance(Duration::from_secs(2)).await;
    }
    let first = Call::Stream(text.as_str().into());
    assert_eq!(h.recorder.calls(), std::slice::from_ref(&first));
    if redraw {
        advance(Duration::from_secs(2)).await;
        advance(Duration::from_secs(2)).await;
    }
    let answer = format!("{} and more", text.as_str());
    let delivery = h
        .policy
        .terminal(Terminal::Answered(OutboundReply::text(&answer)))
        .await;
    if skips == u32::MAX {
        assert_eq!(
            delivery.failure(),
            Some(TransportError::ProgressCooldown.category())
        );
        assert_eq!(
            h.recorder.calls(),
            [first, Call::Reply("I couldn't deliver my answer.".into())]
        );
        return;
    }
    assert!(delivery.accepted());
    let mut expected = vec![first.clone(), Call::StreamDiscard];
    if redraw {
        expected.extend([first, Call::StreamFinalize(answer)]);
    } else {
        expected.push(Call::Reply(answer));
    }
    assert_eq!(h.recorder.calls(), expected);
}

fn waiting_follow(
    offers: Offers,
    settings: Arc<ResolvedLiveness>,
) -> (ProgressInputs, Arc<Recorder>, impl Future<Output = ()>) {
    use crate::tests::{model_config, owned_slack_message, route};

    let mut route = route(model_config());
    let mut message = owned_slack_message("One more thing", true);
    message.liveness = Some(slack_target());
    route
        .indicators
        .insert(message.conversation.kind, Arc::clone(&settings));
    let sign = super::SignInputs::of(&route, &message).unwrap();
    let (waiting, shown) = super::WaitingSign::raise(Box::new(sign));
    let (recorder, driver) = test_driver(offers, Duration::ZERO);
    let mut input = inputs(
        Arc::clone(&driver),
        ProgressDetail::Plain,
        settings,
        SessionCancellation::new(),
        None,
    );
    input.target = message.liveness;
    input.reply = ReplyTarget::Slack {
        channel: SLACK_CHANNEL.into(),
        thread_ts: Some(SLACK_THREAD.into()),
    };
    input.visibility = super::Visibility::FollowWork;
    input.sign = Some(waiting);
    (input, recorder, shown.show(driver))
}

fn stopped_in_thread() -> Call {
    Call::SlackReply(Sent {
        text: STOPPED_REPLY.into(),
        thread_ts: Some(SLACK_THREAD.into()),
        ..Sent::default()
    })
}

#[tokio::test(start_paused = true)]
async fn a_follow_inheriting_a_visible_waiting_light_posts_the_native_stop_once() {
    let (input, recorder, shown) = waiting_follow(
        Offers(&[Surface::Status, Surface::StatusText, Surface::Slack]),
        Arc::default(),
    );
    let cancel = input.cancellation.clone();
    let (mut policy, sink) = ProgressPolicy::start(input);
    sink.emit(started());
    sink.work_started();
    shown.await;
    settle().await;
    assert_eq!(recorder.calls(), [Call::Status(Status::Working)]);
    assert!(cancel.cancel(CancelSource::User {
        via: CancelVia::NativeStop
    }));
    settle().await;
    policy.terminal(Terminal::Silent).await;
    assert_eq!(
        recorder.calls(),
        [
            Call::Status(Status::Working),
            stopped_in_thread(),
            Call::Status(Status::Idle),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn native_stop_during_the_first_model_call_answers_only_a_confirmed_waiting_light() {
    enum StatusCall {
        Confirmed,
        Delayed,
        Refused,
        OtherMessage,
    }
    use StatusCall::*;
    let working = Call::Status(Status::Working);
    for call in [Confirmed, Delayed, Refused, OtherMessage] {
        let (mut input, recorder, shown) = waiting_follow(
            Offers(&[Surface::Status, Surface::Renewal, Surface::Slack]),
            Arc::default(),
        );
        match call {
            Confirmed => {}
            Delayed => recorder.stall_status.store(1, Ordering::Relaxed),
            Refused => recorder.refuse_status.store(1, Ordering::Relaxed),
            OtherMessage => {
                if let Some(LivenessTarget::Slack { message_ts, .. }) = &mut input.target {
                    *message_ts = "1700000000.000003".into();
                }
            }
        }
        tokio::join!(biased; shown, async {
            if !matches!(call, Delayed) {
                assert_eq!(recorder.calls(), std::slice::from_ref(&working));
            }
            let cancel = input.cancellation.clone();
            let (mut policy, sink) = ProgressPolicy::start(input);
            sink.emit(started());
            sink.emit(ProgressEvent::ModelStep { step: 1, of: 8 });
            settle().await;
            if matches!(call, Delayed) {
                assert!(recorder.calls().is_empty());
                advance(Duration::from_millis(500)).await;
            }
            assert_eq!(recorder.calls(), std::slice::from_ref(&working));
            assert!(cancel.cancel(CancelSource::User { via: CancelVia::NativeStop }));
            settle().await;
            policy.terminal(Terminal::Silent).await;
        });
        let mut expected = vec![working.clone()];
        if matches!(call, Confirmed | Delayed) {
            expected.push(stopped_in_thread());
        }
        expected.push(Call::Status(Status::Idle));
        assert_eq!(recorder.calls(), expected);
    }
}

async fn stop_after_first_tool(offers: Offers, via: CancelVia, working: Call, idle: Call) {
    let tool = producer_events("checking", None, Some("probe"))
        .await
        .into_iter()
        .find(|event| matches!(event, ProgressEvent::ToolStarted { .. }))
        .unwrap();
    tokio::time::pause();
    for sign in [liveness(true), liveness(false)] {
        let (mut input, recorder, shown) = waiting_follow(offers, sign);
        input.settings = liveness(false).settings;
        tokio::pin!(shown);
        assert!(futures_util::poll!(&mut shown).is_pending());
        assert_eq!(recorder.calls(), std::slice::from_ref(&working));
        let cancel = input.cancellation.clone();
        let (mut policy, sink) = ProgressPolicy::start(input);
        sink.emit(started());
        sink.emit(answered_with_tool(1));
        sink.work_started();
        sink.emit(tool.clone());
        tokio::time::timeout(CALL_DEADLINE, shown)
            .await
            .expect("sign transferred");
        settle().await;
        let turn = &policy.chat.inputs;
        assert_eq!(
            super::live_text(
                turn.driver.as_ref(),
                turn.settings,
                turn.target.as_ref(),
                &turn.reply
            ),
            dekopon_model::model::LiveText::Hidden
        );
        assert!(cancel.cancel(CancelSource::User { via }));
        settle().await;
        policy.terminal(Terminal::Silent).await;
        assert_eq!(
            recorder.calls(),
            [working.clone(), stopped_in_thread(), idle.clone()]
        );
    }
}

#[tokio::test]
async fn native_stop_after_the_first_tool_keeps_the_waiting_status_until_the_reply() {
    stop_after_first_tool(
        Offers(&[
            Surface::Status,
            Surface::Renewal,
            Surface::Slack,
            Surface::Stream,
        ]),
        CancelVia::NativeStop,
        Call::Status(Status::Working),
        Call::Status(Status::Idle),
    )
    .await;
}

#[tokio::test]
async fn thread_stop_after_the_first_tool_answers_a_confirmed_waiting_reaction() {
    stop_after_first_tool(
        Offers(&[
            Surface::Reaction,
            Surface::Renewal,
            Surface::Slack,
            Surface::Stream,
        ]),
        CancelVia::StopReply,
        Call::Reaction(true),
        Call::Reaction(false),
    )
    .await;
}

async fn take_waiting_sign(
    input: ProgressInputs,
    shown: impl Future<Output = ()>,
) -> ProgressPolicy {
    let (policy, sink) = ProgressPolicy::start(input);
    sink.emit(started());
    sink.work_started();
    tokio::time::timeout(CALL_DEADLINE, shown)
        .await
        .expect("sign transferred");
    settle().await;
    policy
}

#[tokio::test(start_paused = true)]
async fn the_waiting_status_renews_on_its_original_schedule() {
    let (mut input, recorder, shown) = waiting_follow(
        Offers(&[Surface::Status, Surface::Renewal, Surface::Slack]),
        liveness(true),
    );
    input.settings = liveness(false).settings;
    let half = input.driver.session_status_renewal().unwrap() / 2;
    tokio::pin!(shown);
    assert!(futures_util::poll!(&mut shown).is_pending());
    advance(half).await;
    let mut policy = take_waiting_sign(input, shown).await;
    let working = Call::Status(Status::Working);
    assert_eq!(recorder.calls(), std::slice::from_ref(&working));
    advance(half).await;
    assert_eq!(recorder.calls(), [working.clone(), working]);
    policy.terminal(Terminal::Silent).await;
}

#[tokio::test(start_paused = true)]
async fn a_new_target_moves_the_waiting_reaction_to_the_new_message() {
    let (mut input, recorder, shown) = waiting_follow(
        Offers(&[Surface::Reaction, Surface::Renewal, Surface::Slack]),
        liveness(false),
    );
    let old = slack_target();
    let mut new = slack_target();
    if let LivenessTarget::Slack { message_ts, .. } = &mut new {
        *message_ts = "1700000000.000003".into();
    }
    input.target = Some(new.clone());
    let mut policy = take_waiting_sign(input, shown).await;
    assert_eq!(
        recorder.calls(),
        [
            Call::Reaction(true),
            Call::Reaction(false),
            Call::Reaction(true)
        ]
    );
    policy.terminal(Terminal::Silent).await;
    assert_eq!(
        *recorder.reaction_targets.lock(),
        [old.clone(), old, new.clone(), new]
    );
}

#[tokio::test(start_paused = true)]
async fn turning_off_working_reactions_clears_the_waiting_reaction_at_handoff() {
    let (mut input, recorder, shown) = waiting_follow(
        Offers(&[Surface::Reaction, Surface::Renewal, Surface::Slack]),
        liveness(false),
    );
    input.settings.working = crate::config::WorkingReaction::Off;
    let mut policy = take_waiting_sign(input, shown).await;
    let expected = [Call::Reaction(true), Call::Reaction(false)];
    assert_eq!(recorder.calls(), expected);
    policy.terminal(Terminal::Silent).await;
    assert_eq!(recorder.calls(), expected);
}

#[tokio::test(start_paused = true)]
async fn a_pending_waiting_reaction_does_not_delay_stop_after_confirmed_status() {
    let (input, recorder, shown) = waiting_follow(
        Offers(&[
            Surface::Status,
            Surface::Reaction,
            Surface::Renewal,
            Surface::Slack,
        ]),
        additive(liveness(false)),
    );
    recorder.stall_reaction.store(1, Ordering::Relaxed);
    tokio::join!(biased; shown, async {
        assert_eq!(recorder.calls(), [Call::Reaction(true), Call::Status(Status::Working)]);
        let cancel = input.cancellation.clone();
        let (mut policy, sink) = ProgressPolicy::start(input);
        sink.emit(started());
        settle().await;
        assert!(cancel.cancel(CancelSource::User { via: CancelVia::NativeStop }));
        settle().await;
        assert_eq!(recorder.writes(), [stopped_in_thread()]);
        advance(CALL_DEADLINE).await;
        policy.terminal(Terminal::Silent).await;
    });
    assert_eq!(recorder.calls().last(), Some(&Call::Reaction(false)));
}

#[tokio::test(start_paused = true)]
async fn a_follow_with_no_visible_progress_stays_silent_on_stop_or_timeout() {
    for cause in [
        CancelSource::User {
            via: CancelVia::NativeStop,
        },
        CancelSource::Budget {
            limit: BudgetLimit::WallClock,
        },
    ] {
        for offers in [Offers(&[]), Offers(&[Surface::Status, Surface::StatusText])] {
            let (recorder, driver) = test_driver(offers, Duration::ZERO);
            recorder.refuse_status.store(1, Ordering::Relaxed);
            let mut input = inputs(
                driver,
                ProgressDetail::Plain,
                liveness(false),
                SessionCancellation::new(),
                None,
            );
            input.settings.working = crate::config::WorkingReaction::Off;
            input.visibility = super::Visibility::FollowActivity;
            let (mut policy, sink) = ProgressPolicy::start(input);
            sink.emit(started());
            settle().await;
            advance(Duration::from_secs(4)).await;
            assert_eq!(
                recorder.calls().contains(&Call::Status(Status::Working)),
                offers.has(Surface::Status)
            );
            let delivered = policy
                .terminal(Terminal::Stopped(StopCause::Cancelled(cause)))
                .await;
            assert_eq!(delivered.words, super::Words::Unsaid);
            assert!(recorder.writes().is_empty());
        }
    }
}

fn slack_input(base: &str) -> ProgressInputs {
    use crate::transport::ChatTransport as _;
    let mut input = inputs(
        crate::tests::slack(base).driver(),
        ProgressDetail::Plain,
        liveness(true),
        SessionCancellation::new(),
        None,
    );
    input.target = Some(slack_target());
    input.reply = ReplyTarget::Slack {
        channel: SLACK_CHANNEL.to_owned(),
        thread_ts: Some(SLACK_THREAD.to_owned()),
    };
    input
}

#[tokio::test]
async fn a_reader_stop_while_withdrawing_a_preview_supersedes_a_question_or_silence() {
    use serde_json::json;
    let question = || {
        let asking = crate::tests::owned_slack_message("Export it", false);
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
        Terminal::Question(Box::new(question))
    };
    for (terminal, command) in [
        (question(), false),
        (Terminal::Silent, false),
        (question(), true),
        (Terminal::Silent, true),
    ] {
        let (capture, _guard) = capture();
        let api = crate::tests::spawn_http_mock(|path, _| {
            if path.ends_with("chat.stopStream") {
                return json!({"ok":false,"error":"stopped_by_user"});
            }
            json!({"ok":true,"channel":SLACK_CHANNEL,"ts":"1700000000.000002"})
        });
        let input = slack_input(&api.base);
        let cancellation = input.cancellation.clone();
        let (mut policy, sink) = ProgressPolicy::start(input);
        sink.emit(started());
        sink.emit(long_delta());
        crate::tests::wait_for_events(
            &capture,
            &[("primitive", "live-answer"), ("outcome", "ok")],
            1,
        )
        .await;
        if command {
            sink.emit(answered_with_tool(1));
        }
        assert!(cancellation.complete());
        let delivered = policy.terminal(terminal).await;
        assert_eq!(
            cancellation.source(),
            Some(CancelSource::User {
                via: CancelVia::NativeStop
            })
        );
        let calls: Vec<_> = api
            .calls()
            .into_iter()
            .filter(|(path, _)| path.starts_with("/api/chat."))
            .collect();
        assert_eq!(
            calls
                .iter()
                .map(|(path, _)| path.as_str())
                .collect::<Vec<_>>(),
            [
                "/api/chat.startStream",
                "/api/chat.stopStream",
                "/api/chat.update"
            ]
        );
        let body =
            |index: usize| serde_json::from_str::<serde_json::Value>(&calls[index].1).unwrap();
        let start = body(0);
        let shown = start["markdown_text"].as_str().unwrap().trim_end();
        assert_eq!(body(2)["ts"], "1700000000.000002");
        if command {
            assert_eq!(body(2)["text"], STOPPED_REPLY);
            assert_eq!(delivered.words, super::Words::Stopped { confirmed: 0 });
            assert_eq!(policy.shown_answer(), None);
            continue;
        }
        assert_eq!(body(2)["text"], format!("{shown}\n\n{STOPPED_REPLY}"));
        assert_eq!(
            delivered.words,
            super::Words::Stopped {
                confirmed: shown.len()
            }
        );
        assert_eq!(policy.shown_answer().as_deref(), Some(shown));
    }
}

#[tokio::test]
async fn an_unconfirmed_checklist_post_is_never_repeated_on_the_next_step() {
    use serde_json::json;
    let first = note_event("plan: Read | Compare", None).await;
    let next = note_event("plan: 2", None).await;
    for code in ["internal_error", "fatal_error"] {
        let (capture, _guard) = capture();
        let api = crate::tests::spawn_http_mock(move |path, _| {
            if path.ends_with("chat.postMessage") {
                return json!({"ok":false,"error":code});
            }
            json!({"ok":true})
        });
        let mut input = slack_input(&api.base);
        input.reply = ReplyTarget::Slack {
            channel: SLACK_CHANNEL.into(),
            thread_ts: None,
        };
        let (mut policy, sink) = ProgressPolicy::start(input);
        sink.emit(started());
        sink.emit(first.clone());
        crate::tests::wait_for_events(
            &capture,
            &[("primitive", "progress"), ("outcome", "error")],
            1,
        )
        .await;
        sink.emit(next.clone());
        crate::tests::step_clock(Duration::from_secs(4)).await;
        settle().await;
        policy.terminal(Terminal::Silent).await;
        let posts: Vec<_> = api
            .calls()
            .into_iter()
            .filter(|(path, _)| path.ends_with("chat.postMessage"))
            .collect();
        assert_eq!(posts.len(), 1);
        let body: serde_json::Value = serde_json::from_str(&posts[0].1).unwrap();
        assert_eq!(body["thread_ts"], SLACK_THREAD);
        assert_eq!(body["blocks"][0]["type"], "plan");
        assert_eq!(events_named(&capture, "gateway.progress.degraded").len(), 1);
    }
}

#[tokio::test]
async fn a_note_after_the_last_keep_alive_still_expires() {
    let note = note_event("still checking", Some(Duration::from_secs(10))).await;
    tokio::time::pause();
    let mut h = status_harness();
    h.sink.emit(started());
    settle().await;
    for _ in 0..10 {
        advance(Duration::from_secs(61)).await;
    }
    h.sink.emit(note);
    settle().await;
    assert_eq!(
        h.recorder.writes().last(),
        Some(&Call::StatusText("still checking (~10 s)…".into()))
    );
    advance(Duration::from_secs(21)).await;
    h.sink.emit(ProgressEvent::ModelStep { step: 2, of: 3 });
    settle().await;
    assert_eq!(h.recorder.writes().last(), Some(&Call::ClearStatusText));
    h.policy.terminal(Terminal::Silent).await;
}

#[tokio::test(start_paused = true)]
async fn dropping_a_pending_terminal_records_the_unobserved_delivery() {
    let (capture, _guard) = capture();
    let mut h = status_harness();
    h.sink.emit(started());
    settle().await;
    h.recorder.stall_reply.store(1, Ordering::Relaxed);
    tokio::select! {
        biased;
        _ = h.policy.terminal(Terminal::Answered(OutboundReply::text("answer"))) => panic!("reply is pending"),
        () = settle() => {}
    }
    drop(h.policy);
    advance(STALL).await;
    assert_eq!(h.recorder.writes(), [Call::Reply("answer".into())]);
    assert_eq!(
        events_named(&capture, "gateway.progress.terminal.unobserved").len(),
        1
    );
}

#[tokio::test]
async fn a_held_checklist_lands_before_the_answer_when_the_turn_ends() {
    use serde_json::{Value, json};
    let (capture, _guard) = capture();
    let posts = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&posts);
    let base = crate::tests::serve_http(move |path, _, body| {
        if path.ends_with("chat.postMessage") {
            let mut requests = recorded.lock();
            requests.push(serde_json::from_str::<Value>(body).unwrap());
            if requests.len() == 1 {
                return b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 10\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec();
            }
        }
        let answer =
            json!({"ok":true,"channel":SLACK_CHANNEL,"ts":"1700000000.000002"}).to_string();
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",
            answer.len()
        )
        .into_bytes()
    });
    let (mut policy, sink) = ProgressPolicy::start(slack_input(&base));
    sink.emit(started());
    sink.emit(note_event("plan: Read | Compare", None).await);
    crate::tests::wait_for_events(
        &capture,
        &[("primitive", "progress"), ("outcome", "error")],
        1,
    )
    .await;
    sink.emit(note_event("plan: 2", None).await);
    sink.emit(note_event("plan: done", None).await);
    let delivery = policy.terminal(Terminal::Answered(OutboundReply::text("answer")));
    let clock = async {
        settle().await;
        crate::tests::step_clock(Duration::from_secs(11)).await;
    };
    let (sent, ()) = tokio::join!(biased; delivery, clock);
    assert!(sent.accepted());
    let posts = posts.lock();
    assert_eq!(posts.len(), 3);
    assert_eq!(posts[1]["blocks"][0]["tasks"][1]["status"], "complete");
    assert_eq!(posts[2]["text"], "answer");
}
