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
    config::{
        IndicatorSurface, LivenessMode, LivenessSettings, ProgressSurface, ResolvedLiveness,
        TemplateOverrides, WorkingReaction,
    },
    progress::{
        KeepAlive, ProgressDetail, ProgressInputs, ProgressPolicy, Templates, Terminal,
        adapter::{EVENT_QUEUE, ProgressAdapter, QueuedEvent},
        cancel_label,
        policy::CALL_DEADLINE,
        text::{RenderState, TemplateField},
    },
    session::{
        FAILURE_REPLY, MODEL_DECLINED_REPLY, STOPPED_REPLY, SessionCancellation, WALL_CLOCK_REPLY,
    },
    transport::{
        CancelButton, CancelPress, ChatDriver, InboundReaction, LivenessTarget, MessageRef,
        NativeStatus, OutboundReply, ProgressLimits, ProgressMessage, ReplyTarget, Status,
        StatusText, StreamLimits, StreamedText, TextStream, TransportError, TypingLease,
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
    Finalize(String),
    Stream(String),
    StreamFinalize(String),
    StreamDiscard,
    Reply(String),
    SlackFinalize(Sent),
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
    refuse_progress: AtomicU32,
    refuse_status: AtomicU32,
    refuse_status_text: AtomicU32,
    refuse_reaction: AtomicU32,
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

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn texts(&self) -> Vec<String> {
        self.calls()
            .into_iter()
            .filter_map(|call| match call {
                Call::Post(text) | Call::Edit(text) | Call::Stream(text) => Some(text),
                _ => None,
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

    // Shorter than STALL so the call still lands inside CALL_DEADLINE instead of timing out.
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

#[derive(Clone, Copy, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "reshaped by the unit that next rewrites this"
)]
struct Offers {
    typing: bool,
    status: bool,
    status_text: bool,
    reaction: bool,
    progress: bool,
    stream: bool,
    cancel_button: bool,
    slack: bool,
}

impl Default for Offers {
    fn default() -> Self {
        Self {
            typing: true,
            status: true,
            status_text: false,
            reaction: true,
            progress: true,
            stream: false,
            cancel_button: false,
            slack: false,
        }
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
    async fn set(&self, _target: &LivenessTarget, present: bool) -> Result<(), TransportError> {
        self.recorder.held(&self.recorder.hold_reaction)?;
        self.recorder.push(Call::Reaction(present));
        self.recorder.stalled(&self.recorder.stall_reaction).await;
        if self.recorder.counted(&self.recorder.refuse_reaction) {
            return Err(refusal());
        }
        Ok(())
    }
}

#[async_trait]
impl CancelButton for Surfaces {
    async fn ack(&self, _press: &CancelPress) -> Result<(), TransportError> {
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
        _cancel: bool,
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
        _cancel: bool,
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

    async fn finalize(
        &self,
        _message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), TransportError> {
        if !self.slack {
            return self
                .recorder
                .finalize(Call::Finalize(reply.text.clone()))
                .await;
        }
        let refused = if !reply.images.is_empty() {
            Some("answer-has-attachments")
        } else if reply.text.chars().count() > SLACK_MAX_CHARS {
            Some("answer-too-long")
        } else {
            None
        };
        if let Some(code) = refused {
            return Err(TransportError::Service { code: code.into() });
        }
        self.recorder
            .finalize(Call::SlackFinalize(Sent::of(reply, None)))
            .await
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
        _cancel: bool,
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

    async fn discard(&self, _message: &MessageRef) -> Result<(), TransportError> {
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
        if !self.offers.slack {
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
            .typing
            .then_some(&self.surfaces as &dyn TypingLease)
    }

    fn status(&self) -> Option<&dyn NativeStatus> {
        self.offers
            .status
            .then_some(&self.surfaces as &dyn NativeStatus)
    }

    fn session_status_renewal(&self) -> Option<Duration> {
        self.offers
            .status_text
            .then_some(crate::transport::slack::SESSION_STATUS_RENEWAL)
    }

    fn status_text(&self) -> Option<&dyn StatusText> {
        self.offers
            .status_text
            .then_some(&self.surfaces as &dyn StatusText)
    }

    fn progress(&self) -> Option<&dyn ProgressMessage> {
        self.offers
            .progress
            .then_some(&self.surfaces as &dyn ProgressMessage)
    }

    fn stream(&self) -> Option<&dyn TextStream> {
        self.offers
            .stream
            .then_some(&self.surfaces as &dyn TextStream)
    }

    fn reaction(&self) -> Option<&dyn InboundReaction> {
        self.offers
            .reaction
            .then_some(&self.surfaces as &dyn InboundReaction)
    }

    fn cancel_button(&self) -> Option<&dyn CancelButton> {
        self.offers
            .cancel_button
            .then_some(&self.surfaces as &dyn CancelButton)
    }
}

fn templates() -> Templates {
    Templates::resolve(&TemplateOverrides::default()).0
}

fn liveness(stream: bool) -> Arc<ResolvedLiveness> {
    liveness_with(
        stream,
        KeepAlive {
            at: vec![Duration::from_secs(3_600)],
            every: Duration::from_secs(3_600),
            max: 10,
        },
    )
}

fn ticking() -> Arc<ResolvedLiveness> {
    liveness_with(false, KeepAlive::default())
}

fn additive(mut liveness: Arc<ResolvedLiveness>) -> Arc<ResolvedLiveness> {
    Arc::get_mut(&mut liveness)
        .expect("fresh fixture")
        .settings
        .working = crate::config::WorkingReaction::On;
    liveness
}

fn liveness_with(stream: bool, keep_alive: KeepAlive) -> Arc<ResolvedLiveness> {
    Arc::new(ResolvedLiveness {
        settings: LivenessSettings {
            mode: LivenessMode::Native,
            working: crate::config::WorkingReaction::Auto,
            progress: ProgressSurface::Message,
            stream,
            ..LivenessSettings::default()
        },
        keep_alive,
        templates: templates(),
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
            slack: offers.slack,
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
        keep_alive: liveness.keep_alive.clone(),
        liveness,
        cancellation,
        max_duration,
        visibility: crate::progress::Visibility::Normal,
        answer: crate::progress::AnswerPlace::Progress,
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
    let rendered = format!("event=\"{event}\"");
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
async fn a_note_masks_tool_events_until_the_next_model_turn() {
    let events = producer_events(
        "rendering the image",
        Some(Duration::from_secs(40)),
        Some("probe"),
    )
    .await;
    assert!(matches!(
        &events[..],
        [
            ProgressEvent::Note { .. },
            ProgressEvent::ToolStarted { .. },
            ProgressEvent::ToolFinished { .. }
        ]
    ));
    tokio::time::pause();
    let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
    harness.sink.emit(started());
    settle().await;
    for event in events {
        harness.sink.emit(event);
        settle().await;
        advance(Duration::from_secs(3)).await;
    }
    assert_eq!(
        harness.recorder.texts(),
        vec!["rendering the image (~40 s)…"; 3]
    );
    harness
        .sink
        .emit(ProgressEvent::ModelTurn { turn: 2, of: 8 });
    settle().await;
    assert_eq!(harness.recorder.texts().last().unwrap(), "Working on it…");
    harness.policy.terminal(Terminal::Silent).await;
}

#[tokio::test]
async fn a_later_note_replaces_the_line_and_steering_clears_it() {
    let first = note_event("plan: Read | Write", None).await;
    let second = note_event("second", None).await;
    tokio::time::pause();
    let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
    harness.sink.emit(started());
    harness.sink.emit(first);
    settle().await;
    harness.sink.emit(second);
    settle().await;
    assert_eq!(harness.recorder.texts(), ["plan: Read | Write…"]);
    advance(Duration::from_secs(4)).await;
    assert_eq!(harness.recorder.texts(), ["plan: Read | Write…", "second…"]);
    harness.sink.emit(ProgressEvent::Steered { turn: 1 });
    settle().await;
    advance(Duration::from_secs(4)).await;
    assert_eq!(harness.recorder.texts().last().unwrap(), "Working on it…");
    harness.policy.terminal(Terminal::Silent).await;
}

#[tokio::test]
async fn notes_expire_only_at_a_keep_alive_tick_without_counting_down() {
    let eta_note = note_event("rendering the image", Some(Duration::from_secs(10))).await;
    let plain_note = note_event("rendering the image", None).await;
    tokio::time::pause();
    for (note, ticks, live) in [
        (eta_note, vec![15, 45], "rendering the image (~10 s)…"),
        (plain_note, vec![15, 45, 105, 165], "rendering the image…"),
    ] {
        let mut harness = start(Offers::default(), ProgressDetail::Plain, ticking());
        harness.sink.emit(started());
        harness.sink.emit(note);
        settle().await;
        let mut previous = 0;
        for &tick in &ticks {
            advance(Duration::from_secs(tick - previous)).await;
            previous = tick;
            let expected = if Some(&tick) == ticks.last() {
                format!("Still working ({tick} s)…")
            } else {
                live.to_owned()
            };
            assert_eq!(harness.recorder.texts().last().unwrap(), &expected);
        }
        harness.policy.terminal(Terminal::Silent).await;
    }
}

#[tokio::test]
async fn a_dropped_invalidation_clears_the_live_note_and_rejects_queued_old_notes() {
    let live = note_event("live old note", None).await;
    let queued = note_event("queued old note", None).await;
    let fresh = note_event("new generation", None).await;
    tokio::time::pause();
    for invalidation in [
        ProgressEvent::ModelTurn { turn: 2, of: 8 },
        ProgressEvent::Steered { turn: 1 },
    ] {
        let (capture, _guard) = capture();
        let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
        harness.sink.emit(started());
        harness.sink.emit(live.clone());
        settle().await;
        assert_eq!(harness.recorder.texts(), ["live old note…"]);
        harness.sink.emit(queued.clone());
        for _ in 1..EVENT_QUEUE {
            harness.sink.emit(ProgressEvent::KeepAlive {
                elapsed: Duration::ZERO,
                count: 1,
            });
        }
        harness.sink.emit(invalidation);
        let drops = events_named(&capture, "gateway_progress_dropped");
        assert_eq!(drops.len(), 1);
        assert!(drops[0].contains("reason=\"full\""));
        settle().await;
        advance(Duration::from_secs(4)).await;
        assert_eq!(
            harness.recorder.texts(),
            ["live old note…", "Working on it…"]
        );
        harness.sink.emit(fresh.clone());
        settle().await;
        advance(Duration::from_secs(4)).await;
        assert_eq!(
            harness.recorder.texts(),
            ["live old note…", "Working on it…", "new generation…"]
        );
        harness.policy.terminal(Terminal::Silent).await;
    }
}

fn status_harness(keep_alive: KeepAlive) -> Harness {
    let mut config = liveness_with(false, keep_alive);
    let settings = &mut Arc::get_mut(&mut config).unwrap().settings;
    settings.progress = ProgressSurface::Auto;
    settings.status_text = true;
    start(
        Offers {
            status_text: true,
            ..Offers::default()
        },
        ProgressDetail::Plain,
        config,
    )
}

#[tokio::test]
async fn a_note_posts_without_switching_to_status_text_when_status_text_is_off() {
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    let mut config = ticking();
    Arc::get_mut(&mut config).unwrap().settings.progress = ProgressSurface::Auto;
    let mut harness = start(
        Offers {
            status_text: true,
            ..Offers::default()
        },
        ProgressDetail::Plain,
        config,
    );
    harness.sink.emit(started());
    harness.sink.emit(note);
    settle().await;
    assert_eq!(
        harness.recorder.calls(),
        [Call::Status(Status::Working), Call::Post("waiting…".into())],
    );
    harness.policy.terminal(Terminal::Silent).await;
}

#[tokio::test]
async fn status_text_keeps_working_and_the_latest_note_across_model_turns() {
    let first = note_event("rendering", Some(Duration::from_secs(40))).await;
    let later = note_event("uploading", None).await;
    tokio::time::pause();
    let mut harness = status_harness(KeepAlive::default());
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
        turn: 1,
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
        .emit(ProgressEvent::ModelTurn { turn: 2, of: 8 });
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
        let mut harness = status_harness(KeepAlive::default());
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
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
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
            _ => None,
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
    let mut harness = status_harness(KeepAlive::default());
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
async fn status_off_suppresses_native_writes_while_showing_a_note() {
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    let mut config = liveness_with(false, KeepAlive::default());
    let settings = &mut Arc::get_mut(&mut config).expect("fresh fixture").settings;
    settings.progress = ProgressSurface::Off;
    settings.status_text = true;
    settings.status = IndicatorSurface::Off;
    settings.typing = IndicatorSurface::Off;
    settings.working = WorkingReaction::Off;
    let mut harness = start(
        Offers {
            status_text: true,
            ..Offers::default()
        },
        ProgressDetail::Plain,
        config,
    );
    harness
        .recorder
        .refuse_status_text
        .store(2, Ordering::Relaxed);
    harness.sink.emit(started());
    harness.sink.emit(note);
    settle().await;
    advance(Duration::from_secs(16)).await;
    assert_eq!(
        harness.recorder.calls(),
        [
            Call::StatusText("waiting…".to_owned()),
            Call::StatusText("waiting…".to_owned()),
        ]
    );
    harness.policy.terminal(Terminal::Silent).await;
    assert!(
        harness
            .recorder
            .calls()
            .iter()
            .all(|call| !matches!(call, Call::Status(_)))
    );
}

#[tokio::test]
async fn failed_or_exhausted_note_updates_leave_native_working_alone() {
    let note = note_event("waiting", None).await;
    let (capture, _guard) = capture();
    tokio::time::pause();
    for (failures, keep_alive, quiet) in [
        (2, KeepAlive::default(), 31),
        (
            0,
            KeepAlive {
                max: 1,
                ..KeepAlive::default()
            },
            120,
        ),
    ] {
        let mut harness = status_harness(keep_alive);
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
        assert_eq!(harness.recorder.calls(), calls, "failures: {failures}");
        if failures > 0 {
            let degraded = events_named(&capture, "gateway_progress_degraded");
            assert_eq!(degraded.len(), 1);
            assert!(
                degraded[0].contains("primitive=\"status_text\"")
                    && degraded[0].contains("category=\"service\"")
            );
        } else {
            harness.sink.emit(note.clone());
            settle().await;
            assert_eq!(harness.recorder.calls().len(), calls.len() + 1);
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
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    let mut harness = status_harness(KeepAlive {
        at: vec![Duration::from_secs(600)],
        every: Duration::from_secs(600),
        max: 1,
    });
    harness.sink.emit(started());
    harness.sink.emit(note);
    settle().await;
    for turn in 1..60 {
        advance(Duration::from_secs(4)).await;
        harness
            .sink
            .emit(ProgressEvent::ModelTurn { turn, of: 100 });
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
            .all(|call| *call == Call::StatusText("waiting…".to_owned()))
    );
    harness
        .sink
        .emit(ProgressEvent::ModelTurn { turn: 60, of: 100 });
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
async fn abandoning_the_policy_deletes_its_progress_note_without_replying() {
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    let harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
    harness.sink.emit(started());
    harness.sink.emit(note);
    settle().await;
    assert_eq!(
        harness.recorder.writes(),
        [Call::Post("waiting…".to_owned())]
    );
    drop(harness.policy);
    settle().await;
    assert_eq!(
        harness.recorder.writes(),
        [Call::Post("waiting…".to_owned()), Call::Delete]
    );
}

#[tokio::test]
async fn abandoning_the_policy_clears_its_owned_status_text() {
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    let harness = status_harness(KeepAlive::default());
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

#[tokio::test]
async fn every_terminal_outcome_removes_or_replaces_the_note_surface() {
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    for (terminal, ending) in [
        (
            Terminal::Answered(OutboundReply::text("done")),
            vec![Call::Finalize("done".to_owned())],
        ),
        (
            Terminal::Failed(FAILURE_REPLY.to_owned()),
            vec![Call::Delete, Call::Reply(FAILURE_REPLY.to_owned())],
        ),
        (
            Terminal::Stopped(StopCause::Cancelled(CancelSource::Budget {
                limit: BudgetLimit::WallClock,
            })),
            vec![Call::Finalize(WALL_CLOCK_REPLY.to_owned())],
        ),
        (Terminal::Silent, vec![Call::Delete]),
    ] {
        let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
        harness.sink.emit(started());
        harness.sink.emit(note.clone());
        settle().await;
        harness.policy.terminal(terminal).await;
        let mut expected = vec![Call::Post("waiting…".to_owned())];
        expected.extend(ending);
        assert_eq!(harness.recorder.writes(), expected);
    }
}

#[tokio::test]
async fn note_placeholders_remain_literal_and_detailed_counters_still_append() {
    let note = note_event("rendering {elapsed_s}", None).await;
    tokio::time::pause();
    let mut harness = start(Offers::default(), ProgressDetail::Detailed, liveness(false));
    harness.sink.emit(started());
    harness
        .sink
        .emit(ProgressEvent::ModelTurn { turn: 1, of: 8 });
    harness.sink.emit(note);
    settle().await;
    assert_eq!(
        harness.recorder.texts(),
        ["rendering {elapsed_s}… · turn 1 of 8 · 0 of 0 calls · 0 s"]
    );
    harness.policy.terminal(Terminal::Silent).await;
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

fn answered_with_tool(turn: u32) -> ProgressEvent {
    ProgressEvent::Answered {
        turn,
        tool_calls: 1,
        duration: Duration::from_millis(400),
        first_delta: None,
    }
}

fn step_started() -> ProgressEvent {
    ProgressEvent::StepStarted {
        doing: None,
        command: None,
    }
}

fn finished() -> ProgressEvent {
    ProgressEvent::Finished {
        models: vec!["model-a".to_owned()],
        outcome: SessionOutcome::Answered,
        elapsed: Duration::from_millis(900),
        turns: 1,
        tool_calls: 1,
    }
}

#[tokio::test(start_paused = true)]
async fn retry_progress_ignores_stale_text_and_clears_on_first_output() {
    let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
    harness.sink.emit(started());
    harness.sink.emit(answered_with_tool(1));
    settle().await;
    harness
        .sink
        .emit(ProgressEvent::ModelTurn { turn: 2, of: 8 });
    harness.sink.emit(ProgressEvent::Retrying {
        deadline: tokio::time::Instant::now() + Duration::from_secs(80),
    });
    settle().await;
    assert_eq!(
        harness.recorder.writes(),
        [Call::Post("Working on it…".into())]
    );
    advance(Duration::from_secs(3)).await;
    harness.sink.emit(ProgressEvent::TextDelta {
        turn: 1,
        text: recorded_delta(),
        cumulative_chars: 1,
    });
    settle().await;
    advance(Duration::from_secs(15)).await;
    harness.sink.emit(ProgressEvent::RetryAnswered);
    settle().await;
    advance(Duration::from_secs(3)).await;
    advance(Duration::from_secs(15)).await;
    assert_eq!(harness.recorder.writes(), [
        Call::Post("Working on it…".into()),
        Call::Edit("The model provider is having trouble. Retrying, hang tight. Giving up in 77 seconds.".into()),
        Call::Edit("The model provider is having trouble. Retrying, hang tight. Giving up in 62 seconds.".into()),
        Call::Edit("Working on it…".into()),
    ]);
    harness.policy.terminal(Terminal::Silent).await;
}

#[tokio::test(start_paused = true)]
async fn retry_progress_uses_the_configured_surface_and_shorter_turn_deadline() {
    for status_text in [false, true] {
        let mut config = liveness(false);
        let settings = &mut Arc::get_mut(&mut config).unwrap().settings;
        settings.progress = ProgressSurface::Auto;
        settings.status_text = status_text;
        let mut harness = start_with(
            Offers {
                status_text: true,
                ..Offers::default()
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
            [if status_text {
                Call::StatusText(notice)
            } else {
                Call::Post(notice)
            }]
        );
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
async fn a_one_turn_answer_posts_no_progress_message() {
    let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
    harness.sink.emit(started());
    settle().await;
    harness
        .sink
        .emit(ProgressEvent::ModelTurn { turn: 1, of: 8 });
    harness.sink.emit(ProgressEvent::Answered {
        turn: 1,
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
        "a fast one-turn answer must not post a message the reply immediately obsoletes: {:?}",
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
        Offers {
            status: false,
            ..Offers::default()
        },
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
async fn the_ladder_runs_at_started_and_a_tool_call_posts_the_surface() {
    let mut harness = start(
        Offers::default(),
        ProgressDetail::Plain,
        additive(liveness(false)),
    );
    harness.sink.emit(started());
    settle().await;
    assert_eq!(
        harness.recorder.calls(),
        vec![
            Call::Reaction(true),
            Call::Typing,
            Call::Status(Status::Working)
        ],
        "additive reaction accompanies status and typing"
    );

    harness.sink.emit(answered_with_tool(1));
    settle().await;
    assert_eq!(
        harness.recorder.texts(),
        vec!["Working on it…".to_owned()],
        "a turn that drove a capability call posts the surface"
    );

    harness.policy.seal();
    let delivered = harness
        .policy
        .terminal(Terminal::Answered(OutboundReply::text("a picture")))
        .await;
    assert!(delivered.accepted());
    assert_eq!(
        harness.recorder.writes().last(),
        Some(&Call::Finalize("a picture".to_owned())),
        "the surface becomes the answer in place: {:?}",
        harness.recorder.calls()
    );
    assert_eq!(
        harness.recorder.posts.load(Ordering::Relaxed),
        1,
        "one MessageRef per session"
    );
}

#[tokio::test(start_paused = true)]
async fn the_first_delta_posts_the_surface_with_the_stream_off() {
    let harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
    harness.sink.emit(started());
    settle().await;

    let delta = recorded_delta();
    let mut whole = delta.clone();
    harness.sink.emit(ProgressEvent::TextDelta {
        turn: 1,
        text: delta.clone(),
        cumulative_chars: whole.as_str().chars().count(),
    });
    settle().await;
    assert_eq!(
        harness.recorder.texts(),
        vec!["Working on it…".to_owned()],
        "the first delta posts the working line, and the text itself stays off the surface: {:?}",
        harness.recorder.calls()
    );

    whole.push(&delta);
    harness.sink.emit(ProgressEvent::TextDelta {
        turn: 1,
        text: delta,
        cumulative_chars: whole.as_str().chars().count(),
    });
    advance(Duration::from_secs(5)).await;
    assert_eq!(
        harness.recorder.texts(),
        vec!["Working on it…".to_owned()],
        "later text does not edit a line that does not show it: {:?}",
        harness.recorder.calls()
    );
    assert_eq!(
        harness.recorder.posts.load(Ordering::Relaxed),
        1,
        "one MessageRef per session"
    );
}

#[tokio::test(start_paused = true)]
async fn edits_inside_the_interval_coalesce_to_the_latest_state() {
    let harness = start(Offers::default(), ProgressDetail::Detailed, liveness(false));
    harness.sink.emit(started());
    harness.sink.emit(answered_with_tool(1));
    settle().await;

    harness
        .sink
        .emit(ProgressEvent::ModelTurn { turn: 2, of: 8 });
    harness
        .sink
        .emit(ProgressEvent::ModelTurn { turn: 3, of: 8 });
    settle().await;
    assert_eq!(
        harness.recorder.texts().len(),
        1,
        "an edit inside the interval waits rather than queueing: {:?}",
        harness.recorder.texts()
    );

    advance(Duration::from_secs(3)).await;
    assert_eq!(
        harness.recorder.texts().last().map(String::as_str),
        Some("Working on it… · turn 3 of 8 · 0 of 0 calls · 3 s"),
        "the coalesced edit shows the newest state, not the one it skipped"
    );
}

#[tokio::test(start_paused = true)]
async fn keep_alive_ticks_at_fifteen_forty_five_then_every_sixty_seconds_up_to_ten() {
    let mut harness = start(Offers::default(), ProgressDetail::Plain, ticking());
    harness.sink.emit(started());
    settle().await;

    advance(Duration::from_secs(15)).await;
    advance(Duration::from_secs(30)).await;
    advance(Duration::from_secs(60)).await;
    advance(Duration::from_secs(60)).await;

    assert_eq!(
        harness.recorder.texts(),
        vec![
            "Still working (15 s)…".to_owned(),
            "Still working (45 s)…".to_owned(),
            "Still working (105 s)…".to_owned(),
            "Still working (165 s)…".to_owned(),
        ],
        "15, 45, then every 60 — and the elapsed seconds are the tick's own"
    );
    assert_eq!(
        harness.recorder.posts.load(Ordering::Relaxed),
        1,
        "a keep-alive is an edit of one message, never a second post"
    );

    for _ in 0..20 {
        advance(Duration::from_secs(60)).await;
    }
    assert_eq!(
        harness.recorder.texts().len(),
        10,
        "ten keep-alives is the bound: {:?}",
        harness.recorder.texts()
    );
    harness.policy.seal();
    let delivered = harness
        .policy
        .terminal(Terminal::Answered(OutboundReply::text("done")))
        .await;
    assert!(delivered.accepted());
    assert_eq!(
        harness.recorder.writes().last(),
        Some(&Call::Finalize("done".into()))
    );
}

#[tokio::test(start_paused = true)]
async fn the_edit_budget_stops_at_sixty_edits() {
    let harness = start_with(
        Offers::default(),
        ProgressDetail::Plain,
        liveness(false),
        Duration::ZERO,
        None,
    );
    harness.sink.emit(started());
    harness.sink.emit(answered_with_tool(1));
    settle().await;

    for turn in 0..200 {
        harness.sink.emit(ProgressEvent::ModelTurn { turn, of: 8 });
        settle().await;
    }

    assert_eq!(
        harness.recorder.texts().len(),
        60,
        "sixty renders, including the post that opened the surface"
    );
}

#[tokio::test(start_paused = true)]
async fn the_last_edit_can_clear_a_retry_notice() {
    let harness = start_with(
        Offers::default(),
        ProgressDetail::Plain,
        liveness(false),
        Duration::ZERO,
        None,
    );
    harness.sink.emit(started());
    harness.sink.emit(answered_with_tool(1));
    settle().await;
    for turn in 2..=58 {
        harness.sink.emit(ProgressEvent::ModelTurn { turn, of: 60 });
        settle().await;
    }
    harness.sink.emit(ProgressEvent::Retrying {
        deadline: tokio::time::Instant::now() + Duration::from_secs(80),
    });
    settle().await;
    advance(Duration::from_secs(15)).await;
    harness.sink.emit(ProgressEvent::RetryAnswered);
    settle().await;
    let writes = harness.recorder.writes();
    assert_eq!(writes.len(), 60);
    assert_eq!(
        writes[58],
        Call::Edit(
            "The model provider is having trouble. Retrying, hang tight. Giving up in 80 seconds."
                .into()
        )
    );
    assert_eq!(writes[59], Call::Edit("Working on it…".into()));
}

#[tokio::test(start_paused = true)]
async fn auto_selects_existing_indicators_and_only_falls_back_to_supported_messages() {
    for (name, status, typing, reaction, progress, expected) in [
        (
            "every-indicator",
            true,
            true,
            true,
            true,
            Some(Call::Status(Status::Working)),
        ),
        (
            "slack-agent",
            true,
            false,
            false,
            true,
            Some(Call::Status(Status::Working)),
        ),
        (
            "slack-classic",
            false,
            false,
            true,
            true,
            Some(Call::Reaction(true)),
        ),
        (
            "telegram-discord",
            false,
            true,
            true,
            true,
            Some(Call::Typing),
        ),
        ("whatsapp", false, true, false, false, Some(Call::Typing)),
        ("editable-only", false, false, false, true, None),
        ("reply-only", false, false, false, false, None),
    ] {
        let mut config = ticking();
        Arc::get_mut(&mut config)
            .expect("unshared fixture")
            .settings
            .progress = ProgressSurface::Auto;
        let mut harness = start(
            Offers {
                status,
                status_text: false,
                typing,
                reaction,
                progress,
                stream: false,
                cancel_button: false,
                slack: false,
            },
            ProgressDetail::Plain,
            config,
        );
        harness.sink.emit(started());
        settle().await;
        assert_eq!(
            harness.recorder.calls(),
            expected.clone().into_iter().collect::<Vec<_>>(),
            "{name}"
        );
        for turn in 1..=4 {
            harness.sink.emit(answered_with_tool(turn));
        }
        advance(Duration::from_secs(16)).await;
        let message_expected = expected.is_none() && progress;
        assert_eq!(
            !harness.recorder.texts().is_empty(),
            message_expected,
            "{name}"
        );
        assert!(
            harness
                .policy
                .terminal(Terminal::Answered(OutboundReply::text("done")))
                .await
                .accepted()
        );
        settle().await;
        assert_eq!(
            harness.recorder.writes().last(),
            Some(&if message_expected {
                Call::Finalize("done".to_owned())
            } else {
                Call::Reply("done".to_owned())
            }),
            "{name}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn answer_streaming_is_independent_of_progress_and_detail() {
    for (progress, detail) in [
        (ProgressSurface::Auto, ProgressDetail::Off),
        (ProgressSurface::Off, ProgressDetail::Off),
        (ProgressSurface::Message, ProgressDetail::Off),
        (ProgressSurface::Message, ProgressDetail::Plain),
    ] {
        let case = format!("{progress:?}/{detail:?}");
        let mut config = liveness(true);
        Arc::get_mut(&mut config)
            .expect("unshared fixture")
            .settings
            .progress = progress;
        let (capture, _guard) = capture();
        let mut harness = start(
            Offers {
                stream: true,
                ..Offers::default()
            },
            detail,
            config,
        );
        harness.sink.emit(started());
        harness.sink.emit(answered_with_tool(1));
        settle().await;
        assert!(harness.recorder.writes().is_empty(), "{case}");
        let text = recorded_delta().truncated(4);
        harness.sink.emit(ProgressEvent::TextDelta {
            turn: 1,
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
            turn: 1,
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
        let rendered = events_named(&capture, "gateway_progress_rendered");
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
async fn steering_clears_pending_text_and_restarts_the_same_numbered_turn() {
    let mut harness = start(
        Offers {
            stream: true,
            ..Offers::default()
        },
        ProgressDetail::Off,
        liveness(true),
    );
    harness.sink.emit(started());
    let text = recorded_delta();
    let delta = || ProgressEvent::TextDelta {
        turn: 1,
        cumulative_chars: text.as_str().chars().count(),
        text: text.clone(),
    };
    harness.sink.emit(delta());
    settle().await;
    harness.sink.emit(delta());
    settle().await;
    harness.sink.emit(ProgressEvent::Steered { turn: 1 });
    settle().await;
    advance(Duration::from_secs(2)).await;
    assert_eq!(
        harness.recorder.writes(),
        [Call::Stream(text.as_str().to_owned())]
    );
    harness
        .sink
        .emit(ProgressEvent::ModelTurn { turn: 1, of: 1 });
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
        Offers {
            stream: true,
            ..Offers::default()
        },
        ProgressDetail::Off,
        liveness(true),
    );
    harness.sink.emit(started());
    let text = recorded_delta();
    harness.sink.emit(ProgressEvent::TextDelta {
        turn: 1,
        cumulative_chars: text.as_str().chars().count(),
        text: text.clone(),
    });
    settle().await;
    harness.sink.emit(ProgressEvent::Steered { turn: 1 });
    assert!(!harness.policy.terminal(Terminal::Silent).await.accepted());
    assert_eq!(
        harness.recorder.writes(),
        [Call::Stream(text.as_str().to_owned())]
    );
}

#[tokio::test(start_paused = true)]
async fn auto_preserves_explicit_buttons_and_disabled_liveness() {
    for (mode, button, expect_message) in [
        (LivenessMode::Native, true, true),
        (LivenessMode::Off, false, false),
    ] {
        let mut config = liveness(false);
        let settings = &mut Arc::get_mut(&mut config)
            .expect("unshared fixture")
            .settings;
        settings.progress = ProgressSurface::Auto;
        settings.mode = mode;
        settings.cancel_button = button;
        let mut harness = start(
            Offers {
                cancel_button: button,
                ..Offers::default()
            },
            ProgressDetail::Plain,
            config,
        );
        harness.sink.emit(started());
        harness.sink.emit(answered_with_tool(1));
        settle().await;
        assert_eq!(!harness.recorder.texts().is_empty(), expect_message);
        if mode == LivenessMode::Off {
            assert!(harness.recorder.calls().is_empty());
        }
        assert!(
            harness
                .policy
                .terminal(Terminal::Answered(OutboundReply::text("done")))
                .await
                .accepted()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_past_the_surface_ceiling_is_cut_and_marked() {
    let offers = Offers {
        stream: true,
        ..Offers::default()
    };
    let harness = start(offers, ProgressDetail::Plain, liveness(true));
    harness.sink.emit(started());

    let delta = recorded_delta();
    let mut whole = ModelText::default();
    for _ in 0..2 {
        whole.push(&delta);
        harness.sink.emit(ProgressEvent::TextDelta {
            turn: 1,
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
async fn the_answer_moves_below_the_progress_post_only_when_a_steer_lands_after_it_began() {
    #[derive(Debug)]
    enum Steer {
        Never,
        BeforePost,
        AfterPost,
        DuringPost,
    }
    let finalized = || vec![Call::Finalize("done".to_owned())];
    let below = || vec![Call::Delete, Call::Reply("done".to_owned())];
    for (steer, tail) in [
        (Steer::Never, finalized()),
        (Steer::BeforePost, finalized()),
        (Steer::AfterPost, below()),
        (Steer::DuringPost, below()),
    ] {
        let mut harness = start(Offers::default(), ProgressDetail::Plain, liveness(false));
        match steer {
            Steer::BeforePost => harness.sink.emit(ProgressEvent::Steered { turn: 1 }),
            Steer::DuringPost => harness.recorder.slow_post.store(1, Ordering::Relaxed),
            Steer::Never | Steer::AfterPost => {}
        }
        harness.sink.emit(started());
        harness.sink.emit(answered_with_tool(1));
        settle().await;
        match steer {
            Steer::AfterPost => {
                assert_eq!(harness.recorder.writes().len(), 1);
                for _ in 0..EVENT_QUEUE {
                    harness.sink.emit(answered_with_tool(1));
                }
                harness.sink.emit(ProgressEvent::Steered { turn: 1 });
            }
            Steer::DuringPost => {
                harness.sink.emit(ProgressEvent::Steered { turn: 1 });
                advance(Duration::from_millis(500)).await;
            }
            Steer::Never | Steer::BeforePost => {}
        }
        assert!(
            harness
                .policy
                .terminal(Terminal::Answered(OutboundReply::text("done")))
                .await
                .accepted(),
            "{steer:?}"
        );
        let writes = harness.recorder.writes();
        assert!(matches!(writes[0], Call::Post(_)), "{steer:?}: {writes:?}");
        assert_eq!(&writes[1..], tail, "{steer:?}");
    }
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
                streamed.clone(),
                Call::StreamDiscard,
                reply.clone(),
            ],
        ),
    ] {
        let offers = if in_flight {
            Offers {
                stream: true,
                typing: false,
                status: false,
                reaction: false,
                ..Offers::default()
            }
        } else {
            Offers {
                stream: true,
                ..Offers::default()
            }
        };
        let mut harness = start(offers, ProgressDetail::Off, liveness(true));
        if in_flight {
            harness.recorder.slow_post.store(1, Ordering::Relaxed);
        }
        harness.sink.emit(started());
        let delta = || ProgressEvent::TextDelta {
            turn: 1,
            text: text.clone(),
            cumulative_chars: text.as_str().chars().count(),
        };
        harness.sink.emit(delta());
        settle().await;
        harness.sink.emit(ProgressEvent::Steered { turn: 1 });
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
        assert_eq!(writes[0], Call::Finalize("the answer".into()));
        if refused {
            assert_eq!(
                writes[1..],
                [Call::Delete, Call::Reply("the answer".into())]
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
    let (recorder, driver) = test_driver(Offers::default(), Duration::from_secs(3));
    let mut input = inputs(
        driver,
        ProgressDetail::Plain,
        liveness(false),
        SessionCancellation::new(),
        None,
    );
    input.target = Some(target);
    let (mut policy, sink) = ProgressPolicy::start(input);
    sink.emit(started());
    sink.emit(answered_with_tool(1));
    settle().await;
    if error.is_none() {
        recorder.stall_finalize.store(1, Ordering::Relaxed);
    }
    *recorder.finalize_error.lock() = error;
    let delivery = policy.terminal(terminal).await;
    let mut writes = recorder.writes();
    assert!(matches!(writes.remove(0), Call::Post(_)));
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
        let error = driver
            .progress()
            .unwrap()
            .finalize(&message, &answer())
            .await
            .unwrap_err();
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

async fn telegram_turn(
    edit: TelegramEdit,
    settings: Arc<ResolvedLiveness>,
    terminal: Terminal,
) -> (super::Delivery, Vec<Call>) {
    use crate::transport::ChatTransport as _;
    use tokio::io::AsyncWriteExt as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let stream = settings.settings.stream;
    let driver = crate::tests::telegram(&base).driver();
    let mut input = inputs(
        Arc::clone(&driver),
        ProgressDetail::Plain,
        settings,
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
    sink.emit(if stream {
        let text = recorded_delta();
        ProgressEvent::TextDelta {
            turn: 1,
            cumulative_chars: text.as_str().chars().count(),
            text,
        }
    } else {
        answered_with_tool(1)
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
    let expected = if stream {
        recorded_delta().as_str().to_owned()
    } else {
        "Working on it…".into()
    };
    assert_eq!(writes.remove(0), Call::Post(expected));
    (delivery, writes)
}

#[tokio::test]
async fn an_uncertain_telegram_final_edit_leaves_the_message_and_never_reposts_the_answer() {
    use TelegramEdit::{Disconnect, Reply, Withhold};
    for (edit, stream, causes) in [
        (Disconnect, false, &["request"][..]),
        (Withhold, true, &["deadline", "request"]),
        (Reply(200, "{"), true, &["malformed-response"]),
        (Reply(200, "{}"), false, &["response"]),
        (TelegramEdit::UnconfirmedWithDelay, false, &["service"]),
        (
            Reply(503, r#"{"ok":false,"error_code":503}"#),
            false,
            &["service"],
        ),
    ] {
        let (delivery, writes) = telegram_turn(
            edit,
            liveness(stream),
            Terminal::Answered(OutboundReply::text("finished")),
        )
        .await;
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
        let (delivery, writes) = telegram_turn(
            refusal,
            liveness(false),
            Terminal::Answered(OutboundReply::text("finished")),
        )
        .await;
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
        liveness(true),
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
        liveness(true),
        Terminal::Answered(OutboundReply::text("finished")),
    )
    .await;
    assert!(delivery.accepted());
    assert_eq!(writes, [Call::Edit("finished".into())]);
}

#[tokio::test]
async fn an_uncertain_telegram_stop_edit_still_sends_the_stopped_line() {
    let stop = Terminal::Stopped(StopCause::Cancelled(CancelSource::Operator));
    let (delivery, writes) = telegram_turn(TelegramEdit::Disconnect, liveness(false), stop).await;
    assert!(delivery.accepted());
    assert_eq!(
        writes,
        [
            Call::Edit(STOPPED_REPLY.into()),
            Call::Delete,
            Call::Reply(STOPPED_REPLY.into()),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_telegram_stop_edit_past_its_deadline_posts_the_stopped_line_without_deleting() {
    let stop = Terminal::Stopped(StopCause::Cancelled(CancelSource::Operator));
    let (delivery, writes) = failed_edit(telegram_target(), None, stop).await;
    assert!(delivery.accepted());
    assert_eq!(
        writes,
        [
            Call::Finalize(STOPPED_REPLY.into()),
            Call::Reply(STOPPED_REPLY.into())
        ]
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
                    Call::Finalize("the answer".into()),
                    Call::Reply("I may not have delivered my answer.".into()),
                ],
                "{target:?}: {cause}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn two_refusals_or_one_missed_creating_deadline_stop_the_surface_for_the_session() {
    for (refused, category) in [(true, "service"), (false, "deadline")] {
        let (capture, _guard) = capture();
        let harness = start_with(
            Offers::default(),
            ProgressDetail::Plain,
            liveness(false),
            Duration::ZERO,
            None,
        );
        harness.sink.emit(started());
        if refused {
            harness.recorder.refuse_progress.store(3, Ordering::Relaxed);
            for turn in 1..=3 {
                harness.sink.emit(answered_with_tool(turn));
                settle().await;
            }
            assert!(
                harness.recorder.texts().is_empty(),
                "two refusals trip the rung, so the third call is never made: {:?}",
                harness.recorder.calls()
            );
            assert_eq!(
                harness.recorder.refuse_progress.load(Ordering::Relaxed),
                1,
                "one injected refusal was left unspent, which is the call that was not attempted"
            );
        } else {
            harness.recorder.stall_progress.store(1, Ordering::Relaxed);
            harness.sink.emit(answered_with_tool(1));
            settle().await;
            advance(CALL_DEADLINE + Duration::from_secs(1)).await;
            harness.sink.emit(answered_with_tool(2));
            settle().await;
            assert_eq!(
                harness.recorder.post_attempts.load(Ordering::Relaxed),
                1,
                "a second trigger posted beside a message that may already exist: {:?}",
                harness.recorder.calls()
            );
        }
        let degraded = events_named(&capture, "gateway_progress_degraded");
        assert_eq!(degraded.len(), 1, "{category}: {degraded:?}");
        assert!(
            degraded[0].contains("primitive=\"progress\"")
                && degraded[0].contains(&format!("category=\"{category}\"")),
            "the record names the rung and the cause that stopped it: {degraded:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_progress_message_goes_on_after_a_pause_however_many_updates_it_held_back() {
    for held in [2, 61] {
        let harness = start_with(
            Offers::default(),
            ProgressDetail::Plain,
            liveness(false),
            Duration::ZERO,
            None,
        );
        harness.sink.emit(started());
        harness
            .recorder
            .hold_progress
            .store(held, Ordering::Relaxed);
        for turn in 1..=held {
            harness.sink.emit(answered_with_tool(turn));
            settle().await;
            assert_eq!(
                harness.recorder.hold_progress.load(Ordering::Relaxed),
                held - turn,
                "each update is tried once"
            );
        }
        assert!(harness.recorder.texts().is_empty(), "held: {held}");
        harness.sink.emit(answered_with_tool(held + 1));
        settle().await;
        let writes = harness.recorder.writes();
        assert!(
            matches!(&writes[..], [Call::Post(_)]),
            "held: {held}: {writes:?}"
        );
    }
}

#[tokio::test]
async fn the_status_text_goes_on_after_a_pause_held_back_two_updates() {
    let note = note_event("waiting", None).await;
    tokio::time::pause();
    let harness = status_harness(KeepAlive::default());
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
async fn a_held_back_update_between_two_refusals_neither_counts_nor_clears_the_first() {
    let (capture, _guard) = capture();
    let harness = start_with(
        Offers::default(),
        ProgressDetail::Plain,
        liveness(false),
        Duration::ZERO,
        None,
    );
    harness.sink.emit(started());
    let recorder = &harness.recorder;
    for (turn, answer, degraded) in [
        (1, &recorder.refuse_progress, 0),
        (2, &recorder.hold_progress, 0),
        (3, &recorder.refuse_progress, 1),
    ] {
        answer.store(1, Ordering::Relaxed);
        harness.sink.emit(answered_with_tool(turn));
        settle().await;
        assert_eq!(answer.load(Ordering::Relaxed), 0, "turn {turn} was tried");
        assert_eq!(
            events_named(&capture, "gateway_progress_degraded").len(),
            degraded,
            "turn {turn}"
        );
    }
    harness.sink.emit(answered_with_tool(4));
    settle().await;
    assert!(recorder.texts().is_empty(), "{:?}", recorder.calls());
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
        let degraded = events_named(&capture, "gateway_progress_degraded");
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
    let offers = Offers {
        stream: true,
        ..Offers::default()
    };
    let mut harness = start(offers, ProgressDetail::Plain, liveness(true));
    harness.sink.emit(started());
    let delta = recorded_delta();
    harness.sink.emit(ProgressEvent::TextDelta {
        turn: 1,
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
            .filter(|call| matches!(call, Call::Finalize(_)))
            .collect::<Vec<_>>(),
        vec![&Call::Finalize(STOPPED_REPLY.to_owned())],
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
            .filter(|call| matches!(call, Call::Finalize(_) | Call::Reply(_)))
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
            .any(|call| matches!(call, Call::Finalize(_) | Call::Reply(_))),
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
            .filter(|call| matches!(call, Call::Finalize(_) | Call::Reply(_)))
            .collect::<Vec<_>>(),
        vec![Call::Finalize(ANSWER.to_owned())],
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
        Offers::default(),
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
            .filter(|call| matches!(call, Call::Finalize(_) | Call::Reply(_)))
            .collect::<Vec<_>>(),
        vec![Call::Reply(ANSWER.to_owned())],
        "the answer is the only terminal write: {:?}",
        harness.recorder.calls()
    );
}

#[tokio::test(start_paused = true)]
async fn detail_off_renders_typing_status_and_reaction_and_nothing_else() {
    let harness = start(Offers::default(), ProgressDetail::Off, additive(ticking()));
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
fn a_tool_line_appends_counters_only_when_detailed_and_shortens_a_long_word() {
    let templates = templates();
    let mut state = RenderState {
        turn: 2,
        of: 8,
        calls: 3,
        calls_max: 16,
        elapsed: Duration::from_secs(41),
        word: None,
        note: None,
    };
    state.set_word("gpt-image");
    let mut long = RenderState::default();
    long.set_word(&"x".repeat(100));
    for (detail, state, expected) in [
        (
            ProgressDetail::Plain,
            &state,
            "Running gpt-image…".to_owned(),
        ),
        (
            ProgressDetail::Detailed,
            &state,
            "Running gpt-image… · turn 2 of 8 · 3 of 16 calls · 41 s".to_owned(),
        ),
        (
            ProgressDetail::Plain,
            &long,
            format!("Running {}……", "x".repeat(32)),
        ),
    ] {
        assert_eq!(
            templates.tool(detail, state).as_str(),
            expected,
            "{detail:?}"
        );
    }
}

#[test]
fn every_unrenderable_template_placeholder_is_reported_together() {
    let overrides = TemplateOverrides {
        working: Some("Busy with {word}".to_owned()),
        tool: Some("Running {word} for {someone} {note}".to_owned()),
        keep_alive: Some("{note} {eta_s}".to_owned()),
        note: Some("{word} {eta_s}".to_owned()),
        note_eta: Some("{word}".to_owned()),
        stopped: Some("Stopped after {elapsed_s} s".to_owned()),
        failed: Some("Failed on turn {turn}".to_owned()),
    };
    let (_, problems) = Templates::resolve(&overrides);
    let reported: Vec<(TemplateField, String)> = problems
        .into_iter()
        .map(|problem| (problem.field, problem.placeholder))
        .collect();
    assert_eq!(
        reported,
        vec![
            (TemplateField::Working, "word".to_owned()),
            (TemplateField::Tool, "someone".to_owned()),
            (TemplateField::Tool, "note".to_owned()),
            (TemplateField::KeepAlive, "note".to_owned()),
            (TemplateField::KeepAlive, "eta_s".to_owned()),
            (TemplateField::Note, "word".to_owned()),
            (TemplateField::Note, "eta_s".to_owned()),
            (TemplateField::NoteEta, "word".to_owned()),
            (TemplateField::Stopped, "elapsed_s".to_owned()),
            (TemplateField::Failed, "turn".to_owned()),
        ],
        "every mistake is reported in one pass"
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
            turns: 1,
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
    super::adapter::record(&finished());
    super::adapter::record(&started());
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
            turn: 1,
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
            assert_eq!(recorder.texts(), ["Running probe…"]);
        } else {
            // Tokio's timer wheel rounds a non-aligned start up to the next millisecond.
            advance(Duration::from_millis(1_001)).await;
            assert_eq!(recorder.texts(), ["Working on it…"]);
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
            Some(&Call::Finalize("Couldn't finish.".into()))
        );
        assert_eq!(recorder.posts.load(Ordering::Relaxed), 1);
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
        assert_eq!(recorder.texts(), ["Working on it…"]);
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
        let expected = if stop {
            Call::Finalize(STOPPED_REPLY.into())
        } else {
            Call::Delete
        };
        assert_eq!(recorder.writes().last(), Some(&expected));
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
    assert_eq!(recorder.texts(), ["Working on it…"]);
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
        Some(&Call::Finalize(STOPPED_REPLY.into()))
    );
    assert_eq!(recorder.posts.load(Ordering::Relaxed), 1);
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
            Offers {
                status_text: true,
                typing: false,
                ..Offers::default()
            },
            Duration::from_secs(3),
        );
        let mut input = inputs(
            driver,
            ProgressDetail::Plain,
            ticking(),
            SessionCancellation::new(),
            None,
        );
        input.visibility = visibility;
        input.keep_alive.max = 1;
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
        sink.emit(ProgressEvent::ModelTurn { turn: 2, of: 8 });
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
        Offers {
            status_text: true,
            typing: false,
            ..Offers::default()
        },
        ProgressDetail::Plain,
        ticking(),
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
        Call::Post(
            "The model provider is having trouble. Retrying, hang tight. Giving up in 60 seconds."
                .into(),
        ),
        Call::Delete,
    ];
    assert_eq!(harness.recorder.calls(), expected);
    harness.sink.emit(note);
    settle().await;
    harness.sink.emit(ProgressEvent::Steered { turn: 1 });
    settle().await;
    expected.extend([Call::Post("checking dates…".into()), Call::Delete]);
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
            Offers {
                status_text: true,
                typing: false,
                reaction: false,
                ..Offers::default()
            },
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
        Offers {
            status_text: true,
            typing: false,
            ..Offers::default()
        },
        ProgressDetail::Plain,
        ticking(),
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
        .emit(ProgressEvent::ModelTurn { turn: 2, of: 8 });
    settle().await;
    advance(Duration::from_secs(4)).await;
    advance(Duration::from_secs(130)).await;
    let calls = harness.recorder.calls();
    assert_eq!(calls[1], Call::Post("checking dates (~120 s)…".into()));
    assert!(
        calls[2..]
            .iter()
            .all(|call| *call == Call::Edit("checking dates (~120 s)…".into()))
    );
    harness
        .policy
        .terminal(Terminal::Answered(OutboundReply::text("done")))
        .await;
    assert_eq!(
        &harness.recorder.calls()[calls.len()..],
        [Call::Finalize("done".into()), Call::Status(Status::Idle)]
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
            let (recorder, driver) = test_driver(Offers::default(), Duration::from_millis(20));
            let mut input = inputs(
                driver,
                ProgressDetail::Plain,
                ticking(),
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
                assert_eq!(recorder.calls(), [Call::Post("checking sources…".into())]);
                advance(Duration::from_millis(21)).await;
                sink.emit(next.clone());
                settle().await;
                assert_eq!(
                    recorder.writes().last(),
                    Some(&Call::Edit("checking dates…".into()))
                );
                let delivered = policy
                    .terminal(Terminal::Answered(OutboundReply::text("done")))
                    .await;
                assert!(delivered.accepted());
                assert_eq!(
                    recorder.writes().last(),
                    Some(&Call::Finalize("done".into()))
                );
                assert_eq!(recorder.posts.load(Ordering::Relaxed), 1);
            } else {
                assert!(!policy.terminal(Terminal::Silent).await.accepted());
                assert!(recorder.calls().is_empty(), "declining is quiet");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn every_cumulative_copy_goes_through_one_counted_site_once_per_render_and_terminal() {
    let offers = Offers {
        stream: true,
        ..Offers::default()
    };
    let mut harness = start(offers, ProgressDetail::Plain, liveness(true));
    harness.sink.emit(started());
    let byte = recorded_delta().truncated(1);
    assert_eq!(byte.len(), 1, "the fixture has to be one byte per delta");
    super::policy::CUMULATIVE_COPIES.with(|copies| copies.set(0));
    let mut whole = ModelText::default();
    let mut expected = Vec::new();
    for delta in 1..=8192 {
        whole.push(&byte);
        harness.sink.emit(ProgressEvent::TextDelta {
            turn: 1,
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
        super::policy::CUMULATIVE_COPIES.with(std::cell::Cell::get),
        expected.len() + 1,
        "8,192 observed deltas copy the cumulative text once per render and once at the terminal"
    );
}

#[test]
fn stopped_turns_use_the_failure_template_only_for_causes_without_a_fixed_reply() {
    use dekopon_model::error::{
        AuthError, InferenceError, ProtocolFailure, ProviderFailure, RateLimitError, RequestError,
        TransportFailure,
    };
    use dekopon_model_token_governor::{MeterKind, Refusal, Retry, Tokens};

    let overrides = TemplateOverrides {
        failed: Some("Custom failure.".to_owned()),
        ..TemplateOverrides::default()
    };
    let custom = Templates::resolve(&overrides).0;
    let defaults = templates();
    let mut declined = ProviderFailure::new(400, "blocked");
    declined.code = Some("content_filter".to_owned());
    for error in [
        InferenceError::InvalidRequest(RequestError::EmptyModel),
        InferenceError::Provider(ProviderFailure::new(400, "bad request")),
        InferenceError::Transport(TransportFailure::Body(
            std::io::ErrorKind::UnexpectedEof.into(),
        )),
        InferenceError::Protocol(ProtocolFailure::NoChoices),
        InferenceError::Attachment(dekopon_model::asset::BlobError::Unknown),
        InferenceError::Cancelled,
        InferenceError::OverBudget(Refusal {
            agent: "reviewer".parse().unwrap(),
            meter: MeterKind::Credit,
            limit: Tokens(10),
            remaining: 0,
            requested: Tokens(11),
            retry: Retry::Never,
        }),
    ] {
        let cause = StopCause::model(&error);
        assert_eq!(cause.line(&defaults), FAILURE_REPLY);
        assert_eq!(cause.line(&custom), "Custom failure.");
    }
    for (cause, expected) in [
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
        assert_eq!(cause.line(&defaults), expected);
        assert_eq!(cause.line(&custom), expected);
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
    let offers = Offers {
        slack: true,
        ..Offers::default()
    };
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

fn image_answer(text: &str, images: usize) -> OutboundReply {
    let png = b"\x89PNG\r\n\x1a\nslack fidelity sentinel";
    OutboundReply::with_images(
        text,
        (0..images)
            .map(|_| dekopon_agent::attachment::GeneratedImage::from_png(png.to_vec()).unwrap())
            .collect(),
    )
    .with_footer(Some(answer_footer()))
}

fn answer_footer() -> crate::progress::Footer {
    crate::progress::Footer::new(&["model-a".to_owned()], 1, Duration::from_secs(2))
}

fn finalized_text(text: &str) -> Call {
    Call::SlackFinalize(Sent {
        text: text.to_owned(),
        footer: Some(answer_footer().line().to_owned()),
        ..Sent::default()
    })
}

fn images_in_thread(images: usize) -> Call {
    Call::SlackReply(Sent {
        images,
        thread_ts: Some(SLACK_THREAD.to_owned()),
        ..Sent::default()
    })
}

#[tokio::test(start_paused = true)]
async fn an_image_answer_becomes_its_progress_post_and_threads_the_images_under_it() {
    let (mut policy, sink, recorder) = start_slack();
    sink.emit(started());
    sink.emit(answered_with_tool(1));
    settle().await;

    let delivered = policy
        .terminal(Terminal::Answered(image_answer("done", 1)))
        .await;

    assert!(delivered.accepted());
    let writes = recorder.writes();
    assert!(matches!(writes[0], Call::Post(_)), "{writes:?}");
    assert_eq!(writes[1..], [finalized_text("done"), images_in_thread(1)]);
    assert_eq!(policy.accepted_text().as_deref(), Some("done"));
}

#[tokio::test(start_paused = true)]
async fn an_image_answer_moves_below_a_steer_or_past_the_post_limit_as_before() {
    let long = "x".repeat(SLACK_MAX_CHARS + 1);
    for (steered, text) in [(true, "done"), (false, long.as_str())] {
        let (mut policy, sink, recorder) = start_slack();
        sink.emit(started());
        sink.emit(answered_with_tool(1));
        settle().await;
        if steered {
            for _ in 0..EVENT_QUEUE {
                sink.emit(answered_with_tool(1));
            }
            sink.emit(ProgressEvent::Steered { turn: 1 });
        }

        let delivered = policy
            .terminal(Terminal::Answered(image_answer(text, 1)))
            .await;

        assert!(delivered.accepted());
        let below = Call::SlackReply(Sent {
            text: text.to_owned(),
            footer: Some(answer_footer().line().to_owned()),
            images: 1,
            thread_ts: None,
        });
        let writes = recorder.writes();
        assert!(matches!(writes[0], Call::Post(_)), "{writes:?}");
        assert_eq!(writes[1..], [Call::Delete, below], "steered: {steered}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_image_answer_whose_edit_is_refused_keeps_its_images_and_a_late_or_lost_one_is_not_posted_again()
 {
    for case in ["refused", "late", "lost"] {
        let (mut policy, sink, recorder) = start_slack();
        sink.emit(started());
        sink.emit(answered_with_tool(1));
        settle().await;
        match case {
            "refused" => *recorder.finalize_error.lock() = Some(refusal()),
            "late" => recorder.stall_finalize.store(1, Ordering::Relaxed),
            _ => *recorder.finalize_error.lock() = Some(TransportError::Response),
        }

        let delivered = policy
            .terminal(Terminal::Answered(image_answer("done", 1)))
            .await;

        assert_eq!(delivered.accepted(), case == "refused", "{case}");
        let tail = if case == "refused" {
            vec![
                Call::Delete,
                Call::SlackReply(Sent {
                    text: "done".to_owned(),
                    footer: Some(answer_footer().line().to_owned()),
                    images: 1,
                    thread_ts: None,
                }),
            ]
        } else {
            let crate::progress::Words::Lost { answer, .. } = &delivered.words else {
                panic!("{case}: {delivered:?}");
            };
            assert_eq!(
                answer.fate,
                crate::transport::PostFate::Unconfirmed,
                "{case}"
            );
            vec![Call::SlackReply(Sent {
                text: "I may not have delivered my answer.".to_owned(),
                footer: None,
                images: 0,
                thread_ts: None,
            })]
        };
        let writes = recorder.writes();
        assert!(matches!(writes[0], Call::Post(_)), "{writes:?}");
        assert_eq!(writes[1], finalized_text("done"), "{case}");
        assert_eq!(writes[2..], tail, "{case}");
    }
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

#[tokio::test(start_paused = true)]
async fn a_failed_image_upload_under_a_finalized_answer_reports_the_missing_images() {
    for (reported, missing) in [(Some(1), vec![1]), (None, vec![0, 1])] {
        let (mut policy, sink, recorder) = start_slack();
        sink.emit(started());
        sink.emit(answered_with_tool(1));
        settle().await;
        *recorder.reported_missing.lock() = reported;
        if reported.is_none() {
            *recorder.refuse_reply.lock() = Some(TransportError::Service {
                code: "internal_error".into(),
            });
        }

        let delivered = policy
            .terminal(Terminal::Answered(image_answer("done", 2)))
            .await;

        assert!(delivered.accepted());
        assert_eq!(
            delivered
                .files
                .iter()
                .enumerate()
                .filter_map(
                    |(i, file)| (*file == dekopon_agent::attachment::Attempt::Refused).then_some(i)
                )
                .collect::<Vec<_>>(),
            missing
        );
        let mut expected = vec![finalized_text("done"), images_in_thread(2)];
        if reported.is_none() {
            expected.push(Call::SlackReply(Sent {
                text: "Not attached: asset-1.png, asset-2.png".to_owned(),
                thread_ts: Some(SLACK_THREAD.to_owned()),
                ..Sent::default()
            }));
        }
        assert_eq!(recorder.writes()[1..], expected);
        assert_eq!(policy.accepted_text().as_deref(), Some("done"));
    }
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
            .filter(|record| record.field("event") == Some("footer_template_failed"))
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
    helper.tally.call(Succeeded(priced(0.09)), untimed());
    let _nested = helper.tally.helper();
    drop(helper);
    adapter.emit(finished());
    assert_eq!(
        adapter.take_footer().unwrap().line(),
        "$0.09+, subagents $0.09+"
    );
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
    adapter.emit(ProgressEvent::ModelTurn { turn: 2, of: 9 });
    adapter.helper_model(Duration::from_secs(10));
    attempt(Some(0), 1000, AttemptOutcome::Succeeded(None), None).await;
    adapter.emit(finished());
    assert_eq!(
        adapter.take_footer().unwrap().line(),
        "1.2 7.8 12.5 2.5 7.0 17.2 ? ?"
    );
}
