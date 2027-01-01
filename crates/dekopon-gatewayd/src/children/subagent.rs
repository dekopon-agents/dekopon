use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};

use dekopon_agent::{
    arrival::{Lands, Shown},
    prompt::{ArrivalSource, CancellationProbe, Handoff, Seal},
    receipt::{ReadReceipt, Sent},
};
use dekopon_concurrency::Mutex;
use dekopon_process::{CancelHandle, CancelSignal, SubagentDetails, SubagentSummary};
use tokio::sync::watch;

use super::{HelperId, LAST_CALL};
use crate::progress::HelperProgress;
use crate::session::{MAILBOX_CAPACITY, MAX_INTERRUPTS};

#[derive(PartialEq)]
pub(super) enum CancelledBy {
    Stop,
    Deadline,
    Store,
}

enum State {
    Open { waiting: Vec<Shown>, interrupts: u8 },
    LastCall,
    Sealed(Vec<Shown>),
    Stopped(Vec<Shown>, CancelledBy),
}

impl State {
    fn pending(&mut self) -> Vec<Shown> {
        match self {
            Self::Open { waiting, .. } => std::mem::take(waiting),
            Self::Sealed(_) | Self::Stopped(..) | Self::LastCall => Vec::new(),
        }
    }
}

pub(crate) enum Refused {
    Full,
    Finished,
}

pub(crate) struct Subagent {
    pub(super) notes: Arc<Mutex<dekopon_agent::prompt::ScriptNotes>>,
    pub(super) started: std::sync::OnceLock<super::report::Started>,
    pub(crate) id: HelperId,
    pub(crate) task: Arc<str>,
    pub(super) durable: Option<super::Histories>,
    pub(super) log: Mutex<super::pickup::LiveLog>,
    pub(crate) note: Arc<Mutex<SubagentSummary>>,
    cutoff: Instant,
    budget: Duration,
    span: tracing::Span,
    state: Mutex<State>,
    interrupt: watch::Sender<bool>,
    answers: AtomicU32,
    stop: CancelHandle,
    end: CancelHandle,
    ended: CancelSignal,
}

pub(super) struct Running {
    pub(super) files: dekopon_process::JobArtifacts,
    pub(super) child: Arc<Subagent>,
    pub(super) signal: CancelSignal,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.child
            .cancel_with(CancelledBy::Stop, HelperProgress::Ended);
    }
}

impl Subagent {
    #[cfg(test)]
    pub(super) fn start(model: &str, cutoff: Instant, budget: Duration) -> Running {
        Self::launch(HelperId(7), model, "check", cutoff, budget, None)
    }

    pub(super) fn launch(
        id: HelperId,
        model: &str,
        task: &str,
        cutoff: Instant,
        budget: Duration,
        durable: Option<super::Histories>,
    ) -> Running {
        let (stop, signal) = CancelSignal::pair();
        let (end, ended) = CancelSignal::pair();
        Running {
            files: Default::default(),
            child: Arc::new(Self {
                id,
                started: Default::default(),
                notes: Arc::new(Mutex::new("child.notes", Default::default())),
                task: crate::gateway::stop::task_head(task),
                durable,
                log: Mutex::new("subagent.log", Default::default()),
                note: Arc::new(Mutex::new(
                    "subagent.result",
                    SubagentSummary {
                        run: 0,
                        one_shot: None,
                        report: None,
                        details: SubagentDetails {
                            id: id.to_string(),
                            model: model.to_owned(),
                            task: task.trim_start().chars().take(40).collect(),
                            remaining: None,
                            unread: 0,
                            unavailable: None,
                        },
                    },
                )),
                cutoff,
                budget,
                span: tracing::Span::current(),
                state: Mutex::new(
                    "subagent.state",
                    State::Open {
                        waiting: Vec::new(),
                        interrupts: 0,
                    },
                ),
                interrupt: watch::channel(false).0,
                answers: AtomicU32::new(0),
                stop,
                end,
                ended,
            }),
            signal,
        }
    }

    pub(crate) fn ended(&self) -> CancelSignal {
        self.ended.clone()
    }

    pub(crate) fn answered(&self) {
        self.answers.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn answers(&self) -> u32 {
        self.answers.load(Ordering::Acquire)
    }

    pub(super) fn model_watch(&self) -> watch::Receiver<bool> {
        self.interrupt.subscribe()
    }

    pub(crate) fn remaining(&self, now: Instant) -> Option<Duration> {
        match &*self.state.lock() {
            State::Open { .. } | State::LastCall => {
                Some(self.cutoff.saturating_duration_since(now))
            }
            State::Sealed(_) | State::Stopped(..) => None,
        }
    }

    pub(super) fn timed_out(&self) -> bool {
        self.cancelled_by(CancelledBy::Deadline)
    }

    pub(super) fn cancelled_by(&self, cause: CancelledBy) -> bool {
        match &*self.state.lock() {
            State::Stopped(_, by) => *by == cause,
            State::Open { .. } | State::LastCall | State::Sealed(_) => false,
        }
    }

    fn past_limit(&self, now: Instant) -> Option<Duration> {
        let last_call = LAST_CALL.min(self.budget / 4);
        (self.cutoff.saturating_duration_since(now) < last_call).then_some(self.budget)
    }

    pub(crate) fn arrive(
        &self,
        lands: &Lands,
        text: &Shown,
        sent: Option<&Sent>,
    ) -> Result<(), Refused> {
        let accept = || self.enqueue(lands, text, sent, || {});
        match &self.durable {
            Some(histories) => histories.receive(self, text, |_| accept()),
            None => accept(),
        }
    }

    pub(super) fn checkpoint(&self, step: dekopon_agent::prompt::HelperStep<'_>) {
        if let Some(histories) = &self.durable {
            histories.checkpoint(self, step);
        }
    }

    pub(super) fn waiting(&self) -> Vec<Shown> {
        match &*self.state.lock() {
            State::Open { waiting, .. } | State::Sealed(waiting) | State::Stopped(waiting, _) => {
                waiting.clone()
            }
            State::LastCall => Vec::new(),
        }
    }

    pub(super) fn enqueue(
        &self,
        lands: &Lands,
        text: &Shown,
        sent: Option<&Sent>,
        accept: impl FnOnce(),
    ) -> Result<(), Refused> {
        let mut state = self.state.lock();
        let (waiting, interrupts) = match &mut *state {
            State::Open {
                waiting,
                interrupts,
            } => (waiting, interrupts),
            State::LastCall | State::Sealed(_) | State::Stopped(..) => {
                return Err(Refused::Finished);
            }
        };
        if waiting.len() >= MAILBOX_CAPACITY {
            return Err(Refused::Full);
        }
        accept();
        let receipt = sent.map(|sent| ReadReceipt::accepted(sent.clone(), &self.span));
        waiting.push(text.clone().with_receipt(receipt));
        self.note.lock().details.unread = waiting.len();
        if matches!(lands, Lands::Interrupt(_)) && *interrupts < MAX_INTERRUPTS {
            *interrupts += 1;
            self.interrupt.send_replace(true);
        }
        Ok(())
    }

    pub(super) fn unread(&self) -> Vec<Shown> {
        match &mut *self.state.lock() {
            State::Sealed(messages) | State::Stopped(messages, _) => std::mem::take(messages),
            State::Open { .. } | State::LastCall => Vec::new(),
        }
    }

    pub(crate) fn stop(&self) -> bool {
        self.cancel(CancelledBy::Stop)
    }

    pub(super) fn cancel(&self, cause: CancelledBy) -> bool {
        self.cancel_with(cause, HelperProgress::Unfinished)
    }

    fn cancel_with(&self, cause: CancelledBy, outcome: HelperProgress) -> bool {
        let mut state = self.state.lock();
        match *state {
            State::Open { .. } | State::LastCall => {
                *state = State::Stopped(state.pending(), cause);
                if let Some(started) = self.started.get() {
                    started.progress(outcome);
                }
                self.stop.cancel();
                self.end.cancel();
                self.interrupt.send_replace(true);
                true
            }
            State::Stopped(..) | State::Sealed(_) => false,
        }
    }

    fn drain(&self, waiting: &mut Vec<Shown>) -> Vec<Shown> {
        self.interrupt.send_replace(false);
        self.note.lock().details.unread = 0;
        std::mem::take(waiting)
    }

    fn close(&self, state: &mut State) -> Seal {
        let leftover = match state {
            State::Open { waiting, .. } => waiting.len(),
            State::LastCall => 0,
            State::Sealed(_) => return Seal::Sealed { leftover: 0 },
            State::Stopped(..) => return Seal::Stopped,
        };
        *state = State::Sealed(state.pending());
        self.end.cancel();
        Seal::Sealed { leftover }
    }
}

impl ArrivalSource for Subagent {
    fn take(&self) -> Vec<Shown> {
        match &mut *self.state.lock() {
            State::Open { waiting, .. } => self.drain(waiting),
            State::LastCall | State::Sealed(_) | State::Stopped(..) => Vec::new(),
        }
    }

    fn seal_or_take(&self) -> Handoff {
        let mut state = self.state.lock();
        match &mut *state {
            State::Open { waiting, .. } if !waiting.is_empty() => {
                Handoff::Steers(self.drain(waiting))
            }
            State::Open { .. } | State::LastCall | State::Sealed(_) | State::Stopped(..) => {
                Handoff::Sealed(self.close(&mut state))
            }
        }
    }

    fn begin_last_call(&self) -> Vec<Shown> {
        let mut state = self.state.lock();
        match &mut *state {
            State::Open { waiting, .. } => {
                let accepted = self.drain(waiting);
                *state = State::LastCall;
                self.end.cancel();
                accepted
            }
            State::LastCall | State::Sealed(_) | State::Stopped(..) => Vec::new(),
        }
    }

    fn seal(&self) -> Seal {
        self.close(&mut self.state.lock())
    }
}

impl CancellationProbe for Subagent {
    fn is_cancelled(&self) -> bool {
        match *self.state.lock() {
            State::Stopped(..) => true,
            State::Open { .. } | State::LastCall | State::Sealed(_) => false,
        }
    }

    fn out_of_time(&self) -> Option<Duration> {
        self.past_limit(Instant::now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        ops::ControlFlow,
        sync::atomic::{AtomicBool, AtomicU32, Ordering},
    };

    use dekopon_agent::{
        arrival::{Cause, RunsAs},
        prompt::{Limit, PromptLimits, ScriptRuntime, SessionInputs, run_prompt_session},
    };
    use dekopon_model::{
        TurnEvent,
        error::InferenceError,
        model::{AssistantTurn, ChatModel, CompletionOptions, ModelMessage, ModelTool},
    };
    use dekopon_process::ExitCode;
    use dekopon_shell::ScriptOutcome;

    #[test]
    fn steering_spares_scripts_and_becomes_a_queue_after_eight_interrupts() {
        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        let child = &running.child;
        let model = child.model_watch();
        let steer = Lands::Interrupt(RunsAs {
            person: crate::children::tests::SUBJECT.parse().unwrap(),
            agent: "writer".parse().unwrap(),
            cause: Cause::Asked,
        });
        let note = Shown::new("wrap it up".to_owned());
        for index in 0..=8 {
            assert!(child.arrive(&steer, &note, None).is_ok());
            assert_eq!(*model.borrow(), index < 8);
            assert!(!running.signal.is_cancelled());
            assert_eq!(child.take(), std::slice::from_ref(&note));
            assert!(!*model.borrow());
        }
        child.stop();
        assert!(child.take().is_empty());
        assert!(child.is_cancelled() && running.signal.is_cancelled() && *model.borrow());
        assert!(matches!(
            child.seal_or_take(),
            Handoff::Sealed(Seal::Stopped)
        ));
    }

    #[test]
    fn a_subagent_on_its_last_call_refuses_messages_and_still_allows_a_stop() {
        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        let child = &running.child;
        let model = child.model_watch();
        let steer = Lands::Interrupt(RunsAs {
            person: crate::children::tests::SUBJECT.parse().unwrap(),
            agent: "writer".parse().unwrap(),
            cause: Cause::Asked,
        });
        let note = Shown::new("wrap it up".to_owned());
        assert!(child.arrive(&steer, &note, None).is_ok());
        assert!(!child.ended().is_cancelled());
        assert_eq!(child.begin_last_call(), std::slice::from_ref(&note));
        assert!(child.ended().is_cancelled() && !running.signal.is_cancelled());
        assert!(!*model.borrow());
        assert!(matches!(
            child.arrive(&steer, &note, None),
            Err(Refused::Finished)
        ));
        assert!(!*model.borrow());
        assert!(child.remaining(Instant::now()).is_some());
        child.stop();
        assert!(child.is_cancelled() && *model.borrow());
        assert!(matches!(child.seal(), Seal::Stopped));

        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        assert!(running.child.arrive(&steer, &note, None).is_ok());
        assert_eq!(running.child.begin_last_call().len(), 1);
        assert_eq!(running.child.seal(), Seal::Sealed { leftover: 0 });
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Arrives {
        BeforeStop,
        DuringAScript,
        DuringAModelCall,
    }

    struct Corrected {
        child: Arc<Subagent>,
        arrives: Arrives,
        out_of_time: AtomicBool,
        requests: Mutex<Vec<Vec<ModelMessage>>>,
    }

    impl Corrected {
        fn correct(&self) {
            let steer = Lands::Interrupt(RunsAs {
                person: crate::children::tests::SUBJECT.parse().unwrap(),
                agent: "writer".parse().unwrap(),
                cause: Cause::Asked,
            });
            let note = Shown::new("read b.txt instead".to_owned());
            assert!(self.child.arrive(&steer, &note, None).is_ok());
            self.out_of_time.store(true, Ordering::Relaxed);
        }
    }

    impl ChatModel for Corrected {
        fn complete(
            &self,
            messages: &[ModelMessage],
            _: &[ModelTool],
            _: &CompletionOptions,
            _: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            self.requests.lock().push(messages.to_vec());
            if messages.len() == 1 {
                let mut batch = crate::tests::script_call("cat a.txt");
                if self.arrives == Arrives::BeforeStop {
                    let mut next = crate::tests::script_call("cat b.txt").tool_calls.remove(0);
                    next.id = "second".into();
                    batch.tool_calls.push(next);
                }
                return Ok(batch);
            }
            if !self.out_of_time.load(Ordering::Relaxed) {
                self.correct();
                return Err(InferenceError::Cancelled);
            }
            Ok(crate::tests::answer("a.txt read, b.txt not"))
        }
    }

    impl ScriptRuntime for Corrected {
        fn run_script(&self, _: &str, _: Option<&str>) -> ScriptOutcome {
            if self.arrives != Arrives::DuringAModelCall {
                self.correct();
                if self.arrives == Arrives::BeforeStop {
                    self.child.stop();
                }
            }
            ScriptOutcome {
                output: "a".to_owned(),
                exit_code: ExitCode::SUCCESS,
                truncated: false,
                capability_calls: 0,
                steps: 1,
                whole: None,
                failed_commands: Default::default(),
            }
        }

        fn capability_calls_used(&self) -> u32 {
            0
        }
    }

    impl CancellationProbe for Corrected {
        fn is_cancelled(&self) -> bool {
            self.child.is_cancelled()
        }

        fn out_of_time(&self) -> Option<Duration> {
            self.out_of_time
                .load(Ordering::Relaxed)
                .then_some(self.child.budget)
        }
    }

    #[test]
    fn stopping_a_batch_keeps_the_result_the_unsent_call_and_unread_mail() {
        let budget = Duration::from_secs(60);
        let running = Subagent::start("reviewer", Instant::now() + budget, budget);
        let scene = Corrected {
            child: Arc::clone(&running.child),
            arrives: Arrives::BeforeStop,
            out_of_time: AtomicBool::new(false),
            requests: Mutex::new("test.requests", Vec::new()),
        };
        let limits = PromptLimits {
            max_steps: 8,
            max_capability_calls: 8,
        };
        let mut checkpoint = None;
        let inputs = SessionInputs::new("read the files", limits)
            .with_steering(scene.child.as_ref())
            .with_cancellation(&scene)
            .with_checkpoint(&mut checkpoint);
        assert!(matches!(
            run_prompt_session(&scene, &scene, inputs, &[]).0,
            Err(dekopon_agent::prompt::PromptError::Cancelled)
        ));
        let mut saved = checkpoint.unwrap();
        let [
            ..,
            ModelMessage::ToolResults { content, .. },
            ModelMessage::ToolResults {
                tool_call_id,
                content: skipped,
            },
        ] = saved.messages()
        else {
            panic!("missing batch result: {:?}", saved.messages())
        };
        assert_eq!(content, "a\n[exit code: 0]");
        assert_eq!(tool_call_id.as_str(), "second");
        assert_eq!(skipped, "[gateway: not dispatched before Stop]");
        assert_eq!(scene.child.note.lock().details.unread, 1);
        let mail = scene.child.unread();
        assert_eq!(mail, [Shown::new("read b.txt instead".into())]);
        saved.append_unread(mail.into_iter().next().unwrap());
        let mut checkpoint = Some(saved);
        let next = Subagent::start("reviewer", Instant::now() + budget, budget);
        let inputs = SessionInputs::new("finish", limits)
            .with_steering(next.child.as_ref())
            .with_cancellation(next.child.as_ref())
            .with_checkpoint(&mut checkpoint);
        run_prompt_session(&scene, &scene, inputs, &[]).0.unwrap();
        let prompts = scene.requests.lock();
        assert_eq!(prompts.len(), 2);
        let seen: Vec<_> = prompts[1]
            .iter()
            .filter_map(ModelMessage::content)
            .collect();
        assert!(seen.ends_with(&[
            "a\n[exit code: 0]",
            "[gateway: not dispatched before Stop]",
            "read b.txt instead",
            "finish"
        ]));
    }

    #[test]
    fn a_message_accepted_just_before_the_time_limit_reaches_the_last_call_once() {
        for (arrives, requests) in [(Arrives::DuringAScript, 2), (Arrives::DuringAModelCall, 3)] {
            let budget = Duration::from_secs(265);
            let running = Subagent::start("reviewer", Instant::now() + budget, budget);
            let scene = Corrected {
                child: Arc::clone(&running.child),
                arrives,
                out_of_time: AtomicBool::new(false),
                requests: Mutex::new("test.requests", Vec::new()),
            };
            let limits = PromptLimits {
                max_steps: 8,
                max_capability_calls: 8,
            };
            let inputs = SessionInputs::new("read the files", limits)
                .with_steering(scene.child.as_ref())
                .with_cancellation(&scene);
            let outcome = run_prompt_session(&scene, &scene, inputs, &[]).0.unwrap();
            assert_eq!(outcome.answer, "a.txt read, b.txt not");
            assert_eq!(outcome.limit, Some(Limit::Time { allowed: budget }));

            let seen = scene.requests.lock();
            assert_eq!(seen.len(), requests);
            let last: Vec<_> = seen[requests - 1]
                .iter()
                .filter_map(ModelMessage::content)
                .collect();
            let [.., correction, limit] = last[..] else {
                panic!("the last call carries the correction and the limit: {last:?}")
            };
            assert_eq!(correction, "read b.txt instead");
            assert!(limit.contains("your time limit of 265 seconds"), "{limit}");
            assert_eq!(last.iter().filter(|text| **text == correction).count(), 1);
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Comes {
        InterruptingAReply,
        BeforeTheStepLimit,
        DuringTheLastReply,
    }

    struct Noted {
        child: Arc<Subagent>,
        sent: Sent,
        comes: Comes,
        asked: AtomicU32,
    }

    impl Noted {
        fn note(&self) {
            let who = RunsAs {
                person: crate::children::tests::SUBJECT.parse().unwrap(),
                agent: "writer".parse().unwrap(),
                cause: Cause::Asked,
            };
            let lands = match self.comes {
                Comes::InterruptingAReply => Lands::Interrupt(who),
                Comes::BeforeTheStepLimit | Comes::DuringTheLastReply => Lands::NextStep(who),
            };
            let note = Shown::new("marker-7f3a".to_owned());
            assert!(self.child.arrive(&lands, &note, Some(&self.sent)).is_ok());
        }
    }

    impl ChatModel for Noted {
        fn complete(
            &self,
            _: &[ModelMessage],
            _: &[ModelTool],
            _: &CompletionOptions,
            _: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            if self.asked.fetch_add(1, Ordering::Relaxed) > 0 {
                return Ok(crate::tests::answer("done"));
            }
            match self.comes {
                Comes::InterruptingAReply => {
                    self.note();
                    Err(InferenceError::Cancelled)
                }
                Comes::BeforeTheStepLimit => Ok(crate::tests::script_call("true")),
                Comes::DuringTheLastReply => {
                    self.note();
                    Ok(crate::tests::answer("done"))
                }
            }
        }
    }

    impl ScriptRuntime for Noted {
        fn run_script(&self, _: &str, _: Option<&str>) -> ScriptOutcome {
            self.note();
            ScriptOutcome {
                output: String::new(),
                exit_code: ExitCode::SUCCESS,
                truncated: false,
                capability_calls: 0,
                steps: 1,
                whole: None,
                failed_commands: Default::default(),
            }
        }

        fn capability_calls_used(&self) -> u32 {
            0
        }
    }

    #[test]
    fn a_message_during_the_last_answer_returns_that_answer_and_the_next() {
        struct Answering {
            scene: Corrected,
            answers: Mutex<Vec<&'static str>>,
        }
        impl ChatModel for Answering {
            fn complete(
                &self,
                messages: &[ModelMessage],
                _: &[ModelTool],
                _: &CompletionOptions,
                _: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
            ) -> Result<AssistantTurn, InferenceError> {
                if messages.len() == 1 {
                    self.scene.correct();
                }
                Ok(crate::tests::answer(self.answers.lock().remove(0)))
            }
        }
        let budget = Duration::from_secs(265);
        let running = Subagent::start("reviewer", Instant::now() + budget, budget);
        let model = Answering {
            scene: Corrected {
                child: Arc::clone(&running.child),
                arrives: Arrives::DuringAModelCall,
                out_of_time: AtomicBool::new(false),
                requests: Mutex::new("test.requests", Vec::new()),
            },
            answers: Mutex::new("test.answers", vec!["a.txt is fine", "b.txt is not"]),
        };
        let limits = PromptLimits {
            max_steps: 8,
            max_capability_calls: 8,
        };
        let inputs = SessionInputs::new("review", limits)
            .with_steering(running.child.as_ref())
            .with_cancellation(running.child.as_ref());
        let outcome = run_prompt_session(&model, &model.scene, inputs, &[]).0;
        assert_eq!(outcome.unwrap().answer, "a.txt is fine\n\nb.txt is not");
    }

    fn sent(to: &str) -> Sent {
        let send = tracing::info_span!(
            "agent.message.send",
            agent.message.id = tracing::field::Empty,
            agent.message.to = to,
        );
        let context = dekopon_telemetry::span_trace_context(&send).unwrap();
        send.record(
            "agent.message.id",
            dekopon_agent::receipt::message_id(context),
        );
        Sent::new(context, to.to_owned())
    }

    #[test]
    fn a_question_whose_turn_stops_before_its_first_request_is_unread() {
        use crate::tests::{Messages, exporting_provider};
        use opentelemetry::trace::TracerProvider as _;
        use tracing_subscriber::prelude::*;

        let (provider, exported) = exporting_provider();
        let _subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("message-test")))
            .set_default();
        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        let scene = Noted {
            child: Arc::clone(&running.child),
            sent: sent("parent"),
            comes: Comes::BeforeTheStepLimit,
            asked: AtomicU32::new(0),
        };
        running.child.stop();
        let received = tracing::info_span!("transport.receive");
        let receipt = ReadReceipt::accepted(scene.sent.clone(), &received);
        drop(received);
        let limits = PromptLimits {
            max_steps: 8,
            max_capability_calls: 8,
        };
        let inputs = SessionInputs::new("which release?", limits)
            .with_receipt(Some(receipt))
            .with_cancellation(scene.child.as_ref());
        assert!(run_prompt_session(&scene, &scene, inputs, &[]).0.is_err());
        assert_eq!(scene.asked.load(Ordering::Relaxed), 0);
        provider.force_flush().unwrap();

        let messages = Messages::of(std::mem::take(&mut *exported.0.lock()));
        assert_eq!(
            messages.reads(messages.sends()[0]),
            [("unread".to_owned(), Some("transport.receive"))]
        );
    }

    #[test]
    fn each_reader_records_whether_the_message_reached_a_model_request() {
        use crate::tests::{Messages, attribute, exporting_provider};
        use opentelemetry::trace::TracerProvider as _;
        use tracing_subscriber::prelude::*;

        for (comes, max_steps, read) in [
            (
                Comes::InterruptingAReply,
                8,
                ("read".to_owned(), Some("gateway.subagent")),
            ),
            (
                Comes::BeforeTheStepLimit,
                1,
                ("read".to_owned(), Some("gateway.subagent")),
            ),
            (
                Comes::DuringTheLastReply,
                1,
                ("unread".to_owned(), Some("gateway.subagent")),
            ),
        ] {
            let (provider, exported) = exporting_provider();
            let _subscriber = tracing_subscriber::registry()
                .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("message-test")))
                .set_default();
            let sent = sent("job 1");
            let start = || {
                Subagent::start(
                    "reviewer",
                    Instant::now() + Duration::from_secs(265),
                    Duration::from_secs(265),
                )
            };
            let handler = tracing::info_span!("gateway.subagent");
            let running = handler.in_scope(start);
            let stopped = tracing::info_span!("gateway.subagent").in_scope(start);
            let scene = Noted {
                child: Arc::clone(&running.child),
                sent: sent.clone(),
                comes,
                asked: AtomicU32::new(0),
            };
            let next = Lands::NextStep(RunsAs {
                person: crate::children::tests::SUBJECT.parse().unwrap(),
                agent: "writer".parse().unwrap(),
                cause: Cause::Asked,
            });
            let note = Shown::new("marker-7f3a".to_owned());
            assert!(stopped.child.arrive(&next, &note, Some(&sent)).is_ok());
            let limits = PromptLimits {
                max_steps,
                max_capability_calls: 8,
            };
            let inputs = SessionInputs::new("review", limits)
                .with_steering(scene.child.as_ref())
                .with_cancellation(scene.child.as_ref());
            let outcome = handler
                .in_scope(|| run_prompt_session(&scene, &scene, inputs, &[]))
                .0
                .unwrap();
            drop(handler);
            assert_eq!(outcome.answer, "done");
            let pending = running.child.unread();
            drop((scene, running));
            if let Comes::DuringTheLastReply = comes {
                assert_eq!(pending.len(), 1);
                provider.force_flush().unwrap();
                let sealed = Messages::of(exported.0.lock().clone());
                assert_eq!(sealed.named("gateway.subagent").len(), 1);
                assert!(sealed.reads(sealed.sends()[0]).is_empty());
            }
            stopped.child.stop();
            drop((pending, stopped));
            provider.force_flush().unwrap();

            let messages = Messages::of(std::mem::take(&mut *exported.0.lock()));
            let steps = messages.named("prompt.step");
            let expected = match comes {
                Comes::InterruptingAReply | Comes::BeforeTheStepLimit => 2,
                Comes::DuringTheLastReply => 1,
            };
            assert_eq!(steps.len(), expected, "{comes:?}");
            for step in &steps {
                assert_eq!(messages.parent(step), Some("gateway.subagent"));
                assert_eq!(step.parent_span_id, steps[0].parent_span_id);
            }
            if let [first, next] = steps.as_slice() {
                assert!(first.end_time <= next.start_time);
            }
            let sends = messages.sends();
            assert_eq!(attribute(sends[0], "agent.message.to").unwrap(), "job 1");
            assert_eq!(
                messages.reads(sends[0]),
                [read, ("unread".to_owned(), Some("gateway.subagent"))],
                "{comes:?}"
            );
            messages.assert_leave_out("marker-7f3a");
        }
    }

    #[test]
    fn the_last_call_is_due_with_45_seconds_or_a_quarter_of_a_shorter_budget_left() {
        for (budget, last_call) in [
            (Duration::from_secs(265), Duration::from_secs(45)),
            (Duration::from_secs(15), Duration::from_millis(3_750)),
        ] {
            let cutoff = Instant::now() + budget;
            let running = Subagent::start("reviewer", cutoff, budget);
            let due = cutoff.checked_sub(last_call).unwrap();
            assert_eq!(running.child.past_limit(due), None);
            let late = due + Duration::from_millis(1);
            assert_eq!(running.child.past_limit(late), Some(budget));
        }
    }

    #[test]
    fn a_step_limit_closes_the_queue_with_the_unread_count() {
        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        let child = &running.child;
        let next = Lands::NextStep(RunsAs {
            person: crate::children::tests::SUBJECT.parse().unwrap(),
            agent: "writer".parse().unwrap(),
            cause: Cause::Asked,
        });
        let note = Shown::new("wrap it up".to_owned());
        for _ in 0..MAILBOX_CAPACITY {
            assert!(child.arrive(&next, &note, None).is_ok());
        }
        assert!(matches!(
            child.enqueue(&next, &note, None, || panic!("accepted a refused message")),
            Err(Refused::Full)
        ));
        assert!(!*child.model_watch().borrow());
        assert_eq!(
            child.seal(),
            Seal::Sealed {
                leftover: MAILBOX_CAPACITY
            }
        );
        assert!(matches!(
            child.enqueue(&next, &note, None, || panic!("accepted a refused message")),
            Err(Refused::Finished)
        ));
    }
}
