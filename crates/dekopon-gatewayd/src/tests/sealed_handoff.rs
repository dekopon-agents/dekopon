use super::*;
use crate::{
    collection::Dispositions,
    config::Steering,
    routes::BoundRoute,
    session::{
        Admit, MAILBOX_CAPACITY, MAX_INTERRUPTS, SessionAdmission, SessionCancellation, Taken,
    },
};
use dekopon_agent::prompt::{
    ArrivalSource, CancellationProbe, Handoff, PromptError, PromptLimits, ScriptRuntime, Seal,
    SessionInputs, Shown, run_prompt_session,
};
use std::sync::Barrier;

fn admit(gate: &SessionGate, route: &BoundRoute, message: InboundMessage) -> Admit {
    let receipts = Dispositions::new(vec![message.receive_span.clone()]);
    gate.admit(route, message, receipts)
}

fn held(gate: &SessionGate, route: &BoundRoute) -> SessionAdmission {
    let Admit::Admitted(admission, _, receipts) = admit(gate, route, message("first")) else {
        panic!("first message must be admitted");
    };
    receipts.finish(crate::session::MessageOutcome::Answered);
    admission
}

fn key() -> (String, String) {
    (message("").transport, message("").conversation.key())
}

fn native(subject: &str, id: &str, text: &str) -> InboundMessage {
    InboundMessage {
        message_id: MessageId::Native(id.to_owned()),
        ..message_from(subject, text)
    }
}

struct GateMailbox {
    gate: SessionGate,
    cancellation: SessionCancellation,
}

fn person(queued: crate::session::Queued) -> Shown {
    let crate::session::Queued::Request(message) = queued else {
        panic!("expected a human contribution");
    };
    Shown::new(message.text)
}

impl ArrivalSource for GateMailbox {
    fn take(&self) -> Vec<Shown> {
        self.gate
            .take_steers(&key())
            .into_iter()
            .map(person)
            .collect()
    }

    fn seal_or_take(&self) -> Handoff {
        match self.gate.seal_or_take(&key(), &self.cancellation) {
            Taken::Steers(steers) => Handoff::Steers(steers.into_iter().map(person).collect()),
            Taken::Sealed(seal) => Handoff::Sealed(seal),
        }
    }

    fn begin_last_call(&self) -> Vec<Shown> {
        self.gate.hold_interrupts(&key(), &self.cancellation);
        Vec::new()
    }

    fn seal(&self) -> Seal {
        self.gate.seal(&key(), &self.cancellation)
    }
}

struct SteeringTool {
    gate: SessionGate,
    route: BoundRoute,
}

impl ScriptRuntime for SteeringTool {
    fn run_script(
        &self,
        _script: &str,
        _participant: Option<&str>,
    ) -> dekopon_shell::ScriptOutcome {
        assert!(matches!(
            admit(&self.gate, &self.route, native(SUBJECT, "older", "older")),
            Admit::Queued
        ));
        dekopon_shell::ScriptOutcome {
            output: "ok".to_owned(),
            exit_code: 0.into(),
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
fn held_interrupts_spare_the_last_call_from_a_new_post_but_not_from_a_stop() {
    let gate = SessionGate::new(1);
    let mut route = route(model_config());
    route.steering = Steering::Abort;
    let admission = held(&gate, &route);
    let cancellation = admission.cancellation();
    let model = cancellation.model_watch();
    assert!(matches!(
        admit(&gate, &route, native(SUBJECT, "before", "before")),
        Admit::Steered
    ));
    assert!(*model.borrow());
    gate.hold_interrupts(&key(), &cancellation);
    assert!(!*model.borrow());
    assert!(matches!(
        admit(&gate, &route, native(SUBJECT, "during", "during")),
        Admit::Steered
    ));
    assert!(!*model.borrow());
    assert!(cancellation.cancel(dekopon_agent::CancelSource::Operator));
    assert!(*model.borrow());
    gate.hold_interrupts(&key(), &cancellation);
    assert!(*model.borrow());
}

#[test]
fn a_post_during_the_capped_last_script_waits_behind_an_earlier_speaker() {
    let gate = SessionGate::new(1);
    let mut route = route(model_config());
    route.steering = Steering::Boundary;
    let admission = held(&gate, &route);
    assert!(matches!(
        admit(
            &gate,
            &route,
            native("drn:tel:number::999", "other", "other")
        ),
        Admit::Queued
    ));
    let script = ModelScript::new([script_call("echo")]);
    let mailbox = GateMailbox {
        gate: gate.clone(),
        cancellation: admission.cancellation(),
    };
    let error = run_prompt_session(
        &ScriptedModel(script),
        &SteeringTool {
            gate: gate.clone(),
            route: route.clone(),
        },
        SessionInputs::new(
            "first",
            PromptLimits {
                max_steps: 1,
                max_capability_calls: 4,
            },
        )
        .with_steering(&mailbox),
        &[],
    )
    .0
    .expect_err("the capped step ends without an answer");
    assert!(matches!(error, PromptError::MaxSteps { maximum: 1 }));
    assert_eq!(
        mailbox.seal(),
        Seal::Sealed { leftover: 0 },
        "both posts wait behind the earlier speaker"
    );
    assert!(matches!(
        admit(&gate, &route, native(SUBJECT, "newer", "newer")),
        Admit::Queued
    ));

    let (admission, other) = admission.next_or_release().expect("queued sender");
    assert_eq!(other.message.text, "other");
    assert!(gate.take_steers(&key()).is_empty());
    let (admission, leftover) = admission.next_or_release().expect("the leftover runs");
    assert_eq!(leftover.message.subject.name().canonical(), SUBJECT);
    assert_eq!(leftover.message.text, "older");
    let rest = gate.take_steers(&key());
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].message().text, "newer");
    assert!(admission.next_or_release().is_none());
}

#[test]
fn a_steer_racing_the_seal_is_staged_or_follows_and_is_never_stranded() {
    let route = route(model_config());
    for round in 0..200 {
        let gate = SessionGate::new(1);
        let admission = held(&gate, &route);
        let cancellation = admission.cancellation();
        let barrier = Barrier::new(2);
        let (taken, admitted) = std::thread::scope(|scope| {
            let sealing = scope.spawn(|| {
                barrier.wait();
                if round % 2 == 0 {
                    gate.seal_or_take(&key(), &cancellation)
                } else {
                    Taken::Sealed(gate.seal(&key(), &cancellation))
                }
            });
            barrier.wait();
            let admitted = admit(&gate, &route, message("race"));
            (sealing.join().expect("the seal never panics"), admitted)
        });
        match (taken, admitted) {
            (Taken::Steers(steers), Admit::Steered) => {
                assert_eq!(steers.len(), 1);
                assert!(admission.next_or_release().is_none());
            }
            (Taken::Sealed(Seal::Sealed { leftover: 1 }), Admit::Steered)
            | (Taken::Sealed(Seal::Sealed { leftover: 0 }), Admit::Queued) => {
                let (admission, next) = admission.next_or_release().expect("the steer follows");
                assert!(next.message.text.contains("race"));
                assert!(admission.next_or_release().is_none());
            }
            (Taken::Steers(_) | Taken::Sealed(_), _) => {
                panic!("round {round}: a steer was stranded between the check and the seal");
            }
        }
    }
}

#[test]
fn stop_and_seal_race_and_exactly_one_wins() {
    let route = route(model_config());
    for _ in 0..200 {
        let gate = SessionGate::new(1);
        let admission = held(&gate, &route);
        let cancellation = admission.cancellation();
        let barrier = Barrier::new(2);
        let (seal, stop) = std::thread::scope(|scope| {
            let sealing = scope.spawn(|| {
                barrier.wait();
                gate.seal(&key(), &cancellation)
            });
            barrier.wait();
            let stop = gate.cancel(&cancel(SUBJECT, CancelVia::StopReply));
            (sealing.join().expect("the seal never panics"), stop.running)
        });
        match (seal, stop) {
            (Seal::Sealed { .. }, CancelOutcome::Completing) => {
                assert!(!cancellation.is_cancelled());
            }
            (Seal::Stopped, CancelOutcome::Cancelled) => assert!(cancellation.is_cancelled()),
            (seal, stop) => panic!("both or neither won: {seal:?} and {stop:?}"),
        }
        assert_eq!(
            gate.seal(&key(), &cancellation),
            seal,
            "the outcome is final"
        );
        drop(admission);
    }
}

#[test]
fn consecutive_same_sender_followups_fold_and_another_sender_breaks_the_run() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let admission = held(&gate, &route);
    for (subject, id, text) in [
        ("drn:tel:number::999", "a1", "first part"),
        ("drn:tel:number::999", "a2", "second part"),
        ("drn:tel:number::888", "b1", "someone else"),
        ("drn:tel:number::999", "a3", "after the break"),
    ] {
        assert!(matches!(
            admit(&gate, &route, native(subject, id, text)),
            Admit::Queued
        ));
    }

    let (admission, folded) = admission.next_or_release().expect("the folded run");
    assert_eq!(
        folded.message.subject.name().canonical(),
        "drn:tel:number::999"
    );
    assert_eq!(
        folded.message.message_id,
        MessageId::Native("a1".to_owned())
    );
    assert_eq!(folded.message.text, "first part");
    let rest = gate.take_steers(&key());
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].message().text, "second part");
    assert_eq!(rest[0].message().message_id.native_id(), Some("a2"));
    let (admission, other) = admission.next_or_release().expect("the other sender");
    assert_eq!(other.message.text, "someone else");
    let (admission, last) = admission.next_or_release().expect("after the break");
    assert_eq!(last.message.text, "after the break");
    assert!(gate.take_steers(&key()).is_empty());
    assert!(admission.next_or_release().is_none());
}

#[test]
fn the_mailbox_takes_a_hundred_steers_and_refuses_the_next_while_interrupts_stop_at_eight() {
    let gate = SessionGate::new(1);
    let mut route = route(model_config());
    route.steering = Steering::Abort;
    let admission = held(&gate, &route);
    let cancellation = admission.cancellation();
    let model = cancellation.model_watch();
    let mut interrupts = 0_u8;
    for _ in 0..MAILBOX_CAPACITY {
        assert!(matches!(
            admit(&gate, &route, message("steer")),
            Admit::Steered
        ));
        if *model.borrow() {
            interrupts += 1;
        }
        cancellation.rearm_model();
    }
    assert_eq!(MAILBOX_CAPACITY, 100);
    assert_eq!(interrupts, MAX_INTERRUPTS);
    assert!(matches!(
        admit(&gate, &route, message("one too many")),
        Admit::Full(_, _)
    ));
    assert_eq!(gate.take_steers(&key()).len(), MAILBOX_CAPACITY);
}

struct HeldFirst {
    held: Arc<BlockedModel>,
    script: Arc<ModelScript>,
}

impl ModelFactory for Arc<HeldFirst> {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::new(HeldFirstHandle(Arc::clone(self))))
    }
}

struct HeldFirstHandle(Arc<HeldFirst>);

impl ChatModel for HeldFirstHandle {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        BlockedHandle(Arc::clone(&self.0.held)).complete(messages, tools, options, on_event)?;
        ScriptedModel(Arc::clone(&self.0.script)).complete(messages, tools, options, on_event)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folded_steer_appears_once_in_resident_history() {
    for steering in [Steering::Abort, Steering::Boundary] {
        let directory = temporary();
        let (broker, _asked) = naming_broker(directory.path(), &[(SUBJECT, "xavier")]).await;
        let script = ModelScript::new([answer("ok"), answer("ok"), answer("ok"), answer("ok")]);
        let models = Arc::new(HeldFirst {
            held: BlockedModel::new("held"),
            script: Arc::clone(&script),
        });
        let driver = Arc::new(RecordingDriver::default());
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 4);
        let mut route = persistent_route(model_config(), window());
        route.steering = steering;
        let run = |inbound| {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                inbound,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
        };

        let first = tokio::spawn(run(native(SUBJECT, "t1", "first")));
        models.held.wait_until_entered().await;
        run(native(SUBJECT, "t2", "lead")).await;
        run(native(SUBJECT, "t3", "folded in")).await;
        models.held.release();
        first.await.expect("the first turn finishes");
        run(native(SUBJECT, "t5", "next")).await;

        let prompt = script.prompt(script.requests() - 1);
        let text = prompt
            .iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(text.matches("folded in").count(), 1, "{steering:?}");
        assert!(text.ends_with("next"), "{steering:?}");
    }
}
