#![allow(
    clippy::disallowed_types,
    reason = "tests record calls in a plain lock; production sites carry their own expectation"
)]
use std::{
    num::NonZeroU8,
    sync::atomic::{AtomicU32, Ordering},
    time::{Duration, Instant},
};

use dekopon_process::{CancelHandle, CancelSignal, ExitCode, Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, HeldCommit, Interpreter, Kept,
    RunCall, RunResult, Settle, Streams,
};
use dekopon_test_support::shell_threads;
use parking_lot::Mutex;

struct StopDuringCall {
    stop: CancelHandle,
    signal: CancelSignal,
    calls: Mutex<Vec<String>>,
    settled: Mutex<Vec<Settle>>,
    arrived: AtomicU32,
}

impl StopDuringCall {
    fn new() -> Self {
        let (stop, signal) = CancelSignal::pair();
        Self {
            stop,
            signal,
            calls: Mutex::default(),
            settled: Mutex::default(),
            arrived: AtomicU32::new(0),
        }
    }

    fn meet(&self) {
        self.arrived.fetch_add(1, Ordering::Relaxed);
        let deadline = Instant::now() + Duration::from_secs(20);
        while self.arrived.load(Ordering::Relaxed) < 2 {
            assert!(Instant::now() < deadline, "the other stage never called");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

impl CapabilityInvoker for StopDuringCall {
    fn cancel_signals(&self) -> Vec<CancelSignal> {
        vec![self.signal.clone()]
    }

    fn granted(&self) -> Vec<String> {
        vec!["gh.issues.comment".to_owned()]
    }

    fn has_command_word(&self, word: &str) -> bool {
        word == "gh"
    }

    fn run(&self, call: RunCall, _streams: Streams, _tree: &TreeContext) -> RunResult {
        let verb = call.argv[0].to_string();
        self.calls.lock().push(verb.clone());
        let denied = |reason: &str| CapabilityCallResult::Denied {
            reason: reason.to_owned(),
        };
        let result = match verb.as_str() {
            "cut" | "both" => {
                if verb == "both" {
                    self.meet();
                }
                self.stop.cancel();
                return RunResult::Uncertain(denied("it may have completed"));
            }
            "unsent" => {
                self.stop.cancel();
                return RunResult::Returned(denied("session-cancelled"));
            }
            "exited" => CapabilityCallResult::Exited {
                status: NonZeroU8::MIN,
                stderr: "HTTP 422: locked\n".to_owned(),
            },
            "failed" => CapabilityCallResult::Failed {
                error: "provider trapped".to_owned(),
                detail: None,
            },
            "refused" => denied("policy"),
            "warned" => CapabilityCallResult::SucceededWithStderr("rate limit near\n".to_owned()),
            _ => CapabilityCallResult::Succeeded,
        };
        match verb.as_str() {
            "commit-cut" | "commit-done" | "held-first" => {}
            _ => self.stop.cancel(),
        }
        RunResult::Invoked {
            capability: "gh.issues.comment".to_owned(),
            input: serde_json::json!({}),
            secret_use: None,
            result,
        }
    }

    fn run_holding_commit(
        &self,
        call: RunCall,
        streams: Streams,
        tree: &TreeContext,
    ) -> (RunResult, Option<HeldCommit<'_>>) {
        let verb = call.argv[0].to_string();
        let held = matches!(
            verb.as_str(),
            "held" | "held-first" | "commit-cut" | "commit-done"
        )
        .then(|| {
            HeldCommit::new(move |settle| {
                self.settled.lock().push(settle);
                self.stop.cancel();
                if verb == "commit-cut" {
                    CapabilityCallResult::Denied {
                        reason: "it may have saved".to_owned(),
                    }
                } else {
                    CapabilityCallResult::Succeeded
                }
            })
        });
        (self.run(call, streams, tree), held)
    }

    fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

#[test]
fn a_call_that_ends_as_the_script_is_stopped_says_how_it_ended() {
    for (script, said) in [
        ("gh cut", "gh: it may have completed"),
        ("gh unsent", "gh: did not run: session-cancelled"),
        ("gh exited", "gh.issues.comment: exited 1: HTTP 422: locked"),
        ("gh failed", "gh.issues.comment: failed: provider trapped"),
        ("gh refused", "gh.issues.comment: denied: policy"),
        ("gh warned", "gh.issues.comment: completed: rate limit near"),
        ("gh post", "gh.issues.comment: completed"),
        (
            "echo note | gh held",
            "gh.issues.comment: stopped before its file was saved",
        ),
        (
            "gh both | gh both",
            "gh: it may have completed\ngh: it may have completed",
        ),
        (
            "printf pending; gh cut",
            "pending\ngh: it may have completed",
        ),
    ] {
        let invoker = StopDuringCall::new();
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(script, &invoker);
        assert_eq!(
            outcome.output,
            format!("{said}\ndekopon-shell: script cancelled"),
            "{script}"
        );
        assert_eq!(outcome.exit_code, ExitCode::CANCELLED, "{script}");
        assert!(invoker.settled.lock().is_empty(), "{script}");
    }
}

#[test]
fn nothing_after_the_stopped_call_runs_and_no_redirect_hides_it() {
    for script in [
        "gh cut 2>/dev/null; gh later",
        "gh cut 2>err || gh later",
        "x=$(gh cut 2>&1); gh later",
        "f() { gh cut; gh later; }; f >/dev/null 2>&1",
        "{ gh cut; gh later; } 2>&1 | cat; gh later",
        "echo note | { gh cut; gh later; } 2>/dev/null; gh later",
        "{ { gh cut; gh later; } | cat; gh later; } >/dev/null 2>&1",
        "echo cut | xargs gh 2>/dev/null; gh later",
    ] {
        let invoker = StopDuringCall::new();
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(script, &invoker);
        assert_eq!(
            outcome.output, "gh: it may have completed\ndekopon-shell: script cancelled",
            "{script}"
        );
        assert_eq!(*invoker.calls.lock(), ["cut"], "{script}");
    }
}

#[test]
fn a_stop_during_a_piped_writes_commit_reports_it_past_a_redirect_and_ends_the_script() {
    for (verb, said) in [
        ("commit-cut", "gh.issues.comment: it may have saved"),
        ("commit-done", "gh.issues.comment: completed"),
    ] {
        for script in [
            format!("echo note | gh {verb} 2>/dev/null; gh later"),
            format!("{{ echo note | gh {verb}; gh later; }} >/dev/null 2>&1 || gh later"),
        ] {
            let invoker = StopDuringCall::new();
            let outcome =
                Interpreter::new(Limits::default(), shell_threads()).run(&script, &invoker);
            assert_eq!(
                outcome.output,
                format!("{said}\ndekopon-shell: script cancelled"),
                "{script}"
            );
            assert_eq!(*invoker.settled.lock(), [Settle::Commit], "{script}");
            assert_eq!(*invoker.calls.lock(), [verb], "{script}");
        }
    }
}

#[test]
fn a_held_write_whose_producer_runs_out_of_time_is_reported_unsaved() {
    let invoker = StopDuringCall::new();
    let limits = Limits {
        timeout: Duration::from_secs(1),
        ..Limits::default()
    };
    let outcome = Interpreter::new(limits, shell_threads())
        .run("sleep 300 | gh held-first 2>/dev/null", &invoker);
    assert_eq!(
        outcome.output,
        "gh.issues.comment: stopped before its file was saved\ndekopon-shell: script exceeded its 1000ms deadline"
    );
    assert!(invoker.settled.lock().is_empty());
}

#[test]
fn a_cut_output_keeps_the_stopped_call_once_under_every_strategy() {
    let long = r#"awk 'BEGIN { for (i = 0; i < 3000; i++) printf "%033d\n", i }'; gh"#;
    for (name, strategy) in dekopon_core::tool_output::builtins() {
        for (verb, said) in [
            ("cut", "\ngh: it may have completed"),
            ("exited", "\ngh.issues.comment: exited 1: HTTP 422: locked"),
        ] {
            let outcome = Interpreter::new(Limits::default(), shell_threads())
                .with_tool_output(std::sync::Arc::new(strategy.clone()))
                .run(&format!("{long} {verb}"), &StopDuringCall::new());
            let (preview, _) = outcome
                .whole
                .expect("the output is cut")
                .settle(Kept::Nowhere);
            assert_eq!(preview.matches(said).count(), 1, "{name}: {preview}");
        }
    }
}
