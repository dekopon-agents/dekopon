use dekopon_process::{CallBudget, ExitCode, Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, Interpreter, ProbeRun, RunCall,
    RunResult, ScriptOutcome, Streams,
};
use dekopon_test_support::shell_threads;

use super::*;

const GROWS: &str = "grow() { x=aaaaaaaa; while true; do x=\"$x$x\"; done; }; echo said; grow";
const OUT_OF_MEMORY: &str = "said\ndekopon-shell: the script needed more than 256 MiB of memory and was stopped. Work on less at once: stream with a pipe instead of holding text in a variable, or write to a file.";

#[derive(Default)]
struct Meeting {
    running: AtomicBool,
    over: AtomicBool,
}

impl CapabilityInvoker for Meeting {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn command_words(&self) -> Vec<String> {
        vec!["meet".to_owned()]
    }

    fn run(&self, _: RunCall, _: Streams, tree: &TreeContext) -> RunResult {
        self.running.store(true, Ordering::Release);
        while !self.over.load(Ordering::Acquire) && tree.check_active().is_ok() {
            thread::sleep(Duration::from_millis(5));
        }
        RunResult::Returned(CapabilityCallResult::Succeeded)
    }

    fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

fn limits() -> Limits {
    Limits {
        max_steps: u64::MAX,
        max_value_bytes: u64::MAX,
        timeout: Duration::from_secs(60),
        ..Limits::default()
    }
}

fn shell() -> Interpreter {
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-gatewayd").into());
    Interpreter::new(limits(), shell_threads())
}

fn check(script: &str, invoker: &dyn CapabilityInvoker) -> ScriptOutcome {
    shell().run_probe(script, ProbeRun::Tick(""), invoker)
}

#[test]
fn a_check_past_its_memory_ends_alone_and_says_why() {
    let capture = CaptureLayer::new();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let beside = Meeting::default();
    let script = "echo before; meet; echo after";
    let (grown, checked, ran) = thread::scope(|scope| {
        let checked = scope.spawn(|| check(script, &beside));
        let here = Meeting::default();
        let tree = TreeContext::new(limits(), CallBudget::new(1), shell_threads());
        while !beside.running.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(5));
        }
        let ran = thread::scope(|scope| {
            let ran = scope.spawn(|| shell().run_with_tree(script, &here, &tree));
            while !here.running.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(5));
            }
            let grown =
                tracing::subscriber::with_default(subscriber, || check(GROWS, &Meeting::default()));
            here.over.store(true, Ordering::Release);
            (grown, ran.join().unwrap())
        });
        beside.over.store(true, Ordering::Release);
        (ran.0, checked.join().unwrap(), ran.1)
    });
    assert_eq!(grown.output, OUT_OF_MEMORY);
    assert_eq!(grown.exit_code, ExitCode::SYNTAX);
    for outcome in [checked, ran] {
        assert_eq!(outcome.output, "before\nafter");
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    }
    for name in ["shell.script", "shell.command"] {
        assert!(
            capture.records().iter().any(|record| {
                matches!(record, Record::Span { name: seen, .. } if *seen == name)
                    && record.field("outcome") == Some("out-of-memory")
            }),
            "{name}: {}",
            capture.spans_text()
        );
    }
}

#[test]
fn six_stages_holding_128_mib_fit_in_a_checks_memory() {
    let held = "awk 'BEGIN { s = \"aaaaaaaa\"; for (i = 0; i < 24; i++) s = s s; print length(s) }' \
                | cat | cat | cat | cat | cat";
    let outcome = check(held, &Meeting::default());
    assert_eq!(outcome.output, "134217728");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
}
