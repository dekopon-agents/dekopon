#![allow(
    clippy::disallowed_types,
    clippy::unwrap_used,
    reason = "tests build runtimes freely; production sites carry their own expectation"
)]
use dekopon_process::Limits;
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, Interpreter, ProbeRun, Streams,
};
use parking_lot::Mutex;

// This program holds one test, so what its allocator counts is that test's.
#[global_allocator]
static ALLOCATOR: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

#[derive(Default)]
struct Provider(Mutex<Vec<String>>);

impl CapabilityInvoker for Provider {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn command_words(&self) -> Vec<String> {
        vec!["upper".to_owned()]
    }

    fn run(
        &self,
        call: dekopon_shell::RunCall,
        _: Streams,
        _: &dekopon_process::TreeContext,
    ) -> dekopon_shell::RunResult {
        self.0.lock().push(call.word);
        dekopon_shell::RunResult::Returned(CapabilityCallResult::Succeeded)
    }

    fn invoke(
        &self,
        _: CommandProposal,
        _: Streams,
        _: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

#[test]
fn an_argument_over_the_message_limit_is_refused_before_the_gateway_holds_it() {
    dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-shell-jq-worker").into())
        .unwrap();
    let provider = Provider::default();
    let limits = Limits {
        max_value_bytes: u64::MAX,
        ..Limits::default()
    };
    let shell = Interpreter::new(limits, dekopon_test_support::shell_threads());
    let check = |script: &str| shell.run_probe(script, ProbeRun::Tick(""), &provider);
    assert_eq!(check("upper small; echo $?").output, "0");
    let before = ALLOCATOR.max_allocated();
    let outcome = check(
        "x=aaaaaaaa; for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22; \
         do x=\"$x$x\"; done; upper \"$x\"; echo $?",
    );
    let grown = ALLOCATOR.max_allocated() - before;
    assert_eq!(
        outcome.output,
        "upper: its arguments are over the 2097152-byte limit for one command, so it did not run. Send long text through a pipe instead.\n126"
    );
    assert_eq!(outcome.capability_calls, 0);
    assert_eq!(*provider.0.lock(), ["upper"]);
    assert!(grown < 4 << 20, "a 32 MiB argument took {grown} bytes here");
}
