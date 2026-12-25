#![allow(
    clippy::disallowed_types,
    clippy::unwrap_used,
    reason = "tests build runtimes freely; production sites carry their own expectation"
)]
use dekopon_process::{JobId, JobSummary, Limits};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, Interpreter, JobControl, JobRefusal,
    JobSeed, JobWait, ProbeRun, Streams,
};
use dekopon_test_support::{GREEDY_OUTPUT, GREEDY_SCRIPTS, assert_child_test_passed};
use parking_lot::Mutex;

#[global_allocator]
static ALLOCATOR: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

// The allocator keeps the highest peak its program ever had, so each test measures in a program of
// its own, where no other test has raised it. Says whether this was the caller that started one.
fn ran_alone(test: &str) -> bool {
    const ALONE: &str = "DEKOPON_TEST_RUNS_ALONE";
    if std::env::var_os(ALONE).is_some() {
        return false;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(ALONE, "1")
        .output()
        .unwrap();
    assert_child_test_passed(&output);
    true
}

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

fn shell() -> Interpreter {
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-shell-jq-worker").into());
    Interpreter::new(Limits::default(), dekopon_test_support::shell_threads())
}

#[test]
fn an_argument_over_the_message_limit_is_refused_before_the_gateway_holds_it() {
    if ran_alone("an_argument_over_the_message_limit_is_refused_before_the_gateway_holds_it") {
        return;
    }
    let provider = Provider::default();
    let shell = shell();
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

#[derive(Default)]
struct OneJob(Mutex<Vec<String>>);

impl JobControl for OneJob {
    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal> {
        let tree = seed.tree().clone();
        let ran = shell().start_seed(seed, &tree)?.run(self, &tree);
        self.0.lock().push(ran.output.render());
        Ok(JobId::new(1))
    }

    fn list(&self) -> Vec<JobSummary> {
        Vec::new()
    }

    fn wait(&self, ids: &[JobId], _: &dyn Fn() -> bool) -> Vec<Result<JobWait, JobRefusal>> {
        ids.iter().map(|_| Ok(JobWait::Interrupted)).collect()
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal> {
        Err(JobRefusal::NotYours(id))
    }
}

impl CapabilityInvoker for OneJob {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn job_control(&self) -> Option<&dyn JobControl> {
        Some(self)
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
fn a_job_reads_a_100_mib_variable_the_gateway_never_holds() {
    if ran_alone("a_job_reads_a_100_mib_variable_the_gateway_never_holds") {
        return;
    }
    let shell = shell();
    let small = OneJob::default();
    assert_eq!(shell.run("x=small; echo ${#x} &", &small).output, "[1]");
    let before = ALLOCATOR.max_allocated();
    let jobs = OneJob::default();
    let outcome = shell.run(
        "part=aaaaabbbbbcccccdddddeeeee; i=0; while [ $i -lt 18 ]; do part=$part$part; i=$((i+1)); done; \
         x=; i=0; while [ $i -lt 16 ]; do x+=$part; i=$((i+1)); done; echo ${#x} &",
        &jobs,
    );
    let grown = ALLOCATOR.max_allocated() - before;
    assert_eq!(outcome.output, "[1]");
    assert_eq!(*jobs.0.lock(), ["104857600"]);
    assert!(
        grown < 4 << 20,
        "a 100 MiB variable took {grown} bytes here"
    );
}

#[test]
fn greedy_scripts_jobs_and_checks_take_none_of_the_gateways_memory() {
    if ran_alone("greedy_scripts_jobs_and_checks_take_none_of_the_gateways_memory") {
        return;
    }
    let shell = shell();
    let provider = Provider::default();
    let before = ALLOCATOR.max_allocated();
    for greedy in GREEDY_SCRIPTS {
        assert_eq!(shell.run(greedy, &provider).output, GREEDY_OUTPUT);
        let checked = shell.run_probe(greedy, ProbeRun::Tick(""), &provider);
        assert_eq!(checked.output, GREEDY_OUTPUT);
        let jobs = OneJob::default();
        shell.run(&format!("{{ {greedy}; }} &"), &jobs);
        assert_eq!(*jobs.0.lock(), [GREEDY_OUTPUT]);
    }
    let grown = ALLOCATOR.max_allocated() - before;
    assert!(
        grown < 1 << 20,
        "twelve scripts past 256 MiB took {grown} bytes here"
    );
}
