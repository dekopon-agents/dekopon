use dekopon_process::{CallBudget, Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, Interpreter, Streams,
};
use dekopon_test_support::{GREEDY_OUTPUT, GREEDY_SCRIPTS};

struct NoProviders;

impl CapabilityInvoker for NoProviders {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

#[test]
fn the_console_runs_a_script_in_its_own_program_within_its_memory() {
    dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-console").into())
        .expect("nothing else supplied a program");
    let limits = Limits::default();
    let threads = dekopon_test_support::shell_threads();
    let run = |script: &str| {
        let tree = TreeContext::new(limits, CallBudget::new(1), threads.clone());
        Interpreter::new(limits, threads.clone())
            .run_with_tree(script, &NoProviders, &tree)
            .output
    };
    assert_eq!(run(r#"echo '{"a": 1}' | jq .a"#), "1");
    assert_eq!(run(GREEDY_SCRIPTS[0]), GREEDY_OUTPUT);
}
