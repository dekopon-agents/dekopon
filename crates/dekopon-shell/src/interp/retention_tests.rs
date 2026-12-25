use dekopon_process::{ExitCode, Limits, ShellThreads};

use super::{
    expansion_budget_tests::{allow_growth, ran_alone},
    nesting_tests::NoCalls,
};
use crate::{ScriptOutcome, in_place::Interpreter};

const LINES: u32 = 18;
const HEADROOM: u64 = 4 * 1024 * 1024;
const PRODUCER_STAGES: u64 = 2;

fn collected_by(collector: &str) -> ScriptOutcome {
    crate::supply_jq_worker();
    let limits = Limits {
        max_value_bytes: PRODUCER_STAGES * ShellThreads::STACK_BYTES as u64 + HEADROOM,
        ..Limits::default()
    };
    let script = format!(
        "nl='\n'; s=\"1$nl\"; i=0; while [ \"$i\" -lt {LINES} ]; do s=\"$s$s\"; i=$((i+1)); done; echo -n \"$s\" | {collector} | head -n 1"
    );
    let shell = Interpreter::new(limits, crate::test_threads());
    allow_growth(2 * HEADROOM as usize);
    let outcome = shell.run(&script, &NoCalls);
    allow_growth(usize::MAX);
    outcome
}

#[test]
fn collectors_charge_each_held_entry_for_its_bookkeeping() {
    if ran_alone(
        module_path!(),
        "collectors_charge_each_held_entry_for_its_bookkeeping",
    ) {
        return;
    }
    let streamed = collected_by("wc -c");
    assert_eq!(streamed.exit_code, ExitCode::SUCCESS, "{streamed:?}");
    assert_eq!(streamed.output, (2usize << LINES).to_string());
    let lines = 1usize << LINES;
    for collector in [
        "sort".to_owned(),
        format!("tail -n {lines}"),
        format!("grep -B {lines} zzz"),
        "jq -s length".to_owned(),
    ] {
        let outcome = collected_by(&collector);
        let refused =
            outcome.exit_code != ExitCode::SUCCESS && outcome.output.contains("bytes of values");
        let completed = outcome.exit_code == ExitCode::SUCCESS;
        assert!(refused || completed, "{collector}: {outcome:?}");
    }
}
