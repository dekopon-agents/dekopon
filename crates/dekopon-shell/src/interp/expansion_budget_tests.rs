use std::sync::atomic::{AtomicUsize, Ordering};

use dekopon_process::{ExitCode, JobId, JobSummary, LimitExceeded, Limits};
use dekopon_test_support::assert_child_test_passed;

use crate::{
    ALLOCATOR, CapabilityCallResult, CapabilityInvoker, CommandProposal, JobControl, JobRefusal,
    JobSeed, JobWait, RunCall, RunResult, ScriptOutcome, Streams, in_place::Interpreter,
};

// Runs the calling test in a program of its own, where nothing else allocates beside it, and says
// whether this was the caller that did.
pub(super) fn ran_alone(module: &str, test: &str) -> bool {
    const ALONE: &str = "DEKOPON_TEST_RUNS_ALONE";
    if std::env::var_os(ALONE).is_some() {
        return false;
    }
    let (_crate, module) = module.split_once("::").expect("a module inside a crate");
    let mut child = std::process::Command::new(std::env::current_exe().expect("this program"));
    child
        .args(["--exact", &format!("{module}::{test}")])
        .env(ALONE, "1");
    let output = spawn_piped(&mut child)
        .wait_with_output()
        .expect("the child test runs");
    assert_child_test_passed(&output);
    true
}

// A macOS child inherits a descriptor another test has just opened, unless both hold this lock.
pub(super) fn spawn_piped(command: &mut std::process::Command) -> std::process::Child {
    #[cfg(target_os = "macos")]
    let _guard = dekopon_core::SPAWN_LOCK.lock();
    command
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("the child starts")
}

static ALLOCATED: AtomicUsize = AtomicUsize::new(0);

const BUDGET: u64 = 1024 * 1024;
const PEAK_BOUND: usize = 4 * 1024 * 1024;
const STEPS: u64 = 4 * 1024 * 1024;

struct Jobs;
impl JobControl for Jobs {
    fn start(&self, _seed: JobSeed) -> Result<JobId, JobRefusal> {
        Ok(JobId::new(1))
    }
    fn list(&self) -> Vec<JobSummary> {
        Vec::new()
    }
    fn wait(&self, ids: &[JobId], _: &dyn Fn() -> bool) -> Vec<Result<JobWait, JobRefusal>> {
        ids.iter().map(|_| Ok(JobWait::Interrupted)).collect()
    }
    fn kill(&self, _: JobId) -> Result<(), JobRefusal> {
        Ok(())
    }
}

// `mark` lets the heap grow this much from where it runs.
struct Invoker(usize);
impl CapabilityInvoker for Invoker {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }
    fn job_control(&self) -> Option<&dyn JobControl> {
        Some(&Jobs)
    }
    fn command_words(&self) -> Vec<String> {
        vec!["mark".to_owned()]
    }
    fn run(&self, _: RunCall, streams: Streams, _: &dekopon_process::TreeContext) -> RunResult {
        allow_growth(self.0);
        ALLOCATED.store(ALLOCATOR.total_allocated(), Ordering::Relaxed);
        crate::render_command(streams, "", String::new(), 0)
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

// A larger heap ends the test's own program, which says how much it asked for.
pub(super) fn allow_growth(bytes: usize) {
    ALLOCATOR.set_limit(usize::MAX).unwrap();
    ALLOCATOR
        .set_limit(ALLOCATOR.allocated().saturating_add(bytes))
        .unwrap();
}

fn run_within(
    growth: usize,
    after_mark: usize,
    max_value_bytes: u64,
    script: &str,
) -> ScriptOutcome {
    crate::supply_jq_worker();
    let limits = Limits {
        max_value_bytes,
        max_steps: STEPS,
        ..Limits::default()
    };
    let shell = Interpreter::new(limits, crate::test_threads());
    ALLOCATED.store(ALLOCATOR.total_allocated(), Ordering::Relaxed);
    allow_growth(growth);
    let outcome = shell.run(script, &Invoker(after_mark));
    allow_growth(usize::MAX);
    outcome
}

fn within_the_bound(script: &str) -> ScriptOutcome {
    run_within(PEAK_BOUND, PEAK_BOUND, BUDGET, script)
}

fn allocated_since_mark(script: &str) -> (ScriptOutcome, usize) {
    let outcome = run_within(usize::MAX, usize::MAX, BUDGET, script);
    let allocated = ALLOCATOR.total_allocated() - ALLOCATED.load(Ordering::Relaxed);
    (outcome, allocated)
}

#[test]
fn a_quadratic_pattern_replacement_is_refused_before_its_result_is_built() {
    if ran_alone(
        module_path!(),
        "a_quadratic_pattern_replacement_is_refused_before_its_result_is_built",
    ) {
        return;
    }
    let outcome = within_the_bound(
        "s=x; i=0; while [ \"$i\" -lt 14 ]; do s=\"$s$s\"; i=$((i+1)); done; t=${s//x/$s}; echo reached",
    );
    assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
}

#[test]
fn a_word_of_repeated_references_is_refused_before_it_outgrows_the_budget() {
    if ran_alone(
        module_path!(),
        "a_word_of_repeated_references_is_refused_before_it_outgrows_the_budget",
    ) {
        return;
    }
    let references = "$s".repeat(64);
    let outcome = within_the_bound(&format!(
        "s=x; i=0; while [ \"$i\" -lt 18 ]; do s=\"$s$s\"; i=$((i+1)); done; echo built; y=\"{references}\"; echo reached"
    ));
    assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert!(outcome.output.contains("built"), "{outcome:?}");
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
}

fn doubled(times: u32) -> String {
    format!("s=x; i=0; while [ \"$i\" -lt {times} ]; do s=\"$s$s\"; i=$((i+1)); done")
}

#[test]
fn a_default_word_of_repeated_references_is_refused_before_it_outgrows_the_budget() {
    if ran_alone(
        module_path!(),
        "a_default_word_of_repeated_references_is_refused_before_it_outgrows_the_budget",
    ) {
        return;
    }
    let references = "$s".repeat(64);
    let outcome = within_the_bound(&format!(
        "{}; y=${{unset:-{references}}}; echo reached",
        doubled(18)
    ));
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
}

#[test]
fn a_local_word_of_repeated_references_is_refused_before_it_outgrows_the_budget() {
    if ran_alone(
        module_path!(),
        "a_local_word_of_repeated_references_is_refused_before_it_outgrows_the_budget",
    ) {
        return;
    }
    let references = "$s".repeat(64);
    let outcome = within_the_bound(&format!(
        "{}; f() {{ local y={references}; }}; f; echo reached",
        doubled(18)
    ));
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
}

#[test]
fn nested_alternate_expansions_do_not_hold_a_copy_of_the_source_per_level() {
    if ran_alone(
        module_path!(),
        "nested_alternate_expansions_do_not_hold_a_copy_of_the_source_per_level",
    ) {
        return;
    }
    let nested = format!("{}x{}", "${s:+".repeat(20), "}".repeat(20));
    let outcome = within_the_bound(&format!("{}; y={nested}; echo \"$y\"", doubled(18)));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "x");
}

#[test]
fn quoting_an_array_renders_into_one_buffer() {
    if ran_alone(module_path!(), "quoting_an_array_renders_into_one_buffer") {
        return;
    }
    let outcome = run_within(
        PEAK_BOUND,
        3 * 256 * 1024,
        BUDGET,
        &format!(
            "{}; a=({}); mark; y=\"${{a[@]}}\"; echo reached",
            doubled(15),
            "\"$s\" ".repeat(8),
        ),
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
}

#[test]
fn stripped_values_keep_no_capacity_of_their_source() {
    if ran_alone(
        module_path!(),
        "stripped_values_keep_no_capacity_of_their_source",
    ) {
        return;
    }
    for operator in ["#", "%"] {
        let assignments = (0..64)
            .map(|index| format!("y{index}=${{s{operator}$s}}"))
            .collect::<Vec<_>>()
            .join("; ");
        let outcome = within_the_bound(&format!("{}; {assignments}; echo reached", doubled(18)));
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    }
}

#[test]
fn nested_strip_patterns_charge_the_source_they_hold() {
    if ran_alone(
        module_path!(),
        "nested_strip_patterns_charge_the_source_they_hold",
    ) {
        return;
    }
    let nested = format!("{}x{}", "${s#".repeat(20), "}".repeat(20));
    let outcome = within_the_bound(&format!("{}; y={nested}; echo reached", doubled(18)));
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
}

#[test]
fn an_append_loop_grows_in_place_until_the_value_limit() {
    if ran_alone(
        module_path!(),
        "an_append_loop_grows_in_place_until_the_value_limit",
    ) {
        return;
    }
    let outcome = within_the_bound("s=; while :; do s+=xxxxxxxxxxxxxxxx; done");
    let refused = ScriptOutcome::refused(LimitExceeded::ValueBytes { maximum: BUDGET });
    assert_eq!(
        (outcome.exit_code, outcome.output.as_str()),
        (refused.exit_code, refused.output.as_str()),
        "{outcome:?}"
    );
}

#[test]
fn a_prefix_append_charges_a_parameter_before_copying_it() {
    if ran_alone(
        module_path!(),
        "a_prefix_append_charges_a_parameter_before_copying_it",
    ) {
        return;
    }
    let outcome = run_within(
        PEAK_BOUND,
        384 * 1024,
        BUDGET,
        &format!(
            "{}; u=$s; v=$s; x=; mark; x+=$s :; echo reached",
            doubled(18)
        ),
    );
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
}

#[test]
fn an_append_charges_its_word_once() {
    if ran_alone(module_path!(), "an_append_charges_its_word_once") {
        return;
    }
    let literal = "x".repeat(640 * 1024);
    let outcome = within_the_bound(&format!("s=; s+={literal}; echo reached"));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "reached");
}

#[test]
fn nested_prefix_appends_hold_no_copy_while_their_word_runs() {
    if ran_alone(
        module_path!(),
        "nested_prefix_appends_hold_no_copy_while_their_word_runs",
    ) {
        return;
    }
    let nested = (0..20).fold(":".to_owned(), |inner, _| format!("s+=$({inner}) :"));
    let outcome = within_the_bound(&format!("{}; {nested}; echo reached", doubled(18)));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "reached");
}

#[test]
fn a_json_capture_costs_its_text() {
    if ran_alone(module_path!(), "a_json_capture_costs_its_text") {
        return;
    }
    let text = format!("[{}0]", "0,".repeat(128 * 1024));
    let outcome = within_the_bound(&format!("x=$(echo '{text}'); echo ${{#x}}"));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, text.len().to_string());
}

#[test]
fn reading_an_element_or_the_count_does_not_copy_the_array() {
    if ran_alone(
        module_path!(),
        "reading_an_element_or_the_count_does_not_copy_the_array",
    ) {
        return;
    }
    const ELEMENTS: usize = 20_000;
    let array = vec!["0"; ELEMENTS].join(" ");
    let copy = ELEMENTS * size_of::<Option<String>>();
    for read in ["${x[0]}", "${#x[@]}", "${#x}"] {
        let reads = vec![format!("y={read}"); 1000].join(" ");
        let (outcome, allocated) =
            allocated_since_mark(&format!("x=({array}); mark; {reads}; echo reached"));
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
        assert_eq!(outcome.output, "reached");
        assert!(
            allocated < copy,
            "{read}: allocated {allocated} bytes, one copy is {copy}"
        );
    }
}

#[test]
fn a_background_job_charges_its_copy_of_the_locals_before_holding_it() {
    if ran_alone(
        module_path!(),
        "a_background_job_charges_its_copy_of_the_locals_before_holding_it",
    ) {
        return;
    }
    let local = "x".repeat(600 * 1024);
    for value in [local.clone(), format!("({local})")] {
        assert_bounded_value_refusal(&format!(
            "f() {{ local big; big={value}; true & }}; f; echo reached"
        ));
    }
}

fn assert_bounded_value_refusal(script: &str) {
    let outcome = within_the_bound(script);
    assert_value_refusal(script, &outcome);
}

fn assert_value_refusal(script: &str, outcome: &ScriptOutcome) {
    let refused = ScriptOutcome::refused(LimitExceeded::ValueBytes { maximum: BUDGET });
    assert_eq!(
        (outcome.exit_code, outcome.output.as_str()),
        (refused.exit_code, refused.output.as_str()),
        "{script}: {outcome:?}"
    );
}

#[test]
fn an_array_append_loop_grows_in_place_until_the_value_limit() {
    if ran_alone(
        module_path!(),
        "an_array_append_loop_grows_in_place_until_the_value_limit",
    ) {
        return;
    }
    let element = "x".repeat(64);
    assert_bounded_value_refusal(&format!("while :; do a+=({element}); done"));
    assert_bounded_value_refusal(&format!("a=(); while :; do a[0]+={element}; done"));
    assert_bounded_value_refusal(&format!("while :; do a[${{#a[@]}}]={element}; done"));
}

#[test]
fn an_empty_element_loop_reaches_the_value_limit_before_the_step_limit() {
    if ran_alone(
        module_path!(),
        "an_empty_element_loop_reaches_the_value_limit_before_the_step_limit",
    ) {
        return;
    }
    // With serde_json's preserve_order, the empty entries alone can exceed PEAK_BOUND.
    let script = "while :; do a+=(''); done";
    let outcome = within_the_bound(script);
    assert_value_refusal(script, &outcome);
}

#[test]
fn a_write_far_past_the_end_charges_its_holes_before_allocating_them() {
    if ran_alone(
        module_path!(),
        "a_write_far_past_the_end_charges_its_holes_before_allocating_them",
    ) {
        return;
    }
    assert_bounded_value_refusal("a[200000000]=x; echo reached");
}

#[test]
fn indexed_appends_allocate_linearly() {
    if ran_alone(module_path!(), "indexed_appends_allocate_linearly") {
        return;
    }
    let appends = |count: usize| {
        let (outcome, allocated) = allocated_since_mark(&format!(
            "i=0; while [ $i -lt {count} ]; do a[${{#a[@]}}]=v; i=$((i+1)); done; echo \"${{#a[@]}}\""
        ));
        assert_eq!(outcome.output, count.to_string(), "{outcome:?}");
        allocated
    };
    let (once, twice) = (appends(2_000), appends(4_000));
    assert!(
        twice < 3 * once,
        "2,000 appends allocated {once} bytes and 4,000 allocated {twice}"
    );
}

fn assert_small_objects_stay_text(script: &str, check: impl FnOnce(&str)) {
    let outcome = run_within(16_000_000, 16_000_000, 4 * 1024 * 1024, script);
    let shown = script.get(..40).unwrap_or(script);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{shown}");
    check(&outcome.output);
}

#[test]
fn small_objects_printed_by_jq_are_held_as_text() {
    if ran_alone(
        module_path!(),
        "small_objects_printed_by_jq_are_held_as_text",
    ) {
        return;
    }
    assert_small_objects_stay_text("jq -n '[range(100000)|{a:0}]' | wc -c", |output| {
        // The test program that serves as `jq` prints a little of its own first.
        assert!(output.trim().parse::<u32>().unwrap() >= 800_002, "{output}");
    });
}

#[test]
fn small_objects_slurped_by_jq_are_held_as_text() {
    if ran_alone(
        module_path!(),
        "small_objects_slurped_by_jq_are_held_as_text",
    ) {
        return;
    }
    let documents = "{\"a\":0}\n".repeat(65_536);
    assert_small_objects_stay_text(&format!("jq -s length <<'EOF'\n{documents}EOF"), |output| {
        assert!(output.ends_with("65536"), "{output}")
    });
}

#[test]
fn small_objects_given_to_local_are_held_as_text() {
    if ran_alone(
        module_path!(),
        "small_objects_given_to_local_are_held_as_text",
    ) {
        return;
    }
    let array = format!("[{}]", vec!["{\"a\":0}"; 65_536].join(","));
    assert_small_objects_stay_text(
        &format!("f() {{ local x='{array}'; echo ${{#x}}; }}; f"),
        |output| assert_eq!(output, array.len().to_string()),
    );
}
