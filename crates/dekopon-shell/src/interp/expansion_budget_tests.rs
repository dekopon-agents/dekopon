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

fn run_within(growth: usize, after_mark: usize, script: &str) -> ScriptOutcome {
    let limits = Limits {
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
    run_within(PEAK_BOUND, PEAK_BOUND, script)
}

fn allocated_since_mark(script: &str) -> (ScriptOutcome, usize) {
    let outcome = run_within(usize::MAX, usize::MAX, script);
    let allocated = ALLOCATOR.total_allocated() - ALLOCATED.load(Ordering::Relaxed);
    (outcome, allocated)
}

fn doubled(times: u32) -> String {
    format!("s=x; i=0; while [ \"$i\" -lt {times} ]; do s=\"$s$s\"; i=$((i+1)); done")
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
        &format!(
            "{}; a=({}); mark; y=\"${{a[@]}}\"; echo reached",
            doubled(15),
            "\"$s\" ".repeat(8),
        ),
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
}

#[test]
fn glob_matches_and_edits_fit_the_expansion_budget() {
    if ran_alone(
        module_path!(),
        "glob_matches_and_edits_fit_the_expansion_budget",
    ) {
        return;
    }
    let outcome = within_the_bound(&format!(
        "{}; case $s in *x) [[ $s == x* ]] && echo \"${{s##*x}}${{s//*x/ok}}\" ;; esac",
        doubled(18),
    ));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "ok");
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
fn a_write_far_past_the_end_is_refused_before_its_holes_are_allocated() {
    if ran_alone(
        module_path!(),
        "a_write_far_past_the_end_is_refused_before_its_holes_are_allocated",
    ) {
        return;
    }
    let outcome = within_the_bound("a[200000000]=x; echo reached");
    let refused = ScriptOutcome::refused(LimitExceeded::Steps { maximum: STEPS });
    assert_eq!(
        (outcome.exit_code, outcome.output),
        (refused.exit_code, refused.output)
    );
}

fn assert_grows_in_place(append: &str, length: &str, added: usize) {
    let appends = |count: usize| {
        let (outcome, allocated) = allocated_since_mark(&format!(
            "i=0; while [ $i -lt {count} ]; do {append}; i=$((i+1)); done; echo \"{length}\""
        ));
        assert_eq!(outcome.output, (added * count).to_string(), "{outcome:?}");
        allocated
    };
    let (once, twice) = (appends(2_000), appends(4_000));
    assert!(
        twice < 3 * once,
        "{append}: 2,000 allocated {once} bytes and 4,000 allocated {twice}"
    );
}

#[test]
fn an_append_loop_does_not_copy_its_text_each_turn() {
    if ran_alone(
        module_path!(),
        "an_append_loop_does_not_copy_its_text_each_turn",
    ) {
        return;
    }
    let text = "x".repeat(64);
    assert_grows_in_place(&format!("s+={text}"), "${#s}", text.len());
}

#[test]
fn an_array_append_loop_does_not_copy_the_array_each_turn() {
    if ran_alone(
        module_path!(),
        "an_array_append_loop_does_not_copy_the_array_each_turn",
    ) {
        return;
    }
    let element = "x".repeat(64);
    assert_grows_in_place(&format!("a+=({element})"), "${#a[@]}", 1);
    assert_grows_in_place(&format!("a[0]+={element}"), "${#a}", element.len());
}

#[test]
fn indexed_appends_allocate_linearly() {
    if ran_alone(module_path!(), "indexed_appends_allocate_linearly") {
        return;
    }
    assert_grows_in_place("a[${#a[@]}]=v", "${#a[@]}", 1);
}

#[test]
fn awk_prints_large_values_without_joining_them() {
    if ran_alone(
        module_path!(),
        "awk_prints_large_values_without_joining_them",
    ) {
        return;
    }
    let outcome = run_within(
        10 * 1024 * 1024,
        usize::MAX,
        "awk 'BEGIN{s=\"x\";for(i=0;i<22;i++)s=s s;print s,s,s}' | wc -c",
    );
    assert_eq!(outcome.output, (3 * (4 << 20) + 3).to_string());
}

fn assert_small_objects_stay_text(script: &str, check: impl FnOnce(&str)) {
    let outcome = run_within(16_000_000, 16_000_000, script);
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
    assert_small_objects_stay_text("jq -n 'range(100000)|{a:0}' | wc -c", |output| {
        assert_eq!(output, "800000")
    });
}

#[test]
fn small_objects_read_by_jq_are_held_as_text() {
    if ran_alone(module_path!(), "small_objects_read_by_jq_are_held_as_text") {
        return;
    }
    let documents = "{\"a\":0}\n".repeat(65_536);
    assert_small_objects_stay_text(
        &format!("jq -c . <<'EOF' | wc -l\n{documents}EOF"),
        |output| assert_eq!(output, "65536"),
    );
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
