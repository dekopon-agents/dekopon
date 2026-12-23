#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use dekopon_process::{ExitCode, JobId, JobSummary, LimitExceeded, Limits};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, Interpreter, JobControl, JobRefusal, JobSeed, JobWait,
    ScriptOutcome,
};
use parking_lot::{Mutex, MutexGuard};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static MARK: AtomicUsize = AtomicUsize::new(0);
static ALLOCATED: AtomicUsize = AtomicUsize::new(0);
static ALLOCATED_MARK: AtomicUsize = AtomicUsize::new(0);
static SERIAL: Mutex<()> = Mutex::new(());

#[expect(
    unsafe_code,
    reason = "a counting global allocator is the only way to observe the heap peak of one script"
)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            if new_size >= layout.size() {
                let grown = new_size - layout.size();
                ALLOCATED.fetch_add(grown, Ordering::Relaxed);
                let live = LIVE.fetch_add(grown, Ordering::Relaxed) + grown;
                PEAK.fetch_max(live, Ordering::Relaxed);
            } else {
                LIVE.fetch_sub(layout.size() - new_size, Ordering::Relaxed);
            }
        }
        moved
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const BUDGET: u64 = 1024 * 1024;
const PEAK_BOUND: usize = 4 * 1024 * 1024;
const STEPS: u64 = 4 * 1024 * 1024;

fn shell_threads() -> dekopon_process::ShellThreads {
    static RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> = std::sync::LazyLock::new(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    });
    dekopon_process::ShellThreads::new(16, RUNTIME.handle().clone())
}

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

struct Invoker;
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
    fn run(
        &self,
        _call: dekopon_shell::RunCall,
        streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> dekopon_shell::RunResult {
        MARK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
        PEAK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
        ALLOCATED_MARK.store(ALLOCATED.load(Ordering::Relaxed), Ordering::Relaxed);
        dekopon_shell::render_command(streams, "", String::new(), 0)
    }
    fn invoke(
        &self,
        _: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

type Alone = MutexGuard<'static, ()>;

fn measured(
    _alone: &Alone,
    max_value_bytes: u64,
    script: &str,
    measure: impl FnOnce() -> usize,
) -> (ScriptOutcome, usize) {
    let threads = shell_threads();
    let interpreter = Interpreter::new(
        Limits {
            max_value_bytes,
            max_steps: STEPS,
            ..Limits::default()
        },
        threads,
    );
    MARK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    PEAK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    ALLOCATED_MARK.store(ALLOCATED.load(Ordering::Relaxed), Ordering::Relaxed);
    let outcome = interpreter.run(script, &Invoker);
    (outcome, measure())
}

fn peak_growth(alone: &Alone, script: &str) -> (ScriptOutcome, usize) {
    peak_growth_within(alone, BUDGET, script)
}

fn peak_growth_within(alone: &Alone, max_value_bytes: u64, script: &str) -> (ScriptOutcome, usize) {
    measured(alone, max_value_bytes, script, || {
        PEAK.load(Ordering::Relaxed)
            .saturating_sub(MARK.load(Ordering::Relaxed))
    })
}

fn allocated_since_mark(alone: &Alone, script: &str) -> (ScriptOutcome, usize) {
    measured(alone, BUDGET, script, || {
        ALLOCATED
            .load(Ordering::Relaxed)
            .saturating_sub(ALLOCATED_MARK.load(Ordering::Relaxed))
    })
}

#[test]
fn a_quadratic_pattern_replacement_is_refused_before_its_result_is_built() {
    let alone = SERIAL.lock();
    let (outcome, growth) = peak_growth(
        &alone,
        "s=x; i=0; while [ \"$i\" -lt 14 ]; do s=\"$s$s\"; i=$((i+1)); done; t=${s//x/$s}; echo reached",
    );
    assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}

#[test]
fn a_word_of_repeated_references_is_refused_before_it_outgrows_the_budget() {
    let alone = SERIAL.lock();
    let references = "$s".repeat(64);
    let (outcome, growth) = peak_growth(
        &alone,
        &format!(
            "s=x; i=0; while [ \"$i\" -lt 18 ]; do s=\"$s$s\"; i=$((i+1)); done; echo built; y=\"{references}\"; echo reached"
        ),
    );
    assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert!(outcome.output.contains("built"), "{outcome:?}");
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}

fn doubled(times: u32) -> String {
    format!("s=x; i=0; while [ \"$i\" -lt {times} ]; do s=\"$s$s\"; i=$((i+1)); done")
}

#[test]
fn a_default_word_of_repeated_references_is_refused_before_it_outgrows_the_budget() {
    let alone = SERIAL.lock();
    let references = "$s".repeat(64);
    let (outcome, growth) = peak_growth(
        &alone,
        &format!("{}; y=${{unset:-{references}}}; echo reached", doubled(18)),
    );
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}

#[test]
fn a_local_word_of_repeated_references_is_refused_before_it_outgrows_the_budget() {
    let alone = SERIAL.lock();
    let references = "$s".repeat(64);
    let (outcome, growth) = peak_growth(
        &alone,
        &format!(
            "{}; f() {{ local y={references}; }}; f; echo reached",
            doubled(18)
        ),
    );
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}

#[test]
fn nested_alternate_expansions_do_not_hold_a_copy_of_the_source_per_level() {
    let alone = SERIAL.lock();
    let nested = format!("{}x{}", "${s:+".repeat(20), "}".repeat(20));
    let (outcome, growth) =
        peak_growth(&alone, &format!("{}; y={nested}; echo \"$y\"", doubled(18)));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "x");
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}

#[test]
fn quoting_an_array_renders_into_one_buffer() {
    let alone = SERIAL.lock();
    let (outcome, growth) = peak_growth(
        &alone,
        &format!(
            "{}; a=$(printf '[{}]' {}); mark; y=\"$a\"; echo reached",
            doubled(15),
            ["\"%s\""; 8].join(","),
            "\"$s\" ".repeat(8),
        ),
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert!(growth < 3 * 256 * 1024, "peak heap growth {growth} bytes");
}

#[test]
fn stripped_values_keep_no_capacity_of_their_source() {
    let alone = SERIAL.lock();
    for operator in ["#", "%"] {
        let assignments = (0..64)
            .map(|index| format!("y{index}=${{s{operator}$s}}"))
            .collect::<Vec<_>>()
            .join("; ");
        let (outcome, growth) = peak_growth(
            &alone,
            &format!("{}; {assignments}; echo reached", doubled(18)),
        );
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
        assert!(
            growth < PEAK_BOUND,
            "{operator}: peak heap growth {growth} bytes"
        );
    }
}

#[test]
fn nested_strip_patterns_charge_the_source_they_hold() {
    let alone = SERIAL.lock();
    let nested = format!("{}x{}", "${s#".repeat(20), "}".repeat(20));
    let (outcome, growth) = peak_growth(
        &alone,
        &format!("{}; y={nested}; echo reached", doubled(18)),
    );
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}

#[test]
fn an_append_loop_grows_in_place_until_the_value_limit() {
    let alone = SERIAL.lock();
    let (outcome, growth) = peak_growth(&alone, "s=; while :; do s+=xxxxxxxxxxxxxxxx; done");
    let refused = ScriptOutcome::refused(LimitExceeded::ValueBytes { maximum: BUDGET });
    assert_eq!(
        (outcome.exit_code, outcome.output.as_str()),
        (refused.exit_code, refused.output.as_str()),
        "{outcome:?}"
    );
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}

#[test]
fn a_prefix_append_charges_a_parameter_before_copying_it() {
    let alone = SERIAL.lock();
    let (outcome, growth) = peak_growth(
        &alone,
        &format!(
            "{}; u=$s; v=$s; x=; mark; x+=$s :; echo reached",
            doubled(18)
        ),
    );
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
    assert!(growth < 384 * 1024, "peak heap growth {growth} bytes");
}

#[test]
fn an_append_charges_its_word_once() {
    let alone = SERIAL.lock();
    let literal = "x".repeat(640 * 1024);
    let (outcome, _) = peak_growth(&alone, &format!("s=; s+={literal}; echo reached"));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "reached");
}

#[test]
fn nested_prefix_appends_hold_no_copy_while_their_word_runs() {
    let alone = SERIAL.lock();
    let nested = (0..20).fold(":".to_owned(), |inner, _| format!("s+=$({inner}) :"));
    let (outcome, growth) =
        peak_growth(&alone, &format!("{}; {nested}; echo reached", doubled(18)));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "reached");
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}

#[test]
fn an_amplifying_json_capture_is_refused_before_its_tree_is_built() {
    let alone = SERIAL.lock();
    let text = format!("[{}0]", "0,".repeat(256 * 1024));
    let (outcome, growth) = peak_growth(&alone, &format!("x=$(echo '{text}'); echo reached"));
    let refused = ScriptOutcome::refused(LimitExceeded::ValueBytes { maximum: BUDGET });
    assert_eq!(
        (outcome.exit_code, outcome.output.as_str()),
        (refused.exit_code, refused.output.as_str()),
        "{outcome:?}"
    );
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}

#[test]
fn reading_an_element_or_the_count_does_not_copy_the_array() {
    let alone = SERIAL.lock();
    const ELEMENTS: usize = 20_000;
    let array = format!("[{}]", vec!["0"; ELEMENTS].join(","));
    let copy = ELEMENTS * size_of::<serde_json::Value>();
    for read in ["${x[0]}", "${#x[@]}", "${#x}"] {
        let reads = vec![format!("y={read}"); 1000].join(" ");
        let (outcome, allocated) = allocated_since_mark(
            &alone,
            &format!("x=$(echo '{array}'); mark; {reads}; echo reached"),
        );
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
    let alone = SERIAL.lock();
    let local = "x".repeat(600 * 1024);
    for value in [local.clone(), format!("({local})")] {
        assert_bounded_value_refusal(
            &alone,
            &format!("f() {{ local big; big={value}; true & }}; f; echo reached"),
        );
    }
}

fn assert_bounded_value_refusal(alone: &Alone, script: &str) {
    let (outcome, growth) = peak_growth(alone, script);
    assert_value_refusal(script, &outcome);
    assert!(
        growth < PEAK_BOUND,
        "{script}: peak heap growth {growth} bytes"
    );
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
    let alone = SERIAL.lock();
    let element = "x".repeat(64);
    assert_bounded_value_refusal(&alone, &format!("while :; do a+=({element}); done"));
    assert_bounded_value_refusal(&alone, &format!("a=(); while :; do a[0]+={element}; done"));
    assert_bounded_value_refusal(
        &alone,
        &format!("while :; do a[${{#a[@]}}]={element}; done"),
    );
}

#[test]
fn an_empty_element_loop_reaches_the_value_limit_before_the_step_limit() {
    let alone = SERIAL.lock();
    // With serde_json's preserve_order, the empty entries alone can exceed PEAK_BOUND.
    let script = "while :; do a+=(''); done";
    let (outcome, _) = peak_growth(&alone, script);
    assert_value_refusal(script, &outcome);
}

#[test]
fn a_write_far_past_the_end_charges_its_holes_before_allocating_them() {
    let alone = SERIAL.lock();
    assert_bounded_value_refusal(&alone, "a[200000000]=x; echo reached");
}

#[test]
fn indexed_appends_allocate_linearly() {
    let alone = SERIAL.lock();
    let appends = |count: usize| {
        let (outcome, allocated) = allocated_since_mark(
            &alone,
            &format!(
                "i=0; while [ $i -lt {count} ]; do a[${{#a[@]}}]=v; i=$((i+1)); done; echo \"${{#a[@]}}\""
            ),
        );
        assert_eq!(outcome.output, count.to_string(), "{outcome:?}");
        allocated
    };
    let (once, twice) = (appends(2_000), appends(4_000));
    assert!(
        twice < 3 * once,
        "2,000 appends allocated {once} bytes and 4,000 allocated {twice}"
    );
}

fn assert_small_objects_stay_text(alone: &Alone, script: &str, check: impl FnOnce(&str)) {
    let _already_set = dekopon_shell::set_jq_worker_executable(
        env!("CARGO_BIN_EXE_dekopon-shell-jq-worker").into(),
    );
    let (outcome, growth) = peak_growth_within(alone, 4 * 1024 * 1024, script);
    let shown = script.get(..40).unwrap_or(script);
    assert_eq!(
        outcome.exit_code,
        ExitCode::SUCCESS,
        "{shown}: peak heap growth {growth} bytes"
    );
    check(&outcome.output);
    assert!(
        growth < 16_000_000,
        "{shown}: peak heap growth {growth} bytes"
    );
}

#[test]
fn small_objects_printed_by_jq_are_held_as_text() {
    let alone = SERIAL.lock();
    assert_small_objects_stay_text(&alone, "jq -n '[range(100000)|{a:0}]' | wc -c", |output| {
        assert_eq!(output.trim(), "800002");
    });
}

#[test]
fn small_objects_slurped_by_jq_are_held_as_text() {
    let alone = SERIAL.lock();
    let documents = "{\"a\":0}\n".repeat(65_536);
    assert_small_objects_stay_text(
        &alone,
        &format!("jq -s length <<'EOF'\n{documents}EOF"),
        |output| assert_eq!(output, "65536"),
    );
}

#[test]
fn small_objects_given_to_local_are_held_as_text() {
    let alone = SERIAL.lock();
    let array = format!("[{}]", vec!["{\"a\":0}"; 65_536].join(","));
    assert_small_objects_stay_text(
        &alone,
        &format!("f() {{ local x='{array}'; echo ${{#x}}; }}; f"),
        |output| assert_eq!(output, array.len().to_string()),
    );
}
