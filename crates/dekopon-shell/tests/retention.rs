#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use dekopon_process::{ExitCode, Limits, ShellThreads};
use dekopon_shell::{CapabilityCallResult, CapabilityInvoker, Interpreter, ScriptOutcome};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

#[expect(
    unsafe_code,
    reason = "a counting global allocator is the only way to observe the heap peak of one script"
)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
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

const LINES: u32 = 18;
const HEADROOM: u64 = 4 * 1024 * 1024;
const PRODUCER_STAGES: u64 = 2;

fn shell_threads() -> ShellThreads {
    static RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> = std::sync::LazyLock::new(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    });
    ShellThreads::new(16, RUNTIME.handle().clone())
}

struct Invoker;
impl CapabilityInvoker for Invoker {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }
    fn command_words(&self) -> Vec<String> {
        Vec::new()
    }
    fn run(
        &self,
        _call: dekopon_shell::RunCall,
        streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> dekopon_shell::RunResult {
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

fn peak_growth(collector: &str) -> (ScriptOutcome, usize) {
    let interpreter = Interpreter::new(
        Limits {
            max_value_bytes: PRODUCER_STAGES * ShellThreads::STACK_BYTES as u64 + HEADROOM,
            ..Limits::default()
        },
        shell_threads(),
    );
    let script = format!(
        "nl='\n'; s=\"1$nl\"; i=0; while [ \"$i\" -lt {LINES} ]; do s=\"$s$s\"; i=$((i+1)); done; echo -n \"$s\" | {collector} | head -n 1"
    );
    let mark = LIVE.load(Ordering::Relaxed);
    PEAK.store(mark, Ordering::Relaxed);
    let outcome = interpreter.run(&script, &Invoker);
    (outcome, PEAK.load(Ordering::Relaxed).saturating_sub(mark))
}

#[test]
fn collectors_charge_each_held_entry_for_its_bookkeeping() {
    let _already_set = dekopon_shell::set_jq_worker_executable(
        env!("CARGO_BIN_EXE_dekopon-shell-jq-worker").into(),
    );
    let (streamed, _growth) = peak_growth("wc -c");
    assert_eq!(streamed.exit_code, ExitCode::SUCCESS, "{streamed:?}");
    assert_eq!(streamed.output, (2usize << LINES).to_string());
    let lines = 1usize << LINES;
    let mut failures = Vec::new();
    for collector in [
        "sort".to_owned(),
        format!("tail -n {lines}"),
        format!("grep -B {lines} zzz"),
        "jq -s length".to_owned(),
    ] {
        let (outcome, growth) = peak_growth(&collector);
        let refused =
            outcome.exit_code != ExitCode::SUCCESS && outcome.output.contains("bytes of values");
        let completed = outcome.exit_code == ExitCode::SUCCESS;
        if !(refused || completed) || growth > 2 * HEADROOM as usize {
            failures.push(format!(
                "{collector}: peak heap growth {growth} bytes, {outcome:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
