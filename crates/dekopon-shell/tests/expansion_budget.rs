#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use dekopon_process::{ExitCode, Limits};
use dekopon_shell::{CapabilityCallResult, CapabilityInvoker, Interpreter};
use parking_lot::Mutex;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static SERIAL: Mutex<()> = Mutex::new(());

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

const BUDGET: u64 = 1024 * 1024;
const PEAK_BOUND: usize = 4 * 1024 * 1024;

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

struct Invoker;
impl CapabilityInvoker for Invoker {
    fn granted(&self) -> Vec<String> {
        Vec::new()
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

fn peak_growth(script: &str) -> (dekopon_shell::ScriptOutcome, usize) {
    let _serial = SERIAL.lock();
    let threads = shell_threads();
    let interpreter = Interpreter::new(
        Limits {
            max_value_bytes: BUDGET,
            ..Limits::default()
        },
        threads,
    );
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let outcome = interpreter.run(script, &Invoker);
    let growth = PEAK.load(Ordering::Relaxed).saturating_sub(before);
    (outcome, growth)
}

#[test]
fn a_quadratic_pattern_replacement_is_refused_before_its_result_is_built() {
    let (outcome, growth) = peak_growth(
        "s=x; i=0; while [ \"$i\" -lt 14 ]; do s=\"$s$s\"; i=$((i+1)); done; t=${s//x/$s}; echo reached",
    );
    assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}

#[test]
fn a_word_of_repeated_references_is_refused_before_it_outgrows_the_budget() {
    let references = "$s".repeat(64);
    let (outcome, growth) = peak_growth(&format!(
        "s=x; i=0; while [ \"$i\" -lt 18 ]; do s=\"$s$s\"; i=$((i+1)); done; echo built; y=\"{references}\"; echo reached"
    ));
    assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert!(outcome.output.contains("built"), "{outcome:?}");
    assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
    assert!(!outcome.output.contains("reached"), "{outcome:?}");
    assert!(growth < PEAK_BOUND, "peak heap growth {growth} bytes");
}
