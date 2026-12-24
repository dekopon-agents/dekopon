use std::{io::Write as _, os::unix::fs::PermissionsExt as _, process::ExitCode, sync::Once};

use dekopon_process::{CallBudget, Limits, ShellThreads, TreeContext};
use dekopon_shell::{CapabilityInvoker, Interpreter, ScriptOutcome};

// Each script starts a process, and a test has no program of its own to start for it, so its test
// program is started again to run `serves_as_the_worker` alone.
#[macro_export]
macro_rules! script_worker {
    () => {
        dekopon_shell::script_allocator!();
        $crate::script_worker!(limit_allocator);
    };
    ($limit_allocator:path) => {
        #[test]
        fn serves_as_the_worker() {
            $crate::serve_as_the_worker($limit_allocator);
        }
    };
}

pub fn serve_as_the_worker(limit_allocator: impl FnOnce(u64) -> Result<(), String>) {
    let served = dekopon_shell::run_jq_worker_if_requested()
        .or_else(|| dekopon_shell::run_script_process_if_requested(limit_allocator));
    if let Some(code) = served {
        std::process::exit(i32::from(code != ExitCode::SUCCESS));
    }
}

pub fn supply_worker() {
    static WORKER: Once = Once::new();
    WORKER.call_once(|| {
        let program = std::env::current_exe().expect("this program's path");
        let script = format!(
            "#!/bin/sh\nexec '{}' serves_as_the_worker --nocapture --test-threads=1\n",
            program.display()
        );
        let directory = program.parent().expect("its directory");
        let mut worker = tempfile::NamedTempFile::new_in(directory).expect("a file for the worker");
        worker
            .write_all(script.as_bytes())
            .expect("the worker is written");
        std::fs::set_permissions(worker.path(), std::fs::Permissions::from_mode(0o700))
            .expect("the worker is executable");
        let path = program.with_extension("worker");
        worker.persist(&path).expect("the worker is in place");
        // A test may have supplied the program under test already, and that one stands.
        let _supplied = dekopon_shell::set_worker_executable(path);
    });
}

// Runs a script in this process, as one that a background job's provider starts does.
pub fn run_here(
    script: &str,
    limits: Limits,
    threads: ShellThreads,
    invoker: &dyn CapabilityInvoker,
) -> ScriptOutcome {
    let calls = CallBudget::new(limits.max_capability_calls);
    let tree =
        TreeContext::new(limits, calls, threads.clone()).with_cancel(invoker.cancel_signals());
    let child = Interpreter::new(limits, threads).run_child(script, None, invoker, &tree);
    let output = String::from_utf8_lossy(&child.output).into_owned();
    ScriptOutcome {
        output: output
            .strip_suffix('\n')
            .map(str::to_owned)
            .unwrap_or(output),
        exit_code: child.exit_code,
        truncated: child.dropped_bytes != 0,
        capability_calls: tree.calls().used(),
        steps: tree.steps(),
        whole: None,
    }
}
