use std::{
    io::Write as _, os::unix::fs::PermissionsExt as _, path::PathBuf, process::ExitCode,
    sync::LazyLock,
};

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
    if let Some(code) = dekopon_shell::run_script_process_if_requested(limit_allocator) {
        std::process::exit(i32::from(code != ExitCode::SUCCESS));
    }
}

pub fn supply_worker() {
    // A test may have supplied the program under test already, and that one stands.
    let _supplied = dekopon_shell::set_worker_executable(worker_program());
}

fn worker_program() -> PathBuf {
    static WORKER: LazyLock<PathBuf> = LazyLock::new(|| {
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
        // Linux refuses exec while the publisher still has the renamed file open for writing.
        worker
            .into_temp_path()
            .persist(&path)
            .expect("the worker is in place");
        path
    });
    WORKER.clone()
}
