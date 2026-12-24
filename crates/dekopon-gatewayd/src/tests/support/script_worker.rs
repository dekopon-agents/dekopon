use std::os::unix::fs::PermissionsExt as _;

#[cfg(target_os = "macos")]
#[global_allocator]
static ALLOCATOR: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

fn limit_allocator(further: u64) -> Result<(), String> {
    #[cfg(target_os = "macos")]
    return ALLOCATOR
        .set_limit(ALLOCATOR.allocated() + usize::try_from(further).expect("fits"))
        .map_err(|()| "already past the limit".to_owned());
    #[cfg(not(target_os = "macos"))]
    Err(format!("no allocator to limit to {further} bytes"))
}

// A library's tests have no gateway program to start, so this test program is started again to run
// `serves_as_the_worker` alone, which is the worker once its marker is set.
pub(crate) fn worker_executable() {
    static WORKER: std::sync::LazyLock<tempfile::TempDir> = std::sync::LazyLock::new(|| {
        let directory = tempfile::tempdir().expect("a directory for the worker");
        let path = directory.path().join("worker");
        let program = std::env::current_exe().expect("this program's path");
        let test = concat!(module_path!(), "::serves_as_the_worker")
            .split_once("::")
            .expect("a crate prefix")
            .1;
        let script = format!(
            "#!/bin/sh\nexec '{}' --exact '{test}' --nocapture --test-threads=1\n",
            program.display()
        );
        std::fs::write(&path, script).expect("the worker is written");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
            .expect("the worker is executable");
        dekopon_shell::set_worker_executable(path).expect("nothing else supplied a worker");
        directory
    });
    std::sync::LazyLock::force(&WORKER);
}

#[test]
fn serves_as_the_worker() {
    let requested = dekopon_shell::run_jq_worker_if_requested().is_some()
        || dekopon_shell::run_script_process_if_requested(limit_allocator).is_some();
    if requested {
        std::process::exit(0);
    }
}
