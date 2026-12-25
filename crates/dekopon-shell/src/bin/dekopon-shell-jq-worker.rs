dekopon_shell::script_allocator!();

fn main() -> std::process::ExitCode {
    dekopon_shell::run_jq_worker_if_requested()
        .or_else(|| dekopon_shell::run_script_process_if_requested(limit_allocator))
        .unwrap_or(std::process::ExitCode::FAILURE)
}
