#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn, join and drain freely; production sites carry their own expectation"
    )
)]
#[cfg(unix)]
use dekopon_concurrency::offload;
use dekopon_gatewayd::cli;
#[cfg(unix)]
mod auth;
#[cfg(unix)]
mod auth_claude;
#[cfg(unix)]
mod auth_output;
#[cfg(unix)]
mod auth_render;
#[cfg(unix)]
mod auth_result;

#[cfg(unix)]
use std::{future::Future, io, process::ExitCode, time::Duration};

#[cfg(unix)]
use clap::{CommandFactory as _, Parser as _, error::ErrorKind};
#[cfg(unix)]
use dekopon_core::error_chain;
#[cfg(unix)]
use dekopon_gatewayd::cli::Cli;
#[cfg(unix)]
use dekopon_telemetry::{Console, ConsoleFilter, ConsoleFormat, ConsoleWriter, Install};
#[cfg(unix)]
use thiserror::Error;
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};

// macOS enforces no memory limit on a process, so a script's process limits its own allocator.
#[cfg(target_os = "macos")]
#[global_allocator]
static ALLOCATOR: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

#[cfg(unix)]
fn limit_allocator(further: u64) -> Result<(), String> {
    #[cfg(target_os = "macos")]
    {
        let further = usize::try_from(further).unwrap_or(usize::MAX);
        ALLOCATOR
            .set_limit(ALLOCATOR.allocated().saturating_add(further))
            .map_err(|()| "the script's process already holds more than its limit".to_owned())
    }
    #[cfg(not(target_os = "macos"))]
    Err(format!(
        "no allocator here can stop at {further} more bytes"
    ))
}

#[cfg(unix)]
const BLOCKING_EXIT_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(unix)]
fn main() -> ExitCode {
    dekopon_core::install_panic_hook();
    if let Some(code) = dekopon_shell::run_jq_worker_if_requested() {
        return code;
    }
    if let Some(code) = dekopon_shell::run_script_process_if_requested(limit_allocator) {
        return code;
    }
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => return dekopon_core::render_cli_error(error, Cli::command()),
    };
    if cli.log.log_file.is_some() && cli.command.is_some() {
        eprintln!("dekopon-gatewayd: --log-file is accepted only when serving");
        return ExitCode::from(2);
    }
    if let Some(env_file) = &cli.env_file {
        if cli.command.is_some() {
            eprintln!("dekopon-gatewayd: --env-file is accepted only when serving");
            return ExitCode::from(2);
        }
        let error = dekopon_core::env_file::reexec(env_file, dekopon_gatewayd::current_uid());
        eprintln!("dekopon-gatewayd: {}", error_chain(&error));
        return ExitCode::FAILURE;
    }
    let builder = match runtime_builder(&cli) {
        Ok(builder) => builder,
        Err(error) => return dekopon_core::render_cli_error(error, Cli::command()),
    };
    match &cli.command {
        Some(cli::Command::MessageStatus { link, pid }) => {
            return match bounded_runtime(
                builder,
                BLOCKING_EXIT_TIMEOUT,
                dekopon_gatewayd::message_status(link, *pid),
            ) {
                Ok(Ok(status)) => {
                    use std::io::Write as _;
                    if let Err(error) = writeln!(io::stdout().lock(), "{status}") {
                        eprintln!("dekopon-gatewayd: could not write the message status: {error}");
                        return ExitCode::FAILURE;
                    }
                    ExitCode::SUCCESS
                }
                Ok(Err(error)) => {
                    eprintln!("dekopon-gatewayd: {}", error_chain(&error));
                    ExitCode::FAILURE
                }
                Err(error) => {
                    eprintln!("dekopon-gatewayd: could not start the async runtime: {error}");
                    ExitCode::FAILURE
                }
            };
        }
        Some(cli::Command::Chat(chat)) => {
            if cli.config.is_some() {
                eprintln!(
                    "dekopon-gatewayd: chat talks to a running gateway and takes no --config; name its socket with --socket"
                );
                return ExitCode::from(2);
            }
            // A read of stdin cannot be cancelled, so waiting for it would outlive the answer.
            return match bounded_runtime(builder, Duration::ZERO, dekopon_gatewayd::chat::run(chat))
            {
                Ok(code) => ExitCode::from(code),
                Err(error) => {
                    eprintln!("dekopon-gatewayd: could not start the async runtime: {error}");
                    ExitCode::FAILURE
                }
            };
        }
        Some(cli::Command::ToolOutput) => {
            return match serde_yaml::to_writer(
                io::stdout().lock(),
                &dekopon_core::tool_output::builtins(),
            ) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("dekopon-gatewayd: {error}");
                    ExitCode::FAILURE
                }
            };
        }
        Some(cli::Command::ControlOpenapi) => {
            use std::io::Write as _;
            let mut stdout = io::stdout().lock();
            if serde_json::to_writer_pretty(&mut stdout, &dekopon_gatewayd::control_openapi())
                .is_err()
                || writeln!(stdout).is_err()
            {
                return ExitCode::FAILURE;
            }
            return ExitCode::SUCCESS;
        }
        Some(cli::Command::Auth(options)) => {
            return match bounded_runtime(builder, BLOCKING_EXIT_TIMEOUT, auth_output::run(options))
            {
                Ok(0) => ExitCode::SUCCESS,
                Ok(_) => ExitCode::FAILURE,
                Err(error) => {
                    eprintln!("dekopon-gatewayd: could not start the async runtime: {error}");
                    ExitCode::FAILURE
                }
            };
        }
        Some(cli::Command::Check(check)) => {
            if cli.config.is_some() {
                eprintln!("dekopon-gatewayd: --config cannot be used with check");
                return ExitCode::from(2);
            }
            return match bounded_runtime(builder, BLOCKING_EXIT_TIMEOUT, run_check(check)) {
                Ok(code) => code,
                Err(error) => {
                    eprintln!("dekopon-gatewayd: could not start the async runtime: {error}");
                    ExitCode::FAILURE
                }
            };
        }
        None => {}
    }
    let Some(config) = cli.config.as_ref() else {
        eprintln!("dekopon-gatewayd: --config is required for serving");
        return ExitCode::from(2);
    };
    let executable = match std::env::current_exe() {
        Ok(path) => path,
        Err(error) => {
            eprintln!("dekopon-gatewayd: could not locate its own executable: {error}");
            return ExitCode::FAILURE;
        }
    };
    if dekopon_shell::set_worker_executable(executable).is_err() {
        eprintln!("dekopon-gatewayd: worker executable already supplied");
        return ExitCode::FAILURE;
    }
    let log = match cli.log.open(dekopon_gatewayd::current_uid()).transpose() {
        Ok(log) => log,
        Err(error) => {
            eprintln!("dekopon-gatewayd: {}", error_chain(&error));
            return ExitCode::FAILURE;
        }
    };
    match bounded_runtime(builder, BLOCKING_EXIT_TIMEOUT, async {
        dekopon_concurrency::Pool::install("gatewayd.blocking", blocking_threads(&cli));
        serve(config, cli.shell_threads.get(), log).await
    }) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("dekopon-gatewayd: could not start the async runtime: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(unix)]
fn blocking_threads(cli: &Cli) -> usize {
    cli.blocking_threads.map_or(8, std::num::NonZeroUsize::get)
}

#[cfg(unix)]
const MAX_RUNTIME_THREADS: usize = 4096;

#[cfg(unix)]
#[expect(
    clippy::disallowed_methods,
    reason = "owner: bounded_runtime shuts it down within exit_timeout; bound: one runtime, configured workers and blocking cap or Tokio defaults"
)]
fn runtime_builder(cli: &Cli) -> Result<tokio::runtime::Builder, clap::Error> {
    let workers = match cli.worker_threads {
        Some(workers) => workers.get(),
        None => match std::env::var("TOKIO_WORKER_THREADS") {
            Ok(value) => value
                .parse::<std::num::NonZeroUsize>()
                .map_err(|error| {
                    Cli::command().error(
                        ErrorKind::ValueValidation,
                        format!("invalid TOKIO_WORKER_THREADS: {error}"),
                    )
                })?
                .get(),
            Err(std::env::VarError::NotPresent) => {
                std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
            }
            Err(error) => {
                return Err(Cli::command().error(ErrorKind::ValueValidation, error));
            }
        },
    };
    let blocking = blocking_threads(cli);
    if workers > MAX_RUNTIME_THREADS || blocking > MAX_RUNTIME_THREADS {
        return Err(Cli::command().error(
            ErrorKind::ValueValidation,
            format!("worker and blocking thread counts must each be at most {MAX_RUNTIME_THREADS}"),
        ));
    }
    if workers.checked_add(blocking).is_none() {
        return Err(Cli::command().error(
            ErrorKind::ValueValidation,
            "worker threads plus blocking threads exceed the platform thread-count limit",
        ));
    }

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    let next = std::sync::atomic::AtomicUsize::new(0);
    builder.enable_all().thread_name_fn(move || {
        let index = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % 100_000_000;
        format!("gw-rt-{index}")
    });
    builder
        .worker_threads(workers)
        .max_blocking_threads(blocking);
    if let Some(keep_alive) = cli.blocking_keep_alive {
        builder.thread_keep_alive(keep_alive.into());
    }
    Ok(builder)
}

#[cfg(unix)]
fn bounded_runtime<T>(
    mut builder: tokio::runtime::Builder,
    exit_timeout: Duration,
    body: impl Future<Output = T>,
) -> Result<T, io::Error> {
    let runtime = builder.build()?;
    let value = runtime.block_on(body);
    runtime.shutdown_timeout(exit_timeout);
    Ok(value)
}

#[cfg(unix)]
#[derive(serde::Serialize)]
struct CheckOutput {
    ok: bool,
    problems: Vec<String>,
    warnings: Vec<String>,
}

#[cfg(unix)]
async fn run_check(check: &cli::CheckArgs) -> ExitCode {
    if let Some(previous) = &check.diff {
        return run_check_diff(check, previous).await;
    }
    let scope = check.probe.then(|| match &check.against {
        Some(against) => dekopon_gatewayd::ProbeScope::ChangedFrom(against.clone()),
        None => dekopon_gatewayd::ProbeScope::Every,
    });
    let report =
        dekopon_gatewayd::check(&check.config, check.catalog.as_deref(), scope.as_ref()).await;
    let output = CheckOutput {
        ok: report.problems.is_empty(),
        problems: report
            .problems
            .iter()
            .map(|problem| error_chain(problem))
            .collect(),
        warnings: report
            .warnings
            .iter()
            .map(|warning| error_chain(warning))
            .collect(),
    };
    match check.output {
        cli::CheckFormat::Table => {
            for problem in &output.problems {
                println!("problem\t{problem}");
            }
            for warning in &output.warnings {
                println!("warning\t{warning}");
            }
            if output.ok {
                println!("ok");
            }
        }
        cli::CheckFormat::Json => match serde_json::to_string_pretty(&output) {
            Ok(json) => println!("{json}"),
            Err(error) => {
                eprintln!("dekopon-gatewayd: could not render check output: {error}");
                return ExitCode::FAILURE;
            }
        },
    }
    if output.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(unix)]
async fn run_check_diff(check: &cli::CheckArgs, previous: &std::path::Path) -> ExitCode {
    let changes =
        match dekopon_gatewayd::check_diff(&check.config, previous, check.catalog.as_deref()).await
        {
            Ok(changes) => changes,
            Err(problems) => {
                for problem in &problems {
                    eprintln!("dekopon-gatewayd: {}", diff_problem(problem));
                }
                return ExitCode::FAILURE;
            }
        };
    match check.output {
        cli::CheckFormat::Table => {
            for category in &changes.restart_required {
                println!("restart_required\t{category}");
            }
            for category in &changes.swap {
                println!("swap\t{category}");
            }
            if changes.restart_required.is_empty() && changes.swap.is_empty() {
                println!("ok");
            }
        }
        cli::CheckFormat::Json => match serde_json::to_string_pretty(&changes) {
            Ok(json) => println!("{json}"),
            Err(error) => {
                eprintln!("dekopon-gatewayd: could not render check output: {error}");
                return ExitCode::FAILURE;
            }
        },
    }
    if changes.restart_required.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(3)
    }
}

#[cfg(unix)]
fn diff_problem(problem: &dekopon_gatewayd::GatewaydError) -> String {
    use dekopon_gatewayd::{ConfigError, GatewaydError};

    match problem {
        GatewaydError::Config(
            error @ (ConfigError::Decode { source, .. }
            | ConfigError::DecodeFragment { source, .. }),
        ) => format!("{error}{}", yaml_location(source)),
        GatewaydError::Catalog(error) => catalog_diff_problem(error),
        GatewaydError::AssetStore { .. }
        | GatewaydError::Config(_)
        | GatewaydError::Route(_)
        | GatewaydError::Startup { .. }
        | GatewaydError::BrokerProbe(_)
        | GatewaydError::BrokerGeneration
        | GatewaydError::TransportConnect { .. }
        | GatewaydError::TransportTask(_)
        | GatewaydError::TransportsLost
        | GatewaydError::Journal { .. }
        | GatewaydError::CacheKeySecret(_)
        | GatewaydError::Store(_)
        | GatewaydError::Proxy(_)
        | GatewaydError::ControlApi(_)
        | GatewaydError::MessageStatus(_)
        | GatewaydError::Probe(_)
        | GatewaydError::Problems { .. }
        | GatewaydError::WakeQueryTask(_)
        | GatewaydError::ReloadTask(_) => error_chain(problem),
    }
}

#[cfg(unix)]
fn yaml_location(error: &serde_yaml::Error) -> String {
    error.location().map_or_else(String::new, |location| {
        format!(" (line {}, column {})", location.line(), location.column())
    })
}

#[cfg(unix)]
fn catalog_diff_problem(error: &dekopon_config::ConfigError) -> String {
    use dekopon_config::ConfigError;

    match error {
        ConfigError::Read { path, source } => {
            format!("{path}: could not read catalog ({})", source.kind())
        }
        ConfigError::Candidate { path, source } => {
            format!("{path}: could not examine catalog ({})", source.kind())
        }
        ConfigError::Parse { path, origin, .. } => {
            format!("{path}: {origin}: invalid YAML or JSON")
        }
        ConfigError::Invalid { path, problems } => {
            let details = problems
                .iter()
                .map(catalog_validation_problem)
                .collect::<Vec<_>>();
            format!("{path}: {}", details.join("\n"))
        }
        ConfigError::Empty { .. } | ConfigError::NotFound { .. } => error.to_string(),
        ConfigError::CurrentDirectory(source) => {
            format!(
                "could not resolve the catalog's working directory ({})",
                source.kind()
            )
        }
    }
}

#[cfg(unix)]
fn catalog_validation_problem(problem: &dekopon_config::CatalogProblem) -> String {
    use dekopon_config::CatalogProblem;

    match problem {
        CatalogProblem::MissingKind { origin } => {
            format!("{origin}: resource is missing string field kind")
        }
        CatalogProblem::UnsupportedKind { origin, .. } => {
            format!("{origin}: unsupported resource kind")
        }
        CatalogProblem::InstructionsTwice { .. } => {
            "agent sets both instructions and instructionsFile".to_owned()
        }
        CatalogProblem::Instructions { path, source, .. } => {
            format!(
                "{path}: could not read instructionsFile ({})",
                source.kind()
            )
        }
        CatalogProblem::InstructionsTooLarge {
            length, maximum, ..
        } => {
            format!("instructionsFile is {length} bytes, maximum {maximum}")
        }
        CatalogProblem::UnsupportedApiVersion { origin, .. } => {
            format!("{origin}: unsupported API version")
        }
        CatalogProblem::Decode { origin, source } => {
            format!("{origin}: invalid Agent resource{}", yaml_location(source))
        }
        CatalogProblem::InvalidName { origin, .. } => {
            format!("{origin}: invalid Agent name")
        }
        CatalogProblem::DuplicateResource {
            first, duplicate, ..
        } => {
            format!("{duplicate}: duplicate Agent name, first declared at {first}")
        }
        CatalogProblem::Skill { source, .. } => catalog_skill_problem(source),
        CatalogProblem::UnmountedOpenSkill { .. } => {
            "openSkills names an unmounted skill".to_owned()
        }
        CatalogProblem::DuplicateSkill {
            first, duplicate, ..
        } => {
            format!("{duplicate}: duplicate skill mount, first declared at {first}")
        }
    }
}

#[cfg(unix)]
fn catalog_skill_problem(error: &dekopon_config::SkillError) -> String {
    use dekopon_config::SkillError;

    match error {
        SkillError::Read { path, source } => {
            format!(
                "{}: could not read skill ({})",
                path.display(),
                source.kind()
            )
        }
        SkillError::FrontMatter { path, source } => {
            format!(
                "{}: invalid skill front matter{}",
                path.display(),
                yaml_location(source)
            )
        }
        SkillError::InvalidName { path, .. } => format!("{}: invalid skill name", path.display()),
        SkillError::NameMismatch { path, .. } => {
            format!(
                "{}: skill name must equal its directory name",
                path.display()
            )
        }
        SkillError::MetadataValue { path, .. } => {
            format!("{}: skill metadata must be a scalar value", path.display())
        }
        SkillError::NotADirectory { .. }
        | SkillError::TooLarge { .. }
        | SkillError::NotUtf8 { .. }
        | SkillError::NameNotUtf8 { .. }
        | SkillError::OutsideRoot { .. }
        | SkillError::Symlink { .. }
        | SkillError::InsecureProjection { .. }
        | SkillError::ChangedDuringLoad { .. }
        | SkillError::NotRegular { .. }
        | SkillError::TooDeep { .. }
        | SkillError::TooManyResources { .. }
        | SkillError::ResourcesTooLarge { .. }
        | SkillError::MissingFrontMatter { .. }
        | SkillError::UnterminatedFrontMatter { .. }
        | SkillError::EmptyDescription { .. }
        | SkillError::DescriptionTooLong { .. } => error.to_string(),
    }
}

#[cfg(unix)]
async fn serve(
    config: &std::path::Path,
    shell_threads: u32,
    log: Option<dekopon_telemetry::LogFile>,
) -> ExitCode {
    let settings = dekopon_gatewayd::telemetry_settings(&config, dekopon_gatewayd::current_uid())
        .await
        .ok()
        .flatten();

    let logger_provider = dekopon_telemetry::optional_logger_provider(
        settings.as_ref().map(|telemetry| &telemetry.settings),
        "dekopon-gatewayd",
    );
    let logs_to_file = log.is_some();
    let mut install = Install::new(Console {
        format: ConsoleFormat::Json,
        writer: match log {
            Some(log) => ConsoleWriter::File {
                thread: "gw-log",
                log,
            },
            None => ConsoleWriter::Stdout("gw-stdout"),
        },
        filter: ConsoleFilter::Environment("info".to_owned()),
    })
    .with_trace_settings(
        settings.as_ref().map(|telemetry| &telemetry.settings),
        "dekopon-gatewayd",
        dekopon_gatewayd::OTEL_TRACE_FILTER,
    );
    if let Some(provider) = logger_provider {
        install = install.with_logs(provider, dekopon_gatewayd::OTEL_LOG_FILTER);
    }
    let telemetry = match install.install() {
        Ok(guard) => guard,
        Err(error) => {
            eprintln!("dekopon-gatewayd: could not install tracing subscriber: {error}");
            return ExitCode::FAILURE;
        }
    };

    let serving = execute(config, shell_threads);
    let result = if settings.is_some() {
        tokio::select! {
            biased;
            result = serving => result,
            never = dekopon_concurrency::report() => match never {},
        }
    } else {
        serving.await
    };
    let code = match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            dekopon_core::error_event!(
                event: "gateway_exit",
                class: "startup-or-serve",
                error: &error
            );
            if logs_to_file {
                eprintln!("dekopon-gatewayd: {}", error_chain(&error));
            }
            ExitCode::FAILURE
        }
    };

    match offload(move || telemetry.shutdown()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => dekopon_core::error_event!(
            event: "gateway_telemetry_shutdown_failed",
            class: "telemetry-shutdown",
            error: &error
        ),
        Err(error) => eprintln!(
            "dekopon-gatewayd: telemetry flush failed: {}",
            dekopon_core::TaskOutcome::from(error)
        ),
    }
    code
}

#[cfg(unix)]
async fn execute(config: &std::path::Path, shell_threads: u32) -> Result<(), AppError> {
    let mut terminate = signal(SignalKind::terminate()).map_err(AppError::Signal)?;
    let shutdown = async move {
        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                if let Err(error) = result {
                    dekopon_core::error_event!(
                        event: "gateway_signal_failed",
                        class: "signal-handler",
                        error: &error,
                        signal = "interrupt"
                    );
                }
            }
            _ = terminate.recv() => {}
        }
    };
    dekopon_gatewayd::run(config, shutdown, shell_threads)
        .await
        .map_err(AppError::Gateway)?;
    Ok(())
}

#[cfg(unix)]
#[derive(Debug, Error)]
enum AppError {
    #[error("could not install termination signal handler")]
    Signal(#[source] io::Error),
    #[error("gateway service failed")]
    Gateway(#[source] dekopon_gatewayd::GatewaydError),
}

#[cfg(all(test, unix))]
mod tests {
    use std::time::{Duration, Instant};

    use clap::{CommandFactory as _, Parser as _};
    use dekopon_gatewayd::cli::Cli;

    #[test]
    fn cli_definition_is_internally_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn exit_does_not_wait_for_blocking_work_that_outlived_its_session() {
        let started = Instant::now();
        let (running, is_running) = tokio::sync::oneshot::channel();
        let builder =
            super::runtime_builder(&Cli::parse_from(["gateway", "--config=gateway.yaml"])).unwrap();
        let value = super::bounded_runtime(builder, Duration::from_millis(50), async move {
            tokio::task::spawn_blocking(move || {
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "the receiver is awaited on the next line and its expect is the real \
                              assertion; a dropped receiver fails the test there, not here"
                )]
                let _ = running.send(());
                std::thread::sleep(Duration::from_secs(10));
            });
            is_running.await.expect("the blocking half is running");
            "served"
        })
        .expect("the runtime builds");

        assert_eq!(value, "served");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "exit waited on abandoned blocking work: {:?}",
            started.elapsed()
        );
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("dekopon-gatewayd requires Unix peer credentials and Unix-domain sockets");
    std::process::ExitCode::FAILURE
}

#[cfg(all(test, unix))]
mod runtime_sizing_tests {
    use super::*;
    use std::{collections::BTreeSet, process::Command, time::Duration};

    #[test]
    fn flags_and_environment() {
        const CHILD: &str = "DEKOPON_RUNTIME_SIZING_TEST";
        let variables = [
            "DEKOPON_WORKER_THREADS",
            "DEKOPON_BLOCKING_THREADS",
            "DEKOPON_BLOCKING_KEEP_ALIVE",
            "DEKOPON_SHELL_THREADS",
        ];
        let mode = std::env::var(CHILD).ok();
        let Some(mode) = mode else {
            for case in ["defaults", "environment", "0", "1", "2", "3"] {
                let mut child = Command::new(std::env::current_exe().unwrap());
                child
                    .args(["--exact", "runtime_sizing_tests::flags_and_environment"])
                    .env(CHILD, case);
                for (variable, value) in variables.iter().zip(["2", "3", "250ms", "4"]) {
                    if case == "defaults" {
                        child.env_remove(variable);
                    } else {
                        child.env(variable, value);
                    }
                }
                if let Ok(index) = case.parse::<usize>() {
                    child.env(variables[index], if index == 2 { "invalid" } else { "0" });
                }
                let output = child.output().unwrap();
                assert!(
                    output.status.success(),
                    "{case}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        };
        if mode.parse::<usize>().is_ok() {
            let error = Cli::try_parse_from(["daemon", "--config=unused.yaml"]).unwrap_err();
            assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
        } else {
            let cli = Cli::try_parse_from(["daemon", "--config=unused.yaml"]).unwrap();
            if mode == "defaults" {
                assert_eq!(cli.worker_threads, None);
                assert_eq!(cli.blocking_threads, None);
                assert_eq!(cli.blocking_keep_alive, None);
                assert_eq!(Some(cli.shell_threads.get() as usize), Some(32));
            } else {
                assert_eq!(cli.worker_threads.unwrap().get(), 2);
                assert_eq!(cli.blocking_threads.unwrap().get(), 3);
                assert_eq!(
                    Duration::from(cli.blocking_keep_alive.unwrap()),
                    Duration::from_millis(250)
                );
                assert_eq!(Some(cli.shell_threads.get() as usize), Some(4));
            }
            for argument in [
                "--worker-threads=0",
                "--blocking-threads=0",
                "--blocking-keep-alive=invalid",
                "--shell-threads=0",
            ] {
                let error =
                    Cli::try_parse_from(["daemon", "--config=unused.yaml", argument]).unwrap_err();
                assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
            }
        }
        let cli = Cli::try_parse_from([
            "daemon",
            "--config=unused.yaml",
            "--worker-threads=3",
            "--blocking-threads=4",
            "--blocking-keep-alive=500ms",
            "--shell-threads=5",
        ])
        .unwrap();
        assert_eq!(cli.worker_threads.unwrap().get(), 3);
        assert_eq!(cli.blocking_threads.unwrap().get(), 4);
        assert_eq!(
            Duration::from(cli.blocking_keep_alive.unwrap()),
            Duration::from_millis(500)
        );
        assert_eq!(Some(cli.shell_threads.get() as usize), Some(5));
    }

    #[test]
    fn runtime_thread_limits_are_cli_errors() {
        const CHILD: &str = "DEKOPON_RUNTIME_LIMIT_TEST";
        let arguments = ["daemon", "--config=unused.yaml"];
        if std::env::var_os(CHILD).is_some() {
            let cli = Cli::try_parse_from(arguments).unwrap();
            let error = runtime_builder(&cli).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ValueValidation);
            assert_eq!(error.exit_code(), 2);
            return;
        }
        let invalid_counts = [usize::MAX, usize::MAX - 512, MAX_RUNTIME_THREADS + 1];
        for count in invalid_counts {
            for flag in ["--worker-threads", "--blocking-threads"] {
                let cli = Cli::try_parse_from(
                    arguments
                        .into_iter()
                        .map(str::to_owned)
                        .chain([format!("{flag}={count}")]),
                )
                .unwrap();
                let error = runtime_builder(&cli).unwrap_err();
                assert_eq!(error.kind(), ErrorKind::ValueValidation);
                assert_eq!(error.exit_code(), 2);
            }
        }
        let variables = [
            "DEKOPON_WORKER_THREADS",
            "DEKOPON_BLOCKING_THREADS",
            "TOKIO_WORKER_THREADS",
        ];
        for count in invalid_counts {
            for variable in variables {
                let mut child = Command::new(std::env::current_exe().unwrap());
                child.args([
                    "--exact",
                    "runtime_sizing_tests::runtime_thread_limits_are_cli_errors",
                ]);
                for variable in variables {
                    child.env_remove(variable);
                }
                let output = child
                    .env(CHILD, "1")
                    .env(variable, count.to_string())
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{variable}={count}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }
    }

    #[test]
    fn configured_runtime_names_workers_and_blocking_threads() {
        let cli = Cli::parse_from([
            "daemon",
            "--config=unused.yaml",
            "--worker-threads=2",
            "--blocking-threads=1",
        ]);
        let runtime = runtime_builder(&cli).unwrap().build().unwrap();
        assert_eq!(runtime.metrics().num_workers(), 2);
        let workers = runtime.block_on(async {
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let mut tasks = tokio::task::JoinSet::new();
            for _ in 0..2 {
                let barrier = std::sync::Arc::clone(&barrier);
                tasks.spawn(async move {
                    let name = std::thread::current().name().unwrap().to_owned();
                    barrier.wait();
                    name
                });
            }
            let mut names = BTreeSet::new();
            while let Some(name) = tasks.join_next().await {
                names.insert(name.unwrap());
            }
            names
        });
        assert_eq!(
            workers,
            BTreeSet::from(["gw-rt-0".to_owned(), "gw-rt-1".to_owned()])
        );
        let blocking = runtime.block_on(async {
            tokio::task::spawn_blocking(|| std::thread::current().name().unwrap().to_owned())
                .await
                .unwrap()
        });
        assert!(blocking.starts_with("gw-rt-"));
        assert!(blocking.len() <= 15);
        runtime.shutdown_timeout(Duration::from_secs(1));
    }
}
