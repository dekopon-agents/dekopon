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
use std::{future::Future, io, process::ExitCode, task::Poll, time::Duration};

#[cfg(unix)]
use clap::{CommandFactory as _, Parser as _};
#[cfg(unix)]
use dekopon_core::{RuntimeThreads, Workers, error_chain};
#[cfg(unix)]
use dekopon_gatewayd::cli::Cli;
#[cfg(unix)]
use dekopon_telemetry::{Console, ConsoleFilter, ConsoleFormat, ConsoleWriter, Install};
#[cfg(unix)]
use futures_util::Stream;
#[cfg(unix)]
use thiserror::Error;
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};

#[cfg(unix)]
dekopon_shell::script_allocator!();

#[cfg(unix)]
const BLOCKING_EXIT_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(unix)]
fn main() -> ExitCode {
    dekopon_core::install_panic_hook();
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
    let builder = match runtime_threads(&cli).builder(Cli::command) {
        Ok(builder) => builder,
        Err(error) => return dekopon_core::render_cli_error(error, Cli::command()),
    };
    match &cli.command {
        Some(cli::Command::WaitingReminders { pid }) => {
            return match rustix::process::kill_process(*pid, rustix::process::Signal::USR1) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!(
                        "dekopon-gatewayd: could not send SIGUSR1 to {pid}: {error}. Check the gateway PID and run as its user."
                    );
                    ExitCode::FAILURE
                }
            };
        }
        Some(cli::Command::Fauxlack { command }) => {
            return talk(&cli, builder, dekopon_gatewayd::fauxlack::run(command));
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
            if options.quiet
                && let cli::AuthCommand::ChatGpt {
                    command: cli::ChatGptAuthCommand::Export { .. },
                } = &options.account
            {
                eprintln!(
                    "dekopon-gatewayd: remove --quiet from auth chatgpt export to write the credential to stdout"
                );
                return ExitCode::from(2);
            }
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
        dekopon_concurrency::Pool::install("gatewayd.blocking", runtime_threads(&cli).blocking);
        serve(
            config,
            cli.shutdown_wait.into(),
            cli.shell_threads.get(),
            log,
        )
        .await
    }) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("dekopon-gatewayd: could not start the async runtime: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(unix)]
fn talk(cli: &Cli, builder: tokio::runtime::Builder, talk: impl Future<Output = u8>) -> ExitCode {
    if cli.config.is_some() {
        eprintln!(
            "dekopon-gatewayd: fauxlack talks to a running gateway and takes no --config; name its socket with --socket"
        );
        return ExitCode::from(2);
    }
    // A read of stdin cannot be cancelled, so waiting for it would outlive the answer.
    match bounded_runtime(builder, Duration::ZERO, talk) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("dekopon-gatewayd: could not start the async runtime: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(unix)]
fn runtime_threads(cli: &Cli) -> RuntimeThreads {
    RuntimeThreads {
        workers: Workers::Pool(cli.worker_threads),
        blocking: cli.blocking_threads.map_or(8, std::num::NonZeroUsize::get),
        keep_alive: cli.blocking_keep_alive.map(Into::into),
        name: "gw-rt",
    }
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
    settings: Vec<dekopon_gatewayd::CheckedSetting>,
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
        settings: report.settings,
    };
    match check.output {
        cli::CheckFormat::Table => {
            for problem in &output.problems {
                println!("problem\t{problem}");
            }
            for warning in &output.warnings {
                println!("warning\t{warning}");
            }
            for setting in &output.settings {
                match serde_json::to_string(&setting.value) {
                    Ok(value) => println!(
                        "setting\t{}\t{}\t{value}\t{}",
                        setting.folder, setting.key, setting.set_by
                    ),
                    Err(error) => {
                        eprintln!("dekopon-gatewayd: could not render check output: {error}");
                        return ExitCode::FAILURE;
                    }
                }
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
        | GatewaydError::CatchupMarks { .. }
        | GatewaydError::Store(_)
        | GatewaydError::Proxy(_)
        | GatewaydError::ControlApi(_)
        | GatewaydError::Fauxlack(_)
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
        ConfigError::Empty { .. } | ConfigError::NotFound { .. } | ConfigError::Refused(_) => {
            error.to_string()
        }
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
        CatalogProblem::InstructionsRefused { source, .. } => source.to_string(),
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
        SkillError::Refused(_)
        | SkillError::NotADirectory { .. }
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
    shutdown_wait: Duration,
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

    let serving = execute(config, shutdown_wait, shell_threads);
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
async fn execute(
    config: &std::path::Path,
    shutdown_wait: Duration,
    shell_threads: u32,
) -> Result<(), AppError> {
    let signals = stop_signals()?;
    dekopon_gatewayd::run(config, signals, shutdown_wait, shell_threads)
        .await
        .map_err(AppError::Gateway)?;
    Ok(())
}

#[cfg(unix)]
fn stop_signals() -> Result<impl Stream<Item = ()> + Send, AppError> {
    let mut terminate = signal(SignalKind::terminate()).map_err(AppError::Signal)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(AppError::Signal)?;
    Ok(futures_util::stream::poll_fn(move |context| {
        if terminate.poll_recv(context).is_ready() || interrupt.poll_recv(context).is_ready() {
            Poll::Ready(Some(()))
        } else {
            Poll::Pending
        }
    }))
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
    use dekopon_core::{RuntimeThreads, Workers};
    use dekopon_gatewayd::cli::Cli;
    use futures_util::StreamExt as _;

    #[tokio::test]
    async fn a_second_signal_of_either_kind_is_kept_until_it_is_asked_for() {
        let mut signals = std::pin::pin!(super::stop_signals().unwrap());
        for pair in [["TERM", "TERM"], ["TERM", "INT"], ["INT", "TERM"]] {
            for signal in pair {
                let sent = std::process::Command::new("kill")
                    .args([&format!("-{signal}"), &std::process::id().to_string()])
                    .status()
                    .unwrap();
                assert!(sent.success());
                tokio::time::timeout(Duration::from_secs(10), signals.next())
                    .await
                    .unwrap()
                    .unwrap();
            }
        }
        assert!(futures_util::FutureExt::now_or_never(signals.next()).is_none());
    }

    #[test]
    fn a_stop_waits_only_when_the_flag_says_so() {
        let wait = |flag: &[&str]| {
            let arguments = ["gateway", "--config=gateway.yaml"];
            Duration::from(Cli::parse_from(arguments.iter().chain(flag)).shutdown_wait)
        };
        assert_eq!(wait(&[]), Duration::ZERO);
        assert_eq!(wait(&["--shutdown-wait=600s"]), Duration::from_secs(600));
    }

    #[test]
    fn blocking_threads_default_to_8_and_the_flags_size_the_runtime() {
        const CHILD: &str = "DEKOPON_TEST_RUNTIME_DEFAULTS_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::blocking_threads_default_to_8_and_the_flags_size_the_runtime",
                ])
                .env(CHILD, "1")
                .env_remove("DEKOPON_WORKER_THREADS")
                .env_remove("DEKOPON_BLOCKING_THREADS")
                .env_remove("DEKOPON_BLOCKING_KEEP_ALIVE")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let threads = |flags: &[&str]| {
            let arguments = ["gateway", "--config=gateway.yaml"];
            super::runtime_threads(&Cli::parse_from(arguments.iter().chain(flags)))
        };
        let sized = |workers, blocking, keep_alive| RuntimeThreads {
            workers: Workers::Pool(std::num::NonZeroUsize::new(workers)),
            blocking,
            keep_alive,
            name: "gw-rt",
        };
        assert_eq!(threads(&[]), sized(0, 8, None));
        assert_eq!(
            threads(&[
                "--worker-threads=3",
                "--blocking-threads=4",
                "--blocking-keep-alive=500ms",
            ]),
            sized(3, 4, Some(Duration::from_millis(500)))
        );
    }

    #[test]
    fn exit_does_not_wait_for_blocking_work_that_outlived_its_session() {
        let started = Instant::now();
        let (running, is_running) = tokio::sync::oneshot::channel();
        let builder =
            super::runtime_threads(&Cli::parse_from(["gateway", "--config=gateway.yaml"]))
                .builder(Cli::command)
                .unwrap();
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
