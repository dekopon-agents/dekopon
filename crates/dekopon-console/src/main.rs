#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn, join and drain freely; production sites carry their own expectation"
    )
)]

use std::{
    collections::HashSet,
    io::{self, IsTerminal as _, Write as _},
    path::{Path, PathBuf},
    process::ExitCode,
};

use clap::{CommandFactory as _, Parser, Subcommand, error::ErrorKind};
use dekopon_config::{LocalCatalog, load_discovered};
use dekopon_core::{AgentId, Subject};
use dekopon_process::ShellThreads;
use dekopon_tui::{App, ConsoleOptions, OperatorProfile, script, session::connect};
use serde::Deserialize;
use thiserror::Error;
mod access;
mod telemetry;

/// Work as an agent against a running Dekopon broker, with no model.
///
/// `run` sends one script and prints what the agent would read. With no command, a full-screen view
/// opens on a terminal.
#[derive(Clone, Debug, Parser)]
#[command(
    name = "dekopon-console",
    version,
    args_conflicts_with_subcommands = true
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,

    /// Idle container PID1: wait for termination; no catalog, broker or telemetry setup.
    ///
    /// Settings that read the environment are not refused beside it: a container sets them once for
    /// `kubectl exec` sessions, and PID1 inherits the same environment. It has no Tokio workers
    /// unless --worker-threads or DEKOPON_WORKER_THREADS is supplied.
    #[arg(long, conflicts_with_all = ["config", "socket", "agent", "profile", "profiles", "max_capability_calls"])]
    idle: bool,

    #[command(flatten)]
    session: SessionArgs,
}

impl Cli {
    fn session(&self) -> &SessionArgs {
        match &self.command {
            Some(Command::Run(run)) => &run.session,
            Some(Command::Access(_)) | None => &self.session,
        }
    }
}

#[derive(Clone, Debug, clap::Args)]
struct SessionArgs {
    /// Catalog agent to work as. `run` needs it or --profile; the full-screen view otherwise opens
    /// its picker.
    #[arg(long, value_name = "AGENT")]
    agent: Option<AgentId>,

    /// Subject DRN sessions propose on behalf of, such as `drn:slack:user:T0123ABC:U9XYZ`.
    ///
    /// The broker still has to hold an attestor grant covering its namespace and a mapping
    /// resolving it to a principal; declaring one here grants nothing at all. There is no default.
    #[arg(long, value_name = "SUBJECT", env = "DEKOPON_CONSOLE_SUBJECT")]
    subject: Option<Subject>,

    /// Path to a YAML or JSON agent catalog.
    #[arg(long, value_name = "PATH")]
    config: Option<PathBuf>,

    /// Broker socket path.
    ///
    /// Resolves as `dekopon-run` documents: this flag, then `$DEKOPON_BROKER_SOCKET`, then
    /// `$XDG_RUNTIME_DIR/dekopon/broker.sock`, then `$HOME/.local/run/dekopon/broker.sock`.
    #[arg(long, value_name = "PATH")]
    socket: Option<PathBuf>,

    /// Trusted UID owning the broker process; defaults to the caller's own.
    #[arg(long, value_name = "UID", env = "DEKOPON_BROKER_UID")]
    server_uid: Option<u32>,

    /// Operator-authored, read-only profile document.
    #[arg(long, value_name = "PATH")]
    profiles: Option<PathBuf>,

    /// Name of one authored profile, bound to its agent.
    #[arg(
        long,
        value_name = "NAME",
        requires = "profiles",
        conflicts_with = "subject"
    )]
    profile: Option<String>,

    /// Capability invocations one script may drive in total.
    #[arg(long, value_name = "COUNT", value_parser = clap::value_parser!(u32).range(1..=256))]
    max_capability_calls: Option<u32>,

    /// Optional OTLP YAML configuration.
    ///
    /// Without it, OTEL_EXPORTER_OTLP_ENDPOINT (when set) exports as dekopon-console over HTTP.
    #[arg(long, value_name = "PATH")]
    telemetry: Option<PathBuf>,

    /// Disable ANSI colors in diagnostics.
    #[arg(long)]
    no_color: bool,

    /// Increase diagnostics (`-v` for info, `-vv` for debug details).
    #[arg(short = 'v', action = clap::ArgAction::Count)]
    verbose: u8,

    /// Tokio worker threads (1 to 4096); otherwise TOKIO_WORKER_THREADS or the available CPU count.
    #[arg(long, env = "DEKOPON_WORKER_THREADS", value_name = "COUNT")]
    worker_threads: Option<std::num::NonZeroUsize>,
    /// Maximum additional Tokio blocking threads (1 to 4096; default: 512).
    #[arg(long, env = "DEKOPON_BLOCKING_THREADS", value_name = "COUNT")]
    blocking_threads: Option<std::num::NonZeroUsize>,
    /// Retire idle blocking threads after this duration (default: 10s).
    #[arg(long, env = "DEKOPON_BLOCKING_KEEP_ALIVE", value_name = "DURATION")]
    blocking_keep_alive: Option<humantime::Duration>,
    /// Maximum shell threads in the console: each command a script asks for takes one. A script's own
    /// process has the same number again for its pipes.
    #[arg(
        long,
        env = "DEKOPON_SHELL_THREADS",
        value_name = "COUNT",
        default_value = "16"
    )]
    shell_threads: std::num::NonZeroU32,
}

#[derive(Clone, Debug, Subcommand)]
enum Command {
    /// Run one whole script as an agent: print what it would read, exit with the script's code.
    #[command(long_about = RUN_HELP)]
    Run(RunArgs),
    /// Check a gateway and broker configuration offline: list what each person may do on each
    /// route, then every web call they may make that no login open to them is listed for.
    ///
    /// Exits 1 for such a call. A call that none of the agent's logins is listed for is a warning.
    /// Reminders and jobs are not covered.
    Access(access::Args),
}

const RUN_HELP: &str = "\
Run one whole script as an agent: print what it would read, exit with the script's code.

  dekopon-console run --agent reviewer --subject drn:slack:user:T0123ABC:U9XYZ 'fs ls'
  dekopon-console run --agent reviewer --subject drn:slack:user:T0123ABC:U9XYZ - < script.sh
  dekopon-console run --agent reviewer --subject drn:slack:user:T0123ABC:U9XYZ --tool-text

The script goes to the same shell as the agent's `bash` tool, with the same grants and the same
shortening of long output. Its stdout and stderr arrive together on stdout, as the agent reads them.
No model is called. Effects are real: a command that posts or writes does so.

Every run by the same subject as the same agent stands in one conversation of the console's own, so
a file kept with `fs put` is there for the next run, until the broker restarts or reclaims storage
that has sat idle.

Exit codes: the script's own, 124 when it is stopped after 30 seconds. With `error:` on stderr and
nothing on stdout, 1 is the console's: no broker, unknown agent, refused session. 2 with a usage
message is a wrong flag.";

#[derive(Clone, Debug, clap::Args)]
struct RunArgs {
    /// The script, as one argument; `-` reads it from stdin.
    #[arg(
        value_name = "SCRIPT",
        required_unless_present = "tool_text",
        conflicts_with = "tool_text"
    )]
    script: Option<String>,

    /// Print the text of the agent's `bash` tool, with its command words and their help, and run
    /// nothing. A chat adds only its words for status lines.
    #[arg(long)]
    tool_text: bool,

    #[command(flatten)]
    session: SessionArgs,
}

#[derive(Debug, Error)]
enum ConsoleError {
    #[error(transparent)]
    Access(#[from] access::AccessError),
    #[error(transparent)]
    Config(Box<dekopon_config::ConfigError>),
    #[error(transparent)]
    Session(#[from] dekopon_tui::SessionError),
    #[error(transparent)]
    Exit(#[from] dekopon_tui::ConsoleExit),
    #[error("could not start the console runtime")]
    Runtime(#[source] io::Error),
    #[error("could not locate the console's own executable, which runs its scripts")]
    Executable(#[source] io::Error),
    #[error("a program to run scripts in was already supplied")]
    ExecutableSupplied,
    #[error(transparent)]
    Telemetry(#[from] telemetry::TelemetryError),
    #[error(
        "no console identity: pass --subject <SUBJECT>, set DEKOPON_CONSOLE_SUBJECT, or select an authored --profile / defaultProfile; the broker must map the subject and authorize this console UID"
    )]
    NoSubject,
    #[error("no agent: pass --agent <AGENT>, or --profile <NAME> with --profiles <PATH>")]
    NoAgent,
    #[error("profile configuration: {0}")]
    Profile(String),
    #[error("unknown agent {agent} in the catalog, which has: {known}")]
    UnknownAgent { agent: AgentId, known: String },
    #[error(
        "the interactive console needs a TTY on stdin and stdout (use kubectl exec -it); `dekopon-console run` needs none"
    )]
    NoTerminal,
    #[error("could not read the script from stdin")]
    Script(#[source] io::Error),
    #[error("could not write to stdout; any script has already run")]
    Output(#[source] io::Error),
}

dekopon_shell::script_allocator!();

fn main() -> ExitCode {
    if let Some(code) = dekopon_shell::run_jq_worker_if_requested() {
        return code;
    }
    if let Some(code) = dekopon_shell::run_script_process_if_requested(limit_allocator) {
        return code;
    }
    let cli = Cli::parse();
    let builder = runtime_builder(&cli).unwrap_or_else(|error| error.exit());
    let result = match &cli.command {
        Some(Command::Run(args)) => {
            run_console(&args.session, builder, |runtime| run_script(args, runtime))
        }
        Some(Command::Access(args)) => check_access(args, builder).map(|()| ExitCode::SUCCESS),
        None if cli.idle => idle(builder).map(|()| ExitCode::SUCCESS),
        None => run_console(&cli.session, builder, |runtime| {
            full_screen(&cli.session, runtime).map(|()| ExitCode::SUCCESS)
        }),
    };
    match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {}", dekopon_tui::report::chain(&error));
            ExitCode::FAILURE
        }
    }
}

struct Selection {
    catalog: LocalCatalog,
    profiles: Vec<OperatorProfile>,
    profile: Option<OperatorProfile>,
    subject: Subject,
}

fn select(session: &SessionArgs) -> Result<Selection, ConsoleError> {
    let document = match &session.profiles {
        Some(path) => read_profiles(path)?,
        None => ProfilesDocument::default(),
    };
    let chosen = session.profile.as_ref().or_else(|| {
        if session.agent.is_none() {
            document.default_profile.as_ref()
        } else {
            None
        }
    });
    if session.profile.is_some()
        && !document
            .profiles
            .iter()
            .any(|p| Some(&p.name) == session.profile.as_ref())
    {
        return Err(ConsoleError::Profile(format!(
            "unknown profile {}",
            session.profile.as_deref().unwrap_or_default()
        )));
    }
    let matching: Vec<_> = session
        .agent
        .as_ref()
        .map(|agent| {
            document
                .profiles
                .iter()
                .filter(|p| &p.agent == agent)
                .collect()
        })
        .unwrap_or_default();
    if session.agent.is_some() && session.profile.is_none() && matching.len() > 1 {
        return Err(ConsoleError::Profile(
            "multiple profiles for --agent; select --profile".into(),
        ));
    }
    let initial = chosen
        .and_then(|name| document.profiles.iter().find(|p| &p.name == name))
        .or_else(|| {
            if session.profile.is_none() {
                matching.first().copied()
            } else {
                None
            }
        });
    if session.subject.is_some() && !document.profiles.is_empty() {
        return Err(ConsoleError::Profile(
            "--subject cannot be combined with authored --profiles; remove --subject or --profiles before opening the picker".into(),
        ));
    }
    if let (Some(agent), Some(profile)) = (&session.agent, initial)
        && agent != &profile.agent
    {
        return Err(ConsoleError::Profile(format!(
            "--agent {agent} conflicts with profile {} bound to {}",
            profile.name, profile.agent
        )));
    }
    if session.subject.is_none() && initial.is_none() && session.agent.is_none() {
        return Err(ConsoleError::NoSubject);
    }
    let catalog = load_discovered(session.config.clone())
        .map_err(|error| ConsoleError::Config(Box::new(error)))?;
    if let Some(agent) = &session.agent
        && catalog.agent(agent).is_none()
    {
        return Err(unknown_agent(agent, &catalog));
    }
    for profile in &document.profiles {
        if catalog.agent(&profile.agent).is_none() {
            return Err(unknown_agent(&profile.agent, &catalog));
        }
    }
    let subject = initial
        .map(|p| p.subject.clone())
        .or_else(|| session.subject.clone())
        .ok_or(ConsoleError::NoSubject)?;
    let profile = initial.cloned();
    Ok(Selection {
        catalog,
        profiles: document.profiles,
        profile,
        subject,
    })
}

fn unknown_agent(agent: &AgentId, catalog: &LocalCatalog) -> ConsoleError {
    ConsoleError::UnknownAgent {
        agent: agent.clone(),
        known: catalog
            .agents()
            .map(|agent| agent.metadata.name.as_str())
            .collect::<Vec<_>>()
            .join(", "),
    }
}

fn console_options(
    session: &SessionArgs,
    selection: &Selection,
    runtime: &tokio::runtime::Runtime,
) -> ConsoleOptions {
    let mut options = ConsoleOptions::new(
        selection.subject.clone(),
        ShellThreads::new(session.shell_threads.get(), runtime.handle().clone()),
    );
    options.profiles.clone_from(&selection.profiles);
    options.fixed_profile.clone_from(&session.profile);
    options.initial_agent = session.agent.clone().or_else(|| {
        session
            .profile
            .as_ref()
            .and(selection.profile.as_ref())
            .map(|profile| profile.agent.clone())
    });
    options.catalog.clone_from(&session.config);
    options.socket.clone_from(&session.socket);
    options.server_uid = session.server_uid;
    options.calls_override = session.max_capability_calls;
    if let Some(calls) = session.max_capability_calls.or_else(|| {
        selection
            .profile
            .as_ref()
            .and_then(|profile| profile.max_capability_calls)
    }) {
        options.shell_limits.max_capability_calls = calls;
    }
    options
}

fn run_script(args: &RunArgs, runtime: &tokio::runtime::Runtime) -> Result<ExitCode, ConsoleError> {
    let selection = select(&args.session)?;
    let options = console_options(&args.session, &selection, runtime);
    let agent = options.initial_agent.clone().ok_or(ConsoleError::NoAgent)?;
    let script = match args.script.as_deref() {
        Some("-") => Some(io::read_to_string(io::stdin()).map_err(ConsoleError::Script)?),
        Some(script) => Some(script.to_owned()),
        None => None,
    };
    let (client, _socket) = runtime.block_on(connect(&options))?;
    let Some(script) = script else {
        let text = runtime.block_on(script::tool_text(client, &options, agent))?;
        print_text(&text)?;
        return Ok(ExitCode::SUCCESS);
    };
    let printed = runtime.block_on(script::run(client, &options, agent, script))?;
    print_text(&printed.output)?;
    Ok(ExitCode::from(printed.exit_code.get()))
}

// The shell drops the last line's newline.
fn print_text(text: &str) -> Result<(), ConsoleError> {
    if text.is_empty() {
        return Ok(());
    }
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{text}")
        .and_then(|()| stdout.flush())
        .map_err(ConsoleError::Output)
}

fn full_screen(
    session: &SessionArgs,
    runtime: &tokio::runtime::Runtime,
) -> Result<(), ConsoleError> {
    let selection = select(session)?;
    validate_terminal(io::stdin().is_terminal(), io::stdout().is_terminal())?;
    let options = console_options(session, &selection, runtime);
    let agents = selection.catalog.agents().cloned().collect();

    // The runtime comes up before the screen does, because connecting proves a broker is actually
    // answering and that refusal has to reach a plain terminal rather than a frame the operator
    // then has to quit out of.
    let (client, socket) = runtime.block_on(connect(&options))?;
    tracing::debug!(
        component = "dekopon-console",
        socket_tier = socket.tier().label(),
        "opening the console",
    );

    let mut app = App::new(
        agents,
        selection.subject.to_string(),
        socket.path().display().to_string(),
    );
    if let Some(agent) = &options.initial_agent {
        app.selected_agent = app
            .agents
            .iter()
            .position(|candidate| candidate.metadata.name == agent.as_str())
            .expect("validated catalog agent");
    }
    app.profile = selection.profile.map(|profile| profile.name);
    runtime.block_on(dekopon_tui::run(app, client, options))?;
    Ok(())
}

fn validate_terminal(stdin_tty: bool, stdout_tty: bool) -> Result<(), ConsoleError> {
    if stdin_tty && stdout_tty {
        Ok(())
    } else {
        Err(ConsoleError::NoTerminal)
    }
}

#[cfg(test)]
mod mode_tests {
    use super::*;
    #[test]
    fn a_stuck_blocking_worker_cannot_hold_the_process_open() {
        use std::time::{Duration, Instant};
        const CHILD: &str = "DEKOPON_SHUTDOWN_TIMEOUT_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let (started, ready) = tokio::sync::oneshot::channel();
                tokio::task::spawn_blocking(move || {
                    assert!(started.send(()).is_ok());
                    std::thread::sleep(Duration::from_secs(2)); // deliberately ignores cancel
                });
                ready.await.unwrap();
            });
            shutdown_console_runtime(runtime, Duration::from_millis(20));
            return;
        }
        let start = Instant::now();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "mode_tests::a_stuck_blocking_worker_cannot_hold_the_process_open",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            start.elapsed() < Duration::from_millis(700),
            "blocking worker held process open: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn all_tty_combinations_are_explicit() {
        for (stdin, stdout) in [(false, false), (false, true), (true, false), (true, true)] {
            assert_eq!(validate_terminal(stdin, stdout).is_ok(), stdin && stdout);
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ProfilesDocument {
    default_profile: Option<String>,
    profiles: Vec<OperatorProfile>,
}

fn read_profiles(path: &Path) -> Result<ProfilesDocument, ConsoleError> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| ConsoleError::Profile(format!("{}: {error}", path.display())))?;
    let document: ProfilesDocument = serde_yaml::from_str(&text)
        .map_err(|error| ConsoleError::Profile(format!("{}: {error}", path.display())))?;
    let mut names = HashSet::new();
    for profile in &document.profiles {
        if profile.name.is_empty()
            || !profile
                .name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            || !names.insert(profile.name.as_str())
        {
            return Err(ConsoleError::Profile(format!(
                "invalid or duplicate profile name: {}",
                profile.name
            )));
        }
        if profile
            .max_capability_calls
            .is_some_and(|n| !(1..=256).contains(&n))
        {
            return Err(ConsoleError::Profile(format!(
                "invalid bounds in profile {}",
                profile.name
            )));
        }
    }
    if let Some(default) = &document.default_profile
        && !names.contains(default.as_str())
    {
        return Err(ConsoleError::Profile(format!(
            "defaultProfile {default} has no matching profile"
        )));
    }
    Ok(document)
}

const MAX_RUNTIME_THREADS: usize = 4096;

#[expect(
    clippy::disallowed_methods,
    reason = "owner: idle and check_access drop it when they finish; run_console uses shutdown_console_runtime; bound: one runtime, configured workers and blocking cap or Tokio defaults"
)]
fn runtime_builder(cli: &Cli) -> Result<tokio::runtime::Builder, clap::Error> {
    let session = cli.session();
    let workers = match session.worker_threads {
        None if cli.idle => 0,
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
    let blocking = session
        .blocking_threads
        .map_or(512, std::num::NonZeroUsize::get);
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

    let mut builder = if cli.idle && session.worker_threads.is_none() {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    };
    let next = std::sync::atomic::AtomicUsize::new(0);
    builder.enable_all().thread_name_fn(move || {
        let index = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % 100_000_000;
        format!("con-rt-{index}")
    });
    if workers > 0 {
        builder.worker_threads(workers);
    }
    builder.max_blocking_threads(blocking);
    if let Some(keep_alive) = session.blocking_keep_alive {
        builder.thread_keep_alive(keep_alive.into());
    }
    Ok(builder)
}

fn check_access(
    args: &access::Args,
    mut builder: tokio::runtime::Builder,
) -> Result<(), ConsoleError> {
    let runtime = builder.build().map_err(ConsoleError::Runtime)?;
    Ok(runtime.block_on(access::run(args))?)
}

fn idle(mut builder: tokio::runtime::Builder) -> Result<(), ConsoleError> {
    let runtime = builder.build().map_err(ConsoleError::Runtime)?;
    runtime.block_on(async {
        #[cfg(unix)] {
            let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).map_err(ConsoleError::Runtime)?;
            tokio::select! { _ = term.recv() => {}, result = tokio::signal::ctrl_c() => result.map_err(ConsoleError::Runtime)?, }
        }
        Ok(())
    })
}

fn run_console(
    session: &SessionArgs,
    mut builder: tokio::runtime::Builder,
    work: impl FnOnce(&tokio::runtime::Runtime) -> Result<ExitCode, ConsoleError>,
) -> Result<ExitCode, ConsoleError> {
    dekopon_shell::set_worker_executable(
        std::env::current_exe().map_err(ConsoleError::Executable)?,
    )
    .map_err(|_supplied| ConsoleError::ExecutableSupplied)?;
    let runtime = builder.build().map_err(ConsoleError::Runtime)?;
    let entered = runtime.enter();
    let telemetry = telemetry::initialize(
        session.telemetry.as_deref(),
        std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT"),
        session.verbose,
        session.no_color,
    )?;
    let result = work(&runtime);
    if telemetry.shutdown().is_err() {
        eprintln!("warning: {}", telemetry::TelemetryError::Shutdown);
    }
    drop(entered);
    // A script stopped at its limit may leave unabortable blocking work behind, and its output is
    // already printed; do not let runtime Drop wait for that worker forever.
    shutdown_console_runtime(runtime, std::time::Duration::from_secs(5));
    result
}

fn shutdown_console_runtime(runtime: tokio::runtime::Runtime, grace: std::time::Duration) {
    runtime.shutdown_timeout(grace);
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
            let error = Cli::try_parse_from(["daemon"]).unwrap_err();
            assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
        } else {
            let cli = Cli::try_parse_from(["daemon"]).unwrap();
            if mode == "defaults" {
                assert_eq!(cli.session.worker_threads, None);
                assert_eq!(cli.session.blocking_threads, None);
                assert_eq!(cli.session.blocking_keep_alive, None);
                assert_eq!(Some(cli.session.shell_threads.get() as usize), Some(16));
            } else {
                assert_eq!(cli.session.worker_threads.unwrap().get(), 2);
                assert_eq!(cli.session.blocking_threads.unwrap().get(), 3);
                assert_eq!(
                    Duration::from(cli.session.blocking_keep_alive.unwrap()),
                    Duration::from_millis(250)
                );
                assert_eq!(Some(cli.session.shell_threads.get() as usize), Some(4));
            }
            for argument in [
                "--worker-threads=0",
                "--blocking-threads=0",
                "--blocking-keep-alive=invalid",
                "--shell-threads=0",
            ] {
                let error = Cli::try_parse_from(["daemon", argument]).unwrap_err();
                assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
            }
        }
        let cli = Cli::try_parse_from([
            "daemon",
            "--worker-threads=3",
            "--blocking-threads=4",
            "--blocking-keep-alive=500ms",
            "--shell-threads=5",
        ])
        .unwrap();
        assert_eq!(cli.session.worker_threads.unwrap().get(), 3);
        assert_eq!(cli.session.blocking_threads.unwrap().get(), 4);
        assert_eq!(
            Duration::from(cli.session.blocking_keep_alive.unwrap()),
            Duration::from_millis(500)
        );
        assert_eq!(Some(cli.session.shell_threads.get() as usize), Some(5));
    }

    #[test]
    fn runtime_thread_limits_are_cli_errors() {
        const CHILD: &str = "DEKOPON_RUNTIME_LIMIT_TEST";
        let arguments = ["daemon"];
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
        let cli = Cli::parse_from(["daemon", "--worker-threads=2", "--blocking-threads=1"]);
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
            BTreeSet::from(["con-rt-0".to_owned(), "con-rt-1".to_owned()])
        );
        let blocking = runtime.block_on(async {
            tokio::task::spawn_blocking(|| std::thread::current().name().unwrap().to_owned())
                .await
                .unwrap()
        });
        assert!(blocking.starts_with("con-rt-"));
        assert!(blocking.len() <= 15);
        runtime.shutdown_timeout(Duration::from_secs(1));
    }
    #[test]
    fn idle_keeps_the_current_thread_scheduler_until_workers_are_selected() {
        let blocking = "--blocking-threads=2048";
        for (arguments, flavor) in [
            (
                vec!["console", "--idle"],
                tokio::runtime::RuntimeFlavor::CurrentThread,
            ),
            (
                vec!["console", "--idle", blocking],
                tokio::runtime::RuntimeFlavor::CurrentThread,
            ),
            (
                vec!["console", "--idle", "--worker-threads=1"],
                tokio::runtime::RuntimeFlavor::MultiThread,
            ),
        ] {
            let cli = Cli::parse_from(arguments);
            let runtime = runtime_builder(&cli).unwrap().build().unwrap();
            assert_eq!(runtime.handle().runtime_flavor(), flavor);
        }
    }
}
