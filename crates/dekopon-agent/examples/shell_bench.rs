use std::{
    io::{self, BufRead, Write},
    path::PathBuf,
    process::ExitCode,
    time::Instant,
};

use dekopon_agent::{BrokerLeg, BrokerLegError, IdSequence, ShellRuntime, prompt::ScriptRuntime};
use dekopon_broker_protocol::{
    Attestation, BrokerClient, ChatScopeClaim, ChatTransportKind, ClientError, Conversation,
    ConversationKind, FrameLimits, Trigger,
};
use dekopon_core::{AttestedSubject, IdentifierError, SubjectError};
use dekopon_process::{CallBudget, Limits, ShellThreads};
use thiserror::Error;

#[derive(Debug, Error)]
enum BenchError {
    #[error("usage: shell_bench SOCKET")]
    Usage,
    #[error("jq worker already registered at {0}")]
    Worker(PathBuf),
    #[error("benchmark I/O failed")]
    Io(#[from] io::Error),
    #[error("invalid benchmark subject")]
    Subject(#[from] SubjectError),
    #[error("invalid benchmark identity")]
    Identity(#[from] IdentifierError),
    #[error("could not create broker client")]
    Client(#[from] ClientError),
    #[error("could not open benchmark session")]
    Session(#[from] BrokerLegError),
    #[error("could not encode sample")]
    Sample(#[from] serde_json::Error),
}

fn attestation() -> Result<Attestation, BenchError> {
    Ok(Attestation::for_chat(
        AttestedSubject::one("drn:slack:user:t0bench:u0bench".parse()?)?,
        "bench".parse()?,
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            delivery: None,
            transport: "bench".parse()?,
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind: ConversationKind::Thread,
                container: Some("t0bench".to_owned()),
                id: "c0bench".to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            trigger: Trigger::Message,
        },
    ))
}

fn run() -> Result<(), BenchError> {
    let socket = std::env::args_os().nth(1).ok_or(BenchError::Usage)?;
    dekopon_shell::set_worker_executable(std::env::current_exe()?).map_err(BenchError::Worker)?;
    #[expect(
        clippy::disallowed_methods,
        reason = "owner: this benchmark worker drops the runtime at EOF; bound: two runtime threads"
    )]
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let client = BrokerClient::new(
        socket,
        rustix::process::getuid().as_raw(),
        FrameLimits::default(),
    )?;
    let mut leg = runtime.block_on(BrokerLeg::connect(client, Some(attestation()?)))?;
    let threads = ShellThreads::new(32, runtime.handle().clone());
    let limits = Limits::default();
    let mut stdout = io::stdout().lock();
    for path in io::stdin().lock().lines() {
        let script = std::fs::read_to_string(path?)?;
        let shell = ShellRuntime {
            invoker: leg.with_identifiers(IdSequence::for_session()),
            limits,
            calls: CallBudget::new(limits.max_capability_calls),
            threads: threads.clone(),
        };
        let start = Instant::now();
        let outcome = shell.run_script(&script, None);
        let wall_ms = start.elapsed().as_secs_f64() * 1000.0;
        leg = shell.invoker;
        serde_json::to_writer(
            &mut stdout,
            &serde_json::json!({
                "trace": leg.session_trace().to_string(),
                "wall_ms": wall_ms, "exit": outcome.exit_code.get(),
                "truncated": outcome.truncated, "output": outcome.output,
            }),
        )?;
        writeln!(stdout)?;
    }
    Ok(())
}

dekopon_shell::script_allocator!();

fn main() -> ExitCode {
    if let Some(code) = dekopon_shell::run_jq_worker_if_requested() {
        return code;
    }
    if let Some(code) = dekopon_shell::run_script_process_if_requested(limit_allocator) {
        return code;
    }
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("shell_bench: {}", dekopon_core::error_chain(&error));
            ExitCode::FAILURE
        }
    }
}
