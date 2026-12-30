use dekopon_agent::{
    BrokerLeg, BrokerLegError, ShellRuntime,
    prompt::{ScriptRuntime as _, bash_tool, turn_builtin_help},
};
use dekopon_broker_protocol::{BrokerClient, ClientError, ERROR_UNAUTHENTICATED};
use dekopon_concurrency::offload;
use dekopon_core::AgentId;
use dekopon_process::{CallBudget, ExitCode};
use tracing::Instrument as _;

use crate::{
    run::console_turn_span,
    session::{ConsoleOptions, SessionError, open_agent, smoke_claim},
};

#[derive(Debug)]
pub struct Printed {
    pub output: String,
    pub exit_code: ExitCode,
}

pub async fn run(
    client: BrokerClient,
    options: &ConsoleOptions,
    agent: AgentId,
    script: String,
) -> Result<Printed, SessionError> {
    async {
        let shell = open_shell(client, options, agent).await?;
        let span = tracing::Span::current();
        offload(move || {
            let _entered = span.enter();
            let _script = tracing::info_span!("console.script").entered();
            print(&shell, &script)
        })
        .await
        .map_err(|error| SessionError::Task(error.into()))
    }
    .instrument(console_turn_span())
    .await
}

pub async fn tool_text(
    client: BrokerClient,
    options: &ConsoleOptions,
    agent: AgentId,
) -> Result<String, SessionError> {
    let shell = open_shell(client, options, agent).await?;
    Ok(bash_tool(&shell, &turn_builtin_help(&shell.invoker)).description)
}

fn print(shell: &ShellRuntime<BrokerLeg>, script: &str) -> Printed {
    tracing::info!(name: "console.manual.script", target: "dekopon_tui::audit", script, "console.manual.script");
    let mut outcome = shell.run_for_model(script, shell.tool_output());
    if let Some(whole) = outcome.whole.take() {
        let id = shell.invoker.session_trace().to_string();
        let kept = shell.invoker.keep_output(&whole, id);
        let (preview, receipt) = whole.settle(kept);
        outcome.output = format!("{preview}\n{receipt}");
    }
    tracing::info!(name: "console.manual.output", target: "dekopon_tui::audit", output = outcome.output.as_str(), exit_code = outcome.exit_code.get(), "console.manual.output");
    Printed {
        output: outcome.output,
        exit_code: outcome.exit_code,
    }
}

async fn open_shell(
    client: BrokerClient,
    options: &ConsoleOptions,
    agent: AgentId,
) -> Result<ShellRuntime<BrokerLeg>, SessionError> {
    let subject = options.subject.clone();
    let invoker = open_agent(client, subject.clone(), agent.clone(), Some(smoke_claim()))
        .await
        .map_err(|error| match error {
            SessionError::Leg(BrokerLegError::Client(source)) if refused(&source) => {
                SessionError::Refused {
                    subject,
                    agent,
                    source: Box::new(source),
                }
            }
            other @ (SessionError::SocketUnresolved
            | SessionError::NoBroker { .. }
            | SessionError::Leg(_)
            | SessionError::Refused { .. }
            | SessionError::Task(_)) => other,
        })?;
    let limits = options.shell_limits;
    Ok(ShellRuntime {
        invoker,
        limits,
        calls: CallBudget::new(limits.max_capability_calls),
        threads: options.shell_threads.clone(),
    })
}

fn refused(error: &ClientError) -> bool {
    match error {
        ClientError::Remote { code, .. } => code == ERROR_UNAUTHENTICATED,
        ClientError::SessionRefused(_) => true,
        ClientError::SocketMetadata { .. }
        | ClientError::UnsafeSocket
        | ClientError::ConnectTimeout
        | ClientError::Connect { .. }
        | ClientError::PeerCredentials { .. }
        | ClientError::ServerIdentity { .. }
        | ClientError::Limits(_)
        | ClientError::Protocol { .. }
        | ClientError::MalformedRefusal { .. }
        | ClientError::UnexpectedResponse => false,
    }
}
