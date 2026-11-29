use std::{fmt, io::Write as _};

use dekopon_provider_sdk::{
    EffectKind, RiskLevel,
    clap::{Parser, Subcommand},
    provider::{
        Capability, Code, Failure, Http, Proposal, Provider, Request, Settings, Stdout, Usage,
        endpoint::Base,
    },
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

struct Control;

#[derive(Parser)]
#[command(name = "dekopon", version, about = "Inspect the current Dekopon agent")]
struct Command {
    #[command(subcommand)]
    resource: Resource,
}

#[derive(Subcommand)]
enum Resource {
    /// Inspect the current agent
    Agent {
        #[command(subcommand)]
        operation: AgentOperation,
    },
}

#[derive(Subcommand)]
enum AgentOperation {
    /// Read the configured model and limits for this agent's current route
    Inspect,
}

impl Provider for Control {
    const ID: &'static str = "gateway-control";
    const COMMAND_WORDS: &'static [&'static str] = &["dekopon"];
    const DESCRIPTION: &'static str = "Read the current gateway agent's route configuration";
    type Args = Command;
    type Capabilities = (Inspect,);

    fn propose(args: Self::Args, stdin_piped: bool) -> Result<Proposal<Self>, Usage> {
        if stdin_piped {
            return Err(Usage::new("dekopon agent inspect does not read stdin"));
        }
        match args.resource {
            Resource::Agent {
                operation: AgentOperation::Inspect,
            } => Ok(Proposal::to::<Inspect>(Input {})),
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Input {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    origin: Base,
}

struct Inspect;

impl Capability for Inspect {
    type Provider = Control;
    const NAME: &'static str = "agent.inspect";
    const DESCRIPTION: &'static str = "Inspect the agent admitted for the current conversation";
    const EFFECT: EffectKind = EffectKind::ReadOnly;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = Input;
    type Needs = (Http, Settings<Endpoint>);
    type Error = InspectError;

    fn run(
        _input: Input,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), InspectError> {
        let endpoint = settings
            .into_inner()
            .origin
            .join("/v1/agent")
            .map_err(|_error| InspectError::Endpoint)?;
        let request =
            Request::new("GET", endpoint.as_str()).map_err(|_error| InspectError::Endpoint)?;
        let response = http.send(request).map_err(|_error| InspectError::Request)?;
        if response.status != 200 {
            return Err(InspectError::Refused(response.status));
        }
        out.write_all(&response.body)
            .and_then(|()| out.write_all(b"\n"))
            .map_err(|_error| InspectError::Output)
    }
}

#[derive(Debug)]
enum InspectError {
    Endpoint,
    Request,
    Refused(u16),
    Output,
}

impl fmt::Display for InspectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Endpoint => f.write_str("invalid gateway endpoint"),
            Self::Request => f.write_str("the broker could not send the gateway control request"),
            Self::Refused(status) => {
                write!(f, "gateway inspection failed with HTTP status {status}")
            }
            Self::Output => f.write_str("could not write gateway inspection output"),
        }
    }
}

impl Failure for InspectError {
    fn code(&self) -> Code {
        Code::new(match self {
            Self::Endpoint => "invalid-endpoint",
            Self::Request => "http-failed",
            Self::Refused(_) => "gateway-refused",
            Self::Output => "output-failed",
        })
    }
}

dekopon_provider_sdk::export!(Control);
