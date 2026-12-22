mod message;
mod models;
mod spawn;

use std::{
    fmt,
    io::{self, Write as _},
};

use dekopon_provider_sdk::{
    EffectKind, RiskLevel,
    clap::{Parser, Subcommand},
    provider::{
        Capability, Code, Failure, Header, Http, HttpBuildError, HttpErrorCode, Proposal, Provider,
        Request, Settings, Stdout, Usage,
        endpoint::{Base, InvalidBase},
    },
};
use message::{Message, MessageInput};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use spawn::{Spawn, SpawnInput};

const MODELS_HINT: &str = "run `dekopon agent models` to see what you can use";

struct Control;

#[derive(Parser)]
#[command(name = "dekopon", version, about = Control::DESCRIPTION)]
struct Command {
    #[command(subcommand)]
    resource: Resource,
}

#[derive(Subcommand)]
enum Resource {
    /// Inspect the agent, delegate a task or message a running subagent. `dekopon agent models` lists names in one gateway request
    Agent {
        #[command(subcommand)]
        operation: AgentOperation,
    },
    /// Read and update personal settings
    Settings {
        #[command(subcommand)]
        operation: SettingsOperation,
    },
}

#[derive(Subcommand)]
enum AgentOperation {
    /// Read the configured model and limits for this agent's current route
    Inspect,
    /// List models you can spawn and mark the current model with [you]
    Models,
    /// Run a task on another model with optional text from stdin and print its answer
    #[command(after_help = format!("Start it with & to message it while it runs. Use jobs to find its job number.\n{MODELS_HINT}"))]
    Spawn(SpawnInput),
    /// Send a message to a running subagent
    #[command(
        after_help = "It reads the message at its next step. A script it is running finishes first.\nA message costs less than a new subagent, which would start without what this one has learned.\n\nExample: dekopon agent message 3 \"wrap it up\""
    )]
    Message(MessageInput),
}

#[derive(Subcommand)]
enum SettingsOperation {
    /// Show the effective settings, defaults and field schema
    Show,
    /// Set or reset settings using the table schema
    Patch {
        /// JSON object containing set and reset members
        #[arg(long)]
        json: String,
    },
}

impl Provider for Control {
    const ID: &'static str = "gateway-control";
    const COMMAND_WORDS: &'static [&'static str] = &["dekopon"];
    const DESCRIPTION: &'static str =
        "Inspect the agent, delegate tasks, message subagents and manage personal settings";
    type Args = Command;
    type Capabilities = (
        Inspect,
        ReadSettings,
        PatchSettings,
        Spawn,
        models::Models,
        Message,
    );

    fn propose(args: Self::Args, stdin_piped: bool) -> Result<Proposal<Self>, Usage> {
        let proposal = match args.resource {
            Resource::Agent {
                operation: AgentOperation::Spawn(input),
            } => return Ok(Proposal::to::<Spawn>(input)),
            Resource::Agent {
                operation: AgentOperation::Message(input),
            } => Proposal::to::<Message>(input),
            Resource::Agent {
                operation: AgentOperation::Models,
            } => Proposal::to::<models::Models>(Input {}),
            Resource::Agent {
                operation: AgentOperation::Inspect,
            } => Proposal::to::<Inspect>(Input {}),
            Resource::Settings {
                operation: SettingsOperation::Show,
            } => Proposal::to::<ReadSettings>(Input {}),
            Resource::Settings {
                operation: SettingsOperation::Patch { json },
            } => Proposal::to::<PatchSettings>(PatchInput { json }),
        };
        if stdin_piped {
            return Err(Usage::new("only dekopon agent spawn reads stdin"));
        }
        Ok(proposal)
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
    type Error = ControlError;

    fn run(
        _input: Input,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), ControlError> {
        let request = gateway_request("GET", "/v1/agent", settings)?;
        send(&http, request, Reply::Json, out)
    }
}

struct ReadSettings;

impl Capability for ReadSettings {
    type Provider = Control;
    const NAME: &'static str = "settings.read";
    const DESCRIPTION: &'static str = "Read the described schema and the user's effective settings";
    const EFFECT: EffectKind = EffectKind::ReadOnly;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = Input;
    type Needs = (Http, Settings<Endpoint>);
    type Error = ControlError;

    fn run(
        _input: Input,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), Self::Error> {
        let request = gateway_request("GET", "/v1/settings", settings)?;
        send(&http, request, Reply::Json, out)
    }
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct PatchInput {
    /// JSON settings patch using the current schema and the set and reset members.
    json: String,
}

struct PatchSettings;

impl Capability for PatchSettings {
    type Provider = Control;
    const NAME: &'static str = "settings.patch";
    const DESCRIPTION: &'static str = "Set or reset fields on the user's personal settings table";
    const EFFECT: EffectKind = EffectKind::LocalWrite;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = PatchInput;
    type Needs = (Http, Settings<Endpoint>);
    type Error = ControlError;

    fn run(
        input: PatchInput,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), Self::Error> {
        let request = json_request("PATCH", "/v1/settings", settings, input.json.into_bytes())?;
        send(&http, request, Reply::Json, out)
    }
}

fn gateway_request(
    method: &str,
    path: &str,
    settings: Settings<Endpoint>,
) -> Result<Request, ControlError> {
    let endpoint = settings
        .into_inner()
        .origin
        .join(path)
        .map_err(ControlError::Endpoint)?;
    Request::new(method, endpoint).map_err(ControlError::Build)
}

fn json_request(
    method: &str,
    path: &str,
    settings: Settings<Endpoint>,
    body: Vec<u8>,
) -> Result<Request, ControlError> {
    let json = Header::text("content-type", "application/json").map_err(ControlError::Build)?;
    Ok(gateway_request(method, path, settings)?
        .with_header(json)
        .with_body(body))
}

enum Reply {
    Json,
    Answer,
    Message,
    Models,
}

fn send(http: &Http, request: Request, reply: Reply, out: &mut Stdout) -> Result<(), ControlError> {
    let response = http
        .send(request)
        .map_err(|error| match (&reply, error.code) {
            (
                Reply::Message,
                code @ (HttpErrorCode::Timeout
                | HttpErrorCode::Protocol
                | HttpErrorCode::ResponseTooLarge
                | HttpErrorCode::Internal),
            ) => ControlError::Uncertain(code),
            (Reply::Answer, HttpErrorCode::Denied) => ControlError::SpawnDenied,
            (Reply::Message, HttpErrorCode::Denied) => ControlError::MessageDenied,
            (_, code) => ControlError::Request(code),
        })?;
    if response.status != 200 {
        return Err(match reply {
            Reply::Json => ControlError::Refused(response.status),
            Reply::Answer | Reply::Message | Reply::Models => spawn::refusal(response),
        });
    }
    match reply {
        Reply::Models => {
            let listing = serde_json::from_slice::<models::Listing>(&response.body)
                .map_err(ControlError::Listing)?;
            write!(out, "{listing}")
        }
        Reply::Json | Reply::Message | Reply::Answer => out
            .write_all(&response.body)
            .and_then(|()| out.write_all(b"\n")),
    }
    .map_err(|error| ControlError::Output(error.kind()))
}

#[derive(Debug)]
enum ControlError {
    Endpoint(InvalidBase),
    Build(HttpBuildError),
    Request(HttpErrorCode),
    Refused(u16),
    InvalidModel,
    SpawnDenied,
    MessageDenied,
    Listing(serde_json::Error),
    Input(io::ErrorKind),
    TooLarge,
    Encode(serde_json::Error),
    EmptyMessage,
    LongMessage,
    Uncertain(HttpErrorCode),
    OperationRefused(u16, String),
    Output(io::ErrorKind),
}

impl fmt::Display for ControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Endpoint(error) => write!(f, "invalid gateway endpoint: {error}"),
            Self::Build(error) => write!(f, "invalid gateway request: {error}"),
            Self::Request(code) => write!(
                f,
                "the broker could not send the gateway control request: {code}"
            ),
            Self::SpawnDenied => f.write_str(MODELS_HINT),
            Self::MessageDenied => {
                f.write_str("use jobs to check progress while you wait for the answer")
            }
            Self::Listing(error) => write!(f, "could not read the gateway model list: {error}"),
            Self::InvalidModel => {
                f.write_str("model must match [a-z0-9][a-z0-9._-]* and be at most 64 bytes")
            }
            Self::Input(kind) => write!(f, "could not read UTF-8 text from stdin: {kind}"),
            Self::TooLarge => {
                f.write_str("the task and input exceed the gateway request size limit")
            }
            Self::Encode(error) => write!(f, "could not encode the gateway request: {error}"),
            Self::EmptyMessage => {
                f.write_str("the message is empty; include text after the job number")
            }
            Self::LongMessage => f.write_str("the message is over 8192 bytes as JSON; shorten it"),
            Self::Uncertain(code) => write!(
                f,
                "the message may or may not have been sent: {code}; check jobs before sending again"
            ),
            Self::OperationRefused(_, reason) => f.write_str(reason),
            Self::Refused(status) => {
                write!(f, "gateway request failed with HTTP status {status}")
            }
            Self::Output(kind) => write!(f, "could not write gateway output: {kind}"),
        }
    }
}

impl std::error::Error for ControlError {}

impl Failure for ControlError {
    fn code(&self) -> Code {
        Code::new(match self {
            Self::Endpoint(_) | Self::Build(_) => "invalid-endpoint",
            Self::Uncertain(_) | Self::Request(_) | Self::SpawnDenied | Self::MessageDenied => {
                "http-failed"
            }
            Self::Listing(_) => "invalid-response",
            Self::InvalidModel
            | Self::Input(_)
            | Self::EmptyMessage
            | Self::LongMessage
            | Self::TooLarge
            | Self::OperationRefused(400, _) => {
                return Code::INVALID_INPUT;
            }
            Self::Encode(_) => "encoding-failed",
            Self::Refused(_) | Self::OperationRefused(_, _) => "gateway-refused",
            Self::Output(_) => "output-failed",
        })
    }
}

dekopon_provider_sdk::export!(Control);

#[cfg(test)]
mod tests;
