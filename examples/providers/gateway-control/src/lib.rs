use std::{
    fmt,
    io::{Read as _, Write as _},
};

use dekopon_provider_sdk::{
    EffectKind, RiskLevel,
    clap::{Parser, Subcommand},
    provider::{
        Capability, Code, Failure, Header, Http, Proposal, Provider, Request, Settings, Stdout,
        Usage, endpoint::Base, stdin,
    },
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

struct Control;

#[derive(Parser)]
#[command(
    name = "dekopon",
    version,
    about = "Inspect and configure the current Dekopon agent"
)]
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
    /// Run a child agent and print its answer
    Spawn {
        #[arg(long, value_parser = parse_model)]
        model: String,
        task: String,
    },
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
    const DESCRIPTION: &'static str = "Inspect the agent and manage its personal settings";
    type Args = Command;
    type Capabilities = (Inspect, ReadSettings, PatchSettings, Spawn);

    fn propose(args: Self::Args, stdin_piped: bool) -> Result<Proposal<Self>, Usage> {
        match args.resource {
            Resource::Agent {
                operation: AgentOperation::Spawn { model, task },
            } => Ok(Proposal::to::<Spawn>(SpawnInput { model, task })),
            _ if stdin_piped => Err(Usage::new("dekopon does not read stdin")),
            Resource::Agent {
                operation: AgentOperation::Inspect,
            } => Ok(Proposal::to::<Inspect>(Input {})),
            Resource::Settings {
                operation: SettingsOperation::Show,
            } => Ok(Proposal::to::<ReadSettings>(Input {})),
            Resource::Settings {
                operation: SettingsOperation::Patch { json },
            } => Ok(Proposal::to::<PatchSettings>(PatchInput { json })),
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
    type Error = ControlError;

    fn run(
        _input: Input,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), ControlError> {
        let request = gateway_request("GET", "/v1/agent", settings)?;
        send(&http, request, out)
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
        send(&http, request, out)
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
        let json = Header::text("content-type", "application/json")
            .map_err(|_error| ControlError::Endpoint)?;
        let request = gateway_request("PATCH", "/v1/settings", settings)?
            .with_header(json)
            .with_body(input.json.into_bytes());
        send(&http, request, out)
    }
}

const SUBAGENTS_PATH: &str = "/v1/subagents";

fn parse_model(model: &str) -> Result<String, &'static str> {
    let mut bytes = model.bytes();
    if model.len() <= 64
        && bytes
            .next()
            .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        && bytes.all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
    {
        Ok(model.to_owned())
    } else {
        Err("model must match [a-z0-9][a-z0-9._-]* and be at most 64 bytes")
    }
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SpawnInput {
    model: String,
    task: String,
}

struct Spawn;

impl Capability for Spawn {
    type Provider = Control;
    const NAME: &'static str = "agent.spawn";
    const DESCRIPTION: &'static str = "Run a child agent on the selected model";
    const EFFECT: EffectKind = EffectKind::ExternalWrite;
    const RISK: RiskLevel = RiskLevel::Medium;
    type Input = SpawnInput;
    type Needs = (Http, Settings<Endpoint>);
    type Error = ControlError;

    fn run(
        SpawnInput { model, task }: SpawnInput,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), Self::Error> {
        let model = parse_model(&model).map_err(|_| ControlError::Endpoint)?;
        let mut input = String::new();
        if let Some(mut stdin) = stdin() {
            stdin
                .read_to_string(&mut input)
                .map_err(|_| ControlError::Input)?;
        }
        let json =
            Header::text("content-type", "application/json").map_err(|_| ControlError::Endpoint)?;
        let body = serde_json::to_vec(&serde_json::json!({"task": task, "input": input}))
            .map_err(|_| ControlError::Input)?;
        let request = gateway_request("POST", &format!("{SUBAGENTS_PATH}/{model}"), settings)?
            .with_header(json)
            .with_body(body);
        send_response(&http, request, out, true)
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
        .map_err(|_error| ControlError::Endpoint)?;
    Request::new(method, endpoint.as_str()).map_err(|_error| ControlError::Endpoint)
}

fn send(http: &Http, request: Request, out: &mut Stdout) -> Result<(), ControlError> {
    send_response(http, request, out, false)
}

fn send_response(
    http: &Http,
    request: Request,
    out: &mut Stdout,
    spawn: bool,
) -> Result<(), ControlError> {
    let response = http.send(request).map_err(|_error| ControlError::Request)?;
    if response.status != 200 {
        return Err(if spawn {
            match response.status {
                401 => ControlError::SpawnRefused(
                    401,
                    "refused: gateway rejected the assertion".to_owned(),
                ),
                400 | 404 | 409 | 429 | 502 | 504 => {
                    let text = String::from_utf8_lossy(&response.body);
                    let line = text.lines().next().unwrap_or_default();
                    let prefix = if response.status == 400 {
                        "usage: "
                    } else {
                        ""
                    };
                    let mut output = format!("{prefix}{line}");
                    output.truncate(output.floor_char_boundary(512));
                    ControlError::SpawnRefused(response.status, output)
                }
                status => ControlError::Refused(status),
            }
        } else {
            ControlError::Refused(response.status)
        });
    }
    out.write_all(&response.body)
        .and_then(|()| out.write_all(b"\n"))
        .map_err(|_error| ControlError::Output)
}

#[derive(Debug)]
enum ControlError {
    Endpoint,
    Input,
    Request,
    Refused(u16),
    SpawnRefused(u16, String),
    Output,
}

impl fmt::Display for ControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Endpoint => f.write_str("invalid gateway endpoint"),
            Self::Input => f.write_str("could not read gateway input"),
            Self::SpawnRefused(_, message) => f.write_str(message),
            Self::Request => f.write_str("the broker could not send the gateway control request"),
            Self::Refused(status) => {
                write!(f, "gateway request failed with HTTP status {status}")
            }
            Self::Output => f.write_str("could not write gateway output"),
        }
    }
}

impl Failure for ControlError {
    fn code(&self) -> Code {
        Code::new(match self {
            Self::Endpoint => "invalid-endpoint",
            Self::Input => "input-failed",
            Self::SpawnRefused(400, _) => return Code::new("gateway-refused").exiting(2),
            Self::SpawnRefused(_, _) => "gateway-refused",
            Self::Request => "http-failed",
            Self::Refused(_) => "gateway-refused",
            Self::Output => "output-failed",
        })
    }
}

dekopon_provider_sdk::export!(Control);
