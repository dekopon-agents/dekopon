mod logs;
mod message;
mod models;
mod spawn;

use std::{fmt, io};

use dekopon_provider_sdk::{
    EffectKind, RiskLevel,
    clap::{Args, Parser, Subcommand},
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

const MODELS_HINT: &str =
    "[if agent.models] run `dekopon agent models` to see what you can use (one request)";

const LOGS: &str = "[if agent.logs] `dekopon agent list` shows subagents in this chat. `dekopon agent logs s7` shows only runs you started. Each costs one call and returns up to 64 KiB. Pipe through grep or tail to keep less in chat.";

const PARALLEL: &str = "As a subagent, use a & b & wait to run independent work together. Use wait before answering. Your answer stops unfinished jobs and they never start a chat turn.";

const PICKUP: &str = "[if agent.message] If a finished subagent here already looked into this, message its ID whoever started it. It keeps what it read. Find the ID under the answer or in `jobs`. Run `dekopon agent message s7 \"Which test covers it?\"` to steer its next step or continue on the same model with your remaining budget. Use & for a background answer.";

struct Control;

#[derive(Parser)]
#[command(
    name = "dekopon",
    version,
    about = Control::DESCRIPTION,
    after_help = format!(
        "Examples and tips:\n  [if agent.inspect] dekopon agent inspect\n  [if settings.read] dekopon settings show  # what can change here, such as showing your commands, and what a reaction on an answer does\n  {MODELS_HINT}\n  [if agent.spawn] echo '2 + 2 = 5' | dekopon agent spawn --model NAME 'Check this claim.' &\n  [if agent.spawn] dekopon agent spawn --model NAME 'Check the tests.' & dekopon agent spawn --model NAME 'Check the docs.' & wait  # several at once\n  [if agent.spawn] In chat, for a long task, end the command with & and end your script. You can reply right away, and its answer starts your next turn here. Leave out & or use wait for an answer in this reply.\n  [if agent.spawn] {PARALLEL}\n  {PICKUP}\n  {LOGS}"
    )
)]
struct Command {
    #[command(subcommand)]
    resource: Resource,
}

#[derive(Subcommand)]
enum Resource {
    /// Work with the agent and its subagents
    Agent {
        #[command(subcommand)]
        operation: AgentOperation,
    },
    /// Show your commands while you work, set a template for the line under your answers in this conversation, or change personal settings
    Settings {
        #[command(subcommand)]
        operation: SettingsOperation,
    },
}

#[derive(Subcommand)]
enum AgentOperation {
    /// [if agent.logs] List running and ended subagents in this chat, newest first
    #[command(after_help = LOGS)]
    List,
    /// [if agent.logs] Read messages, commands, results and replies from your runs, including completed steps while running
    #[command(after_help = format!("{LOGS}\n[if agent.logs] For older steps, follow the first line, for example `dekopon agent logs s7 --before 41`."))]
    Logs(logs::Log),
    /// [if agent.inspect] Show this route's model and limits or check which config files are live
    #[command(
        after_help = "To check a merged change, pipe the long list through grep.\n  dekopon agent inspect --config | grep ' routes.yaml$'\nCompare column two with the file's sha from GitHub Contents at the merged revision."
    )]
    Inspect(InspectInput),
    /// [if agent.models] List models you can spawn and mark the current model with [you]
    Models,
    /// [if agent.spawn] Run a task on another model with optional text from stdin and print its answer
    #[command(after_help = format!(
        "Examples:\n  dekopon agent spawn --model reviewer --asset chat-asset:1001 'Describe this picture in full.'\n  dekopon agent spawn --model reviewer --effort high 'Prove that there are infinitely many primes.'\n\nTips:\n  A task can take minutes. In chat, use & to reply right away. Its answer starts your next turn.\n  {PARALLEL}\n  [if agent.message] In chat, once your script has ended, it can ask you a question. A script that waits has the answer in this turn, but can't be asked anything.\n  {PICKUP}\n  Under the answer you see how the run ended and what it used, for example [s7 completed · reviewer high · 190 s · 41k tokens, 83% cached].\n\n{MODELS_HINT}"
    ))]
    Spawn(SpawnInput),
    /// [if agent.message] Message a running or ended subagent or ask your parent
    #[command(
        after_help = format!("{PICKUP} An ended subagent prints its answer here. Use --steer only while it runs.\n\nA running subagent reads the message at its next step. A script it is running finishes first.\nMessaging a running subagent costs less than a new subagent, which would start without what this one has learned.\nYou read a question only after your script ends. While the script waits for a subagent, that one can't ask, and a question from any other waits too. To be asked, start them and end the script.\n\nExamples:\n  dekopon agent message s7 --asset chat-asset:1001 'Check this picture too.'\n  dekopon agent message s7 \"r-7313\"  # answer the ID shown in the question\n  dekopon agent message parent \"which release?\"")
    )]
    Message(MessageInput),
}

#[derive(Subcommand)]
enum SettingsOperation {
    /// Show the line template, its variables and a sample, and in Slack the progressDetail choices and what a reaction on an answer does here. In a Slack direct message, also show personal settings
    Show,
    /// Set or reset the line template or, in Slack, progressDetail. In a Slack direct message, also personal settings
    #[command(
        after_help = "progressDetail is what people see while you work: plain words (plain), the commands you run (detailed) or nothing (off). It starts with the next message and lasts until it is changed. In a direct message it is that person's own choice. In a channel or group it is one choice for everyone there, in every thread, and detailed shows them all your commands.\n\nShow your commands:\n  dekopon settings patch --json '{\"set\":{\"progressDetail\":\"detailed\"}}'\nGo back to the default:\n  dekopon settings patch --json '{\"reset\":[\"progressDetail\"]}'\n\nfooterTemplate is the line under your answers in this conversation. It lasts until the gateway restarts and wins over a saved footer. dekopon settings show lists its variables.\n\nSet it:\n  dekopon settings patch --json '{\"set\":{\"footerTemplate\":\"{{ total|int }} s{% if first_token > 5 %} 🐌 slow start{% endif %}\"}}'\nClear it:\n  dekopon settings patch --json '{\"reset\":[\"footerTemplate\"]}'\nAdd \"preview\":true beside set to see a sample without setting it."
    )]
    Patch {
        /// JSON object containing set and reset members
        #[arg(long)]
        json: String,
    },
}

impl Provider for Control {
    const ID: &'static str = "gateway-control";
    const COMMAND_WORDS: &'static [&'static str] = &["dekopon"];
    const DESCRIPTION: &'static str = "Inspect the agent, delegate tasks, message subagents, set the line under answers and manage personal settings";
    type Args = Command;
    type Capabilities = (
        Inspect,
        ReadSettings,
        PatchSettings,
        Spawn,
        models::Models,
        Message,
        logs::Logs,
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
                operation: AgentOperation::List,
            } => Proposal::to::<logs::Logs>(logs::Input {
                read: logs::Read::List {},
            }),
            Resource::Agent {
                operation: AgentOperation::Logs(input),
            } => Proposal::to::<logs::Logs>(logs::Input {
                read: logs::Read::Logs(input),
            }),
            Resource::Agent {
                operation: AgentOperation::Models,
            } => Proposal::to::<models::Models>(Input {}),
            Resource::Agent {
                operation: AgentOperation::Inspect(input),
            } => Proposal::to::<Inspect>(input),
            Resource::Settings {
                operation: SettingsOperation::Show,
            } => Proposal::to::<ReadSettings>(Input {}),
            Resource::Settings {
                operation: SettingsOperation::Patch { json },
            } => Proposal::to::<PatchSettings>(PatchInput { json }),
        };
        if stdin_piped {
            return Err(Usage::new("this command does not read stdin"));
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

#[derive(Args, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct InspectInput {
    /// List gateway and broker files as DAEMON BLOB PATH. This can cost thousands of tokens.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    config: bool,
}

struct Inspect;

impl Capability for Inspect {
    type Provider = Control;
    const NAME: &'static str = "agent.inspect";
    const DESCRIPTION: &'static str = "Inspect the agent admitted for the current conversation";
    const EFFECT: EffectKind = EffectKind::ReadOnly;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = InspectInput;
    type Needs = (Http, Settings<Endpoint>);
    type Error = ControlError;

    fn run(
        input: InspectInput,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), ControlError> {
        let request = gateway_request("GET", "/v1/agent", settings)?;
        send(
            &http,
            request,
            if input.config {
                Reply::Config
            } else {
                Reply::Route
            },
            out,
        )
    }
}

struct ReadSettings;

impl Capability for ReadSettings {
    type Provider = Control;
    const NAME: &'static str = "settings.read";
    const DESCRIPTION: &'static str = "Read the conversation's answer line template and, in Slack, how much progress it shows and what a reaction on an answer does. In a Slack direct message, also the user's effective settings";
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
    const DESCRIPTION: &'static str = "Set or reset the conversation's answer line template or, in Slack, how much progress it shows. In a Slack direct message, also the user's personal settings";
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
        #[derive(Deserialize)]
        struct Preview {
            #[serde(default)]
            preview: bool,
        }

        let reply = if let Ok(Preview { preview: true }) = serde_json::from_str(&input.json) {
            Reply::Json
        } else {
            Reply::Patch
        };
        let request = json_request("PATCH", "/v1/settings", settings, input.json.into_bytes())?;
        send(&http, request, reply, out)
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

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Route {
    agent: String,
    configured_model: String,
    max_steps: u32,
    max_capability_calls: u32,
}

#[derive(Deserialize)]
struct Inspection {
    config: ServingConfig,
}

#[derive(Deserialize)]
struct ServingConfig {
    gateway: Vec<ConfigFile>,
    broker: Vec<ConfigFile>,
}

#[derive(Deserialize)]
struct ConfigFile {
    path: String,
    blob: String,
}

enum Reply {
    Route,
    Config,
    Json,
    Patch,
    Answer,
    Pickup,
    JobHint,
    Question,
    Logs,
    Models,
}

impl Reply {
    fn failed(&self, code: HttpErrorCode) -> ControlError {
        use HttpErrorCode::*;
        let uncertain = match code {
            Timeout | Protocol | ResponseTooLarge | Internal => true,
            InvalidMethod | InvalidUri | InvalidHeader | RequestTooLarge | Denied
            | HostCallLimit | Dns | Connect | Tls => false,
        };
        match self {
            Self::Answer if uncertain => ControlError::UncertainSpawn(code),
            Self::Patch if uncertain => ControlError::UncertainPatch(code),
            Self::Question if uncertain => ControlError::UncertainQuestion(code),
            Self::Pickup if uncertain => ControlError::PickupFailed(code),
            Self::Logs if code == Denied => ControlError::LogsDenied,
            Self::Answer if code == Denied => ControlError::SpawnDenied,
            Self::JobHint | Self::Question | Self::Pickup if code == Denied => {
                ControlError::MessageDenied
            }
            Self::Pickup => ControlError::Unsent(code),
            Self::Route
            | Self::Config
            | Self::Json
            | Self::Patch
            | Self::Answer
            | Self::JobHint
            | Self::Question
            | Self::Logs
            | Self::Models => ControlError::Request(code),
        }
    }
}

fn send(http: &Http, request: Request, reply: Reply, out: &mut Stdout) -> Result<(), ControlError> {
    let response = http
        .send(request)
        .map_err(|error| reply.failed(error.code))?;
    if response.status != 200 {
        return Err(match (reply, response.status) {
            (Reply::Route | Reply::Config, status) | (Reply::Json | Reply::Patch, status @ 503) => {
                ControlError::Refused(status)
            }
            (
                Reply::Json
                | Reply::Patch
                | Reply::Answer
                | Reply::Pickup
                | Reply::JobHint
                | Reply::Question
                | Reply::Logs
                | Reply::Models,
                _,
            ) => spawn::refusal(response),
        });
    }
    render(reply, &response.body, out)
}

fn render(reply: Reply, body: &[u8], out: &mut impl io::Write) -> Result<(), ControlError> {
    let output = |error: io::Error| ControlError::Output(error.kind());
    match reply {
        Reply::Route => {
            let route: Route = serde_json::from_slice(body).map_err(ControlError::Inspection)?;
            let json = serde_json::to_string(&route).map_err(ControlError::Inspection)?;
            out.write_all(json.as_bytes()).map_err(output)?;
        }
        Reply::Config => {
            let Inspection { config } =
                serde_json::from_slice(body).map_err(ControlError::Inspection)?;
            for (daemon, files) in [("gateway", config.gateway), ("broker", config.broker)] {
                for file in files {
                    let path = file.path.replace('\r', "\\r").replace('\n', "\\n");
                    writeln!(out, "{daemon} {} {path}", file.blob).map_err(output)?;
                }
            }
            return Ok(());
        }
        Reply::Models => {
            let listing =
                serde_json::from_slice::<models::Listing>(body).map_err(ControlError::Listing)?;
            return write!(out, "{listing}").map_err(output);
        }
        Reply::Logs
        | Reply::Json
        | Reply::Patch
        | Reply::JobHint
        | Reply::Question
        | Reply::Answer
        | Reply::Pickup => out.write_all(body).map_err(output)?,
    }
    out.write_all(b"\n").map_err(output)
}

#[derive(Debug)]
enum ControlError {
    Endpoint(InvalidBase),
    Build(HttpBuildError),
    Request(HttpErrorCode),
    Refused(u16),
    InvalidModel,
    QualifiedModel,
    SpawnDenied,
    MessageDenied,
    LogsDenied,
    Unsent(HttpErrorCode),
    UncertainSpawn(HttpErrorCode),
    UncertainPatch(HttpErrorCode),
    PickupFailed(HttpErrorCode),
    Listing(serde_json::Error),
    Input(io::ErrorKind),
    TooLarge,
    Encode(serde_json::Error),
    EmptyMessage,
    LongMessage,
    UncertainQuestion(HttpErrorCode),
    Inspection(serde_json::Error),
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
            // The host supplies the denial and only the caller knows which advice applies.
            Self::SpawnDenied => Ok(()),
            Self::Unsent(code) => write!(f, "the message was not sent ({code})"),
            Self::UncertainSpawn(code) => write!(f, "the subagent may have started, but its answer was lost ({code}); `dekopon agent list`, if you have it, or `jobs` for background work shows whether it runs"),
            Self::UncertainPatch(code) => write!(f, "the settings may have been saved, but the answer was lost ({code}); look with `dekopon settings show`"),
            Self::PickupFailed(code) => write!(f, "could not get the subagent's answer ({code}). Check its work before starting again"),
            Self::LogsDenied => f.write_str("check jobs for background answers or ask for gateway-control.agent.logs"),
            Self::MessageDenied => f.write_str(
                "check a subagent with jobs, or put a question for the agent that started you in your final answer",
            ),
            Self::Listing(error) => write!(f, "could not read the gateway model list: {error}"),
            Self::QualifiedModel => f.write_str("use the short name, without the vendor"),
            Self::InvalidModel => {
                f.write_str("model must match [a-z0-9][a-z0-9._-]* and be at most 64 bytes")
            }
            Self::Input(kind) => write!(f, "could not read UTF-8 text from stdin: {kind}"),
            Self::TooLarge => {
                f.write_str("the task and input exceed the gateway request size limit")
            }
            Self::Encode(error) => write!(f, "could not encode the gateway request: {error}"),
            Self::EmptyMessage => {
                f.write_str("the message is empty; include text after the target")
            }
            Self::LongMessage => f.write_str("the message is over 8192 bytes as JSON; shorten it"),
            Self::UncertainQuestion(code) => write!(
                f,
                "the question may or may not have been sent: {code}; carry on, and put it in your final answer if no answer comes"
            ),
            Self::Inspection(error) => write!(
                f,
                "invalid inspection response: {error}. Check that the gateway and plugin versions match."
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
            Self::UncertainSpawn(_)
            | Self::UncertainPatch(_)
            | Self::UncertainQuestion(_)
            | Self::PickupFailed(_) => return Code::new("http-failed").exiting(5),
            Self::Request(_)
            | Self::Unsent(_)
            | Self::SpawnDenied
            | Self::LogsDenied
            | Self::MessageDenied => "http-failed",
            Self::Listing(_) => "invalid-response",
            Self::InvalidModel
            | Self::QualifiedModel
            | Self::Input(_)
            | Self::EmptyMessage
            | Self::LongMessage
            | Self::TooLarge
            | Self::OperationRefused(400, _) => {
                return Code::INVALID_INPUT;
            }
            Self::Encode(_) => "encoding-failed",
            Self::Inspection(_) => "invalid-inspection",
            Self::OperationRefused(429, _) => return Code::new("gateway-refused").exiting(75),
            Self::OperationRefused(500, _) => return Code::new("gateway-refused").exiting(5),
            Self::OperationRefused(504, _) => return Code::new("gateway-refused").exiting(124),
            Self::Refused(_) | Self::OperationRefused(_, _) => "gateway-refused",
            Self::Output(_) => "output-failed",
        })
    }
}

dekopon_provider_sdk::export!(Control);

#[cfg(test)]
mod tests;
