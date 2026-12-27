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

const MODELS_HINT: &str = "run `dekopon agent models` to see what you can use";

const PICKUP: &str = "Find your helpers with dekopon agent history. Use dekopon agent message s7 'Finish.' to join a live run or start its next turn on the same model with your remaining budget. Job numbers and --steer never restart a helper.";

struct Control;

#[derive(Parser)]
#[command(
    name = "dekopon",
    version,
    about = Control::DESCRIPTION,
    after_help = format!("Examples:\n  dekopon settings show  # what can change here, such as showing your commands, and what a reaction on an answer does\n  dekopon agent models\n  gh pr diff 12 -R o/r | dekopon agent spawn --model NAME 'Find the bug in this change.'\n  dekopon agent spawn --model NAME 'Check the tests.' & dekopon agent spawn --model NAME 'Check the docs.' & wait  # several at once\n\nTips:\n  A long task: start the subagent with & and end your script. You can reply right away, people can write to you meanwhile, and its answer starts your next turn here.\n    gh pr diff 12 -R o/r | dekopon agent spawn --model NAME 'Find the bug in this change.' &\n  An answer you need in this reply: leave the & out, or end with wait when there are several.\n  {PICKUP}")
)]
struct Command {
    #[command(subcommand)]
    resource: Resource,
}

#[derive(Subcommand)]
enum Resource {
    /// Inspect the agent, delegate a task or message a running subagent or the agent that started you. `dekopon agent models` lists names in one gateway request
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
    /// Show this route's model and limits or check which config files are live
    #[command(
        after_help = "To check a merged change, pipe the long list through grep.\n  dekopon agent inspect --config | grep ' routes.yaml$'\nCompare column two with the file's sha from GitHub Contents at the merged revision."
    )]
    Inspect(InspectInput),
    /// List models you can spawn and mark the current model with [you]
    Models,
    /// Run a task on another model with optional text from stdin and print its answer
    #[command(after_help = format!(
        "Example: dekopon agent spawn --model reviewer --effort high 'Prove that there are infinitely many primes.'\n\nTips:\n  A task can take minutes. With & it works on after your reply, and its answer starts your next turn here.\n  Once your script has ended, it can ask you a question. A script that waits has the answer in this turn, but can't be asked anything.\n  To message it while it runs, start it with & and find its number with jobs.\n  A subagent that runs out of time answers with what it has, and its last line says so.\n\n{MODELS_HINT}"
    ))]
    Spawn(SpawnInput),
    /// List your helpers here. Give an ID to see why it stopped and its last three steps.
    #[command(
        after_help = "One request per page, at most 4 KiB. Kept for up to 24 hours after the last run or until restart.\n  dekopon agent history\n  dekopon agent history s7 --step 2\nRepeat the same command with --next CURSOR to read more."
    )]
    History(HistoryInput),
    /// Message a helper or ask your parent. An ended helper starts its next turn and prints its answer.
    #[command(
        after_help = format!("{PICKUP} Old commands never run on their own. Add & to work after your reply. The result comes back like any other job.\n\nA running subagent reads the message at its next step. A script it is running finishes first.\nMessaging a running subagent costs less than a new subagent, which would start without what this one has learned.\nYou read a question only after your script ends. While the script waits for a subagent, that one can't ask, and a question from any other waits too. To be asked, start them and end the script.\n\nExamples:\n  dekopon agent message 3.482913 \"r-7313\"  # answer the one that asked; its question shows this number\n  dekopon agent message 3 \"wrap it up\"  # tell every subagent in job 3\n  dekopon agent message 0 \"which release?\"")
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
        History,
        Message,
    );

    fn propose(args: Self::Args, stdin_piped: bool) -> Result<Proposal<Self>, Usage> {
        let proposal = match args.resource {
            Resource::Agent {
                operation: AgentOperation::Spawn(input),
            } => return Ok(Proposal::to::<Spawn>(input)),
            Resource::Agent {
                operation: AgentOperation::History(input),
            } => Proposal::to::<History>(input),
            Resource::Agent {
                operation: AgentOperation::Message(input),
            } => Proposal::to::<Message>(input),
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

#[derive(Args, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct HistoryInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    /// List commands in order
    #[arg(long, requires = "id", conflicts_with = "step")]
    #[serde(default)]
    calls: bool,
    /// Show one step with its input and result
    #[arg(long, requires = "id", value_name = "N")]
    #[serde(skip_serializing_if = "Option::is_none")]
    step: Option<std::num::NonZeroUsize>,
    /// Read the next page
    #[arg(long, value_name = "CURSOR")]
    #[serde(skip_serializing_if = "Option::is_none")]
    next: Option<String>,
}

struct History;

impl Capability for History {
    type Provider = Control;
    const NAME: &'static str = "agent.history";
    const DESCRIPTION: &'static str = "Read your helpers' recent runs, commands and results";
    const EFFECT: EffectKind = EffectKind::ReadOnly;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = HistoryInput;
    type Needs = (Http, Settings<Endpoint>);
    type Error = ControlError;

    fn run(
        input: HistoryInput,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), ControlError> {
        let body = serde_json::to_vec(&input).map_err(ControlError::Encode)?;
        let request = json_request("POST", "/v1/agent/history", settings, body)?;
        send(&http, request, Reply::Json, out)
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
    Answer,
    Pickup,
    Message,
    Question,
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
            (
                Reply::Question,
                code @ (HttpErrorCode::Timeout
                | HttpErrorCode::Protocol
                | HttpErrorCode::ResponseTooLarge
                | HttpErrorCode::Internal),
            ) => ControlError::UncertainQuestion(code),
            (Reply::Pickup, code) => ControlError::PickupFailed(code),
            (Reply::Answer, HttpErrorCode::Denied) => ControlError::SpawnDenied,
            (Reply::Message | Reply::Question, HttpErrorCode::Denied) => {
                ControlError::MessageDenied
            }
            (_, code) => ControlError::Request(code),
        })?;
    if response.status != 200 {
        return Err(match (reply, response.status) {
            (Reply::Route | Reply::Config, status) | (Reply::Json, status @ 503) => {
                ControlError::Refused(status)
            }
            (
                Reply::Json
                | Reply::Answer
                | Reply::Pickup
                | Reply::Message
                | Reply::Question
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
        Reply::Json | Reply::Message | Reply::Question | Reply::Answer | Reply::Pickup => {
            out.write_all(body).map_err(output)?
        }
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
    SpawnDenied,
    MessageDenied,
    PickupFailed(HttpErrorCode),
    Listing(serde_json::Error),
    Input(io::ErrorKind),
    TooLarge,
    Encode(serde_json::Error),
    EmptyMessage,
    LongMessage,
    Uncertain(HttpErrorCode),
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
            Self::SpawnDenied => f.write_str(MODELS_HINT),
            Self::PickupFailed(code) => write!(f, "could not get the helper's answer ({code}). Check its work before starting again"),
            Self::MessageDenied => f.write_str(
                "check a subagent with jobs, or put a question for the agent that started you in your final answer",
            ),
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
                f.write_str("the message is empty; include text after the target")
            }
            Self::LongMessage => f.write_str("the message is over 8192 bytes as JSON; shorten it"),
            Self::Uncertain(code) => write!(
                f,
                "the message may or may not have been sent: {code}; check jobs before sending again"
            ),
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
            Self::Uncertain(_)
            | Self::UncertainQuestion(_)
            | Self::Request(_)
            | Self::SpawnDenied
            | Self::PickupFailed(_)
            | Self::MessageDenied => "http-failed",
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
            Self::Inspection(_) => "invalid-inspection",
            Self::Refused(_) | Self::OperationRefused(_, _) => "gateway-refused",
            Self::Output(_) => "output-failed",
        })
    }
}

dekopon_provider_sdk::export!(Control);

#[cfg(test)]
mod tests;
