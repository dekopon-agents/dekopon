use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    env, io,
    net::SocketAddr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use dekopon_agent::prompt::HistoryLimits;
use dekopon_broker_protocol::{
    BrokerClient, BrokerSocketDiscovery, ChatIds, ChatTransportKind, ClientError, ConversationKind,
    DEFAULT_IO_TIMEOUT, DEFAULT_MAX_FRAME_BYTES, FolderPath, FrameLimits, ProtocolError,
    ResolvedBrokerSocket, gateway_control::ConfigFile,
};
use dekopon_concurrency::offload;
use dekopon_core::{
    AgentId, AttestedSubject, FileHygieneError, Subject,
    fragments::{self, FragmentError},
};
use dekopon_telemetry::{ExporterSettings, TelemetryError, Transport};
use rustls::pki_types::{CertificateDer, pem::PemObject as _};
use serde::Deserialize;
use thiserror::Error;

mod folders;
pub(crate) use folders::checked;
pub use folders::{CheckedSetting, FolderProblem, FolderSettings, FolderWarning};
mod listeners;
pub(crate) mod memory;
mod sources;
mod tool_output;
pub use listeners::{Listener, ListenerOwner};
use memory::{
    CaptureConfig, PolicyProblem, SelectionConfig, SummariesConfig, resolve_knobs, resolve_settings,
};
pub use memory::{MemoryKnobs, MemorySettings, ResolvedSettings};
#[cfg(test)]
pub(crate) use sources::read_gateway_regular_file_at;

use crate::{progress::ProgressDetail, session::DEFAULT_STRANGER_REPLY};

pub const CONFIG_API_VERSION: &str = "dekopon.dev/gatewayd/v1alpha1";
pub const HARD_MAX_CONFIG_BYTES: usize = 1024 * 1024;
pub const DEFAULT_MAX_CONCURRENT_SESSIONS: usize = 4;
pub const DEFAULT_MAX_JOBS: usize = 2;
pub const DEFAULT_MAX_STEPS: u32 = 100;
pub const DEFAULT_MAX_CAPABILITY_CALLS: u32 = 256;
pub const DEFAULT_SCRIPT_TIMEOUT_MS: u64 = 330_000;
const DEFAULT_MAX_DURATION: Duration = Duration::from_millis(1_800_000);
pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(120);
pub(crate) const DEFAULT_CONNECT_WINDOW: Duration = Duration::from_secs(30);
pub const DEFAULT_CONVERSATION_IDLE_TIMEOUT: Duration = Duration::from_secs(900);
pub const DEFAULT_CONVERSATION_MAX_TURNS: usize = 12;
pub const DEFAULT_CONVERSATION_MAX_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_CONVERSATIONS: usize = 1024;
pub const DEFAULT_STOP_WORDS: [&str; 2] = ["stop", "cancel"];
pub const SLACK_ENDPOINT: &str = "https://slack.com";
pub const DISCORD_ENDPOINT: &str = "https://discord.com";
pub const TELEGRAM_ENDPOINT: &str = "https://api.telegram.org";
pub const WHATSAPP_GRAPH_ENDPOINT: &str = "https://graph.facebook.com";

pub use fragments::GatewayApiVersion as ConfigApiVersion;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Steering {
    Abort,
    #[default]
    Boundary,
    Queue,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum WorkingReaction {
    #[default]
    Off,
    On,
    Auto,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum SeenReaction {
    #[default]
    Off,
    On,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ReactionConfig {
    #[serde(default)]
    pub working: Option<WorkingReaction>,
    #[serde(default)]
    pub seen: Option<SeenReaction>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum ProgressSurface {
    #[default]
    Off,
    Card,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct LivenessConfig {
    #[serde(default, deserialize_with = "null_as_default")]
    pub reaction: ReactionConfig,
    pub progress: Option<ProgressSurface>,
    pub stream: Option<bool>,
    #[serde(
        default,
        deserialize_with = "serde_yaml::with::singleton_map::deserialize"
    )]
    pub strangers: Option<StrangerReply>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub enum StrangerReply {
    Silent,
    Reply(String),
}

impl Default for StrangerReply {
    fn default() -> Self {
        Self::Reply(DEFAULT_STRANGER_REPLY.to_owned())
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LivenessSettings {
    pub working: WorkingReaction,
    pub seen: SeenReaction,
    pub progress: ProgressSurface,
    pub stream: bool,
}

impl LivenessConfig {
    #[must_use]
    pub fn settings(&self) -> LivenessSettings {
        LivenessSettings {
            working: self.reaction.working.unwrap_or_default(),
            seen: self.reaction.seen.unwrap_or_default(),
            progress: self.progress.unwrap_or_default(),
            stream: self.stream.unwrap_or_default(),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct ResolvedLiveness {
    pub settings: LivenessSettings,
    pub strangers: StrangerReply,
}

fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

// A map read straight into a BTreeMap keeps the last of two equal keys; a YAML value refuses them.
fn unique_map<'de, D, K, T>(deserializer: D) -> Result<BTreeMap<K, T>, D::Error>
where
    D: serde::Deserializer<'de>,
    K: Ord + serde::de::DeserializeOwned,
    T: serde::de::DeserializeOwned,
{
    let value = serde_yaml::Value::deserialize(deserializer)?;
    serde_yaml::from_value(value).map_err(serde::de::Error::custom)
}

const MODEL_MAP: &str = "a map keyed by model name, e.g. models: {local: {kind: openaiCompatible, endpoint: 'http://127.0.0.1:8080/v1', model: qwen, timeoutMs: 15000}}";

#[derive(Clone, Debug)]
pub struct RegisteredModels {
    models: Vec<ModelConfig>,
    implicit: BTreeSet<String>,
    fragment_files: Option<BTreeMap<String, PathBuf>>,
}

impl std::ops::Deref for RegisteredModels {
    type Target = [ModelConfig];

    fn deref(&self) -> &Self::Target {
        &self.models
    }
}

fn registered_models<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<RegisteredModels, D::Error> {
    use serde::de::{Error as _, MapAccess, Visitor, value::MapAccessDeserializer};
    use serde_yaml::Value;

    struct Models;

    impl<'de> Visitor<'de> for Models {
        type Value = RegisteredModels;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(MODEL_MAP)
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            let entries: BTreeMap<String, Value> = unique_map(MapAccessDeserializer::new(map))?;
            let mut models = Vec::with_capacity(entries.len());
            let mut implicit = BTreeSet::new();
            let mut problems = Vec::new();
            for (name, mut settings) in entries {
                if let Some(fields) = settings.as_mapping_mut()
                    && fields
                        .insert(Value::from("name"), Value::String(name.clone()))
                        .is_some()
                {
                    problems.push(format!(
                        "model {name:?}: remove the name field, the map key already names the model"
                    ));
                }
                match fragments::model_mount(&mut settings) {
                    Ok(true) => {
                        implicit.insert(name.clone());
                    }
                    Ok(false) => {}
                    Err(error) => problems.push(format!("model {name:?}: {error}")),
                }
                match serde_yaml::from_value(settings) {
                    Ok(model) => models.push(model),
                    Err(source) => problems.push(format!("model {name:?}: {source}")),
                }
            }
            if problems.is_empty() {
                Ok(RegisteredModels {
                    models,
                    implicit,
                    fragment_files: None,
                })
            } else {
                Err(A::Error::custom(problems.join("\n")))
            }
        }
    }

    deserializer.deserialize_any(Models)
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GatewaydConfig {
    #[serde(default)]
    tool_output: tool_output::Config,
    pub api_version: ConfigApiVersion,
    pub catalog_path: PathBuf,
    pub system_instructions: Option<String>,
    #[serde(default)]
    pub private_prompt_overrides: bool,
    #[serde(default, deserialize_with = "unique_map")]
    pub listen_models: BTreeMap<AgentId, String>,
    #[serde(default)]
    pub broker: BrokerConfig,
    pub transports: Vec<TransportConfig>,
    #[serde(default)]
    pub fauxlack: Option<crate::fauxlack::FauxlackConfig>,
    #[serde(deserialize_with = "registered_models")]
    pub models: RegisteredModels,
    #[serde(default, rename = "extraCABundles")]
    pub extra_ca_bundles: Vec<PathBuf>,
    #[serde(default, deserialize_with = "folders::read")]
    pub routes: BTreeMap<String, FolderSettings>,
    #[serde(default)]
    pub stop_words: Option<Vec<String>>,
    #[serde(default)]
    pub sessions: SessionsConfig,
    #[serde(default)]
    pub shutdown_grace_ms: Option<u64>,
    #[serde(default)]
    pub telemetry: Option<TelemetryConfig>,
    #[serde(default)]
    pub metering: Option<crate::metering::MeteringConfig>,
    #[serde(default)]
    pub proxy: Option<crate::proxy::ProxyConfig>,
    #[serde(default)]
    pub control_api: Option<crate::control::ControlConfig>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub probe: ProbeConfig,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ProbeConfig {
    #[serde(default = "default_probe_max_output_tokens")]
    pub max_output_tokens: NonZeroU32,
}

impl Default for ProbeConfig {
    fn default() -> Self {
        Self {
            max_output_tokens: default_probe_max_output_tokens(),
        }
    }
}

const fn default_probe_max_output_tokens() -> NonZeroU32 {
    NonZeroU32::MIN.saturating_add(1023)
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct BrokerConfig {
    #[serde(default)]
    pub socket_path: Option<PathBuf>,
    #[serde(default)]
    pub server_uid: Option<u32>,
    #[serde(default)]
    pub max_frame_bytes: Option<usize>,
    #[serde(default)]
    pub io_timeout_ms: Option<u64>,
    #[serde(default)]
    pub connect_window_ms: Option<u64>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(
    tag = "kind",
    deny_unknown_fields,
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum TransportConfig {
    Fauxlack {
        name: String,
        server: String,
        bot: String,
    },
    SlackSocketMode {
        name: String,
        app_token_env: String,
        bot_token_env: String,
        #[serde(default)]
        endpoint: Option<String>,
    },
    DiscordGateway {
        name: String,
        bot_token_env: String,
        #[serde(default)]
        message_content: bool,
        #[serde(default)]
        endpoint: Option<String>,
    },
    WhatsappCloudApi {
        name: String,
        app_secret_env: String,
        verify_token_env: String,
        access_token_env: String,
        bind: SocketAddr,
        callback_path: String,
        waba_id: String,
        phone_number_id: String,
        graph_api_version: String,
        #[serde(default)]
        graph_endpoint: Option<String>,
    },
    GithubWebhook {
        name: String,
        #[serde(default, deserialize_with = "receives_present")]
        receives: Option<BTreeMap<String, Vec<GithubEvent>>>,
        bind: SocketAddr,
        secret_env: String,
    },
    CheckWebhook {
        name: String,
        bind: SocketAddr,
        secret_env: String,
        #[serde(deserialize_with = "one_subject")]
        subject: AttestedSubject,
        #[serde(
            default = "default_check_limit_ms",
            deserialize_with = "deserialize_timer_millis"
        )]
        limit_ms: u32,
    },
    TelegramLongPoll {
        name: String,
        bot_token_env: String,
        #[serde(default)]
        endpoint: Option<String>,
    },
}

const fn default_check_limit_ms() -> u32 {
    5 * 60 * 1000
}

fn one_subject<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<AttestedSubject, D::Error> {
    AttestedSubject::one(Subject::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

fn deserialize_timer_millis<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<u32, D::Error> {
    let millis = u32::deserialize(deserializer)?;
    if Instant::now()
        .checked_add(Duration::from_millis(u64::from(millis)))
        .is_none()
    {
        return Err(serde::de::Error::custom(
            "duration cannot be represented as a timer deadline",
        ));
    }
    Ok(millis)
}

impl TransportConfig {
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Fauxlack { name, .. }
            | Self::SlackSocketMode { name, .. }
            | Self::DiscordGateway { name, .. }
            | Self::WhatsappCloudApi { name, .. }
            | Self::GithubWebhook { name, .. }
            | Self::CheckWebhook { name, .. }
            | Self::TelegramLongPoll { name, .. } => name,
        }
    }

    #[must_use]
    pub const fn chat_kind(&self) -> ChatTransportKind {
        match self {
            Self::Fauxlack { .. } => ChatTransportKind::Fauxlack,
            Self::SlackSocketMode { .. } => ChatTransportKind::Slack,
            Self::DiscordGateway { .. } => ChatTransportKind::Discord,
            Self::WhatsappCloudApi { .. } => ChatTransportKind::Whatsapp,
            Self::GithubWebhook { .. } => ChatTransportKind::Github,
            Self::CheckWebhook { .. } => ChatTransportKind::Local,
            Self::TelegramLongPoll { .. } => ChatTransportKind::Telegram,
        }
    }

    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Fauxlack { .. } => "fauxlack",
            Self::SlackSocketMode { .. } => "slackSocketMode",
            Self::DiscordGateway { .. } => "discordGateway",
            Self::WhatsappCloudApi { .. } => "whatsappCloudApi",
            Self::GithubWebhook { .. } => "githubWebhook",
            Self::CheckWebhook { .. } => "checkWebhook",
            Self::TelegramLongPoll { .. } => "telegramLongPoll",
        }
    }

    pub(crate) fn env_names(&self) -> Vec<&str> {
        match self {
            Self::Fauxlack {
                name: _,
                server: _,
                bot: _,
            } => Vec::new(),
            Self::SlackSocketMode {
                name: _,
                app_token_env,
                bot_token_env,
                endpoint: _,
            } => vec![app_token_env, bot_token_env],
            Self::DiscordGateway {
                name: _,
                bot_token_env,
                message_content: _,
                endpoint: _,
            } => vec![bot_token_env],
            Self::WhatsappCloudApi {
                name: _,
                app_secret_env,
                verify_token_env,
                access_token_env,
                bind: _,
                callback_path: _,
                waba_id: _,
                phone_number_id: _,
                graph_api_version: _,
                graph_endpoint: _,
            } => vec![app_secret_env, verify_token_env, access_token_env],
            Self::GithubWebhook {
                name: _,
                receives: _,
                bind: _,
                secret_env,
            }
            | Self::CheckWebhook {
                name: _,
                bind: _,
                secret_env,
                subject: _,
                limit_ms: _,
            } => vec![secret_env],
            Self::TelegramLongPoll {
                name: _,
                bot_token_env,
                endpoint: _,
            } => vec![bot_token_env],
        }
    }

    const fn endpoint_mut(&mut self) -> Option<(&mut Option<String>, &'static str)> {
        match self {
            Self::SlackSocketMode { endpoint, .. } => Some((endpoint, SLACK_ENDPOINT)),
            Self::DiscordGateway { endpoint, .. } => Some((endpoint, DISCORD_ENDPOINT)),
            Self::TelegramLongPoll { endpoint, .. } => Some((endpoint, TELEGRAM_ENDPOINT)),
            Self::WhatsappCloudApi { graph_endpoint, .. } => {
                Some((graph_endpoint, WHATSAPP_GRAPH_ENDPOINT))
            }
            Self::Fauxlack { .. } | Self::GithubWebhook { .. } | Self::CheckWebhook { .. } => None,
        }
    }
}

#[derive(serde::Serialize, Clone, Debug, Deserialize, PartialEq)]
#[serde(
    tag = "kind",
    deny_unknown_fields,
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ModelConfig {
    Bedrock {
        #[serde(skip)]
        ca_bundles: Arc<[dekopon_core::Redacted<String>]>,
        name: String,
        region: String,
        model: String,
        description: Option<String>,
        effort: Option<dekopon_core::Effort>,
        #[serde(skip_serializing_if = "Option::is_none")]
        login: Option<dekopon_core::SecretDrn>,
        api_key_env: Option<String>,
        timeout_ms: u64,
        #[serde(default)]
        classes: Vec<String>,
    },
    OpenaiCompatible {
        #[serde(skip)]
        ca_bundles: Arc<[dekopon_core::Redacted<String>]>,
        name: String,
        endpoint: String,
        model: String,
        description: Option<String>,
        effort: Option<dekopon_core::Effort>,
        #[serde(default)]
        api_key_env: Option<String>,
        timeout_ms: u64,
        #[serde(default = "default_model_stream")]
        stream: bool,
        generation: Option<OpenAiCompatibleGeneration>,
        #[serde(default)]
        classes: Vec<String>,
        #[serde(default)]
        modalities: Vec<Modality>,
    },
    Openrouter {
        #[serde(skip)]
        ca_bundles: Arc<[dekopon_core::Redacted<String>]>,
        name: String,
        model: String,
        description: Option<String>,
        effort: Option<dekopon_core::Effort>,
        api_key_env: String,
        timeout_ms: u64,
        #[serde(default)]
        classes: Vec<String>,
        #[serde(default)]
        modalities: Vec<Modality>,
        generation: Option<dekopon_model::openrouter::settings::Generation>,
        routing: Option<dekopon_model::openrouter::settings::Routing>,
        cache: Option<dekopon_model::openrouter::settings::Cache>,
    },
    ChatgptSubscription {
        #[serde(skip)]
        ca_bundles: Arc<[dekopon_core::Redacted<String>]>,
        name: String,
        model: String,
        description: Option<String>,
        effort: Option<dekopon_core::Effort>,
        #[serde(default)]
        auth_file: Option<PathBuf>,
        timeout_ms: u64,
        #[serde(default)]
        classes: Vec<String>,
        #[serde(default)]
        modalities: Vec<ImageModality>,
    },
    Anthropic {
        #[serde(skip)]
        ca_bundles: Arc<[dekopon_core::Redacted<String>]>,
        name: String,
        model: String,
        description: Option<String>,
        effort: Option<dekopon_core::Effort>,
        api_key_env: String,
    },
}

#[derive(serde::Serialize, Clone, Copy, Debug, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct OpenAiCompatibleGeneration {
    max_output_tokens: Option<NonZeroU32>,
    #[serde(default)]
    pub(crate) token_param: dekopon_model::openai::TokenParam,
}

impl OpenAiCompatibleGeneration {
    pub(crate) fn output_limit(self) -> NonZeroU32 {
        self.max_output_tokens
            .unwrap_or(dekopon_model::model::DEFAULT_MAX_OUTPUT_TOKENS)
    }
}

const fn default_model_stream() -> bool {
    true
}

#[derive(serde::Serialize, Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum Modality {
    Image,
    Audio(Vec<dekopon_model::model::AudioFormat>),
}

#[derive(serde::Serialize, Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum ImageModality {
    Image,
}

pub(crate) const LINE_BREAKS: [char; 7] = [
    '\n', '\r', '\u{b}', '\u{c}', '\u{85}', '\u{2028}', '\u{2029}',
];

impl ModelConfig {
    pub(crate) fn description(&self) -> Option<&str> {
        match self {
            Self::OpenaiCompatible { description, .. }
            | Self::ChatgptSubscription { description, .. }
            | Self::Bedrock { description, .. }
            | Self::Openrouter { description, .. }
            | Self::Anthropic { description, .. } => description.as_deref(),
        }
    }

    pub(crate) const fn effort(&self) -> Option<dekopon_core::Effort> {
        match self {
            Self::OpenaiCompatible { effort, .. }
            | Self::ChatgptSubscription { effort, .. }
            | Self::Bedrock { effort, .. }
            | Self::Openrouter { effort, .. }
            | Self::Anthropic { effort, .. } => *effort,
        }
    }

    pub(crate) fn ca_bundles(&self) -> &[dekopon_core::Redacted<String>] {
        match self {
            Self::OpenaiCompatible { ca_bundles, .. }
            | Self::Bedrock { ca_bundles, .. }
            | Self::Openrouter { ca_bundles, .. }
            | Self::ChatgptSubscription { ca_bundles, .. }
            | Self::Anthropic { ca_bundles, .. } => ca_bundles,
        }
    }

    fn set_ca_bundles(&mut self, bundles: &Arc<[dekopon_core::Redacted<String>]>) {
        match self {
            Self::OpenaiCompatible { ca_bundles, .. }
            | Self::Bedrock { ca_bundles, .. }
            | Self::Openrouter { ca_bundles, .. }
            | Self::ChatgptSubscription { ca_bundles, .. }
            | Self::Anthropic { ca_bundles, .. } => *ca_bundles = Arc::clone(bundles),
        }
    }

    fn default_prompt_cache(&mut self) {
        if let Self::Openrouter {
            model,
            cache: cache @ None,
            ..
        } = self
            && model.starts_with("anthropic/")
        {
            *cache = Some(dekopon_model::openrouter::settings::Cache {
                style: dekopon_model::openrouter::settings::CacheStyle::ExplicitPrefix,
                ttl: None,
            });
        }
    }

    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::OpenaiCompatible { name, .. }
            | Self::ChatgptSubscription { name, .. }
            | Self::Bedrock { name, .. }
            | Self::Openrouter { name, .. }
            | Self::Anthropic { name, .. } => name,
        }
    }

    pub(crate) fn vendor_model(&self) -> &str {
        match self {
            Self::OpenaiCompatible { model, .. }
            | Self::ChatgptSubscription { model, .. }
            | Self::Bedrock { model, .. }
            | Self::Openrouter { model, .. }
            | Self::Anthropic { model, .. } => model,
        }
    }

    #[must_use]
    pub fn accepts_images(&self) -> bool {
        match self {
            Self::OpenaiCompatible { modalities, .. } | Self::Openrouter { modalities, .. } => {
                modalities.contains(&Modality::Image)
            }
            Self::ChatgptSubscription { modalities, .. } => {
                modalities.contains(&ImageModality::Image)
            }
            Self::Anthropic { .. } => true,
            Self::Bedrock { .. } => false,
        }
    }

    pub(crate) fn audio_formats(&self) -> crate::asset::AudioFormats {
        match self {
            Self::OpenaiCompatible { modalities, .. } | Self::Openrouter { modalities, .. } => {
                modalities
                    .iter()
                    .flat_map(|modality| match modality {
                        Modality::Audio(formats) => formats.as_slice(),
                        Modality::Image => &[],
                    })
                    .copied()
                    .collect()
            }
            Self::ChatgptSubscription { .. } | Self::Anthropic { .. } | Self::Bedrock { .. } => {
                crate::asset::AudioFormats::NONE
            }
        }
    }

    pub(crate) fn accepts_binary_documents(&self) -> bool {
        match self {
            Self::Bedrock { .. } => false,
            Self::OpenaiCompatible { .. }
            | Self::ChatgptSubscription { .. }
            | Self::Openrouter { .. }
            | Self::Anthropic { .. } => true,
        }
    }

    #[must_use]
    pub fn classes(&self) -> &[String] {
        match self {
            Self::OpenaiCompatible { classes, .. }
            | Self::ChatgptSubscription { classes, .. }
            | Self::Bedrock { classes, .. }
            | Self::Openrouter { classes, .. } => classes,
            Self::Anthropic { .. } => &[],
        }
    }

    pub(crate) const fn timeout_ms(&self) -> u64 {
        match self {
            Self::OpenaiCompatible { timeout_ms, .. }
            | Self::ChatgptSubscription { timeout_ms, .. }
            | Self::Bedrock { timeout_ms, .. }
            | Self::Openrouter { timeout_ms, .. } => *timeout_ms,
            Self::Anthropic { .. } => 300_000,
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RouteLimits {
    pub max_steps: Option<u32>,
    pub max_capability_calls: Option<u32>,
    pub max_duration_ms: Option<u64>,
    pub script_timeout_ms: Option<u64>,
    pub background_job_max_runtime_ms: Option<u64>,
    tool_output: Option<serde_yaml::Value>,
}

impl RouteLimits {
    pub(crate) fn max_steps(&self) -> u32 {
        self.max_steps.unwrap_or(DEFAULT_MAX_STEPS)
    }

    pub(crate) fn max_capability_calls(&self) -> u32 {
        self.max_capability_calls
            .unwrap_or(DEFAULT_MAX_CAPABILITY_CALLS)
    }

    pub(crate) const fn max_duration(&self) -> Duration {
        match self.max_duration_ms {
            Some(milliseconds) => Duration::from_millis(milliseconds),
            None => DEFAULT_MAX_DURATION,
        }
    }

    pub(crate) const fn background_job_max_runtime(&self) -> Duration {
        Duration::from_millis(match self.background_job_max_runtime_ms {
            Some(milliseconds) => milliseconds,
            None => 300_000,
        })
    }

    #[must_use]
    pub const fn script_timeout(&self) -> Duration {
        Duration::from_millis(match self.script_timeout_ms {
            Some(milliseconds) => milliseconds,
            None => DEFAULT_SCRIPT_TIMEOUT_MS,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum MemoryLevel {
    #[default]
    Thread,
    Channel,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum MemoryMode {
    OneShot,
    #[default]
    Persistent,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct MemoryConfig {
    pub mode: Option<MemoryMode>,
    pub level: Option<MemoryLevel>,
    pub idle_timeout_ms: Option<u64>,
    pub max_turns: Option<usize>,
    pub max_bytes: Option<usize>,
    pub forget_after_ms: Option<u64>,
    pub hot_turns: Option<usize>,
    pub summaries: Option<SummariesConfig>,
    pub capture: Option<CaptureConfig>,
    pub selection: Option<SelectionConfig>,
    pub forgetting: Option<dekopon_agent::memory_tools::Forgetting>,
}

pub(crate) fn retired_key<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<serde::de::IgnoredAny>, D::Error> {
    serde::de::IgnoredAny::deserialize(deserializer).map(Some)
}

// One week matches how long WhatsApp keeps an inbound media id, so recalled photos stay fetchable.
pub const DEFAULT_FORGET_AFTER: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MessageTriggerConfig {
    #[serde(rename = "match")]
    pattern: String,
    #[serde(default)]
    instructions: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct MessageTrigger {
    pub(crate) pattern: regex::Regex,
    pub(crate) instructions: Option<String>,
}

pub use dekopon_core::github::GithubEventName as GithubEvent;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct FailoverStepConfig {
    model: String,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(untagged)]
pub(crate) enum FailoverStickyConfig {
    Conversation(StickToConversation),
    Idle(StickWhileActive),
}

#[derive(Clone, Copy, Debug, Deserialize)]
pub(crate) enum StickToConversation {
    #[serde(rename = "conversation")]
    Conversation,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct StickWhileActive {
    idle_timeout_ms: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailoverSticky {
    Conversation,
    Idle(Duration),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteFailover {
    pub steps: Vec<String>,
    pub sticky: Option<FailoverSticky>,
}

fn models_in_order(
    model: Option<String>,
    failover: Option<Vec<FailoverStepConfig>>,
    sticky: Option<FailoverStickyConfig>,
) -> (Option<String>, Option<RouteFailover>) {
    let listed = failover.into_iter().flatten().map(|step| step.model);
    let after = listed.filter(|step| Some(step) != model.as_ref());
    let steps: Vec<_> = model.iter().cloned().chain(after).collect();
    let answers = steps.first().cloned();
    let sticky = match sticky {
        None | Some(FailoverStickyConfig::Idle(StickWhileActive { idle_timeout_ms: 0 })) => None,
        Some(FailoverStickyConfig::Conversation(_)) => Some(FailoverSticky::Conversation),
        Some(FailoverStickyConfig::Idle(StickWhileActive { idle_timeout_ms })) => {
            Some(FailoverSticky::Idle(Duration::from_millis(idle_timeout_ms)))
        }
    };
    (
        answers,
        (steps.len() > 1).then_some(RouteFailover { steps, sticky }),
    )
}

fn receives_present<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<BTreeMap<String, Vec<GithubEvent>>>, D::Error> {
    let value = serde_yaml::Value::deserialize(deserializer)?;
    if !value.is_mapping() {
        return Err(serde::de::Error::custom(
            "receives must map owners to events",
        ));
    }
    serde_yaml::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn github_events_present<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<GithubEvent>>, D::Error> {
    let events = Option::<Vec<GithubEvent>>::deserialize(deserializer)?;
    events
        .map(Some)
        .ok_or_else(|| serde::de::Error::custom("githubEvents requires a list"))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MemoryWindow {
    pub level: MemoryLevel,
    pub idle_timeout: Duration,
    pub limits: HistoryLimits,
    pub forget_after: Duration,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryPolicy {
    OneShot,
    Persistent(MemoryWindow),
}

impl MemoryPolicy {
    #[must_use]
    pub const fn window(self) -> Option<MemoryWindow> {
        match self {
            Self::OneShot => None,
            Self::Persistent(window) => Some(window),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ResolvedRoute {
    pub tool_output: Arc<dekopon_core::tool_output::Strategy>,
    pub(crate) wake_on_thumbs_up: bool,
    pub(crate) trigger: Option<MessageTrigger>,
    pub transport: String,
    pub github_events: Option<Vec<GithubEvent>>,
    pub path: FolderPath,
    pub id: Option<String>,
    pub agent: AgentId,
    pub model: Option<String>,
    pub failover: Option<RouteFailover>,
    pub(crate) thread_models: Vec<String>,
    pub(crate) listen_model: Option<String>,
    pub limits: RouteLimits,
    pub(crate) progress_detail: ProgressDetail,
    pub(crate) steering: Steering,
    pub memory: MemoryPolicy,
    pub memory_knobs: Option<MemoryKnobs>,
    pub(crate) indicators: BTreeMap<ConversationKind, Arc<ResolvedLiveness>>,
    pub follow: bool,
}

impl ResolvedRoute {
    pub(crate) fn class_summaries(&self) -> Option<&memory::ResolvedSummaries> {
        let summaries = self.memory_knobs.as_ref()?.summaries.as_ref()?;
        match &summaries.model {
            memory::SummaryModel::Route if self.model.is_none() => Some(summaries),
            memory::SummaryModel::Route | memory::SummaryModel::Named(_) => None,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct WakesConfig {
    #[serde(default = "default_wake_min_interval_ms")]
    #[serde(rename = "minWatchIntervalMs")]
    pub min_interval_ms: u64,
    #[serde(
        default,
        rename = "minIntervalMs",
        deserialize_with = "refuse_wake_interval"
    )]
    _retired_wake_interval: (),
    #[serde(default = "default_wake_max_horizon_ms")]
    pub max_horizon_ms: u64,
    #[serde(default)]
    pub watch_probe_max_runtime_ms: Option<u64>,
    #[serde(default = "default_max_subscriptions_per_agent")]
    pub max_subscriptions_per_agent: usize,
    #[serde(default = "default_subscription_expiry_ms")]
    pub subscription_expiry_ms: u64,
}

const fn default_max_subscriptions_per_agent() -> usize {
    64
}

const fn default_subscription_expiry_ms() -> u64 {
    14 * 24 * 60 * 60 * 1_000
}

const fn default_wake_min_interval_ms() -> u64 {
    5 * 60 * 1_000
}

const fn default_wake_max_horizon_ms() -> u64 {
    30 * 24 * 60 * 60 * 1_000
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WakeBounds {
    pub min_interval: Duration,
    pub watch_probe_max_runtime: Duration,
    pub max_horizon: Duration,
    pub max_subscriptions_per_agent: usize,
    pub subscription_expiry: Duration,
}

impl Default for WakeBounds {
    fn default() -> Self {
        Self {
            min_interval: Duration::from_millis(default_wake_min_interval_ms()),
            watch_probe_max_runtime: Duration::from_millis(
                DEFAULT_SCRIPT_TIMEOUT_MS.min(default_wake_min_interval_ms()),
            ),
            max_horizon: Duration::from_millis(default_wake_max_horizon_ms()),
            max_subscriptions_per_agent: default_max_subscriptions_per_agent(),
            subscription_expiry: Duration::from_millis(default_subscription_expiry_ms()),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ResolvedWakes {
    pub bounds: WakeBounds,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AssetsConfig {
    #[serde(default)]
    pub path: Option<PathBuf>,
}

#[derive(Clone, Debug)]
pub struct ResolvedJournal {
    pub dir: PathBuf,
    pub retention: Duration,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SessionsConfig {
    #[serde(default = "default_asset_retention_bytes")]
    pub asset_retention_bytes: usize,
    #[serde(default = "default_max_concurrent")]
    pub max_concurrent: usize,
    #[serde(default = "default_reply_on_busy")]
    pub reply_on_busy: bool,
    #[serde(default = "default_max_conversations")]
    pub max_conversations: usize,
    #[serde(default = "default_max_jobs")]
    pub max_jobs: usize,
    #[serde(default, rename = "journal", deserialize_with = "retired_key")]
    retired_journal: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    pub assets: Option<AssetsConfig>,
    #[serde(default)]
    pub memory: MemorySettings,
    #[serde(default)]
    pub wakes: Option<WakesConfig>,
    #[serde(default)]
    pub durable: Option<DurableConfig>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DurableConfig {
    pub path: PathBuf,
    #[serde(default)]
    pub sync: crate::store::SyncMode,
}

impl Default for SessionsConfig {
    fn default() -> Self {
        Self {
            asset_retention_bytes: DEFAULT_ASSET_RETENTION_BYTES,
            max_concurrent: DEFAULT_MAX_CONCURRENT_SESSIONS,
            reply_on_busy: true,
            max_conversations: DEFAULT_MAX_CONVERSATIONS,
            max_jobs: DEFAULT_MAX_JOBS,
            retired_journal: None,
            assets: None,
            memory: MemorySettings::default(),
            wakes: None,
            durable: None,
        }
    }
}

pub(crate) const DEFAULT_ASSET_RETENTION_BYTES: usize = 1024 * 1024 * 1024;
const fn default_asset_retention_bytes() -> usize {
    DEFAULT_ASSET_RETENTION_BYTES
}

const fn default_max_concurrent() -> usize {
    DEFAULT_MAX_CONCURRENT_SESSIONS
}

const fn default_max_conversations() -> usize {
    DEFAULT_MAX_CONVERSATIONS
}

const fn default_max_jobs() -> usize {
    DEFAULT_MAX_JOBS
}

const fn default_reply_on_busy() -> bool {
    true
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TelemetryConfig {
    pub endpoint: String,
    #[serde(default)]
    pub transport: Transport,
    pub service_name: String,
    pub export_timeout_ms: u64,
}

#[derive(Clone, Debug)]
pub struct ResolvedTelemetry {
    pub settings: ExporterSettings,
}

#[derive(Clone, Debug)]
pub struct ResolvedBroker {
    pub socket_path: PathBuf,
    pub server_uid: u32,
    pub frame: FrameLimits,
    pub connect_window: Duration,
}

impl ResolvedBroker {
    pub fn leg_client(&self) -> Result<BrokerClient, ClientError> {
        Ok(
            BrokerClient::new(&self.socket_path, self.server_uid, self.frame)?
                .with_connect_window(self.connect_window),
        )
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct InProcess {
    pub(crate) fauxlack: Option<crate::fauxlack::Fauxlack>,
    #[cfg(test)]
    pub(crate) disk: crate::tests::ScriptedDisk,
}

impl InProcess {
    fn validate(&self, transports: &[TransportConfig], problems: &mut Vec<ConfigProblem>) {
        let mut attached = BTreeSet::new();
        for transport in transports {
            if let TransportConfig::Fauxlack {
                name, server, bot, ..
            } = transport
            {
                if !attached.insert((server, bot)) {
                    problems.push(ConfigProblem::FauxlackDuplicate {
                        name: name.clone(),
                        server: server.clone(),
                        bot: bot.clone(),
                    });
                }
                if let Some(service) = &self.fauxlack {
                    service.validate(name, server, bot, problems);
                    continue;
                }
                problems.push(ConfigProblem::FauxlackService { name: name.clone() });
            }
        }
    }
}

#[derive(Debug)]
pub struct ResolvedConfig {
    pub(crate) origins: folders::Origins,
    pub(crate) agents: BTreeMap<FolderPath, AgentId>,
    pub(crate) chat_ids: ChatIds,
    pub(crate) warnings: BTreeSet<FolderWarning>,
    pub(crate) service: InProcess,
    pub(crate) fauxlack_socket: Option<PathBuf>,
    pub source: PathBuf,
    pub catalog_path: PathBuf,
    pub system_instructions: Option<String>,
    pub private_prompt_overrides: bool,
    pub broker: ResolvedBroker,
    pub transports: Vec<TransportConfig>,
    pub models: Vec<ModelConfig>,
    pub(crate) model_files: BTreeMap<String, PathBuf>,
    pub(crate) ca_sources: BTreeMap<PathBuf, RawCandidate>,
    pub(crate) extra_ca_bundles: Vec<PathBuf>,
    pub routes: Vec<ResolvedRoute>,
    pub(crate) stop_words: Vec<String>,
    pub sessions: SessionsConfig,
    pub journal: Option<ResolvedJournal>,
    pub assets: Option<PathBuf>,
    pub memory: ResolvedSettings,
    pub wakes: Option<ResolvedWakes>,
    pub(crate) durable: Option<crate::store::DurableSettings>,
    pub shutdown_grace: Duration,
    pub telemetry: Option<ResolvedTelemetry>,
    pub metering: crate::metering::ResolvedMetering,
    pub proxy: Option<crate::proxy::ResolvedProxy>,
    pub control_api: Option<crate::control::ResolvedControl>,
    pub probe: ProbeConfig,
}

impl ResolvedConfig {
    pub(crate) fn load_model_ca_bundles(&mut self) -> Result<(), ConfigError> {
        let mut problems = Vec::new();
        let (bundles, sources) =
            model_ca_bundles(&self.extra_ca_bundles, LoadMode::Boot, &mut problems);
        if !problems.is_empty() {
            return Err(ConfigError::Invalid {
                path: self.source.clone(),
                problems,
            });
        }
        for model in &mut self.models {
            model.set_ca_bundles(&bundles);
        }
        self.ca_sources = sources;
        Ok(())
    }

    pub(crate) fn route_warnings<'a>(
        &'a self,
        routes: &'a crate::routes::RoutingTable,
    ) -> impl Iterator<Item = &'a FolderWarning> {
        self.warnings.union(&routes.warnings)
    }

    pub(crate) fn log_route_warnings(&self, routes: &crate::routes::RoutingTable) {
        for warning in self.route_warnings(routes) {
            dekopon_core::warn_event!(event: "gateway_route_doubtful", class: "settings", error: warning);
        }
    }

    pub(crate) fn emit_effective_indicators(&self) {
        for route in &self.routes {
            for (kind, resolved) in &route.indicators {
                tracing::info!(name: "gateway.indicators.effective", folder = %route.path, transport = %route.transport.chars().take(64).collect::<String>(),
                    kind = kind.as_str(), working = ?resolved.settings.working,
                    seen = ?resolved.settings.seen, progress = ?resolved.settings.progress,
                    stream = resolved.settings.stream, "gateway.indicators.effective");
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LoadMode {
    Boot,
    Check,
}

pub async fn load(
    path: impl AsRef<Path>,
    expected_uid: u32,
) -> Result<ResolvedConfig, ConfigError> {
    load_in(path, expected_uid, LoadMode::Boot)
        .await
        .map(|(resolved, _)| resolved)
}

pub async fn load_in(
    path: impl AsRef<Path>,
    expected_uid: u32,
    mode: LoadMode,
) -> Result<(ResolvedConfig, Vec<ConfigError>), ConfigError> {
    let (resolved, mut refusals) = load_reporting(path.as_ref(), expected_uid, mode).await;
    match (resolved, mode, refusals.is_empty()) {
        (Some(resolved), LoadMode::Check, _) | (Some(resolved), LoadMode::Boot, true) => {
            Ok((resolved, refusals))
        }
        _ => Err(refusals.remove(0)),
    }
}

async fn load_reporting(
    path: &Path,
    expected_uid: u32,
    mode: LoadMode,
) -> (Option<ResolvedConfig>, Vec<ConfigError>) {
    let owned = path.to_path_buf();
    offload(move || {
        let service = InProcess::default();
        let read = absolute(&owned).and_then(|path| {
            let sources = service.reader(expected_uid).settings(&path)?;
            Ok((path, sources))
        });
        match read {
            Ok((path, sources)) => load_settings(&path, &sources, expected_uid, mode, &service),
            Err(error) => (None, vec![error]),
        }
    })
    .await
    .unwrap_or_else(|join| (None, vec![ConfigError::interrupted(path, join)]))
}

pub(crate) fn load_settings(
    path: &Path,
    sources: &SourceSnapshot,
    expected_uid: u32,
    mode: LoadMode,
    service: &InProcess,
) -> (Option<ResolvedConfig>, Vec<ConfigError>) {
    let Some(document) = sources.0.get(path) else {
        return load_fragments(path, sources, expected_uid, mode, service);
    };
    let resolved = decode_from(Some(path), document).and_then(|config| {
        resolve_with_service(
            config,
            path.to_path_buf(),
            &BrokerSocketDiscovery::from_process(None),
            expected_uid,
            mode,
            service,
        )
    });
    match resolved {
        Ok(resolved) => (Some(resolved), Vec::new()),
        Err(error) => (None, vec![error]),
    }
}

fn check_route_shape(mapping: &serde_yaml::Mapping) -> Result<(), serde_yaml::Error> {
    if mapping.contains_key("privateThreadModels") {
        return Err(serde::de::Error::custom(
            "privateThreadModels was removed. Move each list to menu on the matching Slack folders, e.g. routes: {/slack/dev: {agent: reviewer, menu: [local-qwen]}}",
        ));
    }
    if mapping
        .get("routes")
        .is_some_and(|value| !value.is_mapping())
    {
        return Err(serde::de::Error::custom(format!(
            "routes: expected {}",
            folders::MAP
        )));
    }
    Ok(())
}

fn load_fragments(
    directory: &Path,
    sources: &SourceSnapshot,
    expected_uid: u32,
    mode: LoadMode,
    service: &InProcess,
) -> (Option<ResolvedConfig>, Vec<ConfigError>) {
    let Some(first) = sources.0.keys().next().cloned() else {
        return (
            None,
            vec![ConfigError::EmptyConfigDirectory {
                path: directory.to_path_buf(),
            }],
        );
    };
    let mut parsed = Vec::with_capacity(sources.0.len());
    let mut model_files = BTreeMap::<String, PathBuf>::new();
    let mut refusals = Vec::new();
    for (path, bytes) in &sources.0 {
        let mapping = match serde_yaml::from_slice::<serde_yaml::Mapping>(bytes) {
            Ok(mapping) => mapping,
            Err(source) => {
                refusals.push(ConfigError::DecodeFragment {
                    path: path.clone(),
                    source,
                });
                continue;
            }
        };
        if let Err(source) = check_route_shape(&mapping) {
            refusals.push(ConfigError::DecodeFragment {
                path: path.clone(),
                source,
            });
            continue;
        }
        if let Some(value) = mapping.get("models") {
            let Some(models) = value.as_mapping() else {
                refusals.push(ConfigError::DecodeFragment {
                    path: path.clone(),
                    source: serde::de::Error::custom(format!("models: expected {MODEL_MAP}")),
                });
                continue;
            };
            for name in models.keys().filter_map(serde_yaml::Value::as_str) {
                model_files.insert(name.to_owned(), path.clone());
            }
        }
        parsed.push((path.clone(), mapping));
    }
    let incomplete = !refusals.is_empty();
    let (merged, refusal) = fragments::merge_reporting(parsed, &fragments::GATEWAY);
    if let Some(refusal) = refusal {
        refusals.push(refusal.into());
    }
    if incomplete {
        return (None, refusals);
    }
    let config = match serde_yaml::from_value::<GatewaydConfig>(serde_yaml::Value::Mapping(merged))
    {
        Ok(mut config) => {
            config.models.fragment_files = Some(model_files);
            config
        }
        Err(source) => {
            let before_routes = refusals.len();
            refusals.extend(locate_route_refusals(sources));
            if refusals.len() == before_routes {
                refusals.push(ConfigError::Decode {
                    path: Some(directory.to_path_buf()),
                    source,
                });
            }
            return (None, refusals);
        }
    };
    match resolve_with_service(
        config,
        first,
        &BrokerSocketDiscovery::from_process(None),
        expected_uid,
        mode,
        service,
    ) {
        Ok(resolved) => (Some(resolved), refusals),
        Err(error) => {
            refusals.push(error);
            (None, refusals)
        }
    }
}

// A merged mapping decodes without positions, so a route refusal is re-read from its own fragment.
fn locate_route_refusals(sources: &SourceSnapshot) -> impl Iterator<Item = ConfigError> {
    #[derive(Deserialize)]
    struct FragmentRoutes {
        #[serde(default, rename = "routes", deserialize_with = "folders::read")]
        _routes: BTreeMap<String, FolderSettings>,
    }
    sources.0.iter().filter_map(|(path, bytes)| {
        serde_yaml::from_slice::<FragmentRoutes>(bytes)
            .err()
            .map(|source| ConfigError::Decode {
                path: Some(path.clone()),
                source,
            })
    })
}

#[cfg(test)]
fn decode(document: &[u8]) -> Result<GatewaydConfig, ConfigError> {
    decode_from(None, document)
}

fn decode_from(path: Option<&Path>, document: &[u8]) -> Result<GatewaydConfig, ConfigError> {
    let decode_error = |source| ConfigError::Decode {
        path: path.map(Path::to_path_buf),
        source,
    };
    let mapping = serde_yaml::from_slice::<serde_yaml::Mapping>(document);
    if let Ok(mapping) = &mapping {
        check_route_shape(mapping).map_err(decode_error)?;
    }
    // Parsed a second time because a `BTreeMap` field accepts duplicate keys that the serving
    // digest refuses.
    let config = serde_yaml::from_slice(document).map_err(decode_error)?;
    mapping.map_err(decode_error)?;
    Ok(config)
}

#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct SourceSnapshot(pub(crate) BTreeMap<PathBuf, Vec<u8>>);

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(crate) struct RawCandidate([u8; 32]);

impl std::fmt::Debug for RawCandidate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RawCandidate")
    }
}

impl RawCandidate {
    pub(crate) fn bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub(crate) fn of(
        settings: Result<&SourceSnapshot, &ConfigError>,
        catalog: &SourceSnapshot,
    ) -> Self {
        use sha2::{Digest as _, Sha256};
        let mut hasher = Sha256::new();
        for source in [settings, Ok(catalog)] {
            let parts = match source {
                Ok(snapshot) => snapshot
                    .0
                    .iter()
                    .flat_map(|(path, bytes)| [path.as_os_str().as_encoded_bytes(), bytes])
                    .map(Cow::Borrowed)
                    .collect(),
                Err(error) => vec![Cow::Owned(dekopon_core::error_chain(error).into_bytes())],
            };
            hasher.update(parts.len().to_le_bytes());
            for part in parts {
                hasher.update(part.len().to_le_bytes());
                hasher.update(part);
            }
        }
        Self(hasher.finalize().into())
    }

    pub(crate) fn digest(self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    pub(crate) fn refusing(self, refusal: &str) -> Self {
        use sha2::{Digest as _, Sha256};
        Self(
            Sha256::new()
                .chain_update(self.0)
                .chain_update(refusal)
                .finalize()
                .into(),
        )
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct GatewaySources {
    pub(crate) config: SourceSnapshot,
    pub(crate) catalog: SourceSnapshot,
    pub(crate) ca_bundles: BTreeMap<PathBuf, RawCandidate>,
}

#[derive(Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct GatewayChanges {
    pub restart_required: Vec<&'static str>,
    pub swap: Vec<&'static str>,
}

impl GatewaySources {
    pub(crate) fn relativize_catalog(&mut self, path: &Path) {
        let base = if self.catalog.0.contains_key(path) {
            path.parent().unwrap_or(Path::new(""))
        } else {
            path
        };
        self.catalog.0 = std::mem::take(&mut self.catalog.0)
            .into_iter()
            .map(|(path, bytes)| {
                let relative = path.strip_prefix(base).map_or(path.as_path(), |path| path);
                (relative.to_path_buf(), bytes)
            })
            .collect();
    }

    pub(crate) fn changes(&self, next: &Self) -> Result<GatewayChanges, ConfigError> {
        let old = merged_mapping(&self.config)?;
        let new = merged_mapping(&next.config)?;
        let classified = [
            ("models", "models"),
            ("extraCABundles", "extraCABundles"),
            ("routes", "routes"),
            ("toolOutput", "routes"),
            ("systemInstructions", "routes"),
            ("privatePromptOverrides", "routes"),
            ("listenModels", "routes"),
            ("stopWords", "stopWords"),
            ("catalogPath", "catalog"),
            ("broker", "broker"),
            ("transports", "transports"),
            ("fauxlack", "fauxlack"),
            ("sessions", "sessions"),
            ("shutdownGraceMs", "shutdownGraceMs"),
            ("telemetry", "telemetry"),
            ("metering", "metering"),
            ("proxy", "proxy"),
            ("controlApi", "controlApi"),
            ("probe", "probe"),
            ("apiVersion", "apiVersion"),
        ];
        if old.keys().chain(new.keys()).any(|key| {
            !key.as_str()
                .is_some_and(|key| classified.iter().any(|(known, _)| known == &key))
        }) {
            return Err(ConfigError::UnclassifiedSource);
        }
        let mut changes = GatewayChanges::default();
        for (key, category) in classified {
            let before = effective_value(&old, key);
            let after = effective_value(&new, key);
            if before == after
                || ["broker", "sessions", "metering"].contains(&key)
                    && before.is_none_or(|value| {
                        value
                            .as_mapping()
                            .is_some_and(serde_yaml::Mapping::is_empty)
                    })
                    && after.is_none_or(|value| {
                        value
                            .as_mapping()
                            .is_some_and(serde_yaml::Mapping::is_empty)
                    })
            {
                continue;
            }
            match category {
                "models" | "routes" | "stopWords" | "catalog" | "extraCABundles" | "probe" => {
                    if !changes.swap.contains(&category) {
                        changes.swap.push(category);
                    }
                }
                "transports" | "sessions" => {
                    let before = split_reload_fields(before, category);
                    let after = split_reload_fields(after, category);
                    if before.resident != after.resident {
                        changes.restart_required.push(category);
                    }
                    if before.journal_projection != after.journal_projection {
                        changes.swap.push("journalProjection");
                    }
                    if before.max_concurrent != after.max_concurrent {
                        changes.swap.push("maxConcurrent");
                    }
                }
                "metering" if metering_structure(before) == metering_structure(after) => {
                    changes.swap.push(category);
                }
                "broker" | "shutdownGraceMs" | "telemetry" | "metering" | "proxy"
                | "controlApi" | "fauxlack" => {
                    changes.restart_required.push(category);
                }
                "apiVersion" => return Err(ConfigError::UnclassifiedSource),
                _ => return Err(ConfigError::UnclassifiedSource),
            }
        }
        if self.ca_bundles != next.ca_bundles && !changes.swap.contains(&"extraCABundles") {
            changes.swap.push("extraCABundles");
        }
        if self.catalog != next.catalog && !changes.swap.contains(&"catalog") {
            changes.swap.push("catalog");
        }
        Ok(changes)
    }
}

#[cfg(test)]
#[test]
fn only_meter_amounts_can_change_without_a_restart() {
    let snapshot = |yaml: &str| GatewaySources {
        config: SourceSnapshot(BTreeMap::from([(
            PathBuf::from("gateway.yaml"),
            yaml.as_bytes().to_owned(),
        )])),
        catalog: SourceSnapshot(BTreeMap::new()),
        ca_bundles: BTreeMap::new(),
    };
    let yaml = "metering:
  models:
    local:
      meters: [{kind: rolling, limit: 900, period: 30d}]
  budgets:
    reviewer:
      meteredModels: [local]
      meters:
        - {kind: fixed, limit: 100, period: 1d}
        - {kind: rolling, limit: 200, period: 1h}
        - {kind: session, limit: 300, length: 5h}
        - {kind: credit, capacity: 400, refill: 10, per: 1h, initial: full}
";
    let before = snapshot(yaml);
    for key in [
        "limit: 900",
        "limit: 100",
        "limit: 200",
        "limit: 300",
        "capacity: 400",
        "refill: 10",
    ] {
        let after = snapshot(&yaml.replace(key, &format!("{key}0")));
        let changes = before.changes(&after).unwrap();
        assert_eq!(changes.swap, ["metering"]);
        assert!(changes.restart_required.is_empty());
    }
    for change in [
        yaml.replace("period: 30d", "period: 20d"),
        yaml.replace("period: 1d", "period: 2d"),
        yaml.replace("length: 5h", "length: 6h"),
        yaml.replace("per: 1h", "per: 2h"),
        yaml.replace("initial: full", "initial: 400"),
        yaml.replace("kind: fixed", "kind: rolling"),
        yaml.replace("[local]", "[other]"),
        format!("{yaml}        - {{kind: fixed, limit: 100, period: 1h}}"),
        format!("{yaml}    other: {{meters: [{{kind: fixed, limit: 100, period: 1h}}]}}"),
    ] {
        let after = snapshot(&change.replace("limit: 100", "limit: 500"));
        for (old, new) in [(&before, &after), (&after, &before)] {
            let changes = old.changes(new).unwrap();
            assert_eq!(changes.restart_required, ["metering"], "{change}");
            assert!(changes.swap.is_empty());
        }
    }
}

#[cfg(test)]
#[test]
fn journal_projection_changes_reload_without_restarting_session_infrastructure() {
    let snapshot = |yaml: &str| GatewaySources {
        config: SourceSnapshot(BTreeMap::from([(
            PathBuf::from("gateway.yaml"),
            yaml.as_bytes().to_owned(),
        )])),
        catalog: SourceSnapshot(BTreeMap::new()),
        ca_bundles: BTreeMap::new(),
    };
    let default = snapshot("sessions: {maxJobs: 2}");
    let native = snapshot("sessions: {maxJobs: 2, memory: {journalProjection: nativeOnly}}");
    let ladder = snapshot("sessions: {maxJobs: 2, memory: {journalProjection: ladder}}");
    let other = snapshot("sessions: {maxJobs: 3, memory: {journalProjection: nativeOnly}}");
    assert_eq!(
        default.changes(&native).unwrap().swap,
        ["journalProjection"]
    );
    assert!(
        default
            .changes(&native)
            .unwrap()
            .restart_required
            .is_empty()
    );
    assert!(default.changes(&ladder).unwrap().swap.is_empty());
    assert_eq!(
        native.changes(&other).unwrap().restart_required,
        ["sessions"]
    );
}

#[cfg(test)]
#[test]
fn private_prompt_and_thread_model_settings_reload_without_a_restart() {
    let snapshot = |yaml: &str| GatewaySources {
        config: SourceSnapshot(BTreeMap::from([(
            PathBuf::from("gateway.yaml"),
            yaml.as_bytes().to_owned(),
        )])),
        catalog: SourceSnapshot(BTreeMap::new()),
        ca_bundles: BTreeMap::new(),
    };
    let omitted = snapshot("systemInstructions: Shared.");
    let enabled = snapshot("systemInstructions: Shared.\nprivatePromptOverrides: true");
    let disabled = snapshot("systemInstructions: Shared.\nprivatePromptOverrides: false");
    let choices =
        snapshot("systemInstructions: Shared.\nroutes: {/slack/dev: {menu: [alternate]}}");
    let listening = snapshot("systemInstructions: Shared.\nlistenModels: {reviewer: ears}");
    let reworded = snapshot("systemInstructions: Batch commands.");
    for (before, after) in [
        (&omitted, &enabled),
        (&enabled, &disabled),
        (&choices, &omitted),
        (&omitted, &listening),
        (&omitted, &reworded),
    ] {
        let changes = before.changes(after).unwrap();
        assert_eq!(changes.swap, ["routes"]);
        assert!(changes.restart_required.is_empty());
    }
}

fn effective_value<'a>(
    mapping: &'a serde_yaml::Mapping,
    key: &str,
) -> Option<&'a serde_yaml::Value> {
    mapping.get(key).filter(|value| !value.is_null())
}

fn metering_structure(value: Option<&serde_yaml::Value>) -> Option<serde_yaml::Value> {
    use serde_yaml::Value;
    let mut structure = value?.clone();
    for section in ["budgets", "models"] {
        let Some(budgets) = structure.get_mut(section).and_then(Value::as_mapping_mut) else {
            continue;
        };
        for budget in budgets.values_mut() {
            if let Some(meters) = budget.get_mut("meters").and_then(Value::as_sequence_mut) {
                for meter in meters.iter_mut().filter_map(Value::as_mapping_mut) {
                    for key in ["limit", "capacity", "refill"] {
                        meter.remove(key);
                    }
                }
            }
        }
    }
    Some(structure)
}

#[derive(Default)]
struct ReloadFields {
    resident: Option<serde_yaml::Value>,
    journal_projection: Option<serde_yaml::Value>,
    max_concurrent: Option<serde_yaml::Value>,
}

fn split_reload_fields(value: Option<&serde_yaml::Value>, category: &str) -> ReloadFields {
    let Some(value) = value else {
        return ReloadFields {
            resident: (category == "sessions")
                .then(|| serde_yaml::Value::Mapping(serde_yaml::Mapping::new())),
            ..ReloadFields::default()
        };
    };
    if category == "sessions" {
        let Some(mapping) = value.as_mapping() else {
            return ReloadFields {
                resident: Some(value.clone()),
                ..ReloadFields::default()
            };
        };
        let mut resident = mapping.clone();
        let max_concurrent = resident.remove("maxConcurrent").filter(|value| {
            !value.is_null()
                && value.as_u64() != u64::try_from(SessionsConfig::default().max_concurrent).ok()
        });
        let mut projection = None;
        if let Some(memory) = resident
            .get_mut("memory")
            .and_then(serde_yaml::Value::as_mapping_mut)
        {
            projection = memory.remove("journalProjection").filter(|value| {
                !value.is_null()
                    && value.as_str() != Some(memory::JournalProjection::default().as_str())
            });
            if memory.is_empty() {
                resident.remove("memory");
            }
        }
        return ReloadFields {
            resident: Some(serde_yaml::Value::Mapping(resident)),
            journal_projection: projection,
            max_concurrent,
        };
    }
    ReloadFields {
        resident: Some(value.clone()),
        ..ReloadFields::default()
    }
}

pub(crate) fn merged_mapping(
    snapshot: &SourceSnapshot,
) -> Result<serde_yaml::Mapping, ConfigError> {
    let parsed = snapshot
        .0
        .iter()
        .map(|(path, bytes)| {
            serde_yaml::from_slice::<serde_yaml::Mapping>(bytes)
                .map(|mapping| (path.clone(), mapping))
                .map_err(|source| ConfigError::DecodeFragment {
                    path: path.clone(),
                    source,
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let (merged, refusal) = fragments::merge_reporting(parsed, &fragments::GATEWAY);
    match refusal {
        Some(refusal) => Err(refusal.into()),
        None => Ok(merged),
    }
}

pub(crate) fn serving_files(
    settings: &SourceSnapshot,
    catalog: &dekopon_config::LocalCatalog,
) -> Result<Vec<ConfigFile>, ConfigError> {
    let mut files = BTreeMap::new();
    for (path, text) in catalog.files() {
        files.insert(path.clone(), ConfigFile::at_root(path, text.as_bytes()));
    }
    let root = catalog.source();
    let base = if root.is_dir() {
        root
    } else {
        root.parent().ok_or(ConfigError::MissingParent)?
    };
    for agent in catalog.agents() {
        if let (Some(file), Some(text)) = (&agent.spec.instructions_file, &agent.spec.instructions)
        {
            let shown = if file.is_absolute()
                || file
                    .components()
                    .any(|part| part == std::path::Component::ParentDir)
            {
                Path::new(file.file_name().ok_or(ConfigError::MissingParent)?)
            } else {
                file
            };
            files.insert(
                base.join(file),
                ConfigFile::from_bytes(shown, text.as_bytes()),
            );
        }
        let id = agent
            .metadata
            .name
            .parse()
            .map_err(|_invalid| ConfigError::InvalidCatalogAgent)?;
        for skill in catalog.agent_skills(&id) {
            let root = skill.source();
            let shown = Path::new(skill.name().as_str());
            let file = dekopon_core::SKILL_FILE_NAME;
            files.insert(
                root.join(file),
                ConfigFile::from_bytes(&shown.join(file), skill.file().as_bytes()),
            );
            for resource in skill.resources() {
                files.insert(
                    root.join(&resource.path),
                    ConfigFile::from_bytes(&shown.join(&resource.path), resource.text.as_bytes()),
                );
            }
        }
    }
    let mut files: Vec<_> = files.into_values().collect();
    files.extend(
        settings
            .0
            .iter()
            .map(|(path, bytes)| ConfigFile::at_root(path, bytes)),
    );
    files.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(files)
}

pub(crate) fn absolute(path: &Path) -> Result<PathBuf, ConfigError> {
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    env::current_dir()
        .map(|directory| directory.join(path))
        .map_err(|source| ConfigError::CurrentDirectory { source })
}

fn ca_digest(pem: &[u8]) -> RawCandidate {
    use sha2::{Digest as _, Sha256};
    RawCandidate(Sha256::digest(pem).into())
}

fn model_ca_bundles(
    paths: &[PathBuf],
    mode: LoadMode,
    problems: &mut Vec<ConfigProblem>,
) -> (
    Arc<[dekopon_core::Redacted<String>]>,
    BTreeMap<PathBuf, RawCandidate>,
) {
    if paths.len() > 8 {
        problems.push(ConfigProblem::ModelCaBundleCount);
        return (Arc::default(), BTreeMap::new());
    }
    let mut bundles = Vec::new();
    let mut sources = BTreeMap::new();
    for path in paths {
        if !path.is_absolute() {
            problems.push(ConfigProblem::ModelCaBundlePath);
            continue;
        }
        match mode {
            LoadMode::Check => continue,
            LoadMode::Boot => {}
        }
        let metadata = match std::fs::metadata(path) {
            Ok(metadata) => metadata,
            Err(error) => {
                problems.push(ConfigProblem::ModelCaBundleRead { kind: error.kind() });
                continue;
            }
        };
        if !metadata.is_file() || metadata.len() == 0 || metadata.len() > 65_536 {
            problems.push(ConfigProblem::ModelCaBundleSize);
            continue;
        }
        let pem = match (|| {
            use std::io::Read as _;
            let mut pem = Vec::new();
            std::fs::File::open(path)?
                .take(65_537)
                .read_to_end(&mut pem)?;
            Ok::<_, io::Error>(pem)
        })() {
            Ok(pem) => pem,
            Err(error) => {
                problems.push(ConfigProblem::ModelCaBundleRead { kind: error.kind() });
                continue;
            }
        };
        if pem.is_empty() || pem.len() > 65_536 {
            problems.push(ConfigProblem::ModelCaBundleSize);
            continue;
        }
        let mut roots = rustls::RootCertStore::empty();
        let certificates = CertificateDer::pem_slice_iter(&pem).collect::<Result<Vec<_>, _>>();
        if certificates.map_or(true, |certs| {
            certs.is_empty() || certs.into_iter().any(|cert| roots.add(cert).is_err())
        }) {
            problems.push(ConfigProblem::ModelCaBundlePem);
            continue;
        }
        let digest = ca_digest(&pem);
        match String::from_utf8(pem) {
            Ok(pem) => {
                sources.insert(path.clone(), digest);
                bundles.push(dekopon_core::Redacted::new(pem));
            }
            Err(_) => problems.push(ConfigProblem::ModelCaBundlePem),
        }
    }
    (bundles.into(), sources)
}

#[cfg(test)]
pub(crate) fn resolve(
    config: GatewaydConfig,
    source: PathBuf,
    discovery: &BrokerSocketDiscovery,
    current_uid: u32,
    mode: LoadMode,
) -> Result<ResolvedConfig, ConfigError> {
    resolve_with_service(
        config,
        source,
        discovery,
        current_uid,
        mode,
        &InProcess::default(),
    )
}

#[expect(
    clippy::too_many_lines,
    reason = "reshaped by the unit that next rewrites this"
)]
fn resolve_with_service(
    mut config: GatewaydConfig,
    source: PathBuf,
    discovery: &BrokerSocketDiscovery,
    current_uid: u32,
    mode: LoadMode,
    service: &InProcess,
) -> Result<ResolvedConfig, ConfigError> {
    let base = source
        .parent()
        .ok_or(ConfigError::MissingParent)?
        .to_path_buf();
    let resolve_path = |path: PathBuf| {
        if path.is_absolute() {
            path
        } else {
            base.join(path)
        }
    };

    let mut problems = Vec::new();
    let (bundles, ca_sources) = model_ca_bundles(&config.extra_ca_bundles, mode, &mut problems);
    for model in &mut config.models.models {
        model.set_ca_bundles(&bundles);
        model.default_prompt_cache();
    }

    if config.transports.is_empty() {
        problems.push(ConfigProblem::NoTransports);
    }
    if config.models.is_empty() {
        problems.push(ConfigProblem::NoModels);
    }
    let mut warnings = BTreeSet::new();
    let mut service = service.clone();
    let resident = service.fauxlack.take();
    let mut fauxlack_socket = None;
    let declared = config.fauxlack.take().map(|settings| {
        fauxlack_socket = Some(resolve_path(settings.socket_path));
        let (world, faults) = crate::fauxlack::Fauxlack::build(settings.servers);
        problems.extend(faults.into_iter().map(ConfigProblem::from));
        world
    });
    service.fauxlack = declared.clone().or_else(|| resident.clone());
    service.validate(&config.transports, &mut problems);
    // A reload keeps the world that is running, with everything posted in it.
    service.fauxlack = resident.or(declared);
    let mut transports_incomplete = config.transports.is_empty();
    let mut transport_kinds: BTreeMap<String, ChatTransportKind> = BTreeMap::new();
    let mut transports = Vec::with_capacity(config.transports.len());
    let mut listeners = Vec::new();
    let mut whatsapp_binds = BTreeSet::new();
    let mut github_binds = Vec::new();
    for mut transport in config.transports {
        let name = transport.name().to_owned();
        if name.trim().is_empty() {
            transports_incomplete = true;
            problems.push(ConfigProblem::UnnamedTransport);
            continue;
        }
        if transport_kinds.contains_key(&name) {
            problems.push(ConfigProblem::DuplicateTransport { name });
            continue;
        }
        transport_kinds.insert(name.clone(), transport.chat_kind());
        listeners.extend(Listener::of_transport(&transport));
        for variable in transport.env_names() {
            check_env_name(variable, &mut problems);
        }
        match &mut transport {
            TransportConfig::GithubWebhook { bind, receives, .. } => {
                if let Some(owners) = receives {
                    for (owner, events) in std::mem::take(owners) {
                        let key = owner.to_ascii_lowercase();
                        if dekopon_core::github::RepoFullName::new(&format!("{key}/repo")).is_err()
                            || events
                                .iter()
                                .enumerate()
                                .any(|(i, event)| events[..i].contains(event))
                            || owners.insert(key, events).is_some()
                        {
                            problems.push(ConfigProblem::InvalidReceives {
                                name: name.clone(),
                                owner,
                            });
                        }
                    }
                }
                github_binds.push((name.clone(), *bind));
                if bind.port() == 0 {
                    problems.push(ConfigProblem::InvalidGithubBind { name: name.clone() });
                }
            }
            TransportConfig::WhatsappCloudApi {
                bind,
                callback_path,
                waba_id,
                phone_number_id,
                graph_api_version,
                ..
            } => {
                whatsapp_binds.insert(*bind);
                if !canonical_positive_decimal(waba_id)
                    || !canonical_positive_decimal(phone_number_id)
                {
                    problems.push(ConfigProblem::InvalidWhatsappScope { name: name.clone() });
                }
                if bind.port() == 0 {
                    problems.push(ConfigProblem::InvalidWhatsappBind { name: name.clone() });
                }
                if !valid_whatsapp_callback_path(callback_path) {
                    problems.push(ConfigProblem::InvalidWhatsappCallback { name: name.clone() });
                }
                if !valid_graph_version(graph_api_version) {
                    problems
                        .push(ConfigProblem::InvalidWhatsappGraphVersion { name: name.clone() });
                }
            }
            TransportConfig::Fauxlack { .. }
            | TransportConfig::SlackSocketMode { .. }
            | TransportConfig::DiscordGateway { .. }
            | TransportConfig::TelegramLongPoll { .. }
            | TransportConfig::CheckWebhook { .. } => {}
        }
        if let Some((slot, production)) = transport.endpoint_mut() {
            *slot = Some(checked_endpoint(slot.take(), production, &mut problems));
        }
        transports.push(transport);
    }
    listeners.extend(config.proxy.as_ref().map(|proxy| Listener {
        owner: ListenerOwner::Proxy,
        bind: proxy.bind,
    }));
    listeners.extend(config.control_api.as_ref().map(|control| Listener {
        owner: ListenerOwner::ControlApi,
        bind: control.bind,
    }));
    listeners::check(&listeners, &mut problems);
    if !whatsapp_binds.is_empty() {
        for (name, _) in github_binds
            .into_iter()
            .filter(|(_, bind)| !whatsapp_binds.contains(bind))
        {
            problems.push(ConfigProblem::GithubBindNotShared { name });
        }
    }

    let mut model_names = BTreeSet::new();
    let mut invalid_model_file = None;
    for model in config.models.iter() {
        let before = problems.len();
        validate_model(model, &mut model_names, &mut problems);
        if problems.len() > before
            && let Some(files) = &config.models.fragment_files
        {
            let file = files.get(model.name());
            if before == 0 {
                invalid_model_file = file;
            } else if invalid_model_file != file {
                invalid_model_file = None;
            }
        }
    }
    let after_models = problems.len();

    let mut written = folders::Folders::new();
    for (name, settings) in config.routes {
        match name.parse::<FolderPath>() {
            Ok(path) => {
                written.insert(path, settings);
            }
            Err(source) => problems.push(FolderProblem::Path { path: name, source }.into()),
        }
    }
    written.entry(FolderPath::Root).or_default();
    let mut triggers = BTreeMap::new();
    for (path, own) in &mut written {
        if let Some(trigger) =
            folders::review(path, own, &model_names, &mut problems, &mut warnings)
        {
            triggers.insert(path.clone(), trigger);
        }
    }
    let chat_ids = match ChatIds::read(written.iter().map(|(path, f)| (path, f.id.as_deref()))) {
        Ok(ids) => ids,
        Err(errors) => {
            problems.extend(
                errors
                    .into_iter()
                    .map(|e| ConfigProblem::from(FolderProblem::ChatId(e))),
            );
            ChatIds::default()
        }
    };
    let agents = written
        .iter()
        .filter_map(|(path, f)| Some((path.clone(), f.agent.clone()?)))
        .collect();
    let mut origins = folders::Origins::new();
    let mut effective = BTreeMap::new();
    let mut channel_level_sources = BTreeSet::new();
    for path in written.keys() {
        let (settings, set_by) =
            folders::inherit(path, &written, &config.models.implicit, &mut warnings);
        if settings.agent.is_some()
            && path.connection().is_some()
            && path.holds(ConversationKind::Channel)
            && settings.memory.mode != Some(MemoryMode::OneShot)
            && let Some(owner) = set_by.keys.get("memory.level")
        {
            channel_level_sources.insert(owner.clone());
        }
        origins.insert(path.clone(), set_by);
        effective.insert(path.clone(), settings);
    }
    let agent_ids: BTreeSet<_> = effective
        .iter()
        .filter(|(p, _)| p.connection().is_some())
        .filter_map(|(_, f)| f.agent.clone())
        .collect();
    if agent_ids.is_empty() {
        warnings.insert(FolderWarning::NobodyAnswered);
    }
    let agent_names = agent_ids.iter().map(ToString::to_string).collect();
    let mut metering_problems = Vec::new();
    let metering = crate::metering::resolve(
        config.metering,
        &agent_names,
        &model_names,
        &mut metering_problems,
    );
    problems.extend(metering_problems.into_iter().map(ConfigProblem::Metering));
    let mut proxy_problems = Vec::new();
    let proxy = crate::proxy::resolve(
        config.proxy,
        &agent_names,
        &config.models,
        resolve_path,
        &mut proxy_problems,
    );
    problems.extend(proxy_problems.into_iter().map(ConfigProblem::Proxy));
    let control_api = match config
        .control_api
        .map(|config| config.resolve(resolve_path))
        .transpose()
    {
        Ok(resolved) => resolved,
        Err(errors) => {
            problems.extend(errors.into_iter().map(ConfigProblem::ControlApi));
            None
        }
    };

    if config.sessions.retired_journal.is_some() {
        problems.push(ConfigProblem::RetiredJournal);
    }
    let stored = config.sessions.memory.path.is_some();
    let memory_settings = resolve_settings(&config.sessions.memory, &agent_ids);
    for (agent, name) in &config.listen_models {
        if !agent_ids.contains(agent) {
            problems.push(ConfigProblem::UnknownListenAgent {
                agent: agent.clone(),
            });
        }
        match config.models.iter().find(|model| model.name() == name) {
            None => problems.push(ConfigProblem::UnknownListenModel {
                agent: agent.clone(),
                model: name.clone(),
            }),
            Some(model) if model.audio_formats() == crate::asset::AudioFormats::NONE => {
                problems.push(ConfigProblem::DeafListenModel {
                    agent: agent.clone(),
                    model: name.clone(),
                });
            }
            Some(_) => {}
        }
    }
    if let Err(problem) = &memory_settings {
        problems.push(ConfigProblem::MemoryPolicy {
            route: None,
            problem: problem.clone(),
        });
    }
    let strategies = config.tool_output.resolve(&mut problems);
    let mut outputs = BTreeMap::new();
    let mut routes = Vec::new();
    for (path, mut route) in effective {
        let own = &written[&path];
        let sources = &origins[&path].keys;
        let github_route = path.service() == Some(ChatTransportKind::Github);
        let mut memory = route.memory;
        let one_shot = github_route || memory.mode == Some(MemoryMode::OneShot);
        warnings.extend(own.memory.doubts(
            &path,
            one_shot,
            path.holds(ConversationKind::GroupDirectMessage)
                && !channel_level_sources.contains(&path),
        ));
        let max_turns = memory.max_turns.unwrap_or(DEFAULT_CONVERSATION_MAX_TURNS);
        let knobs = resolve_knobs(
            &mut memory,
            config.sessions.memory.journal_projection,
            max_turns,
            &model_names,
            |problem| {
                let authored = match &problem {
                    PolicyProblem::Parts | PolicyProblem::UnknownModel(_) => {
                        own.memory.summaries.is_some()
                    }
                    PolicyProblem::Decider(_) => own.memory.selection.is_some(),
                    PolicyProblem::Bound(_)
                    | PolicyProblem::UnknownAgent(_)
                    | PolicyProblem::Retention(_) => true,
                };
                if authored {
                    problems.push(ConfigProblem::MemoryPolicy {
                        route: Some(path.to_string()),
                        problem,
                    });
                }
            },
        );
        let listen = route
            .agent
            .as_ref()
            .and_then(|agent| config.listen_models.get(agent))
            .filter(|_| path.connection().is_some());
        origins[&path].validate(&path, own, listen, &model_names, &mut problems);
        let owner = sources.get("limits.toolOutput");
        let tool_output = Arc::clone(
            outputs
                .entry(owner.cloned())
                .or_insert_with(|| strategies.route(&path, &mut route.limits, &mut problems)),
        );
        let Some(connection) = path.connection() else {
            continue;
        };
        let transport = connection.name();
        if !transports_incomplete && transport_kinds.get(transport) != Some(&connection.service()) {
            problems.push(
                FolderProblem::UnknownConnection {
                    folder: path.clone(),
                    service: connection.service(),
                }
                .into(),
            );
        }
        let Some(agent) = route.agent else {
            if let FolderPath::Chat(..) = path {
                warnings.insert(FolderWarning::NoAgent { folder: path });
            }
            continue;
        };
        if github_route && route.github_events.is_none() {
            let first = path
                .upward()
                .filter(|p| p.connection().is_some() && written.contains_key(p))
                .last()
                .unwrap_or_else(|| path.clone());
            warnings.insert(FolderWarning::NoEvents { folder: first });
        }
        let slack = connection.service() == ChatTransportKind::Slack;
        let trigger = sources
            .get("trigger")
            .filter(|_| folders::covers_slack(&path, ConversationKind::Channel))
            .and_then(|owner| triggers.get(owner))
            .cloned();
        let resolved = Arc::new(resolve_liveness(connection.service(), route.indicators));
        let indicators = ConversationKind::ALL
            .into_iter()
            .filter(|kind| path.holds(*kind))
            .map(|kind| (kind, Arc::clone(&resolved)))
            .collect();
        let follow = stored && transports.iter().any(|t| {
            matches!(t, TransportConfig::SlackSocketMode { name, .. } if name == transport)
                || matches!(t, TransportConfig::DiscordGateway { name, message_content: true, .. } if name == transport)
        });
        let (model, failover) = models_in_order(route.model, route.failover, route.failover_sticky);
        let mut memory_knobs = None;
        let memory = if one_shot {
            MemoryPolicy::OneShot
        } else {
            if stored && max_turns > 0 {
                if let Some(summaries) = &knobs.summaries {
                    let name = match &summaries.model {
                        memory::SummaryModel::Named(name) => Some(name.as_str()),
                        memory::SummaryModel::Route => model.as_deref(),
                    };
                    let selected = name
                        .and_then(|name| config.models.iter().find(|model| model.name() == name));
                    warnings.extend(summaries.doubts(
                        sources.get("memory.summaries").unwrap_or(&path),
                        selected,
                        &metering,
                        config.sessions.memory.summaries.queue,
                    ));
                }
                memory_knobs = Some(knobs);
            }
            MemoryPolicy::Persistent(MemoryWindow {
                level: memory.level.unwrap_or_default(),
                idle_timeout: memory
                    .idle_timeout_ms
                    .map_or(DEFAULT_CONVERSATION_IDLE_TIMEOUT, Duration::from_millis),
                limits: HistoryLimits {
                    max_turns,
                    max_bytes: memory.max_bytes.unwrap_or(if stored {
                        memory::STORED_MEMORY_MAX_BYTES
                    } else {
                        DEFAULT_CONVERSATION_MAX_BYTES
                    }),
                },
                forget_after: memory
                    .forget_after_ms
                    .map_or(DEFAULT_FORGET_AFTER, Duration::from_millis),
            })
        };
        let thread_models = route
            .menu
            .filter(|_| folders::covers_slack(&path, ConversationKind::DirectMessage))
            .unwrap_or_default();
        routes.push(ResolvedRoute {
            tool_output,
            thread_models,
            listen_model: listen.cloned(),
            wake_on_thumbs_up: slack && route.wake_on_thumbs_up.unwrap_or_default(),
            transport: transport.to_owned(),
            github_events: if github_route {
                route.github_events
            } else {
                None
            },
            id: if matches!(path, FolderPath::Chat(..)) {
                route.id
            } else {
                None
            },
            path,
            agent,
            model,
            failover,
            limits: route.limits,
            progress_detail: route.progress_detail.unwrap_or_default(),
            steering: route.steering.unwrap_or_default(),
            memory,
            memory_knobs,
            indicators,
            follow,
            trigger,
        });
    }

    let stop_words = match config.stop_words {
        Some(words) if words.is_empty() || words.iter().any(|word| word.trim().is_empty()) => {
            problems.push(ConfigProblem::InvalidStopWords);
            Vec::new()
        }
        Some(words) => words
            .iter()
            .map(|word| word.trim().to_lowercase())
            .collect(),
        None => DEFAULT_STOP_WORDS
            .iter()
            .map(|word| (*word).to_owned())
            .collect(),
    };

    if config.sessions.max_concurrent == 0 {
        problems.push(ConfigProblem::InvalidSessionLimits);
    }
    if config.sessions.max_concurrent > dekopon_concurrency::Semaphore::MAX_PERMITS {
        problems.push(ConfigProblem::MaxConcurrentTooLarge);
    }
    if config.sessions.max_conversations == 0 {
        problems.push(ConfigProblem::InvalidMaxConversations);
    }
    if config.sessions.max_jobs == 0 {
        problems.push(ConfigProblem::InvalidMaxJobs);
    }
    let wakes = config.sessions.wakes.as_ref().map(|wakes| {
        if wakes.min_interval_ms == 0
            || wakes.watch_probe_max_runtime_ms == Some(0)
            || wakes.max_horizon_ms == 0
            || wakes.max_subscriptions_per_agent == 0
            || wakes.subscription_expiry_ms == 0
        {
            problems.push(ConfigProblem::InvalidWakeBounds);
        }
        ResolvedWakes {
            bounds: WakeBounds {
                min_interval: Duration::from_millis(wakes.min_interval_ms),
                watch_probe_max_runtime: Duration::from_millis(
                    wakes
                        .watch_probe_max_runtime_ms
                        .unwrap_or(DEFAULT_SCRIPT_TIMEOUT_MS)
                        .min(wakes.min_interval_ms),
                ),
                max_horizon: Duration::from_millis(wakes.max_horizon_ms),
                max_subscriptions_per_agent: wakes.max_subscriptions_per_agent,
                subscription_expiry: Duration::from_millis(wakes.subscription_expiry_ms),
            },
        }
    });
    let durable = config
        .sessions
        .durable
        .as_ref()
        .map(|durable| crate::store::DurableSettings {
            path: resolve_path(durable.path.clone()),
            sync: durable.sync,
        });
    let journal = config.sessions.memory.path.as_ref().map(|path| {
        let forget_after = routes
            .iter()
            .filter_map(|route| route.memory.window().map(|window| window.forget_after))
            .max()
            .unwrap_or(DEFAULT_FORGET_AFTER);
        ResolvedJournal {
            dir: resolve_path(path.clone()),
            retention: forget_after.max(Duration::from_millis(
                config.sessions.memory.retention.max_age_ms.get(),
            )),
        }
    });
    let assets = resolve_assets(&config.sessions, &resolve_path, &mut problems);
    let shutdown_grace = match config.shutdown_grace_ms {
        Some(0) => {
            problems.push(ConfigProblem::InvalidSessionLimits);
            DEFAULT_SHUTDOWN_GRACE
        }
        Some(milliseconds) => Duration::from_millis(milliseconds),
        None => DEFAULT_SHUTDOWN_GRACE,
    };

    let frame = match (FrameLimits {
        max_frame_bytes: config
            .broker
            .max_frame_bytes
            .unwrap_or(DEFAULT_MAX_FRAME_BYTES),
        io_timeout: config
            .broker
            .io_timeout_ms
            .map_or(DEFAULT_IO_TIMEOUT, Duration::from_millis),
    })
    .validate()
    {
        Ok(frame) => Some(frame),
        Err(source) => {
            problems.push(ConfigProblem::BrokerLimits { source });
            None
        }
    };
    let connect_window = config
        .broker
        .connect_window_ms
        .map_or(DEFAULT_CONNECT_WINDOW, Duration::from_millis);
    if connect_window.is_zero() {
        problems.push(ConfigProblem::ZeroConnectWindow);
    }
    let socket_path = match config.broker.socket_path {
        Some(path) => Some(resolve_path(path)),
        None => match discovery.resolve().map(ResolvedBrokerSocket::into_path) {
            Some(path) => Some(path),
            None => {
                problems.push(ConfigProblem::BrokerSocketUnresolved);
                None
            }
        },
    };

    let telemetry = match config.telemetry.as_ref().map(|telemetry| {
        ExporterSettings::new(
            &telemetry.endpoint,
            telemetry.transport,
            &telemetry.service_name,
            "dekopon-gatewayd",
            env!("CARGO_PKG_VERSION"),
            Duration::from_millis(telemetry.export_timeout_ms),
        )
        .map(|settings| ResolvedTelemetry { settings })
    }) {
        None => Some(None),
        Some(Ok(telemetry)) => Some(Some(telemetry)),
        Some(Err(source)) => {
            problems.push(ConfigProblem::Telemetry { source });
            None
        }
    };

    match (frame, socket_path, telemetry, memory_settings) {
        (Some(frame), Some(socket_path), Some(telemetry), Ok(memory)) if problems.is_empty() => {
            Ok(ResolvedConfig {
                warnings,
                service,
                fauxlack_socket,
                ca_sources,
                extra_ca_bundles: config.extra_ca_bundles,
                model_files: config.models.fragment_files.take().unwrap_or_else(|| {
                    config
                        .models
                        .iter()
                        .map(|model| (model.name().to_owned(), source.clone()))
                        .collect()
                }),
                source,
                catalog_path: resolve_path(config.catalog_path),
                system_instructions: config.system_instructions,
                private_prompt_overrides: config.private_prompt_overrides,
                broker: ResolvedBroker {
                    socket_path,
                    server_uid: config.broker.server_uid.unwrap_or(current_uid),
                    frame,
                    connect_window,
                },
                transports,
                models: config.models.models,
                routes,
                origins,
                chat_ids,
                agents,
                stop_words,
                sessions: config.sessions,
                journal,
                assets,
                memory,
                wakes,
                durable,
                shutdown_grace,
                telemetry,
                metering,
                proxy,
                control_api,
                probe: config.probe,
            })
        }
        _ => Err(ConfigError::Invalid {
            path: match invalid_model_file {
                Some(file) if problems.len() == after_models => file.clone(),
                _ if config.models.fragment_files.is_some() => base,
                _ => source,
            },
            problems,
        }),
    }
}

fn validate_model(
    model: &ModelConfig,
    model_names: &mut BTreeSet<String>,
    problems: &mut Vec<ConfigProblem>,
) {
    let name = model.name().to_owned();
    if model
        .description()
        .is_some_and(|text| text.contains(LINE_BREAKS))
    {
        problems.push(ConfigProblem::MultilineModelDescription { name: name.clone() });
    }
    if name.trim().is_empty() {
        problems.push(ConfigProblem::UnnamedModel);
        return;
    }
    model_names.insert(name.clone());
    if model.timeout_ms() == 0 {
        problems.push(ConfigProblem::InvalidModelTimeout { name: name.clone() });
    }
    if let ModelConfig::Bedrock {
        login: Some(_),
        api_key_env: Some(_),
        ..
    } = model
    {
        problems.push(ConfigProblem::BedrockLoginConflict { name: name.clone() });
    }
    if let ModelConfig::Bedrock { region, .. } = model
        && !dekopon_model::bedrock::valid_region(region)
    {
        problems.push(ConfigProblem::InvalidBedrockRegion { name: name.clone() });
    }
    if let ModelConfig::Anthropic { model: id, .. }
    | ModelConfig::Bedrock { model: id, .. }
    | ModelConfig::Openrouter { model: id, .. } = model
        && id.trim().is_empty()
    {
        problems.push(ConfigProblem::EmptyModelId { name: name.clone() });
    }
    if let ModelConfig::Openrouter {
        generation,
        routing,
        cache,
        ..
    } = model
    {
        let settings = dekopon_model::openrouter::settings::Settings {
            generation: generation.clone(),
            routing: routing.clone(),
            cache: cache.clone(),
        };
        problems.extend(settings.problems().into_iter().map(|problem| {
            ConfigProblem::OpenRouterSetting {
                name: name.clone(),
                problem,
            }
        }));
    }
    if let ModelConfig::Bedrock {
        api_key_env: Some(variable),
        ..
    }
    | ModelConfig::OpenaiCompatible {
        api_key_env: Some(variable),
        ..
    }
    | ModelConfig::Openrouter {
        api_key_env: variable,
        ..
    }
    | ModelConfig::Anthropic {
        api_key_env: variable,
        ..
    } = model
    {
        check_env_name(variable, problems);
    }
}

fn resolve_liveness(service: ChatTransportKind, route: LivenessConfig) -> ResolvedLiveness {
    if matches!(
        service,
        ChatTransportKind::Github | ChatTransportKind::Local
    ) {
        return ResolvedLiveness::default();
    }
    let mut settings = route.settings();
    let mut strangers = route.strangers.unwrap_or_default();
    if let StrangerReply::Reply(text) = &strangers
        && text.trim().is_empty()
    {
        strangers = StrangerReply::Silent;
    }
    if service == ChatTransportKind::Whatsapp {
        settings.stream = false;
    }
    if service != ChatTransportKind::Slack {
        settings.progress = ProgressSurface::Off;
    }
    ResolvedLiveness {
        settings,
        strangers,
    }
}

fn check_env_name(name: &str, problems: &mut Vec<ConfigProblem>) {
    if let Err(problem) = validate_env_name(name) {
        problems.push(problem);
    }
}

fn checked_endpoint(
    endpoint: Option<String>,
    production: &str,
    problems: &mut Vec<ConfigProblem>,
) -> String {
    match validate_endpoint(endpoint, production) {
        Ok(endpoint) => endpoint,
        Err(problem) => {
            problems.push(problem);
            production.to_owned()
        }
    }
}

fn validate_env_name(name: &str) -> Result<(), ConfigProblem> {
    let mut bytes = name.bytes();
    let valid = match bytes.next() {
        Some(first) if first.is_ascii_alphabetic() || first == b'_' => {
            bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(ConfigProblem::InvalidEnvironmentName)
    }
}

fn validate_endpoint(endpoint: Option<String>, production: &str) -> Result<String, ConfigProblem> {
    let Some(endpoint) = endpoint else {
        return Ok(production.to_owned());
    };
    let trimmed = endpoint.trim_end_matches('/');
    if trimmed == production {
        return Ok(trimmed.to_owned());
    }
    if let Some(authority) = trimmed.strip_prefix("http://")
        && is_loopback_authority(authority)
    {
        return Ok(trimmed.to_owned());
    }
    Err(ConfigProblem::UnsupportedEndpoint {
        production: production.to_owned(),
    })
}

fn canonical_positive_decimal(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && !value.starts_with('0')
        && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn valid_whatsapp_callback_path(value: &str) -> bool {
    value.len() <= 256
        && value.starts_with('/')
        && !value.ends_with('/')
        && value.split('/').skip(1).all(|segment| {
            !segment.is_empty()
                && segment.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'-' | b'_')
                })
        })
}

fn valid_graph_version(value: &str) -> bool {
    let Some(version) = value.strip_prefix('v') else {
        return false;
    };
    let Some((major, minor)) = version.split_once('.') else {
        return false;
    };
    minor == "0"
        && !major.is_empty()
        && major.len() <= 3
        && !major.starts_with('0')
        && major.bytes().all(|byte| byte.is_ascii_digit())
}

fn is_loopback_authority(authority: &str) -> bool {
    // Userinfo before the @ and any path after the slash aren't the actual connection host; both
    // are how a remote address can disguise itself as loopback.
    if authority.contains('@') || authority.contains('/') {
        return false;
    }
    let host = match authority.strip_prefix('[') {
        Some(rest) => match rest.split_once(']') {
            Some((literal, tail)) if tail.is_empty() || tail.starts_with(':') => literal,
            _ => return false,
        },
        None => authority
            .rsplit_once(':')
            .map_or(authority, |(host, _)| host),
    };
    matches!(host.to_ascii_lowercase().as_str(), "127.0.0.1" | "::1")
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("could not determine the current directory")]
    CurrentDirectory {
        #[source]
        source: io::Error,
    },
    #[error("could not read gateway configuration at {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("gateway configuration path is not a regular non-symlink file: {path}")]
    NotRegular { path: PathBuf },
    #[error("gateway projection is not a trusted read-only source: {path}")]
    InsecureProjection { path: PathBuf },
    #[error(
        "gateway configuration must be single-link, owned by a trusted UID, and not group/world writable: {path}"
    )]
    InsecureFile {
        path: PathBuf,
        #[source]
        source: FileHygieneError,
    },
    #[error("gateway configuration is {length} bytes; maximum is {maximum}")]
    TooLarge { length: u64, maximum: usize },
    #[error("gateway configuration {} is not strict valid YAML/JSON", path.as_ref().map_or_else(|| "document".to_owned(), |path| path.display().to_string()))]
    Decode {
        path: Option<PathBuf>,
        #[source]
        source: serde_yaml::Error,
    },
    #[error("gateway configuration fragment {path} is not strict valid YAML")]
    DecodeFragment {
        path: PathBuf,
        #[source]
        source: serde_yaml::Error,
    },
    #[error("catalog file {path} is not strict valid YAML/JSON")]
    DecodeCatalog {
        path: PathBuf,
        #[source]
        source: serde_yaml::Error,
    },
    #[error("configuration directory {path} holds no *.yaml fragment")]
    EmptyConfigDirectory { path: PathBuf },
    #[error(transparent)]
    Fragments(#[from] FragmentError),
    #[error("configured path has no parent")]
    MissingParent,
    #[error("loaded catalog has an invalid agent identity")]
    InvalidCatalogAgent,
    #[error("gateway source changed during candidate validation")]
    ChangedDuringLoad,
    #[error("gateway source change has no classified live disposition")]
    UnclassifiedSource,
    #[error("gateway changes require restart: {}", categories.join(", "))]
    RestartRequired { categories: Vec<&'static str> },
    #[error("{path}: {}", render_problems(.problems))]
    Invalid {
        path: PathBuf,
        problems: Vec<ConfigProblem>,
    },
}

impl ConfigError {
    pub(crate) fn interrupted(path: &Path, join: dekopon_concurrency::OffloadError) -> Self {
        Self::Read {
            path: path.to_path_buf(),
            source: io::Error::other(dekopon_core::TaskOutcome::from(join)),
        }
    }
}

fn resolve_assets(
    sessions: &SessionsConfig,
    resolve_path: &impl Fn(PathBuf) -> PathBuf,
    problems: &mut Vec<ConfigProblem>,
) -> Option<PathBuf> {
    let assets = match (&sessions.memory.path, &sessions.assets) {
        (Some(_), None) => {
            problems.push(ConfigProblem::AssetsRequired);
            return None;
        }
        (None, Some(_)) => {
            problems.push(ConfigProblem::AssetsWithoutJournal);
            return None;
        }
        (None, None) => return None,
        (Some(_), Some(assets)) => assets,
    };
    let Some(path) = assets
        .path
        .as_ref()
        .filter(|path| !path.as_os_str().is_empty())
    else {
        problems.push(ConfigProblem::AssetsPathRequired);
        return None;
    };
    let dir = match resolve_directory(&resolve_path(path.clone())) {
        Ok(dir) => dir,
        Err(error) => {
            problems.push(ConfigProblem::AssetsPathUnresolved { kind: error.kind() });
            return None;
        }
    };
    if let Some(journal) = &sessions.memory.path {
        match resolve_directory(&resolve_path(journal.clone())) {
            Ok(journal) => {
                if dir == journal {
                    problems.push(ConfigProblem::AssetsPathEqualsJournal);
                } else if dir.starts_with(&journal) {
                    problems.push(ConfigProblem::AssetsPathInsideJournal);
                } else if journal.starts_with(&dir) {
                    problems.push(ConfigProblem::AssetsPathContainsJournal);
                }
            }
            Err(error) => problems.push(ConfigProblem::MemoryPathUnresolved { kind: error.kind() }),
        }
    }
    Some(dir)
}

fn resolve_directory(path: &Path) -> io::Result<PathBuf> {
    match std::fs::canonicalize(path) {
        Ok(path) if path.is_dir() => Ok(path),
        Ok(_) => Err(io::Error::from(io::ErrorKind::NotADirectory)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let parent = path
                .parent()
                .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
            let parent = resolve_directory(parent)?;
            let name = path
                .file_name()
                .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
            Ok(parent.join(name))
        }
        Err(error) => Err(error),
    }
}

#[derive(Debug, Error)]
pub enum ConfigProblem {
    #[error(transparent)]
    Folder(#[from] FolderProblem),
    #[error(
        "transport {name}: kind fauxlack needs the top-level key fauxlack, which declares its servers"
    )]
    FauxlackService { name: String },
    #[error("fauxlack: {0}")]
    FauxlackWorld(#[from] crate::fauxlack::ManifestProblem),
    #[error("transport {name}: unknown fauxlack server {server}")]
    FauxlackServer { name: String, server: String },
    #[error("transport {name}: unknown fauxlack bot {bot}")]
    FauxlackBot { name: String, bot: String },
    #[error("transport {name}: fauxlack user {bot} needs bot: true")]
    FauxlackNotBot { name: String, bot: String },
    #[error("transport {name}: duplicate fauxlack attachment {server}/{bot}")]
    FauxlackDuplicate {
        name: String,
        server: String,
        bot: String,
    },
    #[error("extraCABundles permits at most eight files")]
    ModelCaBundleCount,
    #[error("extraCABundles requires absolute paths")]
    ModelCaBundlePath,
    #[error("could not read extraCABundles file ({kind:?})")]
    ModelCaBundleRead { kind: io::ErrorKind },
    #[error("extraCABundles requires regular files of 1 to 65,536 bytes")]
    ModelCaBundleSize,
    #[error("extraCABundles requires nonempty PEM certificate bundles")]
    ModelCaBundlePem,
    #[error("sessions.assets.path is required with sessions.memory.path")]
    AssetsRequired,
    #[error("sessions.assets requires sessions.memory.path")]
    AssetsWithoutJournal,
    #[error("sessions.assets.path must be a nonempty path")]
    AssetsPathRequired,
    #[error("sessions.assets.path could not resolve ({kind:?})")]
    AssetsPathUnresolved { kind: io::ErrorKind },
    #[error("sessions.memory.path could not resolve ({kind:?})")]
    MemoryPathUnresolved { kind: io::ErrorKind },
    #[error("sessions.assets.path equals sessions.memory.path")]
    AssetsPathEqualsJournal,
    #[error("sessions.assets.path is inside sessions.memory.path")]
    AssetsPathInsideJournal,
    #[error("sessions.assets.path contains sessions.memory.path")]
    AssetsPathContainsJournal,
    #[error("memory policy for {}: {problem}",route.as_deref().unwrap_or("sessions"))]
    MemoryPolicy {
        route: Option<String>,
        problem: PolicyProblem,
    },
    #[error(transparent)]
    Metering(crate::metering::MeteringProblem),
    #[error(transparent)]
    Proxy(crate::proxy::ProxyProblem),
    #[error(transparent)]
    ControlApi(#[from] crate::control::ConfigError),
    #[error("model {name:?} requires a nonempty model identifier")]
    EmptyModelId { name: String },
    #[error("model {name:?} requires a valid Bedrock region")]
    InvalidBedrockRegion { name: String },
    #[error("model {name:?} cannot set both login and apiKeyEnv")]
    BedrockLoginConflict { name: String },
    #[error("model {name:?}: {problem}")]
    OpenRouterSetting {
        name: String,
        problem: dekopon_model::openrouter::settings::SettingsProblem,
    },
    #[error("gateway configuration must declare at least one transport")]
    NoTransports,
    #[error("gateway configuration must declare at least one model")]
    NoModels,
    #[error("every transport must have a name")]
    UnnamedTransport,
    #[error("transport name {name:?} is declared more than once")]
    DuplicateTransport { name: String },
    #[error("every model must have a name")]
    UnnamedModel,
    #[error("model {name:?} must have a timeout greater than zero")]
    InvalidModelTimeout { name: String },
    #[error("model {name:?} description must be one line")]
    MultilineModelDescription { name: String },
    #[error(
        "stopWords must not be empty and no word may be blank; omit the key to keep the default list"
    )]
    InvalidStopWords,
    #[error("GitHub transport {name:?} must bind an explicit nonzero port")]
    InvalidGithubBind { name: String },
    #[error("githubWebhook {name} receives.{owner}: use a valid, unique owner and unique events")]
    InvalidReceives { name: String, owner: String },
    #[error("GitHub transport {name:?} must bind the same address as a WhatsApp transport")]
    GithubBindNotShared { name: String },
    #[error(
        "WhatsApp transport {name:?} uses the callback path of the GitHub transport that shares its bind; give it another callbackPath"
    )]
    ConflictingWebhookMount { name: String },
    #[error("{first} and {second} cannot both listen; give one of them another port")]
    ListenerClash {
        first: Box<Listener>,
        second: Box<Listener>,
    },
    #[error("WhatsApp transport {name:?} must bind an explicit nonzero port")]
    InvalidWhatsappBind { name: String },
    #[error("WhatsApp transport {name:?} must use canonical positive WABA and phone-number IDs")]
    InvalidWhatsappScope { name: String },
    #[error("WhatsApp transport {name:?} has an invalid callback path")]
    InvalidWhatsappCallback { name: String },
    #[error("WhatsApp transport {name:?} must pin a Graph API version such as v23.0")]
    InvalidWhatsappGraphVersion { name: String },
    #[error("listenModels names unrouted agent {agent}")]
    UnknownListenAgent { agent: AgentId },
    #[error("listenModels.{agent} names unknown model {model:?}")]
    UnknownListenModel { agent: AgentId, model: String },
    #[error("listenModels.{agent} names model {model:?}, whose modalities list no audio format")]
    DeafListenModel { agent: AgentId, model: String },
    #[error("{}toolOutput strategy {strategy:?} field {field}: {problem}", route.as_ref().map_or_else(String::new, |path| format!("{path} limits.")))]
    ToolOutput {
        route: Option<String>,
        strategy: String,
        field: String,
        problem: tool_output::Problem,
    },
    #[error("session bounds must be greater than zero")]
    InvalidSessionLimits,
    #[error(
        "sessions.maxConcurrent must be at most {}",
        dekopon_concurrency::Semaphore::MAX_PERMITS
    )]
    MaxConcurrentTooLarge,
    #[error("sessions.maxJobs must be positive; omit it for the {DEFAULT_MAX_JOBS} default")]
    InvalidMaxJobs,
    #[error(
        "sessions.maxConversations must be greater than zero; a zero ceiling evicts every conversation immediately and turns a persistent route into an expensive one-shot one"
    )]
    InvalidMaxConversations,
    #[error(
        "sessions.wakes.minWatchIntervalMs, watchProbeMaxRuntimeMs, maxHorizonMs, maxSubscriptionsPerAgent and subscriptionExpiryMs must be greater than zero; omit sessions.wakes to turn wakes off"
    )]
    InvalidWakeBounds,
    #[error(
        "sessions.journal was removed. Move sessions.journal.path to sessions.memory.path and keep the same directory"
    )]
    RetiredJournal,
    #[error(
        "an environment variable name is not valid; transports and models name variables, never secrets"
    )]
    InvalidEnvironmentName,
    #[error("an endpoint must be {production} or a literal loopback http:// URL")]
    UnsupportedEndpoint { production: String },
    #[error("broker frame bounds are invalid")]
    BrokerLimits {
        #[source]
        source: ProtocolError,
    },
    #[error(
        "broker.connectWindowMs must be greater than zero; omit it to wait {} ms for an absent broker",
        DEFAULT_CONNECT_WINDOW.as_millis()
    )]
    ZeroConnectWindow,
    #[error(
        "could not determine the broker socket path; set broker.socketPath or DEKOPON_BROKER_SOCKET"
    )]
    BrokerSocketUnresolved,
    #[error("invalid gateway telemetry configuration")]
    Telemetry {
        #[source]
        source: TelemetryError,
    },
}

pub(crate) fn render_problems<P: std::error::Error>(problems: &[P]) -> String {
    let mut rendered = format!(
        "{} validation problem{} found:",
        problems.len(),
        if problems.len() == 1 { "" } else { "s" }
    );
    for problem in problems {
        rendered.push_str("\n  - ");
        rendered.push_str(&problem.to_string());
        let mut source = std::error::Error::source(problem);
        while let Some(cause) = source {
            rendered.push_str(": ");
            rendered.push_str(&cause.to_string());
            source = cause.source();
        }
    }
    rendered
}

fn refuse_wake_interval<'de, D: serde::Deserializer<'de>>(_: D) -> Result<(), D::Error> {
    Err(serde::de::Error::custom(
        "sessions.wakes.minIntervalMs was renamed to minWatchIntervalMs",
    ))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use dekopon_broker_protocol::BrokerSocketDiscovery;

    use super::{
        ConfigError, Duration, LoadMode, ModelConfig, ProgressSurface, SeenReaction, resolve,
    };
    use crate::tests::{create_source_dir, write_source};

    const PREAMBLE: &str = "apiVersion: dekopon.dev/gatewayd/v1alpha1\n\
         catalogPath: dekopon.yaml\n\
         broker: { socketPath: /run/dekopon/broker.sock, serverUid: 501 }\n\
         fauxlack:\n\
         \x20 socketPath: fauxlack.sock\n\
         \x20 servers: [{ id: acme, users: [{ id: udekopon, name: dekopon, bot: true }] }]\n\
         models:\n\
         \x20 m:\n\
         \x20   kind: openaiCompatible\n\
         \x20   endpoint: http://127.0.0.1:11434/v1\n\
         \x20   model: q\n\
         \x20   timeoutMs: 1000\n\
         \x20   classes: [reasoning]\n";

    #[test]
    fn model_ca_bundle_defaults_and_authored_fields_are_strict() {
        let absent = resolved(TAIL).unwrap();
        let empty = resolved(&format!("{TAIL}extraCABundles: []\n")).unwrap();
        assert!(absent.extra_ca_bundles.is_empty());
        assert!(absent.ca_sources.is_empty());
        assert_eq!(absent.models, empty.models);
        for key in ["extraCaBundles", "unknown"] {
            assert!(matches!(
                super::decode(format!("{PREAMBLE}{TAIL}{key}: []\n").as_bytes()),
                Err(ConfigError::Decode { .. })
            ));
        }
        let authored_internal = PREAMBLE.replace(
            "kind: openaiCompatible",
            "kind: openaiCompatible\n    caBundles: []",
        );
        assert!(matches!(
            super::decode(format!("{authored_internal}{TAIL}").as_bytes()),
            Err(ConfigError::Decode { .. })
        ));
    }

    #[test]
    fn a_logged_decode_refusal_keeps_its_position_and_not_the_refused_value() {
        let document = PREAMBLE.replace("timeoutMs: 1000", "timeoutMs: \"sk-live-sentinel\"");
        let refused = super::decode(format!("{document}{TAIL}").as_bytes()).unwrap_err();
        assert!(dekopon_core::error_chain(&refused).contains("sk-live-sentinel"));
        let logged = dekopon_core::cause_chain(&refused);
        assert!(!logged.contains("sk-live-sentinel"), "{logged}");
        assert!(
            logged.starts_with(
                "gateway configuration document is not strict valid YAML/JSON: models: model [value]: \
                 invalid type: string [value], expected u64 at line 8 column 3"
            ),
            "{logged}"
        );
    }

    #[test]
    fn model_ca_bundles_refuse_invalid_files_with_typed_problems() {
        use super::ConfigProblem;
        let root = tempfile::tempdir().unwrap();
        let empty = root.path().join("empty");
        let large = root.path().join("large");
        let invalid = root.path().join("invalid");
        let malformed = root.path().join("malformed");
        let mixed = root.path().join("mixed");
        std::fs::write(&empty, []).unwrap();
        std::fs::write(&large, vec![0; 65_537]).unwrap();
        std::fs::write(&invalid, "SENTINEL-NOT-A-CERTIFICATE").unwrap();
        let malformed_pem = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        std::fs::write(&malformed, malformed_pem).unwrap();
        let valid = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
            .unwrap()
            .cert
            .pem();
        std::fs::write(&mixed, format!("{valid}{malformed_pem}")).unwrap();
        let largest = root.path().join("largest");
        let padding = "\n".repeat(65_536 - valid.len());
        std::fs::write(&largest, format!("{valid}{padding}")).unwrap();
        let most = serde_json::to_string(&vec![largest; 8]).unwrap();
        resolved(&format!("{TAIL}extraCABundles: {most}\n")).unwrap();
        for (paths, expected) in [
            (
                vec![PathBuf::from("relative.pem")],
                ConfigProblem::ModelCaBundlePath,
            ),
            (
                vec![root.path().join("missing")],
                ConfigProblem::ModelCaBundleRead {
                    kind: std::io::ErrorKind::NotFound,
                },
            ),
            (vec![empty], ConfigProblem::ModelCaBundleSize),
            (vec![large], ConfigProblem::ModelCaBundleSize),
            (vec![invalid], ConfigProblem::ModelCaBundlePem),
            (vec![malformed], ConfigProblem::ModelCaBundlePem),
            (vec![mixed], ConfigProblem::ModelCaBundlePem),
            (
                vec![root.path().join("missing"); 9],
                ConfigProblem::ModelCaBundleCount,
            ),
        ] {
            let list = serde_json::to_string(&paths).unwrap();
            let error = resolved(&format!(
                "{TAIL}extraCABundles: {list}\nsessions: {{maxConcurrent: 0}}\n"
            ))
            .unwrap_err();
            let ConfigError::Invalid { problems, .. } = error else {
                panic!("typed config error expected");
            };
            assert!(problems.len() >= 2);
            assert!(problems.iter().any(
                |problem| std::mem::discriminant(problem) == std::mem::discriminant(&expected)
            ));
            assert!(!format!("{problems:?}").contains("SENTINEL"));
        }
    }

    #[tokio::test]
    async fn model_ca_check_is_path_only_for_files_and_fragments() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("gateway.yaml");
        let directory = root.path().join("fragments");
        create_source_dir(&directory);
        let absent = root.path().join("missing.pem");
        for path in [config, directory] {
            let file = if path.is_dir() {
                path.join("gateway.yaml")
            } else {
                path.clone()
            };
            for (bundle, accepted) in [
                (absent.as_path(), true),
                (std::path::Path::new("relative.pem"), false),
            ] {
                write_source(
                    &file,
                    format!("{PREAMBLE}{TAIL}extraCABundles: [{}]\n", bundle.display()),
                );
                let (resolved, errors) =
                    super::load_reporting(&path, crate::current_uid(), LoadMode::Check).await;
                if accepted {
                    assert!(errors.is_empty(), "{errors:?}");
                    assert!(resolved.unwrap().models[0].ca_bundles().is_empty());
                } else {
                    assert!(resolved.is_none());
                    assert!(errors.iter().any(|error| matches!(error,
                        ConfigError::Invalid { problems, .. } if problems.iter().any(
                            |problem| matches!(problem, super::ConfigProblem::ModelCaBundlePath)
                        )
                    )));
                }
            }
        }
    }

    fn stranger_document(transport: &str, route: &str) -> String {
        format!(
            "{PREAMBLE}transports:\n  - name: dev\n    kind: fauxlack\n    server: acme\n    bot: udekopon\nroutes:\n  /fauxlack:\n    indicators: {{ {transport} }}\n  /fauxlack/dev/dm:\n    agent: reviewer\n    indicators: {{ {route} }}\n"
        )
    }

    async fn load_stranger_document(
        document: &str,
    ) -> [(Option<super::ResolvedConfig>, Vec<ConfigError>); 2] {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("gateway.yaml");
        let directory = root.path().join("fragments");
        create_source_dir(&directory);
        write_source(&file, document);
        write_source(directory.join("gateway.yaml"), document);
        [
            super::load_reporting(&file, crate::current_uid(), LoadMode::Check).await,
            super::load_reporting(&directory, crate::current_uid(), LoadMode::Check).await,
        ]
    }

    #[tokio::test]
    async fn stranger_settings_decode_at_transport_and_routes_from_a_file_and_a_directory() {
        use super::StrangerReply;
        use dekopon_broker_protocol::ConversationKind;
        let members = || StrangerReply::Reply("Members only.".to_owned());
        for (transport, route, expected) in [
            ("", "", StrangerReply::default()),
            ("strangers: silent", "", StrangerReply::Silent),
            ("strangers: {reply: Members only.}", "", members()),
            ("", "strangers: silent", StrangerReply::Silent),
            (
                "strangers: silent",
                "strangers: {reply: Members only.}",
                members(),
            ),
        ] {
            for (resolved, errors) in
                load_stranger_document(&stranger_document(transport, route)).await
            {
                assert!(errors.is_empty(), "{transport} / {route}: {errors:?}");
                assert_eq!(
                    resolved.unwrap().routes[0].indicators[&ConversationKind::DirectMessage]
                        .strangers,
                    expected,
                    "{transport} / {route}"
                );
            }
        }
    }

    #[test]
    fn stranger_settings_decode_at_the_transport_and_its_conversation_kinds() {
        use super::StrangerReply;
        use dekopon_broker_protocol::ConversationKind;
        let config = resolved(
            "transports:
  - name: slack
    kind: slackSocketMode
    appTokenEnv: A
    botTokenEnv: B
routes:
  /slack/slack:
    indicators:
      strangers: {reply: Members only.}
    agent: reviewer
",
        )
        .unwrap();
        let indicators = &config.routes[0].indicators;
        assert_eq!(
            indicators[&ConversationKind::Channel].strangers,
            StrangerReply::Reply("Members only.".to_owned())
        );
        assert_eq!(
            indicators[&ConversationKind::DirectMessage].strangers,
            StrangerReply::Reply("Members only.".to_owned())
        );
    }

    #[tokio::test]
    async fn a_route_naming_thread_fails_load_where_it_stands_and_names_the_parent_kind() {
        let document = stranger_document("", "").replace("/dev/dm", "/dev/thread");
        let [(file, file_errors), (directory, directory_errors)] =
            load_stranger_document(&document).await;
        assert!(file.is_none() && directory.is_none());
        for errors in [&file_errors, &directory_errors] {
            assert!(
                matches!(errors.as_slice(), [ConfigError::Invalid{problems,..}] if problems.iter().any(|e|matches!(e,super::ConfigProblem::Folder(super::FolderProblem::Path{..})))),
                "{errors:?}"
            );
            assert!(errors[0].to_string().contains("/fauxlack/dev/thread"));
        }
    }

    #[test]
    fn a_channel_route_applies_its_indicators_to_its_threads() {
        use super::StrangerReply;
        use dekopon_broker_protocol::ConversationKind;
        let config = resolved(
            "transports:
  - name: slack
    kind: slackSocketMode
    appTokenEnv: A
    botTokenEnv: B
routes:
  /slack/slack/channel:
    indicators:
      strangers: silent
    agent: reviewer
",
        )
        .unwrap();
        let indicators = &config.routes[0].indicators;
        assert_eq!(
            indicators.keys().copied().collect::<Vec<_>>(),
            [ConversationKind::Channel, ConversationKind::Thread]
        );
        assert_eq!(
            indicators[&ConversationKind::Thread].strangers,
            StrangerReply::Silent
        );
        assert_eq!(
            indicators[&ConversationKind::Channel].strangers,
            StrangerReply::Silent
        );
    }

    #[tokio::test]
    async fn unknown_stranger_settings_fail_and_blank_replies_are_silent() {
        for layer in [(true, false), (false, true)] {
            let pick = |text: &'static str, on: bool| if on { text } else { "" };
            let unknown = stranger_document(
                pick("strangers: mute", layer.0),
                pick("strangers: mute", layer.1),
            );
            for (resolved, errors) in load_stranger_document(&unknown).await {
                assert!(resolved.is_none());
                assert!(
                    errors.iter().any(|error| matches!(
                        error,
                        ConfigError::Decode { .. } | ConfigError::DecodeFragment { .. }
                    )),
                    "{errors:?}"
                );
            }
            let blank = stranger_document(
                pick("strangers: {reply: ' '}", layer.0),
                pick("strangers: {reply: ' '}", layer.1),
            );
            for (resolved, errors) in load_stranger_document(&blank).await {
                assert!(errors.is_empty());
                let config = resolved.unwrap();
                assert!(config.warnings.is_empty());
                assert_eq!(
                    config.routes[0].indicators
                        [&dekopon_broker_protocol::ConversationKind::DirectMessage]
                        .strangers,
                    super::StrangerReply::Silent
                );
            }
        }
    }

    #[test]
    fn durable_assets_require_a_journal_and_a_separate_resolvable_path() {
        use super::ConfigProblem;
        for (sessions, expected) in [
            ("memory: {path: journal}", ConfigProblem::AssetsRequired),
            (
                "memory: {path: journal}, assets: null",
                ConfigProblem::AssetsRequired,
            ),
            (
                "assets: {path: assets}",
                ConfigProblem::AssetsWithoutJournal,
            ),
            (
                "memory: {path: journal}, assets: {}",
                ConfigProblem::AssetsPathRequired,
            ),
            (
                "memory: {path: journal}, assets: {path: ''}",
                ConfigProblem::AssetsPathRequired,
            ),
            (
                "memory: {path: journal}, assets: {path: journal}",
                ConfigProblem::AssetsPathEqualsJournal,
            ),
            (
                "memory: {path: journal}, assets: {path: journal/assets}",
                ConfigProblem::AssetsPathInsideJournal,
            ),
            (
                "memory: {path: journal/records}, assets: {path: journal}",
                ConfigProblem::AssetsPathContainsJournal,
            ),
            (
                "memory: {path: journal}, assets: {path: /dev/null/assets}",
                ConfigProblem::AssetsPathUnresolved {
                    kind: std::io::ErrorKind::NotADirectory,
                },
            ),
            (
                "memory: {path: /dev/null/journal}, assets: {path: assets}",
                ConfigProblem::MemoryPathUnresolved {
                    kind: std::io::ErrorKind::NotADirectory,
                },
            ),
        ] {
            let error = resolved(&format!(
                "{TAIL}\nsessions: {{{sessions}, maxConcurrent: 0}}\n"
            ))
            .unwrap_err();
            let ConfigError::Invalid { problems, .. } = error else {
                panic!("typed validation expected");
            };
            assert!(
                problems
                    .iter()
                    .any(|problem| std::mem::discriminant(problem)
                        == std::mem::discriminant(&expected)),
                "{sessions}: {problems:?}"
            );
        }
        let config = resolved(&format!(
            "{TAIL}\nsessions: {{memory: {{path: journal}}, assets: {{path: assets}}}}\n"
        ))
        .unwrap();
        assert_eq!(
            config.assets.unwrap(),
            std::fs::canonicalize("/tmp").unwrap().join("assets")
        );
        assert_eq!(config.sessions.asset_retention_bytes, 1_073_741_824);
    }

    #[test]
    fn only_the_gatewayd_api_version_decodes() {
        let valid = format!("{PREAMBLE}{TAIL}");
        assert!(super::decode(valid.as_bytes()).is_ok());
        let old = valid.replace(
            super::CONFIG_API_VERSION,
            concat!("dekopon.dev/deko", "pond/v1alpha1"),
        );
        assert!(matches!(
            super::decode(old.as_bytes()),
            Err(ConfigError::Decode { .. })
        ));
    }

    fn output_config(settings: &str, limits: &str) -> Result<super::ResolvedConfig, ConfigError> {
        resolved(&format!(
            "{settings}\ntransports: [{{name: dev, kind: fauxlack, server: acme, bot: udekopon}}]\nroutes:\n  /fauxlack/dev/dm:\n    agent: reviewer\n    limits: {{{limits}}}\n"
        ))
    }

    #[test]
    fn tool_output_defaults_and_overrides_resolve_before_binding() {
        let builtins = dekopon_core::tool_output::builtins();
        for (settings, route, expected) in [
            ("", "", "codex"),
            ("toolOutput: {default: pi}", "", "pi"),
            ("toolOutput: {default: pi}", "toolOutput: claude", "claude"),
            (
                "toolOutput: {strategies: {mine: {from: pi}}, default: mine}",
                "",
                "pi",
            ),
        ] {
            let config = output_config(settings, route).unwrap();
            assert_eq!(*config.routes[0].tool_output, builtins[expected]);
        }
    }

    #[test]
    fn tool_output_refuses_duplicate_strategy_names_in_either_order() {
        for (first, second) in [("pi", "bad"), ("bad", "pi")] {
            let input = format!(
                "{PREAMBLE}toolOutput: {{strategies: {{x: {{from: {first}}}, x: {{from: {second}}}}}}}\n{TAIL}"
            );
            assert!(matches!(
                super::decode(input.as_bytes()),
                Err(ConfigError::Decode { .. })
            ));
        }
    }

    #[test]
    fn tool_output_reports_nested_form_typos_alongside_independent_faults() {
        let error = output_config("", "toolOutput: {strategy: pi, budget: {lines: 0}, text: {footer: {whole: ok, otherwise: ok, typo: bad}, header: '{oops}'}}").unwrap_err();
        let ConfigError::Invalid { problems, .. } = &error else {
            panic!("{error}")
        };
        for field in ["text.footer.typo", "text.header", "budget.lines"] {
            assert!(
                problems.iter().any(|problem| matches!(problem,
                    super::ConfigProblem::ToolOutput { strategy, route: Some(_), field: name, .. }
                        if strategy == "pi" && name == field
                )),
                "{error}"
            );
        }
    }

    #[test]
    fn tool_output_rejects_notices_that_leave_no_room_for_the_receipt() {
        let large = "x".repeat(9000);
        let pair = format!(
            "toolOutput: {{strategy: claude, text: {{header: {{whole: '{large}', otherwise: ok}}, footer: {{whole: ok, otherwise: '{large}'}}}}}}"
        );
        assert!(output_config("", &pair).is_ok());
        let together = format!(
            "toolOutput: {{strategies: {{big: {{from: claude, text: {{header: '{large}', footer: '{large}'}}}}}}}}"
        );
        assert!(matches!(
            output_config(&together, ""),
            Err(ConfigError::Invalid { .. })
        ));
        for (name, field, text) in [
            ("codex", "header", "x".repeat(16400)),
            ("codex", "elision", "x".repeat(16300)),
            ("pi", "bytesBound", "{byteLimit}".repeat(4000)),
            ("pi", "longLine", "{lineNumber}".repeat(1000)),
            (
                "claude",
                "footer",
                "{whole: '".to_owned() + &"{path}".repeat(500) + "', otherwise: ok}",
            ),
        ] {
            let template = if name == "claude" {
                text
            } else {
                format!("'{text}'")
            };
            let result = output_config(
                "",
                &format!("toolOutput: {{strategy: {name}, text: {{{field}: {template}}}}}"),
            );
            let Err(ConfigError::Invalid { problems, .. }) = result else {
                panic!("accepted {field}")
            };
            assert!(problems.iter().any(|p| matches!(p, super::ConfigProblem::ToolOutput { route: Some(_), strategy, field:key, .. } if strategy == name && key == &format!("text.{field}"))));
        }
    }

    #[test]
    fn tool_output_reports_the_strategy_route_field_and_all_conflicts() {
        use super::ConfigProblem::ToolOutput;
        for (name, params, field) in [
            ("gemini", "", "strategy"),
            ("codex", ", missing: true", "strategy"),
            ("codex", ", budget: {}", "budget"),
            ("codex", ", budget: {tokens: 0}", "budget.tokens"),
            ("codex", ", keep: {head: {chars: 3}}", "keep.head.chars"),
            (
                "codex",
                ", keep: {head: {tokens: 6000}, tail: {tokens: 5000}}",
                "keep.tokens",
            ),
            ("codex", ", budget: {tokens: 4194305}", "budget.tokens"),
            ("claude", ", budget: {chars: 4194305}", "budget.chars"),
            (
                "pi",
                ", budget: {bytes: 16777217, lines: 2000}",
                "budget.bytes",
            ),
            ("pi", ", keep: {tail: {lines: 0}}", "keep.tail.lines"),
            ("codex", ", text: {header: '{bad}'}", "text.header"),
            ("codex", ", text: {header: '{path}'}", "text.header"),
            (
                "pi",
                ", text: {footer: {whole: ok, otherwise: '{path}'}}",
                "text.footer",
            ),
            ("pi", ", text: {footer: '{byteLimit}'}", "text.footer"),
            (
                "pi",
                ", text: {bytesBound: '{bytesBound}'}",
                "text.bytesBound",
            ),
            ("pi", ", text: {elision: cut}", "text.elision"),
            ("codex", ", text: {longLine: cut}", "text.longLine"),
        ] {
            let error = output_config("", &format!("toolOutput: {{strategy: {name}{params}}}"))
                .unwrap_err();
            let ConfigError::Invalid { problems, .. } = &error else {
                panic!("{error}")
            };
            assert!(problems.iter().any(|p|matches!(p,ToolOutput{route: Some(_),strategy,field:key,..} if strategy==name && key==field)),"{error}");
            if name == "gemini" {
                for known in ["codex", "pi", "claude"] {
                    assert!(error.to_string().contains(known));
                }
            }
            if params.contains("missing") {
                assert!(error.to_string().contains("missing"));
            }
        }
        for (settings, name, field) in [
            ("default: unknown", "unknown", "default"),
            ("strategies: {codex: {from: pi}}", "codex", "strategies"),
            ("strategies: {mine: {from: other}}", "mine", "from"),
            (
                "strategies: {base: {from: pi}, mine: {from: base}}",
                "mine",
                "from",
            ),
            (
                "strategies: {mine: {from: pi, text: {footer: '{no}'}}}",
                "mine",
                "text.footer",
            ),
        ] {
            let error = output_config(&format!("toolOutput: {{{settings}}}"), "").unwrap_err();
            let ConfigError::Invalid { problems, .. } = &error else {
                panic!("{error}")
            };
            assert!(problems.iter().any(|p|matches!(p,ToolOutput{route:None,strategy,field:key,..} if strategy==name && key==field)),"{error}");
        }
        let error = output_config(
            "",
            "toolOutput: {strategy: codex, text: {footer: '{oops}', longLine: cut}}",
        )
        .unwrap_err();
        let ConfigError::Invalid { problems, .. } = &error else {
            panic!("{error}")
        };
        assert_eq!(problems.len(), 2);
    }

    fn resolved(document: &str) -> Result<super::ResolvedConfig, ConfigError> {
        let config =
            super::decode(format!("{PREAMBLE}{document}").as_bytes()).expect("the fixture decodes");
        resolve(
            config,
            PathBuf::from("/tmp/gatewayd.yaml"),
            &BrokerSocketDiscovery::new(None, None, Some(PathBuf::from("/run/user/501")), None),
            501,
            LoadMode::Boot,
        )
    }

    #[test]
    fn indicator_leaves_resolve_transport_then_route() {
        use dekopon_broker_protocol::ConversationKind;
        let config = resolved(
            "transports:
  - name: dev
    kind: fauxlack
    server: acme
    bot: udekopon
routes:
  /fauxlack:
    indicators:
      reaction: { seen: off }
  /fauxlack/dev/dm:
    agent: reviewer
    indicators: { reaction: { seen: off, working: on } }
",
        )
        .unwrap();
        let settings = config.routes[0].indicators[&ConversationKind::DirectMessage].settings;
        assert_eq!(settings.seen, SeenReaction::Off);
        assert_eq!(settings.working, super::WorkingReaction::On);
    }

    #[test]
    fn null_indicator_leaves_inherit() {
        use dekopon_broker_protocol::ConversationKind;
        let document = "transports:
  - name: dev
    kind: fauxlack
    server: acme
    bot: udekopon
routes:
  /fauxlack:
    indicators: { reaction: { seen: on } }
  /fauxlack/dev/dm:
    agent: reviewer
    indicators: { reaction: { seen: null } }
";
        let config = resolved(document).unwrap();
        let settings = config.routes[0].indicators[&ConversationKind::DirectMessage].settings;
        assert_eq!(settings.seen, SeenReaction::On);
        let inherited = resolved(
            &document
                .replacen(
                    "indicators: { reaction: { seen: null } }",
                    "indicators: null",
                    1,
                )
                .replace("reaction: { seen: null }", "reaction: null"),
        )
        .unwrap();
        assert_eq!(
            inherited.routes[0].indicators[&ConversationKind::DirectMessage]
                .settings
                .seen,
            SeenReaction::On
        );
    }

    #[test]
    fn old_keys_and_unknown_indicator_values_refuse_at_the_parse_boundary() {
        let valid = format!("{PREAMBLE}{TAIL}");
        assert!(super::decode(valid.as_bytes()).is_ok());
        for invalid in [
            valid.replace(
                "bot: udekopon",
                "bot: udekopon\n    liveness: {mode: native}",
            ),
            valid.replace(
                "bot: udekopon",
                "bot: udekopon\n    indicators: {classicFallback: reaction}",
            ),
            valid.replace(
                "bot: udekopon",
                "bot: udekopon\n    indicators: {reaction: {seen: maybe}}",
            ),
        ] {
            assert!(matches!(
                super::decode(invalid.as_bytes()),
                Err(ConfigError::Decode { .. })
            ));
        }
    }

    #[test]
    fn effective_indicator_event_has_only_settings_and_no_message_or_identity() {
        let (capture, _guard) = crate::tests::capture_spans();
        let config = resolved(
            "transports:
  - name: dev
    kind: fauxlack
    server: acme
    bot: udekopon
routes:
  /fauxlack/dev/dm:
    agent: reviewer
",
        )
        .unwrap();
        assert_eq!(config.routes.len(), 1);
        config.emit_effective_indicators();
        let events = capture.events_where(
            "dekopon_gatewayd",
            &[("message", "gateway.indicators.effective")],
        );
        assert_eq!(events.len(), 1);
        let record = &events[0];
        assert_eq!(record.field("folder"), Some("/fauxlack/dev/dm"));
        assert_eq!(record.field("seen"), Some("Off"));
        assert_eq!(record.field("working"), Some("Off"));
        assert_eq!(
            record.field("message"),
            Some("gateway.indicators.effective")
        );
        for forbidden in [
            "agent",
            "subject",
            "principal",
            "conversation",
            "conversation_id",
            "payload",
            "token",
            "coordinate",
        ] {
            assert!(record.field(forbidden).is_none());
        }
    }

    #[test]
    #[expect(clippy::too_many_lines, reason = "one long test scenario")]
    fn every_transport_env_name_and_endpoint_is_checked_in_a_fixed_order() {
        use super::{
            ConfigProblem, DISCORD_ENDPOINT, SLACK_ENDPOINT, TELEGRAM_ENDPOINT, TransportConfig,
            WHATSAPP_GRAPH_ENDPOINT,
        };
        const TRANSPORTS: &str = "transports:
  - name: dev
    kind: fauxlack
    server: acme
    bot: udekopon
  - name: slack
    kind: slackSocketMode
    appTokenEnv: SLACK_APP
    botTokenEnv: SLACK_BOT
  - name: discord
    kind: discordGateway
    botTokenEnv: DISCORD_BOT
  - name: telegram
    kind: telegramLongPoll
    botTokenEnv: TELEGRAM_BOT
  - name: wa
    kind: whatsappCloudApi
    appSecretEnv: WA_APP
    verifyTokenEnv: WA_VERIFY
    accessTokenEnv: WA_ACCESS
    bind: 127.0.0.1:9080
    callbackPath: /wa
    wabaId: '1'
    phoneNumberId: '2'
    graphApiVersion: v23.0
  - name: github
    kind: githubWebhook
    bind: 127.0.0.1:9080
    secretEnv: GITHUB_SECRET
routes:
  /fauxlack/dev/dm:
    agent: reviewer
";
        let config = resolved(TRANSPORTS).expect("every transport resolves");
        assert!(matches!(
            config.transports.as_slice(),
            [
                TransportConfig::Fauxlack { .. },
                TransportConfig::SlackSocketMode { endpoint: Some(slack), .. },
                TransportConfig::DiscordGateway {
                    endpoint: Some(discord),
                    message_content: false,
                    ..
                },
                TransportConfig::TelegramLongPoll { endpoint: Some(telegram), .. },
                TransportConfig::WhatsappCloudApi { graph_endpoint: Some(graph), .. },
                TransportConfig::GithubWebhook { .. },
            ] if slack == SLACK_ENDPOINT
                && discord == DISCORD_ENDPOINT
                && telegram == TELEGRAM_ENDPOINT
                && graph == WHATSAPP_GRAPH_ENDPOINT
        ));

        for variable in [
            "SLACK_APP",
            "SLACK_BOT",
            "DISCORD_BOT",
            "TELEGRAM_BOT",
            "WA_APP",
            "WA_VERIFY",
            "WA_ACCESS",
            "GITHUB_SECRET",
        ] {
            let error = resolved(&TRANSPORTS.replace(variable, "pasted secret")).unwrap_err();
            let ConfigError::Invalid { problems, .. } = error else {
                panic!("semantic errors")
            };
            assert!(
                matches!(problems.as_slice(), [ConfigProblem::InvalidEnvironmentName]),
                "{variable}: {problems:?}"
            );
        }

        for (anchor, key, expected) in [
            ("SLACK_BOT", "endpoint", SLACK_ENDPOINT),
            ("DISCORD_BOT", "endpoint", DISCORD_ENDPOINT),
            ("TELEGRAM_BOT", "endpoint", TELEGRAM_ENDPOINT),
            ("v23.0", "graphEndpoint", WHATSAPP_GRAPH_ENDPOINT),
        ] {
            let error = resolved(
                &TRANSPORTS.replace(anchor, &format!("{anchor}\n    {key}: https://evil.test")),
            )
            .unwrap_err();
            let ConfigError::Invalid { problems, .. } = error else {
                panic!("semantic errors")
            };
            assert!(
                matches!(
                    problems.as_slice(),
                    [ConfigProblem::UnsupportedEndpoint { production }] if production == expected
                ),
                "{key} after {anchor}: {problems:?}"
            );
        }

        for (valid, spelling) in [
            ("/wa", "relative"),
            ("/wa", "'/hooks/{wildcard}'"),
            ("/wa", "/hooks//wa"),
            ("/wa", "/hooks/wa/"),
            ("v23.0", "latest"),
            ("v23.0", "v01.0"),
            ("v23.0", "v23.1"),
            ("'1'", "'0123'"),
        ] {
            let error = resolved(&TRANSPORTS.replace(valid, spelling)).unwrap_err();
            let ConfigError::Invalid { problems, .. } = error else {
                panic!("semantic errors")
            };
            assert!(
                matches!(
                    (valid, problems.as_slice()),
                    ("/wa", [ConfigProblem::InvalidWhatsappCallback { .. }])
                        | ("v23.0", [ConfigProblem::InvalidWhatsappGraphVersion { .. }])
                        | ("'1'", [ConfigProblem::InvalidWhatsappScope { .. }])
                ),
                "{spelling}: {problems:?}"
            );
        }
        for retired in ["debounceMs", "debounceMaxWaitMs"] {
            let setting = format!("graphApiVersion: v23.0\n    {retired}: 0");
            let document = TRANSPORTS.replace("graphApiVersion: v23.0", &setting);
            let error = super::decode(format!("{PREAMBLE}{document}").as_bytes()).unwrap_err();
            assert!(
                dekopon_core::error_chain(&error).contains(&format!("unknown field `{retired}`")),
                "{error:?}"
            );
        }

        let error = resolved(
            "transports:
  - name: dev
    kind: fauxlack
    server: acme
    bot: udekopon
  - name: wa
    kind: whatsappCloudApi
    appSecretEnv: pasted secret
    verifyTokenEnv: pasted secret
    accessTokenEnv: pasted secret
    bind: 127.0.0.1:0
    callbackPath: /Hook/
    wabaId: waba
    phoneNumberId: '2'
    graphApiVersion: v23
    graphEndpoint: https://evil.test
routes:
  /fauxlack/dev/dm:
    agent: reviewer
",
        )
        .unwrap_err();
        let ConfigError::Invalid { problems, .. } = error else {
            panic!("semantic errors")
        };
        assert!(
            matches!(
                problems.as_slice(),
                [
                    ConfigProblem::InvalidEnvironmentName,
                    ConfigProblem::InvalidEnvironmentName,
                    ConfigProblem::InvalidEnvironmentName,
                    ConfigProblem::InvalidWhatsappScope { .. },
                    ConfigProblem::InvalidWhatsappBind { .. },
                    ConfigProblem::InvalidWhatsappCallback { .. },
                    ConfigProblem::InvalidWhatsappGraphVersion { .. },
                    ConfigProblem::UnsupportedEndpoint { .. },
                ]
            ),
            "{problems:?}"
        );
    }

    #[test]
    fn broad_trigger_warnings_depend_on_folder_coverage() {
        use super::FolderWarning::{LooseTrigger, Unused};

        let config = resolved(
            "transports:
  - {name: bot, kind: telegramLongPoll, botTokenEnv: BOT}
  - {name: chat, kind: slackSocketMode, appTokenEnv: APP, botTokenEnv: BOT}
routes:
  /: {agent: reviewer}
  /telegram/bot: {trigger: {match: '.*'}}
  /slack/chat/dm: {trigger: {match: '.*'}}
  /slack/chat/channel: {trigger: {match: '.*'}}
",
        )
        .unwrap();
        let table = crate::routes::RoutingTable::bind(
            &config,
            &crate::tests::catalog(true, Some("reasoning")),
        )
        .unwrap();
        let warnings: Vec<_> = config.route_warnings(&table).collect();
        assert!(
            matches!(
                warnings.as_slice(),
                [
                    Unused { folder: telegram, key: "trigger", .. },
                    Unused { folder: dm, key: "trigger", .. },
                    LooseTrigger { folder: channel },
                ] if telegram.to_string() == "/telegram/bot"
                    && dm.to_string() == "/slack/chat/dm"
                    && channel.to_string() == "/slack/chat/channel"
            ),
            "{warnings:?}"
        );
    }

    const SLACK_CHAT: &str = "transports:\n  - {name: chat, kind: slackSocketMode, appTokenEnv: APP, botTokenEnv: BOT}\n";

    const CHANNEL_SCOPE: &str = "memory.level: channel pools chat history only in group DMs. Threads in the same channel keep separate histories but can share a workspace.";

    #[tokio::test]
    async fn inherited_memory_level_warns_once_and_reaches_the_claim_for_each_thread() {
        use super::MemoryLevel::{Channel, Thread};
        use crate::routes::RoutingTable;
        use crate::tests::{
            ModelScript, catalog, listings, owned_slack_message, runner, stub_broker, temporary,
        };
        use dekopon_broker_protocol::{BrokerRequest, ConversationLevel};

        let parent = "/slack/chat/channel";
        for (mode, second, levels) in [
            ("persistent", "", [Channel, Channel]),
            ("oneShot", "", [Channel, Channel]),
            ("persistent", ", level: thread", [Channel, Thread]),
            ("oneShot", ", level: thread", [Channel, Thread]),
        ] {
            let config = resolved(&format!(
                "{SLACK_CHAT}routes:
  {parent}: {{memory: {{mode: {mode}, level: channel}}}}
  {parent}/one: {{agent: reviewer, id: c1, memory: {{mode: persistent}}}}
  {parent}/two: {{agent: reviewer, id: c2, memory: {{mode: persistent{second}}}}}
"
            ))
            .unwrap();
            let table = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
            let directory = temporary();
            let (broker, mut observed) = stub_broker(directory.path(), listings(4, &[])).await;
            let runner = runner(broker, ModelScript::forbidden(), 1);
            for (id, level) in ["c1", "c2"].into_iter().zip(levels) {
                let mut message = owned_slack_message("hello", false);
                message.transport = "chat".into();
                message.conversation.id = id.into();
                let route = table.route(&message).unwrap();
                assert_eq!(route.memory.window().unwrap().level, level);
                let mut keys = Vec::new();
                for thread in ["1700000000.000001", "1700000000.000003"] {
                    message.conversation.thread = Some(thread.into());
                    keys.push(route.session_key(&message.conversation));
                    crate::session::connect(&runner, route, &message)
                        .await
                        .unwrap();
                    let BrokerRequest::Capabilities {
                        attestation: Some(claim),
                        ..
                    } = observed.try_recv().unwrap().request
                    else {
                        panic!("expected a chat claim")
                    };
                    let scope = claim.scope.unwrap();
                    assert_eq!(scope.conversation, message.conversation);
                    assert_eq!(
                        scope.level,
                        Some(match level {
                            Channel => ConversationLevel::Channel,
                            Thread => ConversationLevel::Thread,
                        })
                    );
                }
                assert_ne!(keys[0], keys[1]);
            }
            let prefix = if mode == "oneShot" {
                "One-shot turns keep no history, but persistent children can inherit this level. "
            } else {
                ""
            };
            assert_eq!(
                config
                    .route_warnings(&table)
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
                [format!("{parent}: {prefix}{CHANNEL_SCOPE}")]
            );
        }
    }

    #[test]
    fn inherited_memory_level_warns_at_a_mixed_connection_but_skips_group_only_and_root() {
        let reviewer = crate::tests::catalog_text(true, Some("reasoning"));
        let planner = reviewer.replace("name: reviewer", "name: planner");
        let catalog = dekopon_config::LocalCatalog::from_str(
            std::path::Path::new("dekopon.yaml"),
            &format!("{reviewer}---\n{planner}"),
        )
        .unwrap();
        let channel = "/slack/chat/channel/brief: {agent: planner, id: c1}";
        for (parent, child, warn) in [
            ("/slack/chat", channel, true),
            ("/slack/chat", "", false),
            (
                "/slack/chat",
                "/slack/chat/channel/brief: {agent: planner, id: c1, memory: {level: thread}}",
                false,
            ),
            ("/", channel, false),
        ] {
            let config = resolved(&format!(
                "{SLACK_CHAT}routes:
  {parent}: {{memory: {{level: channel}}}}
  /slack/chat/group: {{agent: reviewer}}
  {child}
"
            ))
            .unwrap();
            let table = crate::routes::RoutingTable::bind(&config, &catalog).unwrap();
            let warnings: Vec<_> = config
                .route_warnings(&table)
                .map(ToString::to_string)
                .collect();
            if warn {
                assert_eq!(table.routes().count(), 2);
                assert!(table.routes().all(
                    |route| route.memory.window().unwrap().level == super::MemoryLevel::Channel
                ));
                assert_eq!(warnings, [format!("{parent}: {CHANNEL_SCOPE}")]);
            } else {
                assert!(warnings.is_empty(), "{warnings:?}");
            }
        }
    }

    #[test]
    fn one_shot_memory_level_mentions_persistent_children_even_at_thread_level() {
        let config = resolved(&format!(
            "{SLACK_CHAT}routes:
  /slack/chat/channel: {{memory: {{mode: oneShot, level: thread}}}}
  /slack/chat/channel/brief: {{agent: reviewer, id: c1, memory: {{mode: persistent}}}}
"
        ))
        .unwrap();
        assert_eq!(
            config
                .warnings
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            [
                "/slack/chat/channel: one-shot turns keep no history, but persistent children can inherit memory.level: thread"
            ]
        );
    }

    #[test]
    fn inherited_broad_trigger_warns_once_at_its_parent() {
        for parent in ["/", "/slack/chat"] {
            let config = resolved(&format!(
                "{SLACK_CHAT}routes:
  {parent}: {{trigger: {{match: '.*'}}}}
  /slack/chat/channel/one: {{agent: reviewer, id: c1}}
  /slack/chat/channel/two: {{agent: reviewer, id: c2}}
"
            ))
            .unwrap();
            assert_eq!(config.routes.len(), 2);
            assert!(config.routes.iter().all(|route| route.trigger.is_some()));
            let table = crate::routes::RoutingTable::bind(
                &config,
                &crate::tests::catalog(true, Some("reasoning")),
            )
            .unwrap();
            assert_eq!(
                config.route_warnings(&table).collect::<Vec<_>>(),
                [&super::FolderWarning::LooseTrigger {
                    folder: parent.parse().unwrap()
                }]
            );
        }
    }

    #[test]
    fn message_trigger_compiles_without_follow_and_rejects_invalid_patterns() {
        use super::{ConfigProblem::Folder, FolderProblem::Trigger};

        let route = "routes:\n  /slack/chat/channel:\n    agent: reviewer\n    trigger: { match: 'review-me' }\n";
        let config = resolved(&format!("{SLACK_CHAT}{route}")).unwrap();
        assert!(config.warnings.is_empty());
        let trigger = config.routes[0].trigger.as_ref().unwrap();
        assert!(trigger.pattern.is_match("please review-me"));
        assert!(!trigger.pattern.is_match("ordinary chat"));
        let invalid = resolved(&format!(
            "{SLACK_CHAT}routes:
  /slack/chat/dm: {{trigger: {{match: '['}}}}
  /slack/chat/channel: {{trigger: {{match: '('}}}}
"
        ));
        assert!(
            matches!(
                invalid,
                Err(ConfigError::Invalid { ref problems, .. }) if matches!(problems.as_slice(), [
                    Folder(Trigger { folder: dm, source: regex::Error::Syntax(_) }),
                    Folder(Trigger { folder: channel, source: regex::Error::Syntax(_) }),
                ] if dm.to_string() == "/slack/chat/dm" && channel.to_string() == "/slack/chat/channel")
            ),
            "{invalid:?}"
        );
    }

    #[test]
    fn memory_level_defaults_to_thread_and_channel_warns_on_a_direct_message_route() {
        let slack = "transports:\n  - name: chat\n    kind: slackSocketMode\n    appTokenEnv: APP\n    botTokenEnv: BOT\n";
        let route = |kind: &str, level: &str| {
            format!(
                "{slack}routes:\n  /slack/chat/{kind}:\n    agent: reviewer\n    memory: {{ mode: persistent{level} }}\n"
            )
        };
        let level = |document: String| {
            let config = resolved(&document).unwrap();
            assert!(config.warnings.is_empty());
            config.routes[0].memory.window().unwrap().level
        };
        assert_eq!(level(route("group", "")), super::MemoryLevel::Thread);
        assert_eq!(
            level(route("group", ", level: channel")),
            super::MemoryLevel::Channel
        );
        assert_eq!(
            level(route("dm", ", level: thread")),
            super::MemoryLevel::Thread
        );
        let config = resolved(&route("dm", ", level: channel")).unwrap();
        assert!(matches!(
            config.warnings.first(),
            Some(super::FolderWarning::ChannelMemory {
                one_shot: false,
                ..
            })
        ));
    }

    #[test]
    fn follow_transport_support_is_derived_and_obsolete_key_is_refused() {
        let journal = "sessions:\n  memory: { path: journal }\n  assets: { path: assets }\n";
        let discord = "transports:\n  - name: chat\n    kind: discordGateway\n    botTokenEnv: BOT\n    messageContent: true\n";
        let route = "routes:\n  /discord/chat/channel:\n    agent: reviewer\n";
        assert!(
            resolved(&format!("{journal}{discord}{route}"))
                .unwrap()
                .routes[0]
                .follow
        );
        assert!(!resolved(&format!("{discord}{route}")).unwrap().routes[0].follow);
        assert!(
            !resolved(&format!(
                "{journal}{}{route}",
                discord.replace("true", "false")
            ))
            .unwrap()
            .routes[0]
                .follow
        );
        let error = super::decode(
            format!("{PREAMBLE}{journal}{discord}{route}    follow: true\n").as_bytes(),
        )
        .unwrap_err();
        assert!(matches!(error, ConfigError::Decode { .. }));
    }

    #[test]
    fn only_slack_draws_the_progress_card() {
        use dekopon_broker_protocol::ConversationKind;
        let progress = |service: &str, transport: &str| {
            let config = resolved(&format!(
                "transports:\n  - name: chat\n{transport}routes:\n  /{service}/chat/dm:\n    indicators: {{ progress: card }}\n    agent: reviewer\n"
            )).unwrap();
            let settings = config.routes[0].indicators[&ConversationKind::DirectMessage].settings;
            (settings.progress, config.warnings.len())
        };
        let slack = "    kind: slackSocketMode\n    appTokenEnv: A\n    botTokenEnv: B\n";
        let telegram = "    kind: telegramLongPoll\n    botTokenEnv: A\n";
        let discord = "    kind: discordGateway\n    botTokenEnv: A\n";
        let fauxlack = "    kind: fauxlack\n    server: acme\n    bot: udekopon\n";
        assert_eq!(progress("slack", slack), (ProgressSurface::Card, 0));
        for (service, transport) in [
            ("telegram", telegram),
            ("discord", discord),
            ("fauxlack", fauxlack),
        ] {
            assert_eq!(progress(service, transport), (ProgressSurface::Off, 1));
        }
    }

    #[test]
    fn whatsapp_routes_can_add_a_working_reaction_or_use_it_as_a_fallback() {
        use super::WorkingReaction;
        use dekopon_broker_protocol::ConversationKind;

        for (working, expected) in [("on", WorkingReaction::On), ("auto", WorkingReaction::Auto)] {
            let config = resolved(&format!("transports:\n  - name: wa\n    kind: whatsappCloudApi\n    appSecretEnv: C\n    verifyTokenEnv: D\n    accessTokenEnv: E\n    bind: 0.0.0.0:9080\n    callbackPath: /hook\n    wabaId: '1'\n    phoneNumberId: '2'\n    graphApiVersion: v23.0\nroutes:\n  /whatsapp/wa/dm:\n    agent: reviewer\n    indicators: {{ reaction: {{ working: {working} }} }}\n")).expect("WhatsApp supports working reactions");
            let settings = config.routes[0].indicators[&ConversationKind::DirectMessage].settings;
            assert_eq!(settings.working, expected);
            assert_eq!(settings.seen, SeenReaction::Off);
        }
    }

    #[test]
    fn configured_stop_words_are_normalized_once() {
        let config = resolved(
            "transports:\n\
             \x20 - name: dev\n\
             \x20   kind: fauxlack\n\
             \x20   server: acme\n\
             \x20   bot: udekopon\n\
             stopWords: [\"  STOP \", Basta]\n\
             routes:\n\
             \x20 /fauxlack/dev/dm:\n\
             \x20   agent: reviewer\n",
        )
        .expect("a well-formed configuration resolves");

        assert_eq!(
            config.stop_words,
            vec!["stop".to_owned(), "basta".to_owned()]
        );
    }

    const HEAD: &str = "apiVersion: dekopon.dev/gatewayd/v1alpha1\n\
         catalogPath: dekopon.yaml\n\
         broker: { socketPath: /run/dekopon/broker.sock, serverUid: 501 }\n\
         fauxlack:\n\
         \x20 socketPath: fauxlack.sock\n\
         \x20 servers: [{ id: acme, users: [{ id: udekopon, name: dekopon, bot: true }] }]\n";
    const TAIL: &str = "transports:\n\
         \x20 - name: dev\n\
         \x20   kind: fauxlack\n\
         \x20   server: acme\n\
         \x20   bot: udekopon\n\
         routes:\n\
         \x20 /fauxlack/dev/dm:\n\
         \x20   agent: reviewer\n";

    fn router_document(kind: &str, blocks: &str) -> String {
        format!(
            "{HEAD}models:\n  router:\n    kind: {kind}\n    model: any/model\n    apiKeyEnv: OPENROUTER_API_KEY\n    timeoutMs: 1000\n{blocks}{TAIL}"
        )
    }

    #[test]
    fn bedrock_reports_a_multiline_description_alongside_other_model_errors() {
        use super::ConfigProblem;
        let document = router_document(
            "bedrock",
            "    region: 'bad/region'\n    login: drn:secret:example/inference\n    description: |\n      one\n      two\n",
        )
        .replace("any/model", "''")
        .replace("1000", "0")
        .replace("OPENROUTER_API_KEY", "bad key");
        let error = resolve(
            super::decode(document.as_bytes()).unwrap(),
            PathBuf::from("/tmp/gateway.yaml"),
            &BrokerSocketDiscovery::new(None, None, Some(PathBuf::from("/run/user/501")), None),
            501,
            LoadMode::Boot,
        )
        .unwrap_err();
        let ConfigError::Invalid { problems, .. } = error else {
            panic!("expected semantic problems");
        };
        assert!(matches!(
            problems.as_slice(),
            [
                ConfigProblem::MultilineModelDescription { .. },
                ConfigProblem::InvalidModelTimeout { .. },
                ConfigProblem::BedrockLoginConflict { .. },
                ConfigProblem::InvalidBedrockRegion { .. },
                ConfigProblem::EmptyModelId { .. },
                ConfigProblem::InvalidEnvironmentName,
            ]
        ));
    }

    #[test]
    fn audio_formats_sit_beside_image_and_only_on_routes_that_send_audio() {
        use dekopon_model::model::AudioFormat;
        for kind in ["openrouter", "openaiCompatible"] {
            let mut document =
                router_document(kind, "    modalities: [image, audio: [ogg, mp3]]\n");
            if kind == "openaiCompatible" {
                document = document.replace(
                    "apiKeyEnv: OPENROUTER_API_KEY",
                    "endpoint: https://example.internal/v1",
                );
            }
            let heard = super::decode(document.as_bytes()).unwrap();
            assert!(heard.models[0].accepts_images(), "{kind}");
            assert_eq!(
                heard.models[0].audio_formats(),
                [AudioFormat::Ogg, AudioFormat::Mp3].into_iter().collect(),
                "{kind}"
            );
        }
        let subscription = |modalities: &str| {
            router_document("chatgptSubscription", modalities)
                .replace("    apiKeyEnv: OPENROUTER_API_KEY\n", "")
        };
        assert!(super::decode(subscription("    modalities: [image]\n").as_bytes()).is_ok());
        assert!(matches!(
            super::decode(subscription("    modalities: [audio: [ogg]]\n").as_bytes()),
            Err(ConfigError::Decode { .. })
        ));
    }

    #[test]
    fn openrouter_defaults_and_every_authored_block_decode_without_new_legacy_keys() {
        let default = super::decode(router_document("openrouter", "").as_bytes()).unwrap();
        assert!(
            matches!(&default.models[0], ModelConfig::Openrouter { classes, modalities, generation: None, effort: None, routing: None, cache: None, .. } if classes.is_empty() && modalities.is_empty())
        );
        let authored = super::decode(router_document("openrouter", "    classes: [general]\n    modalities: [image]\n    generation: {maxOutputTokens: 4096, temperature: 2.0, topP: 1.0}\n    effort: max\n    routing: {allowFallbacks: false, requireParameters: true, only: [alpha]}\n    cache: {style: explicitPrefix, ttl: 1h}\n").as_bytes()).unwrap();
        assert!(authored.models[0].accepts_images());
        assert_eq!(authored.models[0].classes(), &["general"]);
        assert!(
            resolve(
                authored,
                PathBuf::from("/tmp/gateway.yaml"),
                &BrokerSocketDiscovery::new(None, None, Some(PathBuf::from("/run/user/501")), None),
                501,
                LoadMode::Boot
            )
            .is_ok()
        );
        assert!(matches!(
            super::decode(router_document("openRouter", "").as_bytes()),
            Err(ConfigError::Decode { .. })
        ));
        for field in [
            "endpoint: https://example.test",
            "stream: false",
            "authFile: secret",
            "generation: {extra: 1}",
            "reasoning: {effort: medium, extra: 1}",
            "routing: {extra: true}",
            "cache: {style: automatic, extra: 1}",
            "reasoning: {}",
            "cache: {}",
            "effort: extreme",
            "cache: {style: explicitPrefix, ttl: 2h}",
            "generation: {maxOutputTokens: -1}",
            "generation: {maxOutputTokens: 0}",
        ] {
            assert!(
                matches!(
                    super::decode(
                        router_document("openrouter", &format!("    {field}\n")).as_bytes()
                    ),
                    Err(ConfigError::Decode { .. })
                ),
                "{field}"
            );
        }
        for kind in ["chatgptSubscription", "openaiCompatible"] {
            for block in [
                "generation: {temperature: 1.0}",
                "reasoning: {effort: medium}",
                "routing: {}",
                "cache: {style: automatic}",
            ] {
                let mut document = router_document(kind, &format!("    {block}\n"));
                if kind == "chatgptSubscription" {
                    document = document.replace("    apiKeyEnv: OPENROUTER_API_KEY\n", "");
                } else {
                    document = document.replace(
                        "    timeoutMs:",
                        "    endpoint: http://127.0.0.1:1234/v1\n    timeoutMs:",
                    );
                }
                assert!(
                    matches!(
                        super::decode(document.as_bytes()),
                        Err(ConfigError::Decode { .. })
                    ),
                    "{kind} {block}"
                );
            }
        }
    }

    fn resolved_cache(
        model: &str,
        blocks: &str,
    ) -> Option<dekopon_model::openrouter::settings::Cache> {
        let document = router_document("openrouter", blocks)
            .replace("model: any/model", &format!("model: {model}"));
        let resolved = resolve(
            super::decode(document.as_bytes()).unwrap(),
            PathBuf::from("/tmp/gateway.yaml"),
            &BrokerSocketDiscovery::new(None, None, Some(PathBuf::from("/run/user/501")), None),
            501,
            LoadMode::Boot,
        )
        .unwrap();
        match resolved.models.into_iter().next() {
            Some(ModelConfig::Openrouter { cache, .. }) => cache,
            Some(
                ModelConfig::OpenaiCompatible { .. }
                | ModelConfig::ChatgptSubscription { .. }
                | ModelConfig::Bedrock { .. }
                | ModelConfig::Anthropic { .. },
            )
            | None => panic!("the fixture resolves one openrouter model"),
        }
    }

    #[test]
    fn an_anthropic_openrouter_model_without_a_cache_block_resolves_to_an_explicit_prefix() {
        use dekopon_model::openrouter::settings::{Cache, CacheStyle};
        assert_eq!(
            resolved_cache("anthropic/claude-sonnet-4.5", ""),
            Some(Cache {
                style: CacheStyle::ExplicitPrefix,
                ttl: None
            })
        );
    }

    #[test]
    fn an_authored_automatic_cache_stays_automatic_on_an_anthropic_model() {
        use dekopon_model::openrouter::settings::{Cache, CacheStyle};
        assert_eq!(
            resolved_cache(
                "anthropic/claude-sonnet-4.5",
                "    cache: {style: automatic}\n"
            ),
            Some(Cache {
                style: CacheStyle::Automatic,
                ttl: None
            })
        );
    }

    #[test]
    fn a_non_anthropic_openrouter_model_without_a_cache_block_stays_automatic() {
        assert_eq!(resolved_cache("openai/gpt-5", ""), None);
    }

    #[test]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn openrouter_collects_all_numeric_routing_and_cache_problems_together() {
        let document = router_document(
            "openrouter",
            "    generation: {temperature: .nan, topP: 0.0}\n    routing: {only: [alpha, ' ']}\n    cache: {style: automatic, ttl: 5m}\n",
        )
        .replace("model: any/model", "model: ' '");
        let config = super::decode(document.as_bytes()).unwrap();
        let error = resolve(
            config,
            PathBuf::from("/tmp/gateway.yaml"),
            &BrokerSocketDiscovery::new(None, None, Some(PathBuf::from("/run/user/501")), None),
            501,
            LoadMode::Boot,
        )
        .unwrap_err();
        let ConfigError::Invalid { problems, .. } = error else {
            panic!("expected collected semantic problems");
        };
        let actual = problems
            .iter()
            .filter_map(|problem| match problem {
                super::ConfigProblem::OpenRouterSetting { problem, .. } => Some(*problem),
                _ => None,
            })
            .collect::<Vec<_>>();
        use dekopon_model::openrouter::settings::SettingsProblem::*;
        assert_eq!(actual, vec![Temperature, TopP, EmptyProvider, AutomaticTtl]);
        assert!(
            problems
                .iter()
                .any(|problem| matches!(problem, super::ConfigProblem::EmptyModelId { .. }))
        );
    }

    #[test]
    fn only_an_openai_compatible_model_chooses_whether_it_streams() {
        let document = format!(
            "{HEAD}{}{TAIL}",
            "models:\n\
             \x20 default:\n\
             \x20   kind: openaiCompatible\n\
             \x20   endpoint: http://127.0.0.1:11434/v1\n\
             \x20   model: q\n\
             \x20   timeoutMs: 1000\n\
             \x20 buffered-proxy:\n\
             \x20   kind: openaiCompatible\n\
             \x20   endpoint: http://127.0.0.1:11435/v1\n\
             \x20   model: q\n\
             \x20   timeoutMs: 1000\n\
             \x20   stream: false\n"
        );
        let config = super::decode(document.as_bytes()).expect("the fixture decodes");

        let streaming: std::collections::BTreeMap<_, _> = config
            .models
            .iter()
            .filter_map(|model| match model {
                ModelConfig::OpenaiCompatible { stream, .. } => Some((model.name(), *stream)),
                ModelConfig::ChatgptSubscription { .. }
                | ModelConfig::Openrouter { .. }
                | ModelConfig::Bedrock { .. }
                | ModelConfig::Anthropic { .. } => None,
            })
            .collect();
        assert_eq!(
            streaming,
            std::collections::BTreeMap::from([("default", true), ("buffered-proxy", false)]),
            "a model block that says nothing streams; the one that says so does not"
        );

        let subscription = format!(
            "{HEAD}{}{TAIL}",
            "models:\n\
             \x20 codex:\n\
             \x20   kind: chatgptSubscription\n\
             \x20   model: gpt-5\n\
             \x20   timeoutMs: 1000\n\
             \x20   stream: false\n"
        );
        let error = super::decode(subscription.as_bytes())
            .expect_err("the subscription backend has no streaming switch to set");
        let cause = std::error::Error::source(&error)
            .map(ToString::to_string)
            .expect("the decoder's own refusal is the cause");
        assert!(
            cause.contains("unknown field `stream`"),
            "the refusal names the field the kind does not have: {cause}"
        );
    }

    #[test]
    fn an_authored_route_script_deadline_wins() {
        let config = resolved(
            "transports:\n\
             \x20 - name: dev\n\
             \x20   kind: fauxlack\n\
             \x20   server: acme\n\
             \x20   bot: udekopon\n\
             routes:\n\
             \x20 /fauxlack/dev/dm:\n\
             \x20   agent: reviewer\n\
             \x20   limits: { scriptTimeoutMs: 240000, maxDurationMs: 300000 }\n",
        )
        .expect("a well-formed configuration resolves");

        let named = config
            .routes
            .first()
            .expect("the route that named a deadline");
        assert_eq!(named.limits.script_timeout_ms, Some(240_000));
        assert_eq!(
            named.limits.script_timeout(),
            Duration::from_millis(240_000)
        );
    }

    const FAILOVER_MODELS: &str = "\x20 sol: {kind: openaiCompatible, endpoint: 'http://127.0.0.1:11434/v1', model: s, timeoutMs: 1000}\n\
         \x20 direct: {kind: anthropic, model: claude, apiKeyEnv: ANTHROPIC_API_KEY, mount: false}\n\
         transports:\n\
         \x20 - name: dev\n\
         \x20   kind: fauxlack\n\
         \x20   server: acme\n\
         \x20   bot: udekopon\n\
         routes:\n";

    fn failover_document(routes: &[&str]) -> String {
        routes.iter().enumerate().fold(FAILOVER_MODELS.to_owned(), |document, (i,keys)| {
            format!(
                "{document}  /fauxlack/dev/dm/chat{i}:\n    id: u{i}\n    agent: reviewer\n    {}\n",
                keys.replace('\n', "\n    ")
            )
        })
    }

    fn failover_problems(routes: &[&str]) -> Vec<super::ConfigProblem> {
        match resolved(&failover_document(routes)) {
            Err(ConfigError::Invalid { problems, .. }) => problems,
            other => panic!("semantic refusals expected, got {other:?}"),
        }
    }

    #[test]
    fn unknown_menu_models_are_reported_together_at_their_sources() {
        use super::{ConfigProblem::Folder, FolderProblem::UnknownModel};
        let document = format!(
            "{FAILOVER_MODELS}  /: {{menu: [missing, absent]}}\n  /fauxlack/dev: {{agent: reviewer, model: m}}\n  /fauxlack/dev/dm: {{menu: [sol, other]}}"
        );
        let Err(ConfigError::Invalid { problems, .. }) = resolved(&document) else {
            panic!("expected invalid menu models");
        };
        let expected = [
            ("/", "missing"),
            ("/", "absent"),
            ("/fauxlack/dev/dm", "other"),
        ];
        assert_eq!(problems.len(), expected.len(), "{problems:?}");
        for (path, name) in expected {
            assert!(problems.iter().any(|problem| matches!(problem,
                Folder(UnknownModel {folder, model}) if folder.to_string() == path && model == name
            )));
        }
    }

    #[test]
    fn a_listening_model_that_declares_no_audio_format_fails_the_load_by_name() {
        let mut document = format!(
            "\x20 ears: {{kind: openaiCompatible, endpoint: 'http://127.0.0.1:11434/v1', model: e, timeoutMs: 1000, modalities: [{{audio: [ogg]}}]}}\n\
             \x20 empty: {{kind: openaiCompatible, endpoint: 'http://127.0.0.1:11434/v1', model: e, timeoutMs: 1000, modalities: [image, {{audio: []}}]}}\n{}",
            failover_document(&["model: m"])
        );
        let heard = resolved(&format!("{document}listenModels: {{reviewer: ears}}\n")).unwrap();
        assert_eq!(heard.routes[0].listen_model.as_deref(), Some("ears"));
        assert_eq!(resolved(&document).unwrap().routes[0].listen_model, None);
        for (model, problem) in [
            (
                "sol",
                "listenModels.reviewer names model \"sol\", whose modalities list no audio format",
            ),
            (
                "direct",
                "listenModels.reviewer names model \"direct\", whose modalities list no audio format",
            ),
            (
                "empty",
                "listenModels.reviewer names model \"empty\", whose modalities list no audio format",
            ),
            (
                "missing",
                "listenModels.reviewer names unknown model \"missing\"",
            ),
        ] {
            let error = resolved(&format!("{document}listenModels: {{reviewer: {model}}}\n"))
                .expect_err("a deaf listening model is refused");
            assert!(error.to_string().contains(problem), "{error}");
        }
        document.push_str("listenModels: {writer: sol}\n");
        let Err(ConfigError::Invalid { problems, .. }) = resolved(&document) else {
            panic!("expected an invalid listening model");
        };
        assert!(matches!(problems.as_slice(), [
            super::ConfigProblem::UnknownListenAgent { agent },
            super::ConfigProblem::DeafListenModel { model, .. },
        ] if agent.as_str() == "writer" && model == "sol"));
    }

    #[test]
    fn a_failover_list_resolves_in_order_with_step_one_as_the_route_model() {
        use super::{FailoverSticky, RouteFailover};
        let config = resolved(&failover_document(&[
            "failover: [{model: m}, {model: sol}, {model: m}]\nfailoverSticky: {idleTimeoutMs: 1800000}",
            "failover: [{model: sol}, {model: m}]\nfailoverSticky: conversation",
            "failover: [{model: sol}]",
        ]))
        .unwrap();
        let routes = config.routes.as_slice();
        assert_eq!(routes[0].model.as_deref(), Some("m"));
        assert_eq!(
            routes[0].failover,
            Some(RouteFailover {
                steps: vec!["m".into(), "sol".into(), "m".into()],
                sticky: Some(FailoverSticky::Idle(Duration::from_millis(1_800_000))),
            })
        );
        assert_eq!(routes[1].model.as_deref(), Some("sol"));
        assert_eq!(
            routes[1].failover.as_ref().map(|failover| failover.sticky),
            Some(Some(FailoverSticky::Conversation))
        );
        assert_eq!(routes[2].model.as_deref(), Some("sol"));
        assert_eq!(routes[2].failover, None);
        assert!(config.warnings.is_empty());
    }

    #[test]
    fn a_route_without_failover_resolves_as_before() {
        let config =
            resolved(&failover_document(&["model: sol", "limits: {maxSteps: 3}"])).unwrap();
        let routes = config.routes.as_slice();
        assert_eq!(routes[0].model.as_deref(), Some("sol"));
        assert_eq!(routes[1].model, None);
        assert!(routes.iter().all(|route| route.failover.is_none()));
        assert_eq!(routes[1].limits.max_steps, Some(3));
    }

    #[test]
    fn each_unknown_failover_step_is_refused() {
        assert!(matches!(
            failover_problems(&["failover: [{model: ghost}, {model: m}, {model: phantom}]\nfailoverSticky: conversation"])
            .as_slice(),
            [
                super::ConfigProblem::Folder(super::FolderProblem::UnknownModel{..}),
                super::ConfigProblem::Folder(super::FolderProblem::UnknownModel{..}),
            ]
        ));
    }

    #[test]
    fn model_retries_are_not_configurable_on_the_route() {
        for keys in [
            "failover: [{model: m, attempts: 2}]",
            "failover: [{model: m}]\nfailoverBackoff: {initialMs: 10, maxMs: 20}",
        ] {
            let document = failover_document(&[keys]);
            assert!(matches!(
                super::decode(format!("{PREAMBLE}{document}").as_bytes()),
                Err(ConfigError::Decode { .. })
            ));
        }
    }

    #[test]
    fn independent_model_keys_need_no_warning() {
        let config = resolved(&failover_document(&[
            "model: m\nfailover: [{model: sol}, {model: m}]",
            "failover: []",
            "failoverSticky: conversation",
            "failover: [{model: m}]\nfailoverSticky: conversation",
            "failover: [{model: m}, {model: sol}]\nfailoverSticky: {idleTimeoutMs: 0}",
            "model: sol\nfailoverSticky: conversation",
            "model: m\nfailover: [{model: m}]\nfailoverSticky: conversation",
            "failover: [{model: m}, {model: m}]",
        ]))
        .unwrap();
        assert!(config.warnings.is_empty());
        for index in [1, 2, 3, 5, 6] {
            assert_eq!(config.routes[index].failover, None);
        }
        for index in [0, 4, 7] {
            let chain = config.routes[index].failover.as_ref().unwrap();
            assert_eq!(chain.steps.len(), 2);
            assert_eq!(chain.sticky, None);
        }
    }

    #[test]
    fn an_unnamed_model_does_not_hide_an_unknown_failover_step() {
        let unnamed = "\x20 '': {kind: openaiCompatible, endpoint: 'http://127.0.0.1:11434/v1', model: x, timeoutMs: 1000}\n";
        let error = resolved(&format!(
            "{unnamed}{}",
            failover_document(&["failover: [{model: ghost}]"])
        ))
        .unwrap_err();
        let ConfigError::Invalid { problems, .. } = error else {
            panic!("semantic refusals expected")
        };
        assert!(
            problems
                .iter()
                .any(|problem| matches!(problem, super::ConfigProblem::UnnamedModel))
        );
        assert!(problems.iter().any(|problem| matches!(
            problem,
            super::ConfigProblem::Folder(super::FolderProblem::UnknownModel { .. })
        )));
    }

    #[test]
    fn route_summaries_check_images_against_failover_step_one() {
        let problems = resolved(&format!(
            "{}sessions: {{memory: {{path: journal}}, assets: {{path: assets}}}}\n",
            failover_document(&[
                "failover: [{model: m}]\nmemory: {mode: persistent, summaries: {attachments: {images: summarize}}}"
            ])
        ));
        assert!(matches!(
            problems.unwrap().warnings.first(),
            Some(super::FolderWarning::Unused {
                folder: _,
                key: "memory.summaries.attachments.images",
                ..
            })
        ));
    }

    #[test]
    fn a_failover_route_binds_every_step_and_serves_each_model() {
        let config = resolved(&failover_document(&[
            "failover: [{model: m}, {model: sol}, {model: m}]\nfailoverSticky: conversation",
        ]))
        .unwrap();
        let catalog = dekopon_config::LocalCatalog::from_str(
            std::path::Path::new("dekopon.yaml"),
            "apiVersion: dekopon.dev/v1alpha1\n\
             kind: Agent\n\
             metadata:\n  name: reviewer\n\
             spec:\n  description: Reviews things\n  enabled: true\n",
        )
        .expect("catalog fixture parses");
        let table = crate::routes::RoutingTable::bind(&config, &catalog).expect("the route binds");
        assert_eq!(table.first_route().model.name(), "m");
        assert_eq!(
            table
                .bound_models()
                .iter()
                .map(|model| model.name())
                .collect::<Vec<_>>(),
            ["m", "sol"]
        );
        assert_eq!(table.serving("sol"), ["dev:reviewer"]);
        let baseline = crate::routes::RoutingTable::bind(
            &resolved(&failover_document(&["model: m"]).replace("sol: {", "sol: {mount: false, "))
                .unwrap(),
            &catalog,
        )
        .expect("the baseline binds");
        assert!(table.new_binding("sol", &baseline));
        assert!(!table.new_binding("m", &baseline));
    }
}
