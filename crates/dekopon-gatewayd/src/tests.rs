use parking_lot::Mutex;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    ffi::OsString,
    fs,
    ops::ControlFlow,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use dekopon_agent::{
    CancelVia,
    attachment::GeneratedImage,
    prompt::{
        AGENT_CONFIG_TOOL_NAME, AssetSource as _, ConversationTurn, DECLINE_REPLY_TOOL_NAME,
        HistoryLimits, IMPROVEMENT_TOOL_NAME, PromptLimits, SKILL_TOOL_NAME,
    },
};
use dekopon_broker_protocol::{
    Attestation, AvailableCapability, BrokerRequest, BrokerSocketDiscovery, Conversation,
    ConversationKind, ConversationKindMatch, ConversationMatch, DescriptorStream, FrameLimits,
    InvocationOutcome, InvocationResult, RequestEnvelope, ResponseEnvelope,
};
use dekopon_config::LocalCatalog;
use dekopon_core::{AgentId, Subject};
use dekopon_model::error::InferenceError;
use dekopon_model::{
    TurnEvent,
    model::{
        AssistantTurn, ChatModel, CompletionOptions, ModelFunctionCall, ModelMessage, ModelTool,
        ModelToolCall,
    },
};
use dekopon_process::CancelSignal;
use dekopon_test_support::{
    FailureKind, ProgressCall, RecordingCancelButton, RecordingDriver, RecordingProgress,
    RecordingReaction, RecordingStatus, RecordingSteerAck, RecordingStream, RecordingTyping,
    StreamCall,
};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::{net::UnixListener, sync::mpsc};

use crate::{
    asset::{self, AssetAccess, AssetSourceRef, AssetStore, PendingAsset, SessionAssets},
    cache_key::CacheKeySecret,
    config::{
        self, ConfigError, ConfigProblem, DEFAULT_FORGET_AFTER, DEFAULT_SCRIPT_TIMEOUT_MS,
        IndicatorSurface, LivenessConfig, LivenessMode, LivenessSettings, MemoryPolicy,
        MemoryWindow, ModelConfig, ProgressSurface, ResolvedBroker, ResolvedLiveness, SeenReaction,
        SlackExperience, WorkingReaction,
    },
    conversation::{ConversationKey, ConversationSeed, ConversationStore, EvictionReason},
    progress::{KeepAlive, ProgressDetail, ProgressText},
    routes::{RouteError, RouteProblem, RoutingTable},
    session::{
        CAPACITY_REPLY, CancelOutcome, FAILURE_REPLY, ModelCache, ModelFactory, SessionError,
        SessionGate, SessionRunner, SharedModel, UNAUTHORIZED_REPLY, UNREPORTED_WORK_REPLY,
        model_bearer_token, model_credential, run_session,
    },
    transport::{
        AssetFetcher, CancelButton, CancelPress, ChatDriver, ChatTransport, InboundMessage,
        InboundReaction, LivenessTarget, MAX_INBOUND_TEXT_BYTES, MAX_OUTBOUND_TEXT_BYTES,
        MessageId, MessageRef, NativeStatus, OutboundReply, ProgressLimits, ProgressMessage,
        ReplyTarget, Status, SteerAck, StreamLimits, StreamedText, TextStream, ThreadClaim,
        ThreadContinuation, ThreadOwnership, TransportError, TransportEvent, TransportIdentity,
        TypingLease, bound_inbound, bound_outbound, credential_value, discord::MessageContent,
    },
};

dekopon_test_support::script_worker!();

mod support;
pub(crate) use support::*;

mod agent_budget;
mod agent_spawn;
mod anthropic;
mod asset_ls;
mod asset_store;
#[path = "tests/attribution.rs"]
mod attribution;
mod bedrock;
mod channel_addressing;
#[path = "tests/check_turn.rs"]
mod check_turn;
mod config_check;
mod config_defaults;
mod config_inspection;
mod config_refusals;
mod connect_window;
mod conversation_store;
mod delivery_records;
mod derived_assets;
#[path = "tests/digests.rs"]
mod digests;
mod discord;
#[path = "tests/durable_store.rs"]
mod durable_store;
#[path = "tests/failover.rs"]
mod failover;
mod failure_replies;
mod follow_dispatch;
mod follow_leave;
mod follow_turns;
#[path = "tests/footer.rs"]
mod footer;
mod github_burst;
#[path = "tests/github_http_invocation.rs"]
mod github_http_invocation;
#[path = "tests/github_invocation.rs"]
mod github_invocation;
mod github_webhook;
#[path = "tests/grant_holds.rs"]
mod grant_holds;
mod group_turns;
mod help;
mod history_replay;
mod job_turn_liveness;
#[path = "tests/jobs_burn_in.rs"]
mod jobs_burn_in;
#[path = "tests/jobs_e2e.rs"]
mod jobs_e2e;
mod journal_append;
mod journal_sharing;
mod journaled_window;
#[path = "tests/late_forward.rs"]
mod late_forward;
mod left_work;
mod liveness;
mod local_transport;
#[path = "tests/lost_task.rs"]
mod lost_task;
mod mail;
mod mail_count;
mod mail_who;
mod main_box_stop;
#[path = "tests/memory.rs"]
pub(crate) mod memory;
mod memory_continuity;
mod memory_forget;
#[path = "tests/memory_notice.rs"]
mod memory_notice;
mod message_status;
mod message_traces;
mod model_binding;
mod model_probe;
mod model_tools;
mod partial_delivery_logs;
mod participants;
mod photo_burst;
mod private_prompt;
mod progress_delivery;
mod prompt_cache_key;
mod pull_request_links;
mod reload_admission;
#[path = "tests/reload_evidence.rs"]
mod reload_evidence;
mod reload_publication;
mod reload_snapshot;
mod reload_state;
#[path = "tests/reload_watch.rs"]
mod reload_watch;
#[path = "tests/reply_attachments.rs"]
mod reply_attachments;
mod route_binding;
#[path = "tests/sealed_handoff.rs"]
mod sealed_handoff;
mod sender_github_login;
mod session_admission;
mod session_answers;
mod session_cancel;
mod shared_history;
mod slack_agent_status;
mod slack_card;
mod slack_delivery;
mod slack_downloads;
mod slack_follow_route;
mod slack_forwards;
mod slack_plan;
mod slack_question_restart;
mod slack_reactions;
mod slack_removals;
mod slack_requests;
#[path = "tests/slack_room_journal.rs"]
mod slack_room_journal;
mod slack_room_stop;
mod slack_sender;
mod slack_socket;
mod slack_threads;
mod slack_uploads;
pub(crate) mod spooled_output;
#[path = "tests/steering.rs"]
mod steering;
#[path = "tests/steering_e2e.rs"]
mod steering_e2e;
mod stop_origins;
mod stranger_refusals;
mod subscriptions;
#[path = "tests/task_time.rs"]
mod task_time;
mod telegram;
mod telegram_media;
mod text_bounds;
#[path = "tests/thread_budget.rs"]
mod thread_budget;
mod thread_claims;
mod token_budgets;
mod transport_config;
mod transport_startup;
mod transport_supervision;
mod voice_notes;
mod waiting_line;
#[path = "tests/wakes.rs"]
mod wakes;
mod wall_clock_stop;
mod whatsapp_media;
mod workspace_notice;
