use crate::tests::*;

pub(crate) fn journal_route() -> crate::routes::BoundRoute {
    persistent_route(model_config(), window())
}

pub(crate) fn journal_route_for(agent: &dekopon_core::AgentId) -> crate::routes::BoundRoute {
    let mut route = journal_route();
    route.agent = agent.clone();
    route
}

pub(crate) fn route(model: ModelConfig) -> crate::routes::BoundRoute {
    crate::routes::BoundRoute {
        route_index: 0,
        transport: "dev".to_owned(),
        conversation: ConversationMatch {
            kind: ConversationKindMatch::Kinds(vec![
                dekopon_broker_protocol::RouteKind::DirectMessage,
            ]),
            container: None,
            ids: None,
        },
        subjects: None,
        github_events: None,
        github_runs_without_pull_request: Default::default(),
        agent: "reviewer".parse().expect("valid agent fixture"),
        description: "Reviews things".to_owned(),
        model_class: Some("reasoning".to_owned()),
        instructions: Some("Answer briefly.".to_owned()),
        private_prompt_overrides: false,
        thread_models: Arc::default(),
        listen_model: None,
        skills: Arc::from(Vec::new()),
        model: Arc::new(model),
        failover: None,
        limits: PromptLimits {
            max_steps: 4,
            max_capability_calls: 8,
        },
        max_duration: None,
        script_timeout: Duration::from_millis(DEFAULT_SCRIPT_TIMEOUT_MS),
        tool_output: Arc::default(),
        background_job_max_runtime: Duration::from_secs(300),
        progress_detail: ProgressDetail::Plain,
        steering: crate::config::Steering::Abort,
        memory: MemoryPolicy::OneShot,
        memory_knobs: None,
        indicators: fixture_liveness(),
        follow: false,
        trigger: None,
        wake_on_thumbs_up: false,
        mail_notices: crate::config::MailNotices::Gateway,
    }
}

pub(crate) fn timed_route(model: ModelConfig, max_duration: Duration) -> crate::routes::BoundRoute {
    crate::routes::BoundRoute {
        max_duration: Some(max_duration),
        ..route(model)
    }
}

pub(crate) fn persistent_route(
    model: ModelConfig,
    window: MemoryWindow,
) -> crate::routes::BoundRoute {
    crate::routes::BoundRoute {
        memory: MemoryPolicy::Persistent(window),
        memory_knobs: Some(knobs(window)),
        ..route(model)
    }
}

pub(crate) fn knobs(window: MemoryWindow) -> crate::config::MemoryKnobs {
    crate::config::MemoryKnobs {
        journal_projection: crate::config::memory::JournalProjection::Ladder,
        hot_turns: std::num::NonZeroUsize::new(window.limits.max_turns.clamp(1, 10))
            .expect("positive hot window"),
        summaries: None,
        capture_max_item_bytes: std::num::NonZeroU32::new(256 * 1024).expect("positive cap"),
        selection: crate::config::memory::Selection::Ladder,
        forgetting: dekopon_agent::memory_tools::Forgetting::Off,
    }
}

pub(crate) fn window() -> MemoryWindow {
    MemoryWindow {
        level: config::MemoryLevel::Thread,
        idle_timeout: Duration::from_secs(900),
        limits: HistoryLimits {
            max_turns: 12,
            max_bytes: 64 * 1024,
        },
        forget_after: DEFAULT_FORGET_AFTER,
    }
}

pub(crate) fn model_config() -> ModelConfig {
    ModelConfig::OpenaiCompatible {
        description: None,
        effort: None,
        ca_bundles: Default::default(),
        name: "local-qwen".to_owned(),
        endpoint: "http://127.0.0.1:1/v1".to_owned(),
        model: "qwen3".to_owned(),
        api_key_env: None,
        timeout_ms: 1_000,
        stream: true,
        generation: None,
        classes: vec!["reasoning".to_owned()],
        modalities: Vec::new(),
    }
}

pub(crate) fn group_turn(user: &str, ts: &str) -> InboundMessage {
    let mut msg = message(ts);
    msg.transport_kind = dekopon_broker_protocol::ChatTransportKind::Slack;
    msg.conversation.kind = ConversationKind::GroupDirectMessage;
    msg.conversation.container = Some(TEAM.to_ascii_lowercase());
    msg.conversation.thread = Some(format!("root-{ts}"));
    msg.reply = ReplyTarget::Slack {
        channel: msg.conversation.id.to_uppercase(),
        thread_ts: msg.conversation.thread.clone(),
    };
    msg.assets = vec![pending(ts, "text/plain", 8)];
    msg.subject =
        dekopon_core::AttestedSubject::one(Subject::slack_user(TEAM, user).unwrap()).unwrap();
    msg.message_id = MessageId::Native(ts.into());
    msg
}

pub(crate) fn message_in(conversation: &str, text: &str) -> InboundMessage {
    InboundMessage {
        conversation: Conversation {
            kind: ConversationKind::DirectMessage,
            container: None,
            id: conversation.to_owned(),
            thread: None,
        },
        ..message(text)
    }
}

pub(crate) fn routed(transport: &str, kind: ConversationKind, id: &str) -> InboundMessage {
    InboundMessage {
        transport: transport.to_owned(),
        conversation: Conversation {
            kind,
            container: None,
            id: id.to_owned(),
            thread: None,
        },
        ..message("hello")
    }
}
