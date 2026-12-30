use crate::tests::*;

pub(crate) struct ModelScript {
    pub(crate) turns: Mutex<VecDeque<Result<AssistantTurn, InferenceError>>>,
    pub(crate) prompts: Mutex<Vec<Vec<ModelMessage>>>,
    pub(crate) tools: Mutex<Vec<Vec<ModelTool>>>,
    pub(crate) callers: Mutex<Vec<dekopon_broker_protocol::Attestation>>,
    cache_keys: Mutex<Vec<Option<String>>>,
    requests: AtomicUsize,
    builds: AtomicUsize,
    pub(crate) capture_images: AtomicBool,
    pub(crate) image_bytes: Mutex<Vec<Vec<u8>>>,
    forbidden: bool,
}

impl ModelScript {
    pub(crate) fn new(turns: impl IntoIterator<Item = AssistantTurn>) -> Arc<Self> {
        Self::scripted(turns.into_iter().map(Some))
    }

    pub(crate) fn scripted(turns: impl IntoIterator<Item = Option<AssistantTurn>>) -> Arc<Self> {
        Self::results(turns.into_iter().map(|turn| {
            turn.ok_or(InferenceError::Protocol(
                dekopon_model::error::ProtocolFailure::NoChoices,
            ))
        }))
    }

    pub(crate) fn results(
        turns: impl IntoIterator<Item = Result<AssistantTurn, InferenceError>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            turns: Mutex::new(turns.into_iter().collect()),
            prompts: Mutex::new(Vec::new()),
            tools: Mutex::new(Vec::new()),
            callers: Mutex::default(),
            cache_keys: Mutex::new(Vec::new()),
            requests: AtomicUsize::new(0),
            builds: AtomicUsize::new(0),
            capture_images: AtomicBool::new(false),
            image_bytes: Mutex::new(Vec::new()),
            forbidden: false,
        })
    }

    pub(crate) fn forbidden() -> Arc<Self> {
        Arc::new(Self {
            turns: Mutex::new(VecDeque::new()),
            prompts: Mutex::new(Vec::new()),
            tools: Mutex::new(Vec::new()),
            callers: Mutex::default(),
            cache_keys: Mutex::new(Vec::new()),
            requests: AtomicUsize::new(0),
            builds: AtomicUsize::new(0),
            capture_images: AtomicBool::new(false),
            image_bytes: Mutex::new(Vec::new()),
            forbidden: true,
        })
    }

    pub(crate) fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }

    pub(crate) fn builds(&self) -> usize {
        self.builds.load(Ordering::SeqCst)
    }

    pub(crate) fn tool_names(&self, index: usize) -> Vec<String> {
        self.tools
            .lock()
            .get(index)
            .unwrap_or_else(|| panic!("the model received at least {} requests", index + 1))
            .iter()
            .map(|tool| tool.name.clone())
            .collect()
    }

    pub(crate) fn cache_key(&self, index: usize) -> String {
        let keys = self.cache_keys.lock();
        keys.get(index)
            .cloned()
            .flatten()
            .unwrap_or_else(|| panic!("request {index} declared a prompt cache key"))
    }

    pub(crate) fn prompt(&self, index: usize) -> Vec<(String, String)> {
        let prompts = self.prompts.lock();
        let messages = prompts
            .get(index)
            .unwrap_or_else(|| panic!("the model received at least {} requests", index + 1));
        messages.iter().map(task_time::payload_message).collect()
    }
}

impl ModelFactory for Arc<ModelScript> {
    fn build_for(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
        claim: Option<&dekopon_broker_protocol::Attestation>,
    ) -> Result<SharedModel, SessionError> {
        self.callers.lock().extend(claim.cloned());
        self.build_bound(model, runtime, cancel)
    }

    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        self.builds.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(ScriptedModel(Arc::clone(self))))
    }
}

pub(crate) struct ScriptedModel(pub(crate) Arc<ModelScript>);

impl ChatModel for ScriptedModel {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        assert!(!self.0.forbidden, "this session must never reach a model");
        if self.0.capture_images.load(Ordering::SeqCst) {
            for data in messages
                .iter()
                .filter_map(ModelMessage::parts)
                .flatten()
                .filter_map(|part| match part {
                    dekopon_model::model::ContentPart::Image { data, .. } => Some(data),
                    dekopon_model::model::ContentPart::Text(_)
                    | dekopon_model::model::ContentPart::File { .. }
                    | dekopon_model::model::ContentPart::Audio { .. } => None,
                })
            {
                self.0
                    .image_bytes
                    .lock()
                    .push(data.read().expect("model can read fetched image"));
            }
        }
        self.0.prompts.lock().push(messages.to_vec());
        self.0.tools.lock().push(tools.to_vec());
        self.0
            .cache_keys
            .lock()
            .push(options.prompt_cache_key().map(ToOwned::to_owned));
        self.0.requests.fetch_add(1, Ordering::SeqCst);
        self.0
            .turns
            .lock()
            .pop_front()
            .unwrap_or(Err(InferenceError::Protocol(
                dekopon_model::error::ProtocolFailure::NoChoices,
            )))
    }
}

pub(crate) fn answer(text: &str) -> AssistantTurn {
    AssistantTurn::new(Some(text.to_owned()), Vec::new(), None)
}

pub(crate) fn tool_call(id: &str, name: &str, arguments: Value) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: id.into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: name.to_owned(),
                arguments: arguments.to_string(),
            },
        }],
        None,
    )
}

pub(crate) fn script_call(script: &str) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: "script-call".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: "bash".to_owned(),
                arguments: json!({ "command": script}).to_string(),
            },
        }],
        None,
    )
}

pub(crate) fn decline_reply() -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: "decline-call".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: DECLINE_REPLY_TOOL_NAME.to_owned(),
                arguments: "{}".to_owned(),
            },
        }],
        None,
    )
}

pub(crate) fn suggest_improvement() -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: "suggestion-1".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: IMPROVEMENT_TOOL_NAME.to_owned(),
                arguments: json!({
                    "category": "instructions",
                    "target": "reviewer",
                    "summary": "Say which files to read first",
                    "evidence": "The first two turns were spent finding the entry point",
                    "proposal": "Name the entry point in the standing instructions",
                    "confidence": "high"
                })
                .to_string(),
            },
        }],
        None,
    )
}

pub(crate) fn mounted_skill(root: &Path, name: &str) -> dekopon_config::Skill {
    let directory = root.join(name);
    create_source_dir(directory.join("references"));
    write_source(
        directory.join("SKILL.md"),
        format!(
            "---\nname: {name}\ndescription: Counts things carefully.\n---\n\
             # Counting\n\nAlways count twice.\n"
        ),
    );
    write_source(directory.join("references/table.md"), "one two three\n");
    dekopon_config::load_skill(&directory).expect("skill loads")
}

pub(crate) fn tool_message(models: &ModelScript, index: usize) -> String {
    models
        .prompt(index)
        .into_iter()
        .filter_map(|(role, content)| (role == "tool").then_some(content))
        .next_back()
        .unwrap_or_else(|| panic!("request {index} carries a tool result"))
}

pub(crate) fn inspect_agent_config() -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: "config-call".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: AGENT_CONFIG_TOOL_NAME.to_owned(),
                arguments: "{}".to_owned(),
            },
        }],
        None,
    )
}

pub(crate) fn inspection_responses(outcome: InvocationOutcome) -> Vec<ResponseEnvelope> {
    let mut responses = listings(
        1,
        &[
            "cli-probe.upper",
            dekopon_agent::prompt::INSPECT_AGENT_CONFIG_CAPABILITY,
        ],
    );
    responses.push(ResponseEnvelope::invocation(
        record_result(outcome, None),
        vec![],
        vec![],
        vec![],
    ));
    responses
}

pub(crate) fn fetch_asset_call(id: u64) -> AssistantTurn {
    AssistantTurn::new(
        Some(String::new()),
        vec![ModelToolCall {
            id: "asset-call".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: "fetch_chat_asset".to_owned(),
                arguments: json!({ "id": id }).to_string(),
            },
        }],
        None,
    )
}

pub(crate) fn model_files(models: &ModelScript, index: usize) -> Vec<(String, String, Vec<u8>)> {
    models.prompts.lock()[index]
        .iter()
        .filter_map(ModelMessage::parts)
        .flatten()
        .filter_map(|part| match part {
            dekopon_model::model::ContentPart::File { name, mime, data } => Some((
                name.clone(),
                mime.clone(),
                data.read().expect("file lease reads"),
            )),
            dekopon_model::model::ContentPart::Text(_)
            | dekopon_model::model::ContentPart::Image { .. }
            | dekopon_model::model::ContentPart::Audio { .. } => None,
        })
        .collect()
}
