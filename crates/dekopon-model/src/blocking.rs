use crate::{
    control::TurnControl,
    error::InferenceError,
    inference::{CallBudget, GenerateRequest, ModelClient},
    model::{AssistantTurn, ChatModel, CompletionOptions, ModelMessage, ModelTool},
    stream::TurnEvent,
};
use dekopon_model_token_governor::ModelUsage;
use std::{ops::ControlFlow, sync::Arc, time::Duration};
use tokio::{runtime::Handle, sync::watch};

pub struct BlockingModel {
    caller: Option<Arc<crate::control::Caller>>,
    client: Arc<ModelClient>,
    runtime: Handle,
    cancel: watch::Receiver<bool>,
    timeout: Duration,
}

impl BlockingModel {
    #[must_use]
    pub fn with_caller(
        mut self,
        broker: dekopon_broker_protocol::BrokerClient,
        claim: dekopon_broker_protocol::Attestation,
        trace: dekopon_broker_protocol::TraceParent,
    ) -> Self {
        self.caller = Some(Arc::new(crate::control::Caller {
            broker,
            claim,
            trace,
        }));
        self
    }

    pub async fn drain_credentials(&self) {
        self.client.drain_credentials().await;
    }

    #[must_use]
    pub fn new(
        client: Arc<ModelClient>,
        runtime: Handle,
        cancel: watch::Receiver<bool>,
        timeout: Duration,
    ) -> Self {
        Self {
            caller: None,
            client,
            runtime,
            cancel,
            timeout,
        }
    }
}

impl ChatModel for BlockingModel {
    fn model_key(&self) -> crate::model::ModelKey {
        self.client.model_key()
    }

    fn complete_metered(
        &self,
        request: GenerateRequest<'_>,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        budget: CallBudget<'_>,
    ) -> Result<AssistantTurn, InferenceError> {
        self.generate(request, on_event, Some(budget), &mut None)
    }

    fn complete_with_usage(
        &self,
        request: GenerateRequest<'_>,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> (Result<AssistantTurn, InferenceError>, Option<ModelUsage>) {
        let mut usage = None;
        let result = self.generate(request, on_event, None, &mut usage);
        (result, usage)
    }

    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.generate(
            GenerateRequest {
                messages,
                tools,
                options,
            },
            on_event,
            None,
            &mut None,
        )
    }
}

impl BlockingModel {
    fn generate(
        &self,
        request: GenerateRequest<'_>,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        budget: Option<CallBudget<'_>>,
        usage: &mut Option<ModelUsage>,
    ) -> Result<AssistantTurn, InferenceError> {
        let mut control = TurnControl::new(self.cancel.clone(), self.timeout)?;
        control.caller = self.caller.clone();
        self.runtime.block_on(
            self.client
                .generate_with_budget(request, on_event, &control, budget, usage),
        )
    }
}
