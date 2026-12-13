use crate::{
    control::TurnControl,
    error::InferenceError,
    inference::{CallBudget, GenerateRequest, ModelClient},
    model::{AssistantTurn, ChatModel, CompletionOptions, ModelMessage, ModelTool},
    stream::TurnEvent,
};
use std::{ops::ControlFlow, sync::Arc, time::Duration};
use tokio::{runtime::Handle, sync::watch};

pub struct BlockingModel {
    client: Arc<ModelClient>,
    runtime: Handle,
    cancel: watch::Receiver<bool>,
    timeout: Duration,
}

impl BlockingModel {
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
        self.generate(request, on_event, Some(budget))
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
        )
    }
}

impl BlockingModel {
    fn generate(
        &self,
        request: GenerateRequest<'_>,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        budget: Option<CallBudget<'_>>,
    ) -> Result<AssistantTurn, InferenceError> {
        let control = TurnControl::new(self.cancel.clone(), self.timeout)?;
        self.runtime.block_on(
            self.client
                .generate_with_budget(request, on_event, &control, budget),
        )
    }
}
