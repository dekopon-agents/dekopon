use super::{ModelConfig, SessionError, SharedModel};
use crate::{config::FailoverSticky, routes::MountedModel};
use dekopon_concurrency::Mutex;
use dekopon_model::{
    TurnEvent,
    error::{InferenceError, RequestError},
    model::{AssistantTurn, ChatModel, CompletionOptions, ModelKey, ModelMessage, ModelTool},
};
use std::{collections::HashMap, ops::ControlFlow, sync::Arc, time::Duration};
use tokio::time::Instant;

#[derive(Debug)]
pub(crate) struct Failover {
    pub(crate) steps: Vec<MountedModel>,
    sticky: Option<FailoverSticky>,
    capacity: usize,
    conversations: Mutex<HashMap<String, Choice>>,
}

#[derive(Clone, Copy, Debug)]
struct Choice {
    step: usize,
    touched: Instant,
}

impl Failover {
    pub(crate) fn new(
        steps: Vec<MountedModel>,
        sticky: Option<FailoverSticky>,
        capacity: usize,
    ) -> Self {
        Self {
            steps,
            sticky,
            capacity,
            conversations: Mutex::new("failover.conversations", Default::default()),
        }
    }

    pub(super) fn start(&self, key: &str, window: Option<Duration>) -> usize {
        let timeout = match self.sticky {
            Some(FailoverSticky::Conversation) => window,
            Some(FailoverSticky::Idle(timeout)) => Some(timeout),
            None => return 0,
        };
        let mut choices = self.conversations.lock();
        let Some(choice) = choices.get_mut(key) else {
            return 0;
        };
        let now = Instant::now();
        if timeout.is_some_and(|limit| now.duration_since(choice.touched) >= limit) {
            choices.remove(key);
            return 0;
        }
        choice.touched = now;
        choice.step
    }

    pub(super) fn remember(&self, key: String, step: usize) {
        let mut choices = self.conversations.lock();
        if choices.len() >= self.capacity
            && !choices.contains_key(&key)
            && let Some(oldest) = choices
                .iter()
                .min_by_key(|(_, choice)| choice.touched)
                .map(|(key, _)| key.clone())
        {
            choices.remove(&oldest);
        }
        choices.insert(
            key,
            Choice {
                step,
                touched: Instant::now(),
            },
        );
    }

    pub(super) fn forget(&self, key: &str) {
        self.conversations.lock().remove(key);
    }

    pub(super) fn notice(&self, step: usize) -> Option<String> {
        let from = self.steps.get(step.checked_sub(1)?)?;
        let to = self.steps.get(step)?;
        super::companion(super::Opening::Switched(crate::progress::switch(
            to.vendor_model(),
            from.vendor_model(),
        )))
    }
}

type Bind<'a> = dyn Fn(&MountedModel) -> Result<SharedModel, SessionError> + Sync + 'a;

pub(super) struct Model<'a> {
    pub chain: &'a Failover,
    pub current: Mutex<Active>,
    pub running: Option<tokio::sync::watch::Sender<Arc<ModelConfig>>>,
    pub bind: &'a Bind<'a>,
    pub cancel: &'a tokio::sync::watch::Receiver<bool>,
    pub progress: &'a crate::progress::ProgressAdapter,
}

#[derive(Clone)]
pub(super) struct Active {
    pub step: usize,
    pub client: SharedModel,
}

impl ChatModel for Model<'_> {
    fn model_key(&self) -> ModelKey {
        self.current.lock().client.model_key()
    }

    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.complete_turn(&mut messages.to_vec(), tools, options, on_event)
    }

    fn complete_turn(
        &self,
        messages: &mut Vec<ModelMessage>,
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let mut active = self.current.lock().clone();
        let original = messages.len();
        loop {
            let mut sent_chars = 0;
            let result = active
                .client
                .complete_turn(messages, tools, options, &mut |event| {
                    match &event {
                        TurnEvent::TextDelta(text) => sent_chars += text.as_str().chars().count(),
                        TurnEvent::Retrying { .. } => sent_chars = 0,
                        TurnEvent::RetryAnswered => {}
                    }
                    on_event(event)
                });
            let error = match result {
                Err(error)
                    if !options.text_can_have_been_seen(sent_chars) && error.allows_failover() =>
                {
                    error
                }
                other => return other,
            };
            let step = active.step + 1;
            let Some(next) = self.chain.steps.get(step) else {
                return Err(error);
            };
            let from = active.client.model_key();
            let upstream = error.upstream();
            dekopon_core::warn_event!(
                event: "gateway_model_failover",
                class: error.kind().as_str(),
                error: &error,
                model.from = from.upstream(),
                model.to = next.vendor_model(),
                model.upstream = upstream.provider,
                model.upstream_code = upstream.code,
                provider.code = upstream.router_code,
                provider.error_type = upstream.error_type,
                output.partial = sent_chars > 0
            );
            if *self.cancel.borrow() || on_event(TurnEvent::RetryAnswered).is_break() {
                return Err(InferenceError::Cancelled);
            }
            let client = (self.bind)(next).map_err(|error| match error {
                SessionError::Model(source) => source,
                SessionError::BrokerClient(_)
                | SessionError::BrokerLeg(_)
                | SessionError::TransportId(_)
                | SessionError::ModelCredential(_)
                | SessionError::Prompt(_) => {
                    dekopon_core::error_event!(
                        event: "gateway_model_bind_failed",
                        class: error.category(),
                        error: &error
                    );
                    RequestError::Unavailable {
                        model: next.name().to_owned(),
                    }
                    .into()
                }
            })?;
            self.progress
                .switched(from.upstream(), client.model_key().upstream());
            if let Some(running) = &self.running {
                running.send_replace(Arc::clone(next));
            }
            let added = messages.len().saturating_sub(original);
            let at = options.stable_prefix().unwrap_or(original).min(original);
            messages.drain(at..at + added);
            active = Active { step, client };
            *self.current.lock() = active.clone();
        }
    }
}
