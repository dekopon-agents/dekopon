use crate::{
    codex::CodexClient,
    control::TurnControl,
    error::{InferenceError, ProtocolFailure, RateLimitError, TransportFailure},
    model::{AssistantTurn, CompletionOptions, ModelMessage, ModelTool},
    openai::OpenAiClient,
    stream::TurnEvent,
};
use std::{future::Future, ops::ControlFlow, time::Duration};

pub struct GenerateRequest<'a> {
    pub messages: &'a [ModelMessage],
    pub tools: &'a [ModelTool],
    pub options: &'a CompletionOptions,
}

pub trait InferenceModel: Send + Sync {
    fn generate<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &'a TurnControl,
    ) -> impl Future<Output = Result<AssistantTurn, InferenceError>> + Send + 'a;
}

pub(crate) trait Provider: Send + Sync {
    fn attempt<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &'a TurnControl,
    ) -> impl Future<Output = Attempt> + Send + 'a;
}

impl<T: Provider> InferenceModel for T {
    async fn generate<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &'a TurnControl,
    ) -> Result<AssistantTurn, InferenceError> {
        self.attempt(request, observe, control).await.result
    }
}

pub(crate) struct Attempt {
    pub(crate) result: Result<AssistantTurn, InferenceError>,
    pub(crate) stream_retry_after: Option<Duration>,
}

fn retry_delay(
    error: &InferenceError,
    backoff: Duration,
    stream_retry_after: Option<Duration>,
) -> Option<Duration> {
    let retry_after = match error {
        InferenceError::Transport(TransportFailure::Http { context, source })
            if context.status.is_none() =>
        {
            return (source.is_request() || source.is_connect() || source.is_timeout())
                .then_some(backoff);
        }
        InferenceError::Transport(TransportFailure::Http { context, .. })
            if matches!(context.status, Some(200..=299)) =>
        {
            context.retry_after
        }
        InferenceError::Provider(context)
        | InferenceError::RateLimited(RateLimitError(context))
        | InferenceError::Transport(TransportFailure::Http { context, .. }) => {
            if !matches!(context.status, Some(429 | 500..=599)) {
                return None;
            }
            context.retry_after
        }
        InferenceError::Protocol(ProtocolFailure::MissingTerminal) => stream_retry_after,
        InferenceError::Protocol(
            ProtocolFailure::OpenRouter(_)
            | ProtocolFailure::Decode(_)
            | ProtocolFailure::BufferedTooLarge
            | ProtocolFailure::NoChoices
            | ProtocolFailure::UnexpectedContentType(_)
            | ProtocolFailure::IncompleteToolCall
            | ProtocolFailure::InvalidToolArguments { .. }
            | ProtocolFailure::StreamTooLarge
            | ProtocolFailure::InvalidEvent(_)
            | ProtocolFailure::ContinuationMismatch
            | ProtocolFailure::Utf8(_),
        )
        | InferenceError::Transport(
            TransportFailure::Body(_)
            | TransportFailure::Blocking(_)
            | TransportFailure::Encoding(_)
            | TransportFailure::Credential(_),
        )
        | InferenceError::InvalidRequest(_)
        | InferenceError::Attachment(_)
        | InferenceError::Authentication(_)
        | InferenceError::DeadlineExceeded
        | InferenceError::Cancelled
        | InferenceError::OverBudget(_) => return None,
    };
    Some(backoff.max(retry_after.unwrap_or_default()))
}

pub enum ModelClient {
    Codex(CodexClient),
    OpenAiCompatible(OpenAiClient),
    OpenRouter(crate::openrouter::OpenRouterClient),
}

impl ModelClient {
    pub async fn drain_credentials(&self) {
        match self {
            Self::Codex(client) => client.drain_credentials().await,
            Self::OpenAiCompatible(_) | Self::OpenRouter(_) => {}
        }
    }

    pub fn model_key(&self) -> crate::model::ModelKey {
        match self {
            Self::Codex(client) => client.model_key(),
            Self::OpenRouter(client) => client.model_key(),
            Self::OpenAiCompatible(client) => client.model_key(),
        }
    }
}

impl InferenceModel for ModelClient {
    async fn generate<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &'a TurnControl,
    ) -> Result<AssistantTurn, InferenceError> {
        let mut backoffs = [2, 5].into_iter().map(Duration::from_secs);
        loop {
            let mut observed = false;
            let mut forward = |event| {
                observed = true;
                observe(event)
            };
            let request = GenerateRequest { ..request };
            let attempt = match self {
                Self::Codex(client) => client.attempt(request, &mut forward, control).await,
                Self::OpenAiCompatible(client) => {
                    client.attempt(request, &mut forward, control).await
                }
                Self::OpenRouter(client) => client.attempt(request, &mut forward, control).await,
            };
            let error = match attempt.result {
                Ok(turn) => return Ok(turn),
                Err(error) if observed => return Err(error),
                Err(error) => error,
            };
            let Some(delay) = backoffs
                .next()
                .and_then(|wait| retry_delay(&error, wait, attempt.stream_retry_after))
            else {
                return Err(error);
            };
            control.wait_to_retry(delay, error).await?;
        }
    }
}

pub(crate) enum ReplayEvent {
    ModelVerified,
    Text(TurnEvent),
}

struct ReplayStream {
    verified: bool,
    held: String,
}

impl ReplayStream {
    fn observe(
        &mut self,
        event: ReplayEvent,
        observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> ControlFlow<()> {
        match event {
            ReplayEvent::ModelVerified => {
                self.verified = true;
                self.flush(observe)
            }
            ReplayEvent::Text(event) => {
                if self.verified {
                    observe(event)
                } else {
                    let TurnEvent::TextDelta(text) = event;
                    self.held.push_str(text.as_str());
                    ControlFlow::Continue(())
                }
            }
        }
    }

    fn flush(
        &mut self,
        observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> ControlFlow<()> {
        if self.held.is_empty() {
            return ControlFlow::Continue(());
        }
        observe(TurnEvent::TextDelta(crate::stream::ModelText::from_model(
            std::mem::take(&mut self.held),
        )))
    }
}

pub(crate) trait ReplayModel {
    fn resolved_key(&self) -> crate::model::ModelKey;
    fn exchange<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(ReplayEvent) -> ControlFlow<()> + Send),
        control: &'a TurnControl,
        progress: &'a mut crate::http::Progress,
        identity: &'a crate::model::ModelKey,
    ) -> impl Future<Output = Result<AssistantTurn, InferenceError>> + Send + 'a;
}

pub(crate) async fn retry_opaque(
    model: &impl ReplayModel,
    request: GenerateRequest<'_>,
    observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    control: &TurnControl,
    progress: &mut crate::http::Progress,
) -> Result<AssistantTurn, InferenceError> {
    let identity = model.resolved_key();
    let admitted = request
        .messages
        .iter()
        .any(|message| message.admits_opaque(&identity));
    let mut stream = ReplayStream {
        verified: !admitted,
        held: String::new(),
    };
    let result = model
        .exchange(
            GenerateRequest { ..request },
            &mut |event| stream.observe(event, observe),
            control,
            progress,
            &identity,
        )
        .await;
    if admitted
        && !stream.verified
        && matches!(
            result,
            Err(InferenceError::Protocol(
                crate::error::ProtocolFailure::ContinuationMismatch
            ))
        )
    {
        let portable: Vec<_> = request
            .messages
            .iter()
            .map(|message| match message {
                ModelMessage::Assistant { turn } => {
                    crate::model::assistant_message(&turn.without_opaque())
                }
                ModelMessage::Journal { message } => ModelMessage::Journal {
                    message: message.without_opaque(),
                },
                ModelMessage::System { .. }
                | ModelMessage::User { .. }
                | ModelMessage::ToolResults { .. } => message.clone(),
            })
            .collect();
        model
            .exchange(
                GenerateRequest {
                    messages: &portable,
                    ..request
                },
                &mut |event| match event {
                    ReplayEvent::ModelVerified => ControlFlow::Continue(()),
                    ReplayEvent::Text(event) => observe(event),
                },
                control,
                progress,
                &identity,
            )
            .await
    } else {
        let stopped = stream.flush(observe).is_break();
        if result.is_ok() && stopped {
            Err(InferenceError::Cancelled)
        } else {
            result
        }
    }
}

#[cfg(test)]
mod tests;
