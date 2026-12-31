use crate::{
    codex::CodexClient,
    control::TurnControl,
    error::{
        FailureClass, InferenceError, InferenceErrorKind, ProtocolFailure, RateLimitError,
        TransportFailure,
    },
    http::StreamEnd,
    model::{AssistantTurn, CompletionOptions, ModelMessage, ModelTool, Spending},
    openai::OpenAiClient,
    stream::{ModelText, TurnEvent},
};
use dekopon_model_auth::chatgpt::{ChatGptError, RequestFailure};
use dekopon_model_token_governor::{Admission, Call, Estimate, Metering, ModelUsage, Outcome};
use std::{future::Future, ops::ControlFlow, sync::Arc, time::Duration};
use tokio::time::{Instant, sleep_until};

pub struct GenerateRequest<'a> {
    pub messages: &'a [ModelMessage],
    pub tools: &'a [ModelTool],
    pub options: &'a CompletionOptions,
}

impl GenerateRequest<'_> {
    pub(crate) fn cache_messages(&self) -> [Option<usize>; 2] {
        let newest = |limit| {
            self.messages
                .iter()
                .take(limit)
                .rposition(|message| match message {
                    ModelMessage::User { .. } | ModelMessage::ToolResults { .. } => true,
                    ModelMessage::Journal { message } => message.cacheable(),
                    ModelMessage::Assistant { .. } | ModelMessage::System { .. } => false,
                })
        };
        [
            self.options.stable_prefix().and_then(newest),
            newest(usize::MAX),
        ]
    }
}

pub struct CallBudget<'a> {
    pub metering: &'a Arc<Metering>,
    pub call: &'a Call,
    pub estimate: Estimate,
    pub first: Option<Admission>,
    pub admitted: &'a (dyn Fn() -> Result<(), InferenceError> + Sync),
    pub report: &'a (dyn Fn(AttemptOutcome, AttemptTiming, Option<Duration>) + Sync),
}

#[derive(Clone, Copy, Debug)]
pub struct AttemptTiming {
    pub request_started: Option<Instant>,
    pub first_content: Option<Instant>,
    pub duration: Duration,
}

#[derive(Clone, Copy, Debug)]
pub enum AttemptOutcome {
    Succeeded(Option<ModelUsage>),
    Cancelled(Option<ModelUsage>),
    Failed(Option<ModelUsage>),
}

impl CallBudget<'_> {
    pub fn admit(&mut self, options: &CompletionOptions) -> Result<Admission, InferenceError> {
        if let Some(admission) = self.first.take() {
            return Ok(admission);
        }
        let call = Call {
            effort: options.effort,
            ..self.call.clone()
        };
        let admission = match options.spending {
            Spending::WithinBudget => self.metering.admit(call, self.estimate),
            Spending::PastLimit => self.metering.admit_past_limit(call, self.estimate),
        }
        .map_err(InferenceError::from)?;
        if let Err(error) = (self.admitted)() {
            admission.settle_with_kind(Outcome::NotSent, error.kind().as_str());
            return Err(error);
        }
        Ok(admission)
    }
}

pub(crate) fn settle(
    budget: &CallBudget<'_>,
    admission: Admission,
    retry_wait: Option<Duration>,
    timing: AttemptTiming,
    result: &Result<AssistantTurn, InferenceError>,
    partial_usage: Option<ModelUsage>,
) {
    match result {
        Ok(turn) => {
            (budget.report)(AttemptOutcome::Succeeded(turn.usage), timing, retry_wait);
            if let Some(usage) = turn.usage {
                admission.observe_usage(usage);
            }
            admission.settle(Outcome::Succeeded);
        }
        Err(error) => {
            if let Some(usage) = partial_usage {
                admission.observe_usage(usage);
            }
            let outcome = match error {
                InferenceError::RateLimited(_)
                    if timing.first_content.is_some() || partial_usage.is_some() =>
                {
                    Outcome::Failed
                }
                InferenceError::InvalidRequest(_)
                | InferenceError::Authentication(_)
                | InferenceError::Attachment(_)
                | InferenceError::RateLimited(_)
                | InferenceError::OverBudget(_)
                | InferenceError::Unsaved(_) => Outcome::NotSent,
                InferenceError::Cancelled => Outcome::Cancelled,
                InferenceError::DeadlineExceeded
                | InferenceError::Transport(_)
                | InferenceError::Protocol(_)
                | InferenceError::Provider(_) => Outcome::Failed,
            };
            let attempt = if outcome == Outcome::Cancelled {
                AttemptOutcome::Cancelled(partial_usage)
            } else {
                AttemptOutcome::Failed(partial_usage)
            };
            (budget.report)(attempt, timing, retry_wait);
            admission.settle_with_kind(outcome, error.kind().as_str());
        }
    }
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
    pub(crate) stream: StreamEnd,
    pub(crate) usage: Option<ModelUsage>,
    pub(crate) timing: AttemptTiming,
}

struct Retry {
    waited: Duration,
    deadline: Instant,
    cause: InferenceError,
}

const RETRY_BUDGET: Duration = Duration::from_secs(80);
const MAX_RETRY_WAIT: Duration = Duration::from_secs(300);
const BEDROCK_SERVER_ERROR: &str = concat!(
    "Upstream error from Amazon Bedrock: ",
    "The server had an error while processing your request. Sorry about that!",
);

impl InferenceError {
    pub fn allows_failover(&self) -> bool {
        match self {
            Self::DeadlineExceeded
            | Self::Transport(TransportFailure::Credential(ChatGptError::Request(_))) => true,
            Self::Provider(context) if context.refused_by_policy() => false,
            Self::Provider(context) if context.blames_upstream() => true,
            Self::Provider(context) | Self::Transport(TransportFailure::Http { context, .. })
                if context.status == Some(402)
                    || context.billing == crate::error::Billing::OutOfCredit =>
            {
                true
            }
            Self::Authentication(_)
            | Self::Provider(_)
            | Self::RateLimited(_)
            | Self::Transport(_)
            | Self::Protocol(_) => retry_delay(self, StreamEnd::Read(None)).is_some(),
            Self::InvalidRequest(_)
            | Self::Attachment(_)
            | Self::Cancelled
            | Self::OverBudget(_)
            | Self::Unsaved(_) => false,
        }
    }

    pub fn long_retry_after(&self) -> Option<Duration> {
        retry_delay(self, StreamEnd::Read(None))
            .or_else(|| self.provider_failure()?.plan_reset())
            .filter(|delay| *delay > MAX_RETRY_WAIT)
    }
}

fn retry_delay(error: &InferenceError, stream: StreamEnd) -> Option<Duration> {
    if error.kind() == InferenceErrorKind::Declined {
        return None;
    }
    let (stream_retry_after, failed_at_eof) = match stream {
        StreamEnd::Read(delay) => (delay, false),
        StreamEnd::FailedAtEof(delay) => (delay, true),
    };
    let retry_after = match error {
        InferenceError::Authentication(crate::error::AuthError::Aws(cause))
            if cause.is_temporary() =>
        {
            None
        }
        InferenceError::Transport(TransportFailure::Http { context, source })
            if context.status.is_none() =>
        {
            return (source.is_request() || source.is_connect() || source.is_timeout())
                .then_some(Duration::ZERO);
        }
        InferenceError::Transport(TransportFailure::Http { context, .. })
            if matches!(context.status, Some(200..=299)) =>
        {
            context.retry_after
        }
        InferenceError::Provider(context)
            if context.status == Some(200) && context.diagnostic == BEDROCK_SERVER_ERROR =>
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
        // A renewal token may work only once, so a request that may have arrived is not sent again.
        InferenceError::Transport(TransportFailure::Credential(ChatGptError::Request(
            RequestFailure::NeverConnected(_),
        ))) => None,
        InferenceError::Protocol(ProtocolFailure::MissingTerminal) => stream_retry_after,
        InferenceError::Protocol(ProtocolFailure::Decode(source))
            if failed_at_eof && source.is_eof() =>
        {
            stream_retry_after
        }
        InferenceError::Protocol(ProtocolFailure::Utf8(source))
            if failed_at_eof && source.error_len().is_none() =>
        {
            stream_retry_after
        }
        InferenceError::Protocol(ProtocolFailure::RetryAfter { delay, .. }) => Some(*delay),
        InferenceError::Protocol(
            ProtocolFailure::Anthropic(_)
            | ProtocolFailure::Bedrock(_)
            | ProtocolFailure::EventStream(_)
            | ProtocolFailure::OpenRouter(_)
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
        | InferenceError::OverBudget(_)
        | InferenceError::Unsaved(_) => return None,
    };
    Some(retry_after.unwrap_or_default())
}

pub enum ModelClient {
    Anthropic(crate::anthropic::AnthropicClient),
    Bedrock(crate::bedrock::BedrockClient),
    Codex(CodexClient),
    OpenAiCompatible(OpenAiClient),
    OpenRouter(crate::openrouter::OpenRouterClient),
}

impl ModelClient {
    pub async fn drain_credentials(&self) {
        match self {
            Self::Codex(client) => client.drain_credentials().await,
            Self::Anthropic(_)
            | Self::Bedrock(_)
            | Self::OpenAiCompatible(_)
            | Self::OpenRouter(_) => {}
        }
    }

    pub fn model_key(&self) -> crate::model::ModelKey {
        match self {
            Self::Anthropic(client) => client.model_key(),
            Self::Bedrock(client) => client.model_key(),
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
        self.generate_with_budget(request, observe, control, None, &mut None)
            .await
    }
}

impl ModelClient {
    pub(crate) async fn generate_with_budget(
        &self,
        request: GenerateRequest<'_>,
        observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &TurnControl,
        mut budget: Option<CallBudget<'_>>,
        usage: &mut Option<ModelUsage>,
    ) -> Result<AssistantTurn, InferenceError> {
        let mut backoffs = [2, 5].into_iter().map(Duration::from_secs);
        let mut retry: Option<Retry> = None;
        let options = request.options;
        loop {
            let attempt_control = control.for_attempt(retry.as_ref().map(|retry| retry.deadline));
            let admission = budget
                .as_mut()
                .map(|budget| budget.admit(options))
                .transpose()?;
            let mut sent_chars = 0;
            let mut forward = |event: TurnEvent| {
                match &event {
                    TurnEvent::TextDelta(text) => {
                        sent_chars += text.as_str().chars().count();
                        if let Some(admission) = &admission {
                            admission.observe_text(text.len());
                        }
                    }
                    TurnEvent::Retrying { .. } | TurnEvent::RetryAnswered => {}
                }
                observe(event)
            };
            let request = GenerateRequest { ..request };
            let attempt = match self {
                Self::Anthropic(client) => {
                    client
                        .attempt(request, &mut forward, &attempt_control)
                        .await
                }
                Self::Bedrock(client) => {
                    client
                        .attempt(request, &mut forward, &attempt_control)
                        .await
                }
                Self::Codex(client) => {
                    client
                        .attempt(request, &mut forward, &attempt_control)
                        .await
                }
                Self::OpenAiCompatible(client) => {
                    client
                        .attempt(request, &mut forward, &attempt_control)
                        .await
                }
                Self::OpenRouter(client) => {
                    client
                        .attempt(request, &mut forward, &attempt_control)
                        .await
                }
            };
            *usage = attempt
                .result
                .as_ref()
                .map_or(attempt.usage, |turn| turn.usage);
            if let (Some(budget), Some(admission)) = (&budget, admission) {
                settle(
                    budget,
                    admission,
                    retry.as_ref().map(|retry| retry.waited),
                    attempt.timing,
                    &attempt.result,
                    attempt.usage,
                );
            }
            let mut error = match attempt.result {
                Ok(turn) => return Ok(turn),
                Err(InferenceError::DeadlineExceeded) => {
                    control.check()?;
                    return Err(retry.map_or(InferenceError::DeadlineExceeded, |retry| retry.cause));
                }
                Err(error) if options.text_can_have_been_seen(sent_chars) => return Err(error),
                Err(error) => error,
            };
            if let Some(failure) = error.provider_failure()
                && failure.status == Some(429)
                && failure.retry_after.is_none()
                && error.class() == Some(FailureClass::OutOfCredit)
            {
                return Err(error);
            }
            let Some(delay) = retry_delay(&error, attempt.stream) else {
                return Err(error);
            };
            // Failover sees only the saved cause, so a zero delay must still distinguish EOF from a malformed frame.
            if let InferenceError::Protocol(source) = error {
                error = ProtocolFailure::RetryAfter {
                    delay,
                    source: Box::new(source),
                }
                .into();
            }
            if delay > MAX_RETRY_WAIT {
                return Err(error);
            }
            let Some(backoff) = backoffs.next() else {
                return Err(error);
            };
            let now = Instant::now();
            let wake = now + backoff.max(delay);
            if wake >= control.deadline() {
                return Err(error);
            }
            let deadline = (retry.map_or(now + RETRY_BUDGET, |retry| retry.deadline) + delay)
                .min(control.deadline());
            if now >= deadline {
                return Err(error);
            }
            if observe(TurnEvent::Retrying { deadline }).is_break() {
                return Err(InferenceError::Cancelled);
            }
            let waiting = Instant::now();
            #[cfg(feature = "test-support")]
            tracing::debug!(
                name: "model.retry.wait",
                delay_ms = (wake - now).as_millis() as u64,
                "model.retry.wait"
            );
            control.run(sleep_until(wake.min(deadline))).await?;
            if Instant::now() >= deadline {
                return Err(error);
            }
            retry = Some(Retry {
                waited: waiting.elapsed(),
                deadline,
                cause: error,
            });
        }
    }
}

pub(crate) enum StreamEvent {
    ModelVerified,
    Framing,
    NonText,
    Text(ModelText),
}

impl StreamEvent {
    pub(crate) fn non_text(content: bool) -> Self {
        if content {
            Self::NonText
        } else {
            Self::Framing
        }
    }

    pub(crate) fn deliver(
        self,
        observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> ControlFlow<()> {
        match self {
            Self::Text(text) => observe(TurnEvent::TextDelta(text)),
            Self::ModelVerified | Self::Framing | Self::NonText => ControlFlow::Continue(()),
        }
    }
}

pub(crate) enum ReplayStream {
    Holding(String),
    Verified,
}

impl ReplayStream {
    pub(crate) fn observe(
        &mut self,
        event: StreamEvent,
        control: &TurnControl,
        observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> ControlFlow<()> {
        let text = match event {
            StreamEvent::ModelVerified => return self.flush(observe),
            StreamEvent::Framing => return ControlFlow::Continue(()),
            StreamEvent::NonText => None,
            StreamEvent::Text(text) => Some(text),
        };
        if control.begin_retry_answer() && observe(TurnEvent::RetryAnswered).is_break() {
            return ControlFlow::Break(());
        }
        if let Some(text) = text {
            match self {
                Self::Holding(held) => held.push_str(text.as_str()),
                Self::Verified => return observe(TurnEvent::TextDelta(text)),
            }
        }
        ControlFlow::Continue(())
    }

    fn flush(
        &mut self,
        observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> ControlFlow<()> {
        match std::mem::replace(self, Self::Verified) {
            Self::Holding(text) if !text.is_empty() => {
                observe(TurnEvent::TextDelta(ModelText::from_model(text)))
            }
            Self::Holding(_) | Self::Verified => ControlFlow::Continue(()),
        }
    }
}

pub(crate) trait ReplayModel {
    fn resolved_key(&self, options: &CompletionOptions) -> crate::model::ModelKey;
    fn exchange<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(StreamEvent) -> ControlFlow<()> + Send),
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
    let identity = model.resolved_key(request.options);
    let admitted = request
        .messages
        .iter()
        .any(|message| message.admits_opaque(&identity));
    let mut stream = if admitted {
        ReplayStream::Holding(String::new())
    } else {
        ReplayStream::Verified
    };
    let result = model
        .exchange(
            GenerateRequest { ..request },
            &mut |event| stream.observe(event, control, observe),
            control,
            progress,
            &identity,
        )
        .await;
    if let ReplayStream::Holding(_) = stream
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
        let mut portable_stream = ReplayStream::Verified;
        model
            .exchange(
                GenerateRequest {
                    messages: &portable,
                    ..request
                },
                &mut |event| portable_stream.observe(event, control, observe),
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
