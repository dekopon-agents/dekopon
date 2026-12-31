use crate::{error::InferenceError, inference::ModelClient, model::AssistantTurn};
use std::time::Duration;

#[path = "../../dekopon-model-auth/tests/support/mock.rs"]
#[allow(dead_code, reason = "each test crate drives part of the shared server")]
mod server;

pub(crate) use server::{MockResponse, MockServer, generated_refresh_issuer};

#[derive(Default)]
pub(crate) struct ModelCall {
    pub(crate) live_text: crate::model::LiveText,
    pub(crate) text: Vec<String>,
    pub(crate) answered_retries: usize,
    pub(crate) retries: Vec<tokio::time::Instant>,
    pub(crate) trace: crate::trace_capture::TraceCapture,
    pub(crate) attempts: Vec<opentelemetry_sdk::trace::SpanData>,
}

impl ModelCall {
    pub(crate) async fn finish_slow_retry(
        &mut self,
        client: &crate::inference::ModelClient,
        release: std::sync::mpsc::Sender<()>,
    ) -> crate::model::AssistantTurn {
        let control = crate::control::TurnControl::new(
            tokio::sync::watch::channel(false).1,
            Duration::from_secs(600),
        )
        .unwrap();
        let trace = self.trace.clone();
        let (result, ()) = tokio::join!(self.run(client, &control, &[2]), async {
            while trace.field("timing.first_content_ms").is_none() {
                tokio::task::yield_now().await;
            }
            tokio::time::advance(Duration::from_secs(81)).await;
            release.send(()).unwrap();
        });
        let turn = result.unwrap();
        assert_eq!(self.answered_retries, 1);
        turn
    }

    pub(crate) async fn generate(
        &mut self,
        client: &crate::inference::ModelClient,
        control: &crate::control::TurnControl,
    ) -> Result<crate::model::AssistantTurn, crate::error::InferenceError> {
        use crate::{
            TurnEvent,
            inference::{GenerateRequest, InferenceModel as _},
            model::{CompletionOptions, ModelMessage},
        };
        let (result, attempts) = self
            .trace
            .export_attempts(
                client.generate(
                    GenerateRequest {
                        messages: &[ModelMessage::user("hello")],
                        tools: &[],
                        options: &CompletionOptions::default()
                            .with_prompt_cache_key("conversation")
                            .with_live_text(self.live_text),
                    },
                    &mut |event| {
                        match event {
                            TurnEvent::TextDelta(delta) => {
                                self.text.push(delta.as_str().to_owned())
                            }
                            TurnEvent::RetryAnswered => {
                                assert!(self.trace.field("timing.first_content_ms").is_some());
                                self.answered_retries += 1;
                            }
                            TurnEvent::Retrying { deadline } => self.retries.push(deadline),
                        }
                        std::ops::ControlFlow::Continue(())
                    },
                    control,
                ),
            )
            .await;
        self.attempts = attempts;
        result
    }

    pub(crate) async fn run(
        &mut self,
        client: &crate::inference::ModelClient,
        control: &crate::control::TurnControl,
        waits: &[u64],
    ) -> Result<crate::model::AssistantTurn, crate::error::InferenceError> {
        let trace = self.trace.clone();
        let mut call = std::pin::pin!(self.generate(client, control));
        let attempts = || trace.text().matches("model.complete").count();
        let mut finished = 0;
        loop {
            if let std::task::Poll::Ready(result) = futures_util::poll!(&mut call) {
                assert_eq!(finished, waits.len());
                assert_eq!(attempts(), finished + 1);
                return result;
            }
            if trace.text().matches("timing.total_ms=").count() > finished {
                let wait = Duration::from_secs(*waits.get(finished).expect("unexpected retry"));
                finished += 1;
                tokio::time::advance(wait - Duration::from_millis(50)).await;
                assert!(futures_util::poll!(&mut call).is_pending());
                assert_eq!(attempts(), finished);
                tokio::time::advance(Duration::from_millis(100)).await;
                assert!(futures_util::poll!(&mut call).is_pending());
                assert_eq!(attempts(), finished + 1);
            }
            tokio::task::yield_now().await;
        }
    }
}

#[derive(Debug)]
enum CancellationFailure {
    Fixture(server::StallError),
    Client(InferenceError),
    Completed,
}

async fn cancel_at_stall(
    call: impl Future<Output = Result<AssistantTurn, InferenceError>>,
    ready: impl Future<Output = Result<(), server::StallError>>,
    cancel: tokio::sync::watch::Sender<bool>,
) -> Result<(), CancellationFailure> {
    let mut call = std::pin::pin!(call);
    tokio::select! {
        biased;
        status = ready => status.map_err(CancellationFailure::Fixture)?,
        result = &mut call => return Err(match result {
            Ok(_) => CancellationFailure::Completed,
            Err(error) => CancellationFailure::Client(error),
        }),
    }
    cancel.send(true).unwrap();
    match call.await {
        Err(InferenceError::Cancelled) => Ok(()),
        Err(error) => Err(CancellationFailure::Client(error)),
        Ok(_) => Err(CancellationFailure::Completed),
    }
}

pub(crate) async fn assert_stream_cancelled(
    response: MockResponse,
    client: fn(&MockServer) -> ModelClient,
) {
    let (response, ready, release) = response.stalled();
    let server = MockServer::start(vec![response]);
    let (cancel, watch) = tokio::sync::watch::channel(false);
    let control = crate::control::TurnControl::new(watch, Duration::from_secs(10)).unwrap();
    let mut call = ModelCall::default();
    let result = cancel_at_stall(call.generate(&client(&server), &control), ready, cancel).await;
    let released = release.send(());
    drop(server);
    result.expect("expected cancellation of a stalled stream");
    released.expect("response still stalled at cancellation");
    assert!(call.text.is_empty());
}

#[tokio::test]
async fn a_client_finishing_before_readiness_fails_without_waiting_for_a_connection() {
    for result in [
        Err(InferenceError::DeadlineExceeded),
        Ok(AssistantTurn::new(None, vec![], None)),
    ] {
        let (response, ready, _release) = MockResponse::sse("body").stalled();
        let server = MockServer::start(vec![response]);
        let (cancel, watch) = tokio::sync::watch::channel(false);
        let succeeded = result.is_ok();
        let failure = tokio::time::timeout(
            Duration::from_secs(5),
            cancel_at_stall(std::future::ready(result), ready, cancel),
        )
        .await
        .unwrap()
        .unwrap_err();
        drop(server);
        assert!(!*watch.borrow());
        assert!(matches!(
            (succeeded, failure),
            (
                false,
                CancellationFailure::Client(InferenceError::DeadlineExceeded)
            ) | (true, CancellationFailure::Completed)
        ));
    }
}

#[tokio::test]
async fn a_reported_fixture_failure_precedes_a_simultaneous_client_exit() {
    use server::StallError;
    use std::{future::ready, io::ErrorKind};
    let (cancel, watch) = tokio::sync::watch::channel(false);
    let failure = cancel_at_stall(
        ready(Err(InferenceError::DeadlineExceeded)),
        ready(Err(StallError::ReadRequest(ErrorKind::UnexpectedEof))),
        cancel,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        failure,
        CancellationFailure::Fixture(StallError::ReadRequest(ErrorKind::UnexpectedEof))
    ));
    assert!(!*watch.borrow());
}

pub(crate) async fn assert_turn_instructions(
    encode: impl AsyncFnOnce(crate::inference::GenerateRequest<'_>) -> Vec<crate::body::Chunk>,
) {
    use crate::{
        inference::GenerateRequest,
        model::{CompletionOptions, ModelMessage},
    };
    use serde_json::Value;
    let messages = [
        ModelMessage::system("fixed"),
        ModelMessage::system("first notice"),
        ModelMessage::user("history"),
        ModelMessage::system("next notice"),
        ModelMessage::user("question"),
    ];
    let request = GenerateRequest {
        messages: &messages,
        tools: &[],
        options: &CompletionOptions::default()
            .with_instruction_prefix(1)
            .with_stable_prefix(3),
    };
    let chunks = encode(request).await;
    let body: Value =
        serde_json::from_slice(&crate::body::collect(&chunks).await.unwrap()).unwrap();
    assert_eq!(body["system"].as_array().unwrap().len(), 1);
    assert_eq!(body["system"][0]["text"], "fixed");
    assert_eq!(body["messages"][0]["role"], "user");
    let content = &body["messages"][0]["content"];
    for (index, expected) in ["first notice", "history", "next notice", "question"]
        .iter()
        .enumerate()
    {
        assert_eq!(content[index]["text"], *expected);
    }
}
