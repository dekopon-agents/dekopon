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
            while trace.field("timing.first_event_ms").is_none() {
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
        use tracing::instrument::WithSubscriber as _;

        client
            .generate(
                GenerateRequest {
                    messages: &[ModelMessage::user("hello")],
                    tools: &[],
                    options: &CompletionOptions::default()
                        .with_prompt_cache_key("conversation")
                        .with_live_text(self.live_text),
                },
                &mut |event| {
                    match event {
                        TurnEvent::TextDelta(delta) => self.text.push(delta.as_str().to_owned()),
                        TurnEvent::RetryAnswered => self.answered_retries += 1,
                        TurnEvent::Retrying { deadline } => self.retries.push(deadline),
                    }
                    std::ops::ControlFlow::Continue(())
                },
                control,
            )
            .with_subscriber(self.trace.subscriber())
            .await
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
            if trace.text().matches("outcome=\"failed\"").count() > finished {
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
