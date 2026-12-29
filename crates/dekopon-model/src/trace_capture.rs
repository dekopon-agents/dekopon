use parking_lot::Mutex;
use std::sync::Arc;
use tracing::{
    Subscriber,
    field::{Field, Visit},
    span::{Attributes, Record},
};
use tracing_subscriber::{Layer, layer::Context, prelude::*};

#[derive(Clone, Default)]
pub(crate) struct TraceCapture(Arc<Mutex<String>>);

impl TraceCapture {
    pub(crate) fn subscriber(&self) -> impl Subscriber + Send + Sync + 'static {
        tracing_subscriber::registry().with(self.clone())
    }

    pub(crate) fn text(&self) -> String {
        self.0.lock().clone()
    }

    pub(crate) fn field(&self, name: &str) -> Option<String> {
        let prefix = format!("{name}=");
        self.text()
            .lines()
            .rev()
            .find_map(|line| line.strip_prefix(&prefix).map(str::to_owned))
    }

    pub(crate) fn assert_exchange(&self, backend: &str, dialect: &str) {
        assert_eq!(self.text().matches("model.complete").count(), 1);
        assert_eq!(self.field("model.backend"), Some(format!("{backend:?}")));
        assert_eq!(self.field("model.dialect"), Some(format!("{dialect:?}")));
        assert_eq!(self.field("outcome").as_deref(), Some("\"succeeded\""));
        assert_eq!(
            self.field("http.response.status_code").as_deref(),
            Some("200")
        );
        for field in [
            "timing.total_ms",
            "timing.headers_ms",
            "response.bytes",
            "tool_call.count",
        ] {
            assert!(self.field(field).unwrap().parse::<u64>().is_ok(), "{field}");
        }
        if let Some(first) = self.field("timing.first_event_ms") {
            let first = first.parse::<u64>().unwrap();
            assert!(
                first
                    >= self
                        .field("timing.headers_ms")
                        .unwrap()
                        .parse::<u64>()
                        .unwrap()
            );
            assert!(
                first
                    <= self
                        .field("timing.total_ms")
                        .unwrap()
                        .parse::<u64>()
                        .unwrap()
            );
        }
        assert!(self.field("error.kind").is_none());
        assert!(self.field("error.phase").is_none());
    }
}

impl Visit for TraceCapture {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        writeln!(self.0.lock(), "{}={value:?}", field.name()).unwrap();
    }
}

impl<S: Subscriber> Layer<S> for TraceCapture {
    fn on_new_span(&self, attributes: &Attributes<'_>, _: &tracing::Id, _: Context<'_, S>) {
        self.0
            .lock()
            .push_str(&format!("{}\n", attributes.metadata().name()));
        attributes.record(&mut self.clone());
    }

    fn on_record(&self, _: &tracing::Id, values: &Record<'_>, _: Context<'_, S>) {
        values.record(&mut self.clone());
    }

    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        event.record(&mut self.clone());
    }
}

#[derive(Clone, Debug, Default)]
struct Exported(Arc<Mutex<Vec<opentelemetry_sdk::trace::SpanData>>>);

impl opentelemetry_sdk::trace::SpanExporter for Exported {
    async fn export(
        &self,
        batch: Vec<opentelemetry_sdk::trace::SpanData>,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.lock().extend(batch);
        Ok(())
    }
}

pub(crate) fn exported(span: &opentelemetry_sdk::trace::SpanData, key: &str) -> Vec<String> {
    span.attributes
        .iter()
        .filter(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.to_string())
        .collect()
}

#[track_caller]
pub(crate) fn assert_http_outcome(
    span: &opentelemetry_sdk::trace::SpanData,
    http_status: u16,
    outcome: &str,
    status: opentelemetry::trace::Status,
) {
    assert_eq!(exported(span, "outcome"), [outcome]);
    assert_eq!(span.status, status);
    assert_eq!(
        exported(span, "http.response.status_code"),
        [http_status.to_string()]
    );
}

pub(crate) async fn exported_model_span<F: std::future::Future>(
    operation: F,
) -> (F::Output, opentelemetry_sdk::trace::SpanData) {
    TraceCapture::default().export(operation).await
}

impl TraceCapture {
    pub(crate) async fn export<F: std::future::Future>(
        &self,
        operation: F,
    ) -> (F::Output, opentelemetry_sdk::trace::SpanData) {
        let (output, attempts) = self.export_attempts(operation).await;
        (
            output,
            attempts
                .into_iter()
                .next()
                .expect("model.complete exported"),
        )
    }

    pub(crate) async fn export_attempts<F: std::future::Future>(
        &self,
        operation: F,
    ) -> (F::Output, Vec<opentelemetry_sdk::trace::SpanData>) {
        use opentelemetry::trace::TracerProvider as _;
        use tracing::instrument::WithSubscriber as _;
        let exported = Exported::default();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(exported.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(self.clone()).with(
            tracing_opentelemetry::layer()
                .with_error_events_to_status(false)
                .with_tracer(provider.tracer("model-test")),
        );
        let output = operation.with_subscriber(subscriber).await;
        provider.force_flush().unwrap();
        provider.shutdown().unwrap();
        let mut spans = std::mem::take(&mut *exported.0.lock());
        spans.retain(|span| span.name == "model.complete");
        (output, spans)
    }
}

pub(crate) fn assert_answer(
    span: &opentelemetry_sdk::trace::SpanData,
    backend: &str,
    provider: &str,
    (name, model): (&str, &str),
    tokens: &[(&str, i64)],
) {
    use opentelemetry::Value;
    let field = |key| {
        span.attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == key)
            .map(|attribute| &attribute.value)
    };
    assert_eq!(span.span_kind, opentelemetry::trace::SpanKind::Client);
    for (key, value) in [
        ("model.name", name),
        ("model.backend", backend),
        ("gen_ai.provider.name", provider),
        ("gen_ai.operation.name", "chat"),
        ("gen_ai.request.model", model),
    ] {
        assert_eq!(
            field(key),
            Some(&Value::String(value.to_owned().into())),
            "{key}"
        );
    }
    assert_eq!(field("http.response.status_code"), Some(&Value::I64(200)));
    for key in [
        "model",
        "model.returned",
        "model.effort",
        "generation.max_output_tokens",
        "generation.temperature",
        "generation.top_p",
        "usage.input_tokens",
        "usage.output_tokens",
        "usage.cached_input_tokens",
        "usage.cache_write_tokens",
        "usage.reasoning_output_tokens",
        "http.status",
    ] {
        assert_eq!(field(key), None, "{key}");
    }
    for (key, expected) in tokens {
        assert_eq!(field(key), Some(&Value::I64(*expected)), "{key}");
    }
    let counts = span.attributes.iter().filter(|attribute| {
        let key = attribute.key.as_str();
        key.starts_with("gen_ai.usage.") || key == "usage.total_tokens"
    });
    assert_eq!(counts.count(), tokens.len());
}

pub(crate) fn assert_tool_options(
    span: &opentelemetry_sdk::trace::SpanData,
    body: &serde_json::Value,
) {
    let options = ["tool_choice", "parallel_tool_calls"];
    let expected: serde_json::Map<String, serde_json::Value> = options
        .iter()
        .filter_map(|key| {
            body.get(*key)
                .map(|value| ((*key).to_owned(), value.clone()))
        })
        .collect();
    let actual: serde_json::Map<String, serde_json::Value> = span
        .attributes
        .iter()
        .filter(|attribute| options.contains(&attribute.key.as_str()))
        .map(|attribute| {
            let value = if let opentelemetry::Value::String(value) = &attribute.value {
                serde_json::Value::String(value.to_string())
            } else if let opentelemetry::Value::Bool(value) = &attribute.value {
                serde_json::Value::Bool(*value)
            } else {
                panic!("tool option has wrong type: {:?}", attribute.value)
            };
            (attribute.key.to_string(), value)
        })
        .collect();
    assert_eq!(actual, expected);
}
