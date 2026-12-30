use std::{sync::Arc, time::Duration};

use opentelemetry::trace::{Status, TracerProvider as _};
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanProcessor};
use parking_lot::Mutex;
use tracing_subscriber::layer::SubscriberExt as _;

/// Spans as the OpenTelemetry pipeline exports them, so a test reads the status a collector would
/// show rather than the tracing fields that feed it.
#[derive(Clone, Debug, Default)]
pub struct ExportedSpans(Arc<Mutex<Vec<SpanData>>>);

impl ExportedSpans {
    /// A subscriber for this thread that exports through the layer settings the daemons install.
    #[must_use]
    pub fn install() -> (Self, tracing::subscriber::DefaultGuard) {
        let exported = Self::default();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(exported.layer()));
        (exported, guard)
    }

    /// The exporting layer, for a test that composes its own subscriber.
    #[must_use]
    pub fn layer<S>(&self) -> impl tracing_subscriber::Layer<S>
    where
        S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
    {
        let provider = SdkTracerProvider::builder()
            .with_span_processor(self.clone())
            .build();
        tracing_opentelemetry::layer()
            .with_error_events_to_status(false)
            .with_tracer(provider.tracer("dekopon-test-support"))
    }

    /// The status of each ended span with this name, in the order they ended.
    #[must_use]
    pub fn statuses(&self, name: &str) -> Vec<Status> {
        self.0
            .lock()
            .iter()
            .filter(|span| span.name == name)
            .map(|span| span.status.clone())
            .collect()
    }

    #[must_use]
    pub fn find(&self, name: &str, attributes: &[(&str, &str)]) -> Option<SpanData> {
        self.0
            .lock()
            .iter()
            .find(|span| {
                span.name == name
                    && attributes.iter().all(|&(key, value)| {
                        span.attributes
                            .iter()
                            .any(|item| item.key.as_str() == key && item.value.as_str() == value)
                    })
            })
            .cloned()
    }

    #[track_caller]
    pub fn assert_outcome(&self, name: &str, word: &str) {
        let span = self.find(name, &[("outcome", word)]).unwrap_or_else(|| {
            panic!(
                "missing {name} with outcome {word}: {:?}",
                self.find(name, &[])
            )
        });
        if matches!(word, "failed" | "timed_out" | "outcome_unknown") {
            assert!(matches!(span.status, Status::Error { .. }), "{name} {word}");
        } else {
            assert_eq!(span.status, Status::Unset, "{name} {word}");
        }
    }

    pub fn clear(&self) {
        self.0.lock().clear();
    }
}

impl SpanProcessor for ExportedSpans {
    fn on_start(&self, _span: &mut opentelemetry_sdk::trace::Span, _cx: &opentelemetry::Context) {}

    fn on_end(&self, span: SpanData) {
        self.0.lock().push(span);
    }

    fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> opentelemetry_sdk::error::OTelSdkResult {
        Ok(())
    }
}
