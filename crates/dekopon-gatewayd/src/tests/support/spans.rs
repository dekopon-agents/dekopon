use crate::tests::*;

pub(crate) fn capture_spans() -> (
    dekopon_test_support::CaptureLayer,
    tracing::subscriber::DefaultGuard,
) {
    use tracing_subscriber::prelude::*;

    let capture = dekopon_test_support::CaptureLayer::workspace();
    let guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    (capture, guard)
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SpanSink(pub(crate) Arc<Mutex<Vec<opentelemetry_sdk::trace::SpanData>>>);

impl opentelemetry_sdk::trace::SpanExporter for SpanSink {
    async fn export(
        &self,
        batch: Vec<opentelemetry_sdk::trace::SpanData>,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.lock().extend(batch);
        Ok(())
    }
}

pub(crate) fn exporting_provider() -> (opentelemetry_sdk::trace::SdkTracerProvider, SpanSink) {
    let sink = SpanSink::default();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_simple_exporter(sink.clone())
        .build();
    (provider, sink)
}

pub(crate) async fn run_settled(
    runner: Arc<SessionRunner>,
    route: crate::routes::BoundRoute,
    message: InboundMessage,
    driver: Arc<dyn ChatDriver>,
) {
    let owner = Arc::clone(&runner.thread_owner);
    run_session(runner, route, message, driver).await;
    owner.drain().await;
}
