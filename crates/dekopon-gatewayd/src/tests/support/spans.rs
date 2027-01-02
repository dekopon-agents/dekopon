use crate::tests::*;
use opentelemetry_sdk::trace::SpanData;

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

pub(crate) fn received(id: &str, mut incoming: InboundMessage) -> InboundMessage {
    incoming.message_id = MessageId::Native(id.into());
    incoming.receive_span = crate::transport::receive_span(incoming.transport_kind);
    incoming.receive_span.record("message.id", id);
    incoming
}

pub(crate) fn traced(
    scenario: impl Future<Output = ()>,
) -> Vec<opentelemetry_sdk::trace::SpanData> {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("message-test"))),
    );
    let _subscriber = tracing::dispatcher::set_default(&dispatch);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .on_thread_start(move || {
            std::mem::forget(tracing::dispatcher::set_default(&dispatch));
        })
        .build()
        .unwrap();
    runtime.block_on(scenario);
    drop(runtime);
    provider.force_flush().unwrap();
    std::mem::take(&mut *exported.0.lock())
}

pub(crate) fn attribute(span: &opentelemetry_sdk::trace::SpanData, name: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == name)
        .map(|attribute| attribute.value.to_string())
}

pub(crate) fn receipt_span<'a>(spans: &'a [SpanData], id: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|span| {
            span.name == "transport.receive" && attribute(span, "message.id").as_deref() == Some(id)
        })
        .expect("receipt exported")
}

pub(crate) fn assert_links(span: &SpanData, expected: &[(&'static str, &SpanData)]) {
    assert_eq!(span.links.len(), expected.len());
    for &(role, target) in expected {
        let link = span
            .links
            .iter()
            .find(|link| link.attributes == [opentelemetry::KeyValue::new("link.role", role)])
            .unwrap_or_else(|| panic!("missing {role} link: {:?}", span.links));
        assert_eq!(link.span_context.trace_id(), target.span_context.trace_id());
        assert_eq!(link.span_context.span_id(), target.span_context.span_id());
    }
}

pub(crate) struct Messages(Vec<opentelemetry_sdk::trace::SpanData>);

impl Messages {
    pub(crate) fn of(spans: Vec<opentelemetry_sdk::trace::SpanData>) -> Self {
        Self(spans)
    }

    pub(crate) fn named(&self, name: &str) -> Vec<&opentelemetry_sdk::trace::SpanData> {
        let mut spans: Vec<_> = self.0.iter().filter(|span| span.name == name).collect();
        spans.sort_by_key(|span| span.start_time);
        spans
    }

    pub(crate) fn sends(&self) -> Vec<&opentelemetry_sdk::trace::SpanData> {
        self.named("agent.message.send")
    }

    pub(crate) fn parent(&self, span: &opentelemetry_sdk::trace::SpanData) -> Option<&str> {
        self.0
            .iter()
            .find(|parent| parent.span_context.span_id() == span.parent_span_id)
            .map(|parent| parent.name.as_ref())
    }

    pub(crate) fn reads(
        &self,
        send: &opentelemetry_sdk::trace::SpanData,
    ) -> Vec<(String, Option<&str>)> {
        self.receipts(send)
            .into_iter()
            .map(|read| {
                let outcome = attribute(read, "agent.message.outcome").unwrap();
                (outcome, self.parent(read))
            })
            .collect()
    }

    pub(crate) fn receipts(
        &self,
        send: &opentelemetry_sdk::trace::SpanData,
    ) -> Vec<&opentelemetry_sdk::trace::SpanData> {
        let id = attribute(send, "agent.message.id").unwrap();
        self.named("agent.message.read")
            .into_iter()
            .filter(|read| attribute(read, "agent.message.id").as_ref() == Some(&id))
            .inspect(|read| {
                assert_eq!(read.links.len(), 1);
                let linked = &read.links[0].span_context;
                assert_eq!(linked.span_id(), send.span_context.span_id());
                assert_eq!(linked.trace_id(), send.span_context.trace_id());
                assert_eq!(
                    attribute(read, "agent.message.to"),
                    attribute(send, "agent.message.to")
                );
            })
            .collect()
    }

    pub(crate) fn assert_leave_out(&self, text: &str) {
        for span in self
            .0
            .iter()
            .filter(|span| span.name.starts_with("agent.message."))
        {
            assert!(!format!("{span:?}").contains(text), "{span:?}");
        }
    }
}
