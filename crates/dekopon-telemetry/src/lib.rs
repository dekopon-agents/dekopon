#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_macros,
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests log, spawn, join and drain freely; production sites carry their own expectation"
    )
)]
#[cfg(feature = "egress")]
pub mod egress;
#[cfg(feature = "exporter")]
mod exporter;
#[cfg(feature = "exporter")]
mod install;

use opentelemetry::{
    Context,
    trace::{SpanContext, TraceContextExt as _, TraceFlags, TraceState},
};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

#[cfg(feature = "exporter")]
pub use exporter::{CA_CERTIFICATE_ENV, ExporterSettings, TelemetryError, Transport};
#[cfg(all(unix, feature = "cli"))]
pub use install::LogFileArgs;
#[cfg(feature = "exporter")]
pub use install::{
    Console, ConsoleFilter, ConsoleFormat, ConsoleWriter, Install, InstallError, ShutdownError,
    TelemetryGuard, optional_logger_provider,
};
#[cfg(all(unix, feature = "exporter"))]
pub use install::{LogFile, LogFileError, LogFileOperation};

#[derive(Clone, Debug)]
pub struct EventStringArray<V = String> {
    pub name: &'static str,
    pub values: Vec<V>,
}

type EventStringArrays = Vec<EventStringArray<opentelemetry::Value>>;

pub fn with_event_string_array<T, V: ToOwned + ?Sized>(
    name: &'static str,
    values: &[&V],
    emit: impl FnOnce() -> T,
) -> T
where
    V::Owned: Clone + std::fmt::Debug + Into<opentelemetry::Value> + Send + Sync + 'static,
{
    let current = Context::current();
    let mut arrays = current
        .get::<EventStringArrays>()
        .cloned()
        .unwrap_or_default();
    let array = EventStringArray {
        name,
        values: values.iter().map(|value| (*value).to_owned()).collect(),
    };
    arrays.retain(|existing| existing.name != name);
    arrays.push(EventStringArray {
        name,
        values: array.values.iter().cloned().map(Into::into).collect(),
    });
    let context = current.with_value(arrays).with_value(array);
    let _scope = context.attach();
    emit()
}

pub fn event_with_arrays(
    name: &'static str,
    mut fields: Vec<opentelemetry::KeyValue>,
    arrays: impl IntoIterator<Item = EventStringArray>,
    log: impl FnOnce(),
) {
    let mut native = EventStringArrays::new();
    for EventStringArray { name, values } in arrays {
        let strings: Vec<opentelemetry::StringValue> = values.into_iter().map(Into::into).collect();
        native.push(EventStringArray {
            name,
            values: strings
                .iter()
                .cloned()
                .map(opentelemetry::Value::String)
                .collect(),
        });
        fields.push(opentelemetry::KeyValue::new(
            name,
            opentelemetry::Value::Array(opentelemetry::Array::String(strings)),
        ));
    }
    tracing::Span::current().add_event(name, fields);
    let _scope = Context::current().with_value(native).attach();
    log();
}

pub fn link_span(execution: &tracing::Span, receipt: &tracing::Span) {
    link_message(execution, &receipt.context(), "input");
}

#[derive(Clone, Copy)]
pub enum QueueLink {
    Predecessor(TraceContextParts),
    CapacityWait(TraceContextParts),
}

impl QueueLink {
    pub fn attach(self, execution: &tracing::Span) {
        let (parts, role) = match self {
            Self::Predecessor(parts) => (parts, "predecessor"),
            Self::CapacityWait(parts) => (parts, "capacity_wait"),
        };
        link_message(execution, &remote_context(parts), role);
    }
}

fn link_message(execution: &tracing::Span, context: &Context, role: &'static str) {
    let span = context.span();
    if span.span_context().is_valid() {
        execution.add_link_with_attributes(
            span.span_context().clone(),
            vec![opentelemetry::KeyValue::new("link.role", role)],
        );
    }
}

pub fn link_remote(execution: &tracing::Span, parts: TraceContextParts) {
    let context = remote_context(parts);
    let span = context.span();
    execution.add_link(span.span_context().clone());
}

pub fn parent_remote(
    span: &tracing::Span,
    parts: TraceContextParts,
) -> Result<(), tracing_opentelemetry::SetParentError> {
    span.set_parent(remote_context(parts))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TraceContextParts {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub flags: u8,
}

#[must_use]
pub fn current_trace_context() -> Option<TraceContextParts> {
    span_trace_context(&tracing::Span::current())
}

#[must_use]
pub fn span_trace_context(span: &tracing::Span) -> Option<TraceContextParts> {
    let context = span.context();
    let span = context.span();
    let span_context = span.span_context();
    if !span_context.is_valid() {
        return None;
    }
    Some(TraceContextParts {
        trace_id: span_context.trace_id().to_bytes(),
        span_id: span_context.span_id().to_bytes(),
        flags: span_context.trace_flags().to_u8(),
    })
}

#[must_use]
pub fn remote_context(parts: TraceContextParts) -> Context {
    let span_context = SpanContext::new(
        opentelemetry::trace::TraceId::from_bytes(parts.trace_id),
        opentelemetry::trace::SpanId::from_bytes(parts.span_id),
        TraceFlags::new(parts.flags),
        true,
        TraceState::default(),
    );
    Context::new().with_remote_span_context(span_context)
}

#[cfg(test)]
mod tests {
    use super::{TraceContextParts, remote_context};
    use opentelemetry::trace::TraceContextExt as _;

    #[test]
    fn remote_context_preserves_identifiers_and_marks_them_remote() {
        let parts = TraceContextParts {
            trace_id: [
                0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e,
                0x47, 0x36,
            ],
            span_id: [0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7],
            flags: 1,
        };

        let context = remote_context(parts);
        let span_context = context.span().span_context().clone();

        assert!(span_context.is_valid());
        assert!(span_context.is_remote());
        assert_eq!(span_context.trace_id().to_bytes(), parts.trace_id);
        assert_eq!(span_context.span_id().to_bytes(), parts.span_id);
        assert_eq!(span_context.trace_flags().to_u8(), 1);
    }
}

#[cfg(test)]
mod span_sink {
    use opentelemetry_sdk::{
        error::OTelSdkResult,
        trace::{SdkTracerProvider, SpanData, SpanExporter},
    };
    use parking_lot::Mutex;
    use std::sync::Arc;

    #[derive(Clone, Debug, Default)]
    pub(crate) struct SpanSink(pub(crate) Arc<Mutex<Vec<SpanData>>>);

    impl SpanExporter for SpanSink {
        async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
            self.0.lock().extend(batch);
            Ok(())
        }
    }

    pub(crate) fn exporting_provider() -> (SdkTracerProvider, SpanSink) {
        let sink = SpanSink::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(sink.clone())
            .build();
        (provider, sink)
    }
}

#[cfg(test)]
mod aggregation_tests {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;

    use crate::span_sink::exporting_provider;

    #[test]
    fn collected_execution_exports_lead_parent_and_every_constituent_link() {
        let (provider, exported) = exporting_provider();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("aggregation-test")));
        tracing::subscriber::with_default(subscriber, || {
            let lead = tracing::info_span!(parent: None, "receipt.lead");
            let second = tracing::info_span!(parent: None, "receipt.second");
            let third = tracing::info_span!(parent: None, "receipt.third");
            let execution = tracing::info_span!(parent: &lead, "gateway.message");
            for receipt in [&lead, &second, &third] {
                super::link_span(&execution, receipt);
            }
        });
        provider.force_flush().expect("flush");
        let spans = exported.0.lock();
        let execution = spans
            .iter()
            .find(|span| span.name == "gateway.message")
            .expect("execution exported");
        let receipts: Vec<_> = spans
            .iter()
            .filter(|span| span.name.starts_with("receipt."))
            .collect();
        assert_eq!(receipts.len(), 3);
        assert_eq!(execution.links.links.len(), 3);
        for receipt in &receipts {
            let link = execution
                .links
                .iter()
                .find(|link| link.span_context == receipt.span_context)
                .expect("receipt linked");
            assert_eq!(
                link.attributes,
                [opentelemetry::KeyValue::new("link.role", "input")]
            );
        }
        let lead = receipts
            .iter()
            .find(|span| span.name == "receipt.lead")
            .expect("lead");
        assert_eq!(execution.parent_span_id, lead.span_context.span_id());
        assert_eq!(
            execution.span_context.trace_id(),
            lead.span_context.trace_id()
        );
        drop(spans);
        provider.shutdown().expect("shutdown");
    }
}
