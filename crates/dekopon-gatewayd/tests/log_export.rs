#![cfg(unix)]

use std::sync::Arc;

use dekopon_telemetry::{Console, ConsoleFilter, ConsoleFormat, ConsoleWriter, Install};
use opentelemetry::logs::{AnyValue, Severity};
use opentelemetry_sdk::logs::{LogBatch, LogExporter, SdkLogRecord, SdkLoggerProvider};
use parking_lot::Mutex;

#[derive(Clone, Debug, Default)]
struct Logs(Arc<Mutex<Vec<SdkLogRecord>>>);

impl LogExporter for Logs {
    async fn export(&self, batch: LogBatch<'_>) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0
            .lock()
            .extend(batch.iter().map(|(record, _)| record.clone()));
        Ok(())
    }
}

#[test]
fn gateway_logs_export_warnings_and_errors_with_causes_alongside_audits_jobs_and_meters() {
    let logs = Logs::default();
    let guard = Install::new(Console {
        format: ConsoleFormat::Json,
        writer: ConsoleWriter::Stderr,
        filter: ConsoleFilter::Directive("off".into()),
    })
    .with_logs(
        SdkLoggerProvider::builder()
            .with_simple_exporter(logs.clone())
            .build(),
        dekopon_gatewayd::OTEL_LOG_FILTER,
    )
    .install()
    .expect("sole subscriber");

    let error = dekopon_gatewayd::TransportError::Closed;
    dekopon_core::warn_event!(target: "dekopon_gatewayd::transport::recovery",
        event: "gateway_transport_recovering", class: "closed", error: &error);
    dekopon_core::error_event!(target: "dekopon_gatewayd",
        event: "gateway_transport_down", class: "closed", error: &error);
    dekopon_core::warn_event!(target: "model", event: "proxy_upstream_failed", class: "stream");
    dekopon_core::warn_event!(target: "dekopon_agent", event: "agent_warning", class: "io");
    tracing::info!(target: "dekopon_gatewayd", "ordinary info");
    dekopon_core::warn_event!(target: "hyper", event: "library_warning", class: "io");
    dekopon_telemetry::with_event_string_array("github.deliveries", &["first"], || {
        tracing::info!(target: "dekopon_gatewayd::audit", {audit.event = "gateway.admission"}, "admission");
    });
    tracing::debug!(target: "job", "job.started");
    tracing::info!(target: "meter", "meter");
    guard.shutdown().expect("exporters flushed");

    let records = logs.0.lock();
    let targets: Vec<_> = records
        .iter()
        .map(|record| record.target().expect("target").as_ref())
        .collect();
    assert_eq!(
        targets,
        [
            "dekopon_gatewayd::transport::recovery",
            "dekopon_gatewayd",
            "model",
            "dekopon_agent",
            "dekopon_gatewayd::audit",
            "job",
            "meter"
        ]
    );
    for (record, (level, event)) in records.iter().zip([
        (Severity::Warn, "gateway_transport_recovering"),
        (Severity::Error, "gateway_transport_down"),
    ]) {
        assert_eq!(record.severity_number(), Some(level));
        for (key, value) in [
            ("event", event),
            ("error.type", "closed"),
            ("error", "chat socket closed"),
        ] {
            assert!(
                record
                    .attributes_iter()
                    .any(|(name, field)| name.as_str() == key && field == &AnyValue::from(value)),
                "{key}: {record:?}"
            );
        }
    }
}
