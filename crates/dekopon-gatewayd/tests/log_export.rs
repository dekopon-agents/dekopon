#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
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

#[expect(
    clippy::disallowed_methods,
    reason = "owner: test harness; bound: one paused runtime until the test returns"
)]
#[tokio::test(start_paused = true)]
async fn gateway_logs_export_causes_audits_jobs_meters_and_sync_sites() {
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
    tracing::info!(name: "gateway.message.summary", target: "dekopon_gatewayd::summary", parent: None, "gateway.message.summary");
    tracing::debug!(name: "job.started", target: "job", "job.started");
    tracing::info!(target: "meter", "meter");
    let report = dekopon_concurrency::report();
    dekopon_concurrency::wait("test.gateway", std::future::ready(())).await;
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(3601), report)
            .await
            .is_err()
    );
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
            "dekopon_gatewayd::summary",
            "job",
            "meter",
            "sync"
        ]
    );
    let summary = &records[5];
    assert_eq!(
        summary.body(),
        Some(&AnyValue::from("gateway.message.summary"))
    );
    assert_eq!(summary.severity_number(), Some(Severity::Info));
    let row = records.last().expect("sync site");
    assert_eq!(row.body(), Some(&AnyValue::from("sync.site")));
    assert_eq!(row.severity_number(), Some(Severity::Trace));
    assert!(
        row.attributes_iter()
            .any(|(key, value)| key.as_str() == "sync.acquired" && value == &AnyValue::Int(1))
    );
    for (record, (level, event)) in records.iter().zip([
        (Severity::Warn, "gateway.transport.recovering"),
        (Severity::Error, "gateway.transport.down"),
    ]) {
        assert_eq!(record.severity_number(), Some(level));
        assert_eq!(record.body(), Some(&AnyValue::from(event)));
        assert_eq!(record.event_name(), Some(event));
        assert!(
            record
                .attributes_iter()
                .all(|(name, _)| name.as_str() != "event")
        );
        for (key, value) in [("error.type", "closed"), ("error", "chat socket closed")] {
            assert!(
                record
                    .attributes_iter()
                    .any(|(name, field)| name.as_str() == key && field == &AnyValue::from(value)),
                "{key}: {record:?}"
            );
        }
    }
}
