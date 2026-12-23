#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use dekopon_telemetry::{Console, ConsoleFilter, ConsoleFormat, ConsoleWriter, Install};
use opentelemetry_sdk::logs::{LogBatch, LogExporter, SdkLoggerProvider};
use parking_lot::Mutex;

#[derive(Clone, Debug, Default)]
struct Exported(Arc<Mutex<Vec<String>>>);

impl LogExporter for Exported {
    async fn export(&self, batch: LogBatch<'_>) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.lock().extend(
            batch
                .iter()
                .map(|(record, _)| format!("{:?}", record.body())),
        );
        Ok(())
    }
}

#[test]
fn a_storage_sweep_warning_is_exported_and_an_info_line_beside_it_is_not() {
    let exported = Exported::default();
    let guard = Install::new(Console {
        format: ConsoleFormat::Json,
        writer: ConsoleWriter::Stderr,
        filter: ConsoleFilter::Directive("off".into()),
    })
    .with_logs(
        SdkLoggerProvider::builder()
            .with_simple_exporter(exported.clone())
            .build(),
        dekopon_brokerd::OTEL_LOG_FILTER,
    )
    .install()
    .unwrap();
    dekopon_core::warn_event!(target: "dekopon_storage_host::sweep",
        event: "storage_sweep_preserved", class: "no-policy");
    tracing::info!(target: "dekopon_storage_host::sweep", "storage.sweep.info");
    tracing::debug!(target: "dekopon_brokerd", "broker.detail");
    guard.shutdown().unwrap();
    let exported = exported.0.lock();
    assert_eq!(exported.len(), 2, "{exported:?}");
    assert!(exported[0].contains("storage.sweep.preserved"));
    assert!(exported[1].contains("broker.detail"));
}
