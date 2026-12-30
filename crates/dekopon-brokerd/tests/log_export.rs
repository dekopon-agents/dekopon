#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

#[cfg(test)]
#[path = "../src/vm_login_tests/fixture.rs"]
mod vm_login;

use dekopon_telemetry::{Console, ConsoleFilter, ConsoleFormat, ConsoleWriter, Install};
use opentelemetry::logs::{AnyValue, Severity};
use opentelemetry_sdk::logs::{LogBatch, LogExporter, SdkLogRecord, SdkLoggerProvider};
use parking_lot::Mutex;

#[derive(Clone, Debug, Default)]
struct Exported(Arc<Mutex<Vec<SdkLogRecord>>>);

impl LogExporter for Exported {
    async fn export(&self, batch: LogBatch<'_>) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0
            .lock()
            .extend(batch.iter().map(|(record, _)| record.clone()));
        Ok(())
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "owner: test harness; bound: one current-thread runtime until the broker stops"
)]
#[tokio::test]
async fn broker_exports_storage_sweep_and_login_expiry_warnings() {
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
    tracing::info!(name: "storage.sweep.info", target: "dekopon_storage_host::sweep", "storage.sweep.info");
    tracing::debug!(name: "broker.detail", target: "dekopon_brokerd", "broker.detail");
    {
        let records = exported.0.lock();
        assert_eq!(records.len(), 2);
        assert_eq!(
            records[0].body(),
            Some(&AnyValue::from("storage.sweep.preserved"))
        );
        assert_eq!(records[1].body(), Some(&AnyValue::from("broker.detail")));
    }

    let dir = tempfile::tempdir().unwrap();
    vm_login::configure(dir.path(), "127.0.0.1:8080", dekopon_brokerd::current_uid());
    let expiry = time::OffsetDateTime::now_utc() + time::Duration::days(1);
    dekopon_model_auth::claude::setup_token::store(
        &dir.path().join("claude"),
        &dekopon_core::Redacted::new("sk-ant-oat01-export-sentinel".to_owned()),
        expiry - time::Duration::days(365),
    )
    .unwrap();
    let warning =
        |record: &SdkLogRecord| record.body() == Some(&AnyValue::from("credential.expiring"));
    let stop = async {
        while !exported.0.lock().iter().any(warning) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(
        Duration::from_secs(30),
        dekopon_brokerd::run(
            dir.path().join("broker.yaml"),
            stop,
            dekopon_brokerd::ShutdownDeadline::default(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    guard.shutdown().unwrap();
    let records = exported.0.lock();
    let mut warnings = records.iter().filter(|record| warning(record));
    let record = warnings.next().unwrap();
    assert!(warnings.next().is_none());
    assert_eq!(record.severity_number(), Some(Severity::Warn));
    let field = |key| {
        record
            .attributes_iter()
            .find(|(name, _)| name.as_str() == key)
            .map(|(_, value)| value)
    };
    assert_eq!(record.event_name(), Some("credential.expiring"));
    assert_eq!(field("event"), None);
    assert_eq!(
        field("credential"),
        Some(&AnyValue::from("drn:secret:anthropic/claude"))
    );
    assert!(matches!(
        field("remaining_seconds"),
        Some(AnyValue::Int(1..=86400))
    ));
    let utc = expiry
        .replace_nanosecond(0)
        .unwrap()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    assert_eq!(field("expires_at"), Some(&AnyValue::from(utc)));
    assert!(
        matches!(field("cause"), Some(AnyValue::String(text)) if text.as_str().contains("auth claude login"))
    );
    let text = format!("{records:?}");
    assert!(!text.contains("export-sentinel"));
    assert!(!format!("{record:?}").contains(dir.path().to_str().unwrap()));
}
