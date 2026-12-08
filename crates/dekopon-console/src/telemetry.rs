use dekopon_telemetry::{
    Console, ConsoleFilter, ConsoleFormat, ConsoleWriter, ExporterSettings, Install,
    TelemetryGuard, Transport,
};
use opentelemetry_sdk::trace::SdkTracerProvider;
use serde::Deserialize;
use std::{
    env::VarError,
    io::{self, IsTerminal as _},
    path::Path,
    time::Duration,
};

// Network-client diagnostics are intentionally absent: headers/model credentials must not export.
const FILTER: &str = "off,dekopon_console=trace,dekopon_tui=trace,dekopon_agent=trace,dekopon_process=trace,dekopon_shell=trace,dekopon_model=trace";

#[derive(Debug, thiserror::Error)]
pub enum TelemetryError {
    #[error("could not read telemetry configuration")]
    Read,
    #[error(
        "invalid telemetry YAML: expected endpoint, transport, serviceName, exportTimeoutMs; credentials belong only in OTEL_EXPORTER_OTLP_HEADERS"
    )]
    Parse,
    #[error(
        "invalid telemetry settings: use a credential-free base endpoint, nonempty serviceName and positive exportTimeoutMs"
    )]
    Settings,
    #[error(transparent)]
    CaCertificate(dekopon_telemetry::TelemetryError),
    #[error("telemetry transport grpc is no longer supported; use http")]
    GrpcTransport,
    #[error("could not initialize telemetry exporter or subscriber")]
    Install,
    #[error("telemetry flush/shutdown failed")]
    Shutdown,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Config {
    endpoint: String,
    #[serde(default)]
    transport: Transport,
    #[serde(default = "service_name")]
    service_name: String,
    #[serde(default = "timeout_ms")]
    export_timeout_ms: u64,
}
fn service_name() -> String {
    "dekopon-console".into()
}
const fn timeout_ms() -> u64 {
    5000
}
fn settings(text: &str) -> Result<ExporterSettings, TelemetryError> {
    // Never include serde's diagnostic: it can contain the rejected value, including userinfo.
    let config: Config =
        serde_yaml::from_str(text).map_err(|_sensitive_error| TelemetryError::Parse)?;
    exporter_settings(config)
}

fn exporter_settings(config: Config) -> Result<ExporterSettings, TelemetryError> {
    ExporterSettings::new(
        &config.endpoint,
        config.transport,
        &config.service_name,
        "dekopon-console",
        env!("CARGO_PKG_VERSION"),
        Duration::from_millis(config.export_timeout_ms),
    )
    .map_err(exporter_error)
}

fn exporter_error(error: dekopon_telemetry::TelemetryError) -> TelemetryError {
    match error {
        dekopon_telemetry::TelemetryError::GrpcTransport => TelemetryError::GrpcTransport,
        dekopon_telemetry::TelemetryError::CaCertificateUnreadable { .. }
        | dekopon_telemetry::TelemetryError::CaCertificateNotPem => {
            TelemetryError::CaCertificate(error)
        }
        dekopon_telemetry::TelemetryError::Configuration(_)
        | dekopon_telemetry::TelemetryError::NoRuntime
        | dekopon_telemetry::TelemetryError::HttpClient(_)
        | dekopon_telemetry::TelemetryError::Exporter { .. } => TelemetryError::Settings,
    }
}

fn configured(
    path: Option<&Path>,
    endpoint: Result<String, VarError>,
) -> Result<Option<ExporterSettings>, TelemetryError> {
    if let Some(path) = path {
        let text =
            std::fs::read_to_string(path).map_err(|_sensitive_error| TelemetryError::Read)?;
        return settings(&text).map(Some);
    }
    let endpoint = match endpoint {
        Ok(endpoint) => endpoint,
        Err(VarError::NotPresent) => return Ok(None),
        Err(VarError::NotUnicode(_)) => return Err(TelemetryError::Settings),
    };
    exporter_settings(Config {
        endpoint,
        transport: Transport::default(),
        service_name: service_name(),
        export_timeout_ms: timeout_ms(),
    })
    .map(Some)
}

pub fn initialize(
    path: Option<&Path>,
    endpoint: Result<String, VarError>,
    verbosity: u8,
    no_color: bool,
) -> Result<TelemetryGuard, TelemetryError> {
    let settings = configured(path, endpoint)?;
    let level = match verbosity {
        0 => "warn",
        1 => "info",
        _ => "debug",
    };
    let mut install = Install::new(Console {
        format: ConsoleFormat::Text {
            ansi: Some(!no_color),
            target: verbosity > 1,
            timestamps: false,
        },
        writer: ConsoleWriter::Stderr,
        // Never write diagnostics into the TUI. OTLP layers have independent filters.
        filter: ConsoleFilter::Directive(
            if io::stderr().is_terminal() {
                "off"
            } else {
                level
            }
            .into(),
        ),
    });
    let provider = if let Some(settings) = settings {
        let provider = settings
            .tracer_provider()
            .map_err(|_sensitive_error| TelemetryError::Install)?;
        let logs = match settings.logger_provider() {
            Ok(logs) => logs,
            Err(_) => {
                let _shutdown = provider.shutdown();
                return Err(TelemetryError::Install);
            }
        };
        install = install
            .with_logs(logs, FILTER)
            .with_shutdown_timeout(settings.timeout());
        provider
    } else {
        // No exporter, no network: IDs still exist and broker proposals adopt the real turn.
        SdkTracerProvider::builder().build()
    };
    install
        .with_traces(provider, "dekopon-console", FILTER)
        .install()
        .map_err(|_sensitive_error| TelemetryError::Install)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ca_certificate_errors_pass_through_unchanged() {
        let unreadable =
            exporter_error(dekopon_telemetry::TelemetryError::CaCertificateUnreadable {
                kind: io::ErrorKind::NotFound,
            });
        assert!(matches!(
            unreadable,
            TelemetryError::CaCertificate(
                dekopon_telemetry::TelemetryError::CaCertificateUnreadable { .. }
            )
        ));
        let not_pem = exporter_error(dekopon_telemetry::TelemetryError::CaCertificateNotPem);
        assert!(matches!(
            not_pem,
            TelemetryError::CaCertificate(dekopon_telemetry::TelemetryError::CaCertificateNotPem)
        ));
        assert_eq!(
            not_pem.to_string(),
            dekopon_telemetry::TelemetryError::CaCertificateNotPem.to_string()
        );
    }
    #[test]
    fn malformed_endpoint_is_still_settings() {
        let error = settings("endpoint: not a url").err().unwrap();
        assert!(matches!(error, TelemetryError::Settings));
    }
    #[test]
    fn telemetry_defaults_and_explicit_values_use_shared_validation() {
        let default = settings("endpoint: http://127.0.0.1:4318").unwrap();
        assert_eq!(default.service_name(), "dekopon-console");
        assert_eq!(default.timeout(), Duration::from_millis(5000));
        let explicit = settings("endpoint: http://127.0.0.1:4318\ntransport: http\nserviceName: fixture\nexportTimeoutMs: 1000").unwrap();
        assert_eq!(explicit.service_name(), "fixture");
        assert_eq!(explicit.timeout(), Duration::from_millis(1000));
    }
    #[test]
    fn endpoint_without_a_file_uses_the_file_defaults() {
        let settings = configured(None, Ok("http://127.0.0.1:4318".into()))
            .unwrap()
            .unwrap();
        assert_eq!(settings.endpoint(), "http://127.0.0.1:4318");
        assert_eq!(settings.service_name(), "dekopon-console");
        assert_eq!(settings.timeout(), Duration::from_millis(5000));
    }
    #[test]
    fn file_wins_over_endpoint() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            "endpoint: http://file:4318\nserviceName: fixture",
        )
        .unwrap();
        let settings = configured(
            Some(file.path()),
            Err(VarError::NotUnicode("\u{fffd}".into())),
        )
        .unwrap()
        .unwrap();
        assert_eq!(settings.endpoint(), "http://file:4318");
        assert_eq!(settings.service_name(), "fixture");
    }
    #[test]
    fn neither_file_nor_endpoint_configures_no_exporter() {
        assert!(
            configured(None, Err(VarError::NotPresent))
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn malformed_endpoints_are_refused_without_echoing_them() {
        for endpoint in [
            "http://user:synthetic-secret@localhost",
            "",
            "/synthetic-secret",
            "synthetic-secret:4318",
            "ftp://synthetic-secret",
            "http:///synthetic-secret",
            "http://:4318/synthetic-secret",
            "http://synthetic-secret:65536",
            "http://synthetic-secret:abc",
            "http://localhost/synthetic-secret a",
        ] {
            let error = configured(None, Ok(endpoint.into())).err().unwrap();
            assert!(matches!(error, TelemetryError::Settings), "{endpoint:?}");
            assert!(!error.to_string().contains("synthetic-secret"));
        }
    }
    #[cfg(unix)]
    #[test]
    fn non_unicode_endpoint_is_refused() {
        use std::os::unix::ffi::OsStringExt as _;
        let endpoint = std::ffi::OsString::from_vec(vec![0x68, 0xff]);
        assert!(matches!(
            configured(None, Err(VarError::NotUnicode(endpoint))),
            Err(TelemetryError::Settings)
        ));
    }
    #[test]
    fn telemetry_refuses_grpc_by_name() {
        assert!(matches!(
            settings("endpoint: http://127.0.0.1:4317\ntransport: grpc"),
            Err(TelemetryError::GrpcTransport)
        ));
    }
    #[test]
    fn telemetry_refuses_invalid_and_inline_credentials_without_echoing_input() {
        for text in [
            "{}",
            "endpoint: x\nheaders: synthetic-secret",
            "endpoint: http://user:synthetic-secret@localhost",
            "endpoint: ''",
            "endpoint: http://localhost?synthetic-secret",
            "endpoint: http://localhost\nexportTimeoutMs: 0",
            "endpoint: http://localhost\nserviceName: ''",
            "endpoint: http://localhost\ntransport: synthetic-secret",
        ] {
            let error = settings(text).unwrap_err();
            assert!(!error.to_string().contains("synthetic-secret"));
            assert!(std::error::Error::source(&error).is_none());
        }
    }
}

#[cfg(test)]
mod local_context_tests {
    use super::*;
    use tracing::Instrument as _;

    #[test]
    fn no_exporter_still_correlates_async_and_blocking_work() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let _entered = runtime.enter();
        let guard = initialize(None, Err(VarError::NotPresent), 0, true).unwrap();
        runtime.block_on(async {
            let root = dekopon_tui::run::console_turn_span("model");
            async {
                let context = dekopon_telemetry::current_trace_context().unwrap();
                let trace = context.trace_id;
                tokio::spawn(
                    async move {
                        let span = tracing::Span::current();
                        tokio::task::spawn_blocking(move || {
                            let _entered = span.enter();
                            assert_eq!(
                                dekopon_telemetry::current_trace_context().unwrap().trace_id,
                                trace
                            );
                        })
                        .await
                        .unwrap();
                    }
                    .in_current_span(),
                )
                .await
                .unwrap();
            }
            .instrument(root)
            .await;
        });
        guard.shutdown().unwrap();
    }
}
