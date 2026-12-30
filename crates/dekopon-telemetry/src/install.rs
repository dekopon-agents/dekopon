use std::{
    cell::Cell,
    io::{self, Write as _},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::JoinHandle,
    time::Duration,
};

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_sdk::{
    error::{OTelSdkError, OTelSdkResult},
    logs::SdkLoggerProvider,
    trace::SdkTracerProvider,
};
use thiserror::Error;
use tracing_subscriber::{
    EnvFilter, Layer, Registry,
    filter::{FilterExt as _, filter_fn},
    fmt::{self, writer::BoxMakeWriter},
    layer::SubscriberExt as _,
    util::{SubscriberInitExt as _, TryInitError},
};

use crate::ExporterSettings;

#[cfg(unix)]
#[path = "log_file.rs"]
mod log_file;

#[cfg(all(unix, feature = "cli"))]
pub use log_file::LogFileArgs;
#[cfg(unix)]
pub use log_file::{LogFile, LogFileError, LogFileOperation};

const EXPORTER_DIAGNOSTICS_OFF: &str = "opentelemetry=off";

#[derive(Debug)]
pub enum ConsoleWriter {
    Stdout(&'static str),
    Stderr,
    #[cfg(unix)]
    File {
        thread: &'static str,
        log: LogFile,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConsoleFormat {
    Json,
    Text {
        ansi: Option<bool>,
        target: bool,
        timestamps: bool,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConsoleFilter {
    Environment(String),
    Directive(String),
}

#[derive(Debug)]
pub struct Console {
    pub format: ConsoleFormat,
    pub writer: ConsoleWriter,
    pub filter: ConsoleFilter,
}

impl ConsoleFilter {
    fn env_filter(&self) -> EnvFilter {
        match self {
            Self::Environment(default) => {
                EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default))
            }
            Self::Directive(directive) => EnvFilter::new(directive),
        }
    }
}

impl ConsoleFormat {
    pub fn layer(
        self,
        filter: &ConsoleFilter,
        writer: BoxMakeWriter,
    ) -> Box<dyn Layer<Registry> + Send + Sync> {
        let filter = filter.env_filter();
        match self {
            Self::Json => fmt::layer()
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .event_format(CorrelatedJson(
                    fmt::format()
                        .json()
                        .flatten_event(true)
                        .with_current_span(true),
                ))
                .with_writer(writer)
                // Provider input and web addresses belong on the trace, not on every nested
                // console event.
                .with_filter(filter.and(filter_fn(|metadata| {
                    !metadata.is_span()
                        || !matches!(metadata.name(), "provider.invoke" | "http.request")
                })))
                .boxed(),
            Self::Text {
                ansi,
                target,
                timestamps,
            } => {
                let layer = fmt::layer().with_target(target).with_writer(writer);
                let layer = match ansi {
                    Some(ansi) => layer.with_ansi(ansi),
                    None => layer,
                };
                if timestamps {
                    layer.with_filter(filter).boxed()
                } else {
                    layer.without_time().with_filter(filter).boxed()
                }
            }
        }
    }
}

enum ConsoleOutput {
    Stream(Box<dyn io::Write + Send>),
    #[cfg(unix)]
    File(LogFile),
}

impl ConsoleOutput {
    fn write_counted(&mut self, line: &[u8], dropped: &AtomicU64) {
        match self {
            Self::Stream(output) => {
                if output.write_all(line).is_err() {
                    dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
            #[cfg(unix)]
            Self::File(log) => {
                if log.write_line(line).is_err() {
                    dropped.fetch_add(1, Ordering::Relaxed);
                }
                // Written straight to the file: a tracing event here would re-enter the sink.
                if let Some(notice) = log.take_notice()
                    && log.write_line(&notice.line()).is_err()
                {
                    log.keep_notice(notice);
                    dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
}

thread_local! {
    static CONSOLE_WRITER_THREAD: Cell<bool> = const { Cell::new(false) };
    static NOTICE_DROPPED: Cell<bool> = const { Cell::new(false) };
}

enum ConsoleState {
    Queued(SyncSender<Vec<u8>>),
    Direct(ConsoleOutput),
    Closed,
}

struct ConsoleSink {
    #[expect(
        clippy::disallowed_types,
        reason = "the telemetry sink cannot trace its own lock"
    )]
    state: Arc<parking_lot::Mutex<ConsoleState>>,
    bytes: Arc<AtomicUsize>,
    dropped: Arc<AtomicU64>,
}

impl ConsoleSink {
    const MAX_LINES: usize = 1024;
    const MAX_BYTES: usize = 4 * 1024 * 1024;

    fn new(
        thread_name: &str,
        mut output: ConsoleOutput,
    ) -> Result<(Self, ConsoleWorker), InstallError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: ConsoleSink carries tracing output; bound: MAX_LINES and MAX_BYTES, dropping on overflow"
        )]
        let (sender, receiver) = mpsc::sync_channel::<Vec<u8>>(Self::MAX_LINES);
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: ConsoleWorker; bound: one completion signal and the shutdown timeout"
        )]
        let (completed, completion) = mpsc::sync_channel(1);
        #[expect(
            clippy::disallowed_types,
            reason = "the telemetry sink cannot trace its own lock"
        )]
        let sink = Self {
            state: Arc::new(parking_lot::Mutex::new(ConsoleState::Queued(sender))),
            bytes: Arc::new(AtomicUsize::new(0)),
            dropped: Arc::new(AtomicU64::new(0)),
        };
        let bytes = Arc::clone(&sink.bytes);
        let dropped = Arc::clone(&sink.dropped);
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: TelemetryGuard joins it at shutdown; bound: one writer thread per install, 1024 queued lines and 4 MiB"
        )]
        let handle = std::thread::Builder::new()
            .name(thread_name.to_owned())
            .spawn(move || {
                CONSOLE_WRITER_THREAD.set(true);
                let mut reported = 0;
                while let Ok(line) = receiver.recv() {
                    let total = dropped.load(Ordering::Relaxed);
                    if total != reported {
                        NOTICE_DROPPED.set(false);
                        dekopon_core::warn_event!(
                            audit.event = "telemetry.console.dropped",
                            console.dropped.lines = total,
                            "telemetry.console.dropped"
                        );
                        if !NOTICE_DROPPED.get() {
                            reported = total;
                        }
                    }
                    output.write_counted(&line, &dropped);
                    bytes.fetch_sub(line.len(), Ordering::Relaxed);
                }
                match completed.send(()) {
                    Ok(()) | Err(mpsc::SendError(())) => (output, reported),
                }
            })
            .map_err(|error| InstallError::ConsoleSpawn { kind: error.kind() })?;
        let worker = ConsoleWorker {
            state: Arc::clone(&sink.state),
            dropped: Arc::clone(&sink.dropped),
            completion,
            handle,
        };
        Ok((sink, worker))
    }
}

impl<'a> fmt::MakeWriter<'a> for ConsoleSink {
    type Writer = &'a Self;

    fn make_writer(&'a self) -> Self::Writer {
        self
    }
}

impl io::Write for &ConsoleSink {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        match &mut *self.state.lock() {
            ConsoleState::Queued(sender) => {
                if self
                    .bytes
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |bytes| {
                        bytes
                            .checked_add(line.len())
                            .filter(|total| *total <= ConsoleSink::MAX_BYTES)
                    })
                    .is_ok()
                {
                    match sender.try_send(line.to_vec()) {
                        Ok(()) => return Ok(line.len()),
                        Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                            self.bytes.fetch_sub(line.len(), Ordering::Relaxed);
                        }
                    }
                }
            }
            ConsoleState::Direct(ConsoleOutput::Stream(output)) => {
                output.write_all(line)?;
                return Ok(line.len());
            }
            #[cfg(unix)]
            ConsoleState::Direct(output @ ConsoleOutput::File(_)) => {
                output.write_counted(line, &self.dropped);
                return Ok(line.len());
            }
            ConsoleState::Closed => {}
        }
        if CONSOLE_WRITER_THREAD.get() {
            NOTICE_DROPPED.set(true);
        } else {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct ConsoleWorker {
    #[expect(
        clippy::disallowed_types,
        reason = "the telemetry sink cannot trace its own lock"
    )]
    state: Arc<parking_lot::Mutex<ConsoleState>>,
    dropped: Arc<AtomicU64>,
    completion: mpsc::Receiver<()>,
    handle: JoinHandle<(ConsoleOutput, u64)>,
}

impl std::fmt::Debug for ConsoleWorker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConsoleWorker")
            .finish_non_exhaustive()
    }
}

impl ConsoleWorker {
    fn shutdown(self, timeout: Duration) -> Result<(), ShutdownError> {
        *self.state.lock() = ConsoleState::Closed;
        match self.completion.recv_timeout(timeout) {
            Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {}
            Err(mpsc::RecvTimeoutError::Timeout) => {
                return Err(ShutdownError(format!(
                    "console writer did not finish within the timeout: {timeout:?}"
                )));
            }
        }
        let (output, reported) = self.handle.join().map_err(|_payload| {
            ShutdownError("console writer shutdown: writer panicked".to_owned())
        })?;
        *self.state.lock() = ConsoleState::Direct(output);
        let total = self.dropped.load(Ordering::Relaxed);
        if total != reported {
            dekopon_core::warn_event!(
                audit.event = "telemetry.console.dropped",
                console.dropped.lines = total,
                "telemetry.console.dropped"
            );
        }
        Ok(())
    }
}

struct CorrelatedJson(fmt::format::Format<fmt::format::Json>);

impl<S, N> fmt::FormatEvent<S, N> for CorrelatedJson
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    N: for<'a> fmt::FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        context: &fmt::FmtContext<'_, S, N>,
        mut writer: fmt::format::Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> std::fmt::Result {
        use opentelemetry::trace::TraceContextExt as _;
        let native = opentelemetry::Context::current();
        let span = native.span();
        let ids = span.span_context();
        let arrays = native.get::<crate::EventStringArrays>();
        if !ids.is_valid() && arrays.is_none() {
            return self.0.format_event(context, writer, event);
        }
        let mut json = String::new();
        self.0
            .format_event(context, fmt::format::Writer::new(&mut json), event)?;
        let object = json.strip_suffix("}\n").ok_or(std::fmt::Error)?;
        writer.write_str(object)?;
        if ids.is_valid() {
            write!(
                writer,
                ",\"trace_id\":\"{}\",\"span_id\":\"{}\"",
                ids.trace_id(),
                ids.span_id()
            )?;
        }
        for array in arrays.into_iter().flat_map(|arrays| arrays.iter()) {
            let name =
                serde_json::to_string(array.name).map_err(|_invalid_json| std::fmt::Error)?;
            let values = serde_json::to_string(
                &array
                    .values
                    .iter()
                    .map(|value| match value {
                        opentelemetry::Value::String(value) => serde_json::json!(value.as_str()),
                        opentelemetry::Value::I64(value) => serde_json::json!(value),
                        opentelemetry::Value::Bool(value) => serde_json::json!(value),
                        opentelemetry::Value::F64(value) => serde_json::json!(value),
                        opentelemetry::Value::Array(value) => serde_json::json!(value.to_string()),
                        value => serde_json::json!(value.to_string()),
                    })
                    .collect::<Vec<_>>(),
            )
            .map_err(|_invalid_json| std::fmt::Error)?;
            write!(writer, ",{name}:{values}")?;
        }
        writeln!(writer, "}}")
    }
}

struct TraceExport {
    provider: SdkTracerProvider,
    tracer_name: String,
    spans: Spans,
}

#[derive(Debug, Eq, PartialEq)]
enum Spans {
    Filtered(String),
    Ids,
}

impl TraceExport {
    fn log_level(&self, console: &ConsoleFilter) -> Option<log::LevelFilter> {
        match self.spans {
            Spans::Filtered(_) => None,
            Spans::Ids => Some(console_log_level(console)),
        }
    }

    fn into_layer(self) -> (Box<dyn Layer<Registry> + Send + Sync>, SdkTracerProvider) {
        let layer = trace_layer(self.provider.tracer(self.tracer_name));
        let layer = match self.spans {
            Spans::Filtered(filter) => layer.with_filter(otlp_filter(&filter)).boxed(),
            Spans::Ids => layer.with_filter(id_spans()).boxed(),
        };
        (layer, self.provider)
    }
}

struct LogExport {
    provider: SdkLoggerProvider,
    filter: String,
}

pub struct Install {
    console: Console,
    traces: Option<TraceExport>,
    logs: Option<LogExport>,
    shutdown_timeout: Option<Duration>,
}

impl Install {
    #[must_use]
    pub const fn new(console: Console) -> Self {
        Self {
            console,
            traces: None,
            logs: None,
            shutdown_timeout: None,
        }
    }

    #[must_use]
    pub fn with_traces(
        mut self,
        provider: SdkTracerProvider,
        tracer_name: impl Into<String>,
        filter: impl Into<String>,
    ) -> Self {
        self.traces = Some(TraceExport {
            provider,
            tracer_name: tracer_name.into(),
            spans: Spans::Filtered(filter.into()),
        });
        self
    }

    #[must_use]
    pub fn with_trace_settings(
        mut self,
        settings: Option<&ExporterSettings>,
        program: &str,
        filter: impl Into<String>,
    ) -> Self {
        let Some(settings) = settings else {
            self.traces = Some(TraceExport {
                provider: SdkTracerProvider::builder().build(),
                tracer_name: program.to_owned(),
                spans: Spans::Ids,
            });
            return self;
        };
        match settings.tracer_provider() {
            Ok(provider) => self.with_traces(provider, program, filter),
            Err(error) => {
                eprintln!("{program}: telemetry disabled: {error}");
                self
            }
        }
    }

    #[must_use]
    pub fn with_logs(mut self, provider: SdkLoggerProvider, filter: impl Into<String>) -> Self {
        self.logs = Some(LogExport {
            provider,
            filter: filter.into(),
        });
        self
    }

    #[must_use]
    pub const fn with_shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = Some(timeout);
        self
    }

    pub fn install(self) -> Result<TelemetryGuard, InstallError> {
        let Self {
            console:
                Console {
                    format,
                    writer,
                    filter,
                },
            traces,
            logs,
            shutdown_timeout,
        } = self;

        let (writer, console_worker) = match writer {
            ConsoleWriter::Stdout(thread_name) => {
                let (sink, worker) =
                    ConsoleSink::new(thread_name, ConsoleOutput::Stream(Box::new(io::stdout())))?;
                (BoxMakeWriter::new(sink), Some(worker))
            }
            ConsoleWriter::Stderr => (BoxMakeWriter::new(io::stderr), None),
            #[cfg(unix)]
            ConsoleWriter::File { thread, log } => {
                let (sink, worker) = ConsoleSink::new(thread, ConsoleOutput::File(log))?;
                (BoxMakeWriter::new(sink), Some(worker))
            }
        };
        let mut layers: Vec<Box<dyn Layer<Registry> + Send + Sync>> =
            vec![format.layer(&filter, writer)];
        let log_level = traces.as_ref().and_then(|traces| traces.log_level(&filter));
        let tracer_provider = traces.map(|traces| {
            let (layer, provider) = traces.into_layer();
            layers.push(layer);
            provider
        });
        let logger_provider = logs.map(|logs| {
            layers.push(
                OpenTelemetryTracingBridge::new(&logs.provider)
                    .with_filter(log_filter(&logs.filter))
                    .boxed(),
            );
            logs.provider
        });

        let guard = TelemetryGuard {
            console_worker,
            tracer_provider,
            logger_provider,
            shutdown_timeout,
        };
        if let Err(error) = tracing_subscriber::registry().with(layers).try_init() {
            drop(guard.shutdown());
            return Err(InstallError::from(error));
        }
        // `try_init` copied the id layer's TRACE hint into `log`, which would route every Cranelift `log::trace!`
        // through tracing at provider compile.
        if let Some(level) = log_level {
            log::set_max_level(level);
        }
        Ok(guard)
    }
}

#[derive(Debug)]
#[must_use = "an exporter that is never flushed drops its last batch"]
pub struct TelemetryGuard {
    console_worker: Option<ConsoleWorker>,
    tracer_provider: Option<SdkTracerProvider>,
    logger_provider: Option<SdkLoggerProvider>,
    shutdown_timeout: Option<Duration>,
}

// The SDK's shutdown drops the last export's result, and its flush has a fixed bound of its own.
#[expect(
    clippy::disallowed_methods,
    reason = "owner: TelemetryGuard, as the process exits; bound: one result, and the SDK ends a flush after 5 s"
)]
fn flushed_within(
    timeout: Duration,
    flush: impl FnOnce() -> OTelSdkResult + Send + 'static,
) -> OTelSdkResult {
    let (done, flushed) = mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("telemetry-flush".to_owned())
        .spawn(move || done.send(flush()))
        .map_err(|error| OTelSdkError::InternalFailure(format!("flush thread: {error}")))?;
    flushed
        .recv_timeout(timeout)
        .map_err(|error| OTelSdkError::InternalFailure(format!("flush: {error}")))?
}

impl TelemetryGuard {
    pub fn shutdown(self) -> Result<(), ShutdownError> {
        let mut failures = Vec::new();
        if let Some(provider) = self.logger_provider {
            let stopped = match self.shutdown_timeout {
                Some(timeout) => {
                    let flushing = provider.clone();
                    flushed_within(timeout, move || flushing.force_flush())
                        .and(provider.shutdown_with_timeout(timeout))
                }
                None => provider.shutdown(),
            };
            if let Err(error) = stopped {
                failures.push(format!("logs shutdown: {error}"));
            }
        }
        if let Some(provider) = self.tracer_provider {
            let stopped = match self.shutdown_timeout {
                Some(timeout) => {
                    let flushing = provider.clone();
                    flushed_within(timeout, move || flushing.force_flush())
                        .and(provider.shutdown_with_timeout(timeout))
                }
                None => provider.shutdown(),
            };
            if let Err(error) = stopped {
                failures.push(format!("traces shutdown: {error}"));
            }
        }

        if let Some(worker) = self.console_worker
            && let Err(error) =
                worker.shutdown(self.shutdown_timeout.unwrap_or(Duration::from_secs(1)))
        {
            failures.push(error.to_string());
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(ShutdownError(failures.join("; ")))
        }
    }
}

#[must_use]
pub fn optional_logger_provider(
    settings: Option<&ExporterSettings>,
    program: &str,
) -> Option<SdkLoggerProvider> {
    match settings?.logger_provider() {
        Ok(provider) => Some(provider),
        Err(error) => {
            eprintln!("{program}: log export disabled: {error}");
            None
        }
    }
}

// Without an exporter the layer only activates span contexts, so every span gets ids whatever the console shows.
fn id_spans() -> tracing_subscriber::filter::FilterFn<fn(&tracing::Metadata<'_>) -> bool> {
    tracing_subscriber::filter::filter_fn(|metadata| metadata.is_span())
}

fn console_log_level(console: &ConsoleFilter) -> log::LevelFilter {
    use tracing_subscriber::filter::LevelFilter;
    match console.env_filter().max_level_hint() {
        Some(level) if level == LevelFilter::OFF => log::LevelFilter::Off,
        Some(level) if level == LevelFilter::ERROR => log::LevelFilter::Error,
        Some(level) if level == LevelFilter::WARN => log::LevelFilter::Warn,
        Some(level) if level == LevelFilter::INFO => log::LevelFilter::Info,
        Some(level) if level == LevelFilter::DEBUG => log::LevelFilter::Debug,
        Some(_) | None => log::LevelFilter::Trace,
    }
}

fn otlp_filter(directive: &str) -> EnvFilter {
    EnvFilter::new(format!("{directive},{EXPORTER_DIAGNOSTICS_OFF}"))
}

#[derive(Debug, Error)]
pub enum InstallError {
    #[error(transparent)]
    Subscriber(#[from] TryInitError),
    #[error("could not spawn console writer: {kind}")]
    ConsoleSpawn { kind: io::ErrorKind },
}

#[derive(Debug, Error)]
#[error("{0}")]
pub struct ShutdownError(String);

fn log_filter<S>(directive: &str) -> impl tracing_subscriber::layer::Filter<S> + use<S>
where
    S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
{
    use tracing::subscriber::Interest;
    use tracing_subscriber::filter::{FilterExt as _, dynamic_filter_fn};

    otlp_filter(directive)
        .or(dynamic_filter_fn(|metadata, _| {
            metadata.is_event()
                && metadata.fields().field("audit.event").is_some()
                && opentelemetry::Context::current()
                    .get::<crate::EventStringArrays>()
                    .is_some()
        })
        .with_callsite_filter(|metadata| {
            if metadata.is_event() && metadata.fields().field("audit.event").is_some() {
                Interest::sometimes()
            } else {
                Interest::never()
            }
        }))
        .and(EnvFilter::new(format!("trace,{EXPORTER_DIAGNOSTICS_OFF}")))
}

fn trace_layer<S>(
    tracer: opentelemetry_sdk::trace::Tracer,
) -> tracing_opentelemetry::OpenTelemetryLayer<S, opentelemetry_sdk::trace::Tracer>
where
    S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
{
    tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_error_events_to_status(false)
}

#[cfg(test)]
mod tests {
    use parking_lot::Mutex;
    use std::sync::Arc;

    use tracing_subscriber::{Layer as _, layer::Context, layer::SubscriberExt as _, registry};

    use super::{TelemetryGuard, otlp_filter};

    #[test]
    fn an_error_field_on_an_event_does_not_set_its_span_status() {
        use crate::span_sink::exporting_provider;
        use opentelemetry::trace::{Status, TracerProvider as _};

        let (provider, exported) = exporting_provider();
        tracing::subscriber::with_default(
            registry().with(super::trace_layer(provider.tracer("status-test"))),
            || {
                tracing::info_span!("model.complete").in_scope(|| {
                    tracing::warn!(error = "upstream said something private");
                });
            },
        );
        let spans = exported.0.lock().clone();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].status, Status::Unset);
    }

    thread_local! {
        static WRITER_DISPATCH: std::cell::RefCell<Option<tracing::dispatcher::DefaultGuard>> = const {
            std::cell::RefCell::new(None)
        };
    }

    #[derive(Clone, Default)]
    struct Output(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Output {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    struct StalledOutput {
        output: Output,
        started: Option<std::sync::mpsc::SyncSender<()>>,
        release: std::sync::mpsc::Receiver<()>,
        written: std::sync::mpsc::SyncSender<()>,
        dispatch: Option<std::sync::mpsc::Receiver<tracing::Dispatch>>,
    }

    impl std::io::Write for StalledOutput {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if let Some(dispatch) = self.dispatch.take() {
                let dispatch = dispatch.recv().expect("writer dispatch supplied");
                WRITER_DISPATCH.with(|guard| {
                    *guard.borrow_mut() = Some(tracing::dispatcher::set_default(&dispatch));
                });
            }
            if let Some(started) = self.started.take() {
                started.send(()).expect("first write started");
                self.release.recv().expect("reader released");
            }
            let size = self.output.write(bytes)?;
            self.written.send(()).expect("write observed");
            Ok(size)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn console_guard(worker: super::ConsoleWorker) -> TelemetryGuard {
        TelemetryGuard {
            console_worker: Some(worker),
            tracer_provider: None,
            logger_provider: None,
            shutdown_timeout: None,
        }
    }

    fn json_lines(output: &Output) -> Vec<serde_json::Value> {
        let bytes = output.0.lock();
        std::str::from_utf8(&bytes)
            .expect("UTF-8 JSON")
            .lines()
            .map(|line| serde_json::from_str(line).expect("JSON record"))
            .collect()
    }

    #[test]
    fn a_stalled_console_reader_drops_and_counts_instead_of_blocking() {
        let output = Output::default();
        let (started, start) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let (written, writes) = std::sync::mpsc::sync_channel(super::ConsoleSink::MAX_LINES + 2);
        let (sink, worker) = super::ConsoleSink::new(
            "test-stdout",
            super::ConsoleOutput::Stream(Box::new(StalledOutput {
                output: output.clone(),
                started: Some(started),
                release: released,
                written,
                dispatch: None,
            })),
        )
        .expect("console writer spawned");
        assert_eq!(worker.handle.thread().name(), Some("test-stdout"));
        let subscriber = registry().with(
            tracing_subscriber::fmt::layer()
                .json()
                .flatten_event(true)
                .with_writer(sink)
                .with_filter(tracing_subscriber::filter::filter_fn(|metadata| {
                    metadata.target() == "stalled_console_test"
                        || metadata.target() == module_path!().trim_end_matches("::tests")
                })),
        );
        tracing::subscriber::set_global_default(subscriber).expect("sole global test subscriber");
        let guard = console_guard(worker);
        tracing::info!(target: "stalled_console_test", sequence = 0);
        start.recv().expect("writer stalled");
        let queued = super::ConsoleSink::MAX_LINES;
        for sequence in 1..=queued + 7 {
            tracing::info!(target: "stalled_console_test", sequence);
        }
        release.send(()).expect("release writer");
        for _ in 0..queued + 2 {
            writes.recv().expect("line written");
        }
        guard.shutdown().expect("console drained");
        let lines = json_lines(&output);
        assert_eq!(lines.len(), queued + 2);
        for (sequence, line) in lines[..=queued].iter().enumerate() {
            assert_eq!(line["sequence"], sequence);
        }
        assert_eq!(
            lines[queued + 1]["audit.event"],
            "telemetry.console.dropped"
        );
        assert_eq!(lines[queued + 1]["console.dropped.lines"], 7);
        assert_eq!(
            lines
                .iter()
                .filter(|line| line["audit.event"] == "telemetry.console.dropped")
                .count(),
            1
        );
    }

    #[test]
    fn shutdown_drains_queued_console_lines_and_then_writes_directly() {
        let output = Output::default();
        let (started, start) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let (written, _writes) = std::sync::mpsc::sync_channel(4);
        let (sink, worker) = super::ConsoleSink::new(
            "test-stdout",
            super::ConsoleOutput::Stream(Box::new(StalledOutput {
                output: output.clone(),
                started: Some(started),
                release: released,
                written,
                dispatch: None,
            })),
        )
        .expect("console writer spawned");
        let state = Arc::clone(&sink.state);
        let subscriber = registry().with(
            tracing_subscriber::fmt::layer()
                .json()
                .flatten_event(true)
                .with_writer(sink),
        );
        tracing::subscriber::with_default(subscriber, || {
            let guard = console_guard(worker);
            tracing::info!(sequence = 0);
            start.recv().expect("writer stalled");
            for sequence in 1..3 {
                tracing::info!(sequence);
            }
            std::thread::scope(|scope| {
                let releaser = scope.spawn(move || {
                    wait_until_console_is_closed(&state);
                    release.send(()).expect("release writer");
                });
                guard.shutdown().expect("console drained");
                releaser.join().expect("writer released");
            });
            tracing::info!(sequence = 3);
        });
        let lines = json_lines(&output);
        assert_eq!(lines.len(), 4);
        for (sequence, line) in lines.iter().enumerate() {
            assert_eq!(line["sequence"], sequence);
        }
    }

    #[test]
    fn a_drop_count_pending_at_shutdown_is_reported_after_it() {
        let output = Output::default();
        let (started, start) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let queued = super::ConsoleSink::MAX_LINES;
        let (written, _writes) = std::sync::mpsc::sync_channel(queued + 2);
        let (dispatch_sender, dispatch_receiver) = std::sync::mpsc::sync_channel(1);
        let (sink, worker) = super::ConsoleSink::new(
            "test-stdout",
            super::ConsoleOutput::Stream(Box::new(StalledOutput {
                output: output.clone(),
                started: Some(started),
                release: released,
                written,
                dispatch: Some(dispatch_receiver),
            })),
        )
        .expect("console writer spawned");
        let state = Arc::clone(&sink.state);
        let dropped = Arc::clone(&sink.dropped);
        let dispatch = tracing::Dispatch::new(
            registry().with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .flatten_event(true)
                    .with_writer(sink),
            ),
        );
        dispatch_sender
            .send(dispatch.clone())
            .expect("supply writer dispatch");
        tracing::dispatcher::with_default(&dispatch, || {
            let guard = console_guard(worker);
            tracing::info!(sequence = 0);
            start.recv().expect("writer stalled");
            for sequence in 1..=queued + 7 {
                tracing::info!(sequence);
            }
            assert_eq!(dropped.load(super::Ordering::Relaxed), 7);
            std::thread::scope(|scope| {
                let releaser = scope.spawn(move || {
                    wait_until_console_is_closed(&state);
                    release.send(()).expect("release writer");
                });
                guard.shutdown().expect("console drained");
                releaser.join().expect("writer released");
            });
        });
        let lines = json_lines(&output);
        assert_eq!(lines.len(), queued + 2);
        for (sequence, line) in lines[..=queued].iter().enumerate() {
            assert_eq!(line["sequence"], sequence);
        }
        assert_eq!(
            lines[queued + 1]["audit.event"],
            "telemetry.console.dropped"
        );
        assert_eq!(lines[queued + 1]["console.dropped.lines"], 7);
        assert_eq!(dropped.load(super::Ordering::Relaxed), 7);
    }

    #[test]
    fn console_event_arrays_are_json_arrays_without_a_trace_exporter() {
        use tracing_subscriber::{layer::SubscriberExt as _, registry};
        let output = Output::default();
        let writer = output.clone();
        let console = tracing_subscriber::fmt::layer()
            .json()
            .flatten_event(true)
            .event_format(super::CorrelatedJson(
                tracing_subscriber::fmt::format().json().flatten_event(true),
            ))
            .with_writer(move || writer.clone());
        tracing::subscriber::with_default(registry().with(console), || {
            crate::with_event_string_array("github.deliveries", &["first", "second"], || {
                crate::with_event_string_array("github.repository.names", &["one", "two"], || {
                    crate::with_event_string_array("github.actor.id", &[&1_i64, &2_i64], || {
                        tracing::info!(outcome = "queued", "admission")
                    });
                });
            });
            tracing::info!(outcome = "ignored", "next");
        });
        let lines = json_lines(&output);
        assert_eq!(
            lines[0]["github.deliveries"],
            serde_json::json!(["first", "second"])
        );
        assert_eq!(
            lines[0]["github.repository.names"],
            serde_json::json!(["one", "two"])
        );
        assert_eq!(lines[0]["github.actor.id"], serde_json::json!([1, 2]));
        assert!(lines[1].get("github.actor.id").is_none());
        assert!(lines[1].get("github.repository.names").is_none());
        assert!(lines[1].get("github.deliveries").is_none());
    }

    #[cfg(unix)]
    fn file_sink(log: super::LogFile) -> (super::ConsoleSink, TelemetryGuard) {
        let (sink, worker) = super::ConsoleSink::new("test-log", super::ConsoleOutput::File(log))
            .expect("console writer spawned");
        (sink, console_guard(worker))
    }

    #[cfg(unix)]
    fn file_lines(path: &std::path::Path) -> Vec<serde_json::Value> {
        std::fs::read_to_string(path)
            .expect("log file")
            .lines()
            .map(|line| serde_json::from_str(line).expect("JSON record"))
            .collect()
    }

    #[cfg(unix)]
    fn squatted_backup(directory: &std::path::Path) {
        let squatter = directory.join("gateway.log.1");
        std::fs::create_dir(&squatter).unwrap();
        std::fs::write(squatter.join("occupied"), b"x").unwrap();
    }

    #[cfg(unix)]
    fn assert_one_rename_warning(lines: &[serde_json::Value]) {
        let warnings: Vec<_> = lines
            .iter()
            .filter(|line| line["audit.event"] == "telemetry.console.rotation.failed")
            .collect();
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["level"], "WARN");
        assert_eq!(warnings[0]["console.rotation.step"], "rename");
        assert_eq!(warnings[0]["error.kind"], "IsADirectory");
    }

    #[cfg(unix)]
    #[test]
    fn the_log_file_receives_the_bytes_the_stdout_sink_writes() {
        use crate::install::log_file::tests::{directory, open};
        let directory = directory();
        let path = directory.root.join("gateway.log");
        let stream = Output::default();
        let (stream_sink, stream_worker) = super::ConsoleSink::new(
            "test-stdout",
            super::ConsoleOutput::Stream(Box::new(stream.clone())),
        )
        .expect("console writer spawned");
        let (file_sink, file_guard) = file_sink(open(&path, 1 << 20, 1));
        for sink in [stream_sink, file_sink] {
            let layer = tracing_subscriber::fmt::layer()
                .json()
                .flatten_event(true)
                .without_time()
                .with_writer(sink);
            tracing::subscriber::with_default(registry().with(layer), || {
                tracing::info!(sequence = 1, text = "a \"quoted\" line");
                tracing::warn!(sequence = 2, "second");
            });
        }
        console_guard(stream_worker)
            .shutdown()
            .expect("stream drained");
        file_guard.shutdown().expect("file drained");
        assert_eq!(std::fs::read(&path).unwrap(), *stream.0.lock());
        assert_eq!(json_lines(&stream).len(), 2);
    }

    #[cfg(unix)]
    #[test]
    fn a_rotation_failure_on_the_writer_thread_is_written_once_before_shutdown_returns() {
        use crate::install::log_file::tests::{directory, open};
        let directory = directory();
        let path = directory.root.join("gateway.log");
        let log = open(&path, 1, 1);
        squatted_backup(&directory.root);
        let (sink, guard) = file_sink(log);
        let layer = tracing_subscriber::fmt::layer()
            .json()
            .flatten_event(true)
            .with_writer(sink);
        tracing::subscriber::with_default(registry().with(layer), || {
            for sequence in 0..4 {
                tracing::info!(sequence);
            }
            guard.shutdown().expect("console drained");
        });
        let lines = file_lines(&path);
        assert_eq!(lines.len(), 5);
        assert_one_rename_warning(&lines);
    }

    #[cfg(unix)]
    #[test]
    fn a_rotation_failure_after_shutdown_is_written_once_without_tracing() {
        use crate::install::log_file::tests::{directory, open};
        let directory = directory();
        let path = directory.root.join("gateway.log");
        let log = open(&path, 1, 1);
        squatted_backup(&directory.root);
        let (sink, guard) = file_sink(log);
        let layer = tracing_subscriber::fmt::layer()
            .json()
            .flatten_event(true)
            .with_writer(sink);
        tracing::subscriber::with_default(registry().with(layer), || {
            guard.shutdown().expect("console drained");
            for sequence in 0..3 {
                tracing::info!(sequence);
            }
        });
        let lines = file_lines(&path);
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[1]["sequence"], 1);
        assert_one_rename_warning(&lines[2..3]);
        assert_eq!(lines[3]["sequence"], 2);
    }

    #[cfg(unix)]
    #[test]
    fn an_oversized_record_written_directly_is_dropped_and_counted() {
        use std::io::Write as _;

        use crate::install::log_file::tests::{directory, open};
        let directory = directory();
        let path = directory.root.join("gateway.log");
        let (sink, guard) = file_sink(open(&path, 1 << 20, 1));
        let dropped = Arc::clone(&sink.dropped);
        let state = Arc::clone(&sink.state);
        guard.shutdown().expect("console drained");
        assert!(matches!(
            &*state.lock(),
            super::ConsoleState::Direct(super::ConsoleOutput::File(_))
        ));
        let record = vec![b'x'; super::ConsoleSink::MAX_BYTES + 1];
        assert_eq!((&sink).write(&record).unwrap(), record.len());
        assert_eq!(dropped.load(super::Ordering::Relaxed), 1);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
    }

    fn wait_until_console_is_closed(state: &Mutex<super::ConsoleState>) {
        loop {
            let closed = match &*state.lock() {
                super::ConsoleState::Queued(_) => false,
                super::ConsoleState::Closed => true,
                super::ConsoleState::Direct(_) => panic!("writer released before shutdown"),
            };
            if closed {
                return;
            }
            std::thread::yield_now();
        }
    }

    #[test]
    fn json_ids_match_native_context_and_are_absent_without_it() {
        use opentelemetry::trace::TracerProvider as _;
        use tracing_subscriber::fmt;

        for enabled in [false, true] {
            let output = Output::default();
            let writer = output.clone();
            let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
            let console = fmt::layer()
                .json()
                .flatten_event(true)
                .event_format(super::CorrelatedJson(
                    fmt::format().json().flatten_event(true),
                ))
                .with_writer(move || writer.clone());
            let subscriber = registry().with(console).with(
                enabled
                    .then(|| tracing_opentelemetry::layer().with_tracer(provider.tracer("test"))),
            );
            tracing::subscriber::with_default(subscriber, || {
                tracing::info!(retained = 7, "outside");
                let span = tracing::info_span!("native", retained_span = 8);
                let _entered = span.enter();
                let native = crate::current_trace_context();
                tracing::info!(retained = 9, "inside");
                let text = String::from_utf8(output.0.lock().clone()).expect("UTF-8 JSON");
                let lines: Vec<_> = text.lines().collect();
                assert_eq!(lines.len(), 2);
                assert!(!lines[0].contains("trace_id"));
                assert!(!lines[0].contains("span_id"));
                assert!(lines[0].contains("\"retained\":7"));
                assert!(lines[1].contains("\"retained\":9"));
                assert!(lines[1].contains("\"retained_span\":8"));
                if let Some(parts) = native {
                    assert!(enabled);
                    assert!(lines[1].contains(&format!(
                        "\"trace_id\":\"{}\"",
                        opentelemetry::trace::TraceId::from_bytes(parts.trace_id)
                    )));
                    assert!(lines[1].contains(&format!(
                        "\"span_id\":\"{}\"",
                        opentelemetry::trace::SpanId::from_bytes(parts.span_id)
                    )));
                } else {
                    assert!(!enabled);
                    assert!(!lines[1].contains("trace_id"));
                    assert!(!lines[1].contains("span_id"));
                }
            });
            provider.shutdown().expect("shutdown");
        }
    }

    #[test]
    fn an_active_span_has_no_trace_context_until_the_opentelemetry_layer_is_installed() {
        use opentelemetry::trace::TracerProvider as _;

        tracing::subscriber::with_default(registry(), || {
            let outer = tracing::info_span!("gateway.session");
            let _outer = outer.enter();
            let inner = tracing::info_span!("broker.leg");
            let _inner = inner.enter();
            assert!(
                crate::current_trace_context().is_none(),
                "no layer means no context to read"
            );
        });

        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let subscriber =
            registry().with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("gateway.session");
            let _entered = span.enter();
            assert!(
                crate::current_trace_context().is_some(),
                "the layer mints identifiers whether or not anything exports them"
            );
        });
        provider.shutdown().expect("shutdown");
    }

    #[test]
    fn an_unsampled_remote_parent_makes_every_span_beneath_it_non_recording() {
        use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
        use tracing_opentelemetry::OpenTelemetrySpanExt as _;

        for (flags, recorded) in [(0x00_u8, false), (0x01_u8, true)] {
            let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
            let subscriber = registry()
                .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
            tracing::subscriber::with_default(subscriber, || {
                let span = tracing::info_span!("broker.invocation");
                span.set_parent(crate::remote_context(crate::TraceContextParts {
                    trace_id: [0x11; 16],
                    span_id: [0x22; 8],
                    flags,
                }))
                .expect("the parent context is well formed");

                let context = span.context();
                let child = context.span();
                let child_context = child.span_context();
                assert_eq!(
                    child_context.trace_id().to_bytes(),
                    [0x11; 16],
                    "the child joins the parent's trace either way"
                );
                assert_eq!(child_context.is_sampled(), recorded, "flags {flags:#04x}");
                assert_eq!(child.is_recording(), recorded, "flags {flags:#04x}");
            });
            provider.shutdown().expect("shutdown");
        }
    }

    #[derive(Clone, Default)]
    struct RecordTargets(Arc<Mutex<Vec<String>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RecordTargets {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            self.0.lock().push(event.metadata().target().to_owned());
        }
    }

    #[test]
    fn native_array_audits_pass_the_log_filter_without_exporting_other_payloads() {
        let recorded = RecordTargets::default();
        let subscriber = registry().with(
            recorded
                .clone()
                .with_filter(super::log_filter("job=debug,meter=info")),
        );
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(target: "dekopon_gatewayd::audit", {audit.event = "gateway.message.received"}, "inbound");
            crate::with_event_string_array("github.deliveries", &["first"], || {
                tracing::info!(target: "dekopon_gatewayd::audit", {audit.event = "gateway.admission"}, "admission");
                tracing::error!(target: "opentelemetry", {audit.event = "gateway.admission"}, "must not reexport");
            });
        });
        assert_eq!(*recorded.0.lock(), vec!["dekopon_gatewayd::audit"]);
    }

    #[test]
    fn an_otlp_layer_never_sees_the_exporters_own_records() {
        for directive in [
            "dekopon_gatewayd=trace",
            "dekopon_gatewayd=trace,opentelemetry=off",
            "trace",
        ] {
            let recorded = RecordTargets::default();
            let subscriber = registry().with(recorded.clone().with_filter(otlp_filter(directive)));

            tracing::subscriber::with_default(subscriber, || {
                tracing::error!(target: "opentelemetry", "api diagnostic");
                tracing::error!(target: "opentelemetry-sdk", "sdk diagnostic");
                tracing::error!(target: "opentelemetry-otlp", "exporter diagnostic");
                tracing::info!(target: "dekopon_gatewayd::audit", "gateway event");
            });

            assert_eq!(
                *recorded.0.lock(),
                vec!["dekopon_gatewayd::audit".to_owned()],
                "{directive}"
            );
        }
    }

    #[test]
    fn a_guard_without_exporters_shuts_down_cleanly() {
        let guard = TelemetryGuard {
            console_worker: None,
            tracer_provider: None,
            logger_provider: None,
            shutdown_timeout: None,
        };
        assert!(guard.shutdown().is_ok());
    }

    #[test]
    fn a_stalled_exporter_times_out_at_the_configured_shutdown_timeout() {
        use opentelemetry::trace::{Tracer as _, TracerProvider as _};
        use opentelemetry_sdk::{
            error::{OTelSdkError, OTelSdkResult},
            trace::{
                BatchSpanProcessor, SdkTracerProvider, Span, SpanData, SpanExporter, SpanProcessor,
            },
        };
        use std::{sync::mpsc, time::Duration};

        #[derive(Debug)]
        struct Stalled(Mutex<mpsc::Receiver<()>>);

        impl SpanExporter for Stalled {
            async fn export(&self, _: Vec<SpanData>) -> OTelSdkResult {
                self.0.lock().recv().ok();
                Ok(())
            }
        }

        #[derive(Debug)]
        struct Observed {
            batch: BatchSpanProcessor,
            timed_out: Arc<Mutex<Option<Duration>>>,
        }

        impl SpanProcessor for Observed {
            fn on_start(&self, span: &mut Span, context: &opentelemetry::Context) {
                self.batch.on_start(span, context);
            }
            fn on_end(&self, span: SpanData) {
                self.batch.on_end(span);
            }
            fn force_flush(&self) -> OTelSdkResult {
                self.batch.force_flush()
            }
            fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
                let result = self.batch.shutdown_with_timeout(timeout);
                if let Err(OTelSdkError::Timeout(waited)) = &result {
                    *self.timed_out.lock() = Some(*waited);
                }
                result
            }
        }

        let (release, stalled) = mpsc::channel();
        let release = Arc::new(Mutex::new(Some(release)));
        let timed_out = Arc::new(Mutex::new(None));
        let provider = SdkTracerProvider::builder()
            .with_span_processor(Observed {
                batch: BatchSpanProcessor::builder(Stalled(Mutex::new(stalled))).build(),
                timed_out: Arc::clone(&timed_out),
            })
            .build();
        provider.tracer("stalled").start("queued");

        let (finished, watching) = mpsc::channel::<()>();
        let watchdog = std::thread::spawn({
            let release = Arc::clone(&release);
            move || {
                if let Err(mpsc::RecvTimeoutError::Timeout) =
                    watching.recv_timeout(Duration::from_secs(2))
                    && let Some(release) = release.lock().take()
                {
                    release.send(()).ok();
                }
            }
        });
        let timeout = Duration::from_millis(10);
        let stopped = TelemetryGuard {
            console_worker: None,
            tracer_provider: Some(provider),
            logger_provider: None,
            shutdown_timeout: Some(timeout),
        }
        .shutdown();
        let released_after = release.lock().take();
        finished.send(()).ok();
        watchdog.join().unwrap();

        let release =
            released_after.expect("shutdown waited until the watchdog freed the exporter");
        assert!(stopped.is_err());
        assert_eq!(*timed_out.lock(), Some(timeout));
        release.send(()).ok();
    }

    const EXPORT_FILTER: &str = "dekopon_gatewayd=trace,h2=off";
    const CONSOLE_FILTER: &str = "info,h2=debug";

    fn console_filter() -> super::ConsoleFilter {
        super::ConsoleFilter::Directive(CONSOLE_FILTER.into())
    }

    struct IdHarness {
        console: Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync>,
        trace: Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync>,
        provider: opentelemetry_sdk::trace::SdkTracerProvider,
    }

    fn ids_under(console: &super::ConsoleFilter, output: &Output) -> IdHarness {
        let (trace, provider) = super::Install::new(super::Console {
            format: super::ConsoleFormat::Json,
            writer: super::ConsoleWriter::Stderr,
            filter: console.clone(),
        })
        .with_trace_settings(None, "trace-test", EXPORT_FILTER)
        .traces
        .expect("ids without a block")
        .into_layer();
        let writer = output.clone();
        IdHarness {
            console: super::ConsoleFormat::Json.layer(
                console,
                tracing_subscriber::fmt::writer::BoxMakeWriter::new(move || writer.clone()),
            ),
            trace,
            provider,
        }
    }

    fn assert_warning_has_ids(console: &str, hidden: impl FnOnce() -> tracing::Span) {
        let output = Output::default();
        let IdHarness {
            console,
            trace,
            provider,
        } = ids_under(&super::ConsoleFilter::Directive(console.into()), &output);
        let parts = tracing::subscriber::with_default(
            registry().with(vec![console, trace]),
            || {
                let span = hidden();
                let _entered = span.enter();
                tracing::warn!(name: "gateway.session.failed", target: "dekopon_gatewayd", "gateway.session.failed");
                crate::current_trace_context()
            },
        );
        provider.shutdown().expect("shutdown");
        let (trace_id, span_id) = hex_ids(parts.expect("the hidden span still has ids"));
        let lines = json_lines(&output);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["trace_id"], trace_id.as_str());
        assert_eq!(lines[0]["span_id"], span_id.as_str());
    }

    fn trace_layer_for(
        settings: Option<&crate::ExporterSettings>,
    ) -> Option<(
        Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync>,
        opentelemetry_sdk::trace::SdkTracerProvider,
    )> {
        super::Install::new(super::Console {
            format: super::ConsoleFormat::Json,
            writer: super::ConsoleWriter::Stderr,
            filter: console_filter(),
        })
        .with_trace_settings(settings, "trace-test", EXPORT_FILTER)
        .traces
        .map(super::TraceExport::into_layer)
    }

    fn json_console(
        writer: tracing_subscriber::fmt::writer::BoxMakeWriter,
    ) -> Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync> {
        super::ConsoleFormat::Json.layer(&console_filter(), writer)
    }

    fn output_console(
        output: &Output,
    ) -> Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync> {
        let writer = output.clone();
        json_console(tracing_subscriber::fmt::writer::BoxMakeWriter::new(
            move || writer.clone(),
        ))
    }

    fn hex_ids(parts: crate::TraceContextParts) -> (String, String) {
        (
            opentelemetry::trace::TraceId::from_bytes(parts.trace_id).to_string(),
            opentelemetry::trace::SpanId::from_bytes(parts.span_id).to_string(),
        )
    }

    #[cfg(unix)]
    #[test]
    fn console_records_inside_a_span_carry_trace_ids_without_an_exporter() {
        use crate::install::log_file::tests::{directory, open};
        let directory = directory();
        let path = directory.root.join("gateway.log");
        let (sink, guard) = file_sink(open(&path, 1 << 20, 1));
        let (trace, provider) = trace_layer_for(None).expect("ids without a block");
        let console = json_console(tracing_subscriber::fmt::writer::BoxMakeWriter::new(sink));
        let parts =
            tracing::subscriber::with_default(registry().with(vec![console, trace]), || {
                let span = tracing::info_span!(target: "dekopon_gatewayd", "gateway.message");
                let _entered = span.enter();
                tracing::info!(target: "dekopon_gatewayd", "turn");
                crate::current_trace_context()
            });
        guard.shutdown().expect("file drained");
        provider.shutdown().expect("shutdown");
        let (trace_id, span_id) = hex_ids(parts.expect("the layer minted ids"));
        let lines = file_lines(&path);
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["trace_id"], trace_id.as_str());
        assert_eq!(lines[0]["span_id"], span_id.as_str());
    }

    #[test]
    fn a_span_the_trace_filter_excludes_still_gives_its_records_trace_ids_without_an_exporter() {
        let output = Output::default();
        let (trace, provider) = trace_layer_for(None).expect("ids without a block");
        let subscriber = registry().with(vec![output_console(&output), trace]);
        let parts = tracing::subscriber::with_default(subscriber, || {
            let span = tracing::debug_span!(target: "h2", "Connection");
            let _entered = span.enter();
            tracing::debug!(name: "connection.state", target: "h2", "connection.state");
            crate::current_trace_context()
        });
        provider.shutdown().expect("shutdown");
        let (trace_id, span_id) = hex_ids(parts.expect("the excluded span still has ids"));
        let lines = json_lines(&output);
        assert_eq!(lines[0]["trace_id"], trace_id.as_str());
        assert_eq!(lines[0]["span_id"], span_id.as_str());
    }

    #[test]
    fn a_warning_inside_a_span_the_console_hides_carries_trace_ids() {
        assert_warning_has_ids(
            "warn",
            || tracing::info_span!(target: "dekopon_gatewayd", "gateway.session"),
        );
        assert_warning_has_ids("info", || tracing::debug_span!(target: "h2", "Connection"));
        assert_warning_has_ids("info", || tracing::trace_span!(target: "h2", "poll"));
    }

    #[test]
    fn the_console_omits_provider_and_http_span_fields_from_nested_events() {
        let output = Output::default();
        let (trace, provider) = trace_layer_for(None).unwrap();
        let subscriber = registry().with(vec![output_console(&output), trace]);
        tracing::subscriber::with_default(subscriber, || {
            let _invoke = tracing::info_span!("provider.invoke", input = "private-input").entered();
            tracing::info!("invoking");
            let _request = tracing::info_span!(
                "http.request",
                otel.kind = "client",
                url.full = "https://example.internal/private-path"
            )
            .entered();
            tracing::info!("sending");
        });
        provider.shutdown().unwrap();
        let lines = json_lines(&output);
        assert_eq!(lines.len(), 2);
        for line in lines {
            let text = line.to_string();
            for hidden in [
                "provider.invoke",
                "http.request",
                "private-input",
                "private-path",
            ] {
                assert!(!text.contains(hidden), "{line}");
            }
        }
    }

    #[test]
    fn a_record_outside_any_span_carries_no_trace_ids() {
        let output = Output::default();
        let (trace, provider) = trace_layer_for(None).expect("ids without a block");
        tracing::subscriber::with_default(
            registry().with(vec![output_console(&output), trace]),
            || tracing::info!(target: "dekopon_gatewayd", "startup"),
        );
        provider.shutdown().expect("shutdown");
        let lines = json_lines(&output);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].get("trace_id").is_none());
        assert!(lines[0].get("span_id").is_none());
    }

    #[test]
    fn a_remote_parent_joins_console_records_to_its_trace_without_an_exporter() {
        let sender = Output::default();
        let receiver = Output::default();
        let (trace, sender_provider) = trace_layer_for(None).expect("ids without a block");
        let parts = tracing::subscriber::with_default(
            registry().with(vec![output_console(&sender), trace]),
            || {
                let span = tracing::info_span!(target: "dekopon_gatewayd", "gateway.message");
                let _entered = span.enter();
                tracing::info!(target: "dekopon_gatewayd", "turn");
                crate::current_trace_context().expect("the sender minted ids")
            },
        );
        let (trace, receiver_provider) = trace_layer_for(None).expect("ids without a block");
        tracing::subscriber::with_default(
            registry().with(vec![output_console(&receiver), trace]),
            || {
                let span = tracing::info_span!(target: "dekopon_brokerd", "broker.invocation");
                crate::parent_remote(&span, parts).expect("the parent context is well formed");
                let _entered = span.enter();
                tracing::info!(name: "broker.decision", target: "dekopon_brokerd", "broker.decision");
            },
        );
        sender_provider.shutdown().expect("shutdown");
        receiver_provider.shutdown().expect("shutdown");
        let sent = json_lines(&sender);
        let received = json_lines(&receiver);
        assert_eq!(received[0]["trace_id"], sent[0]["trace_id"]);
        assert_ne!(received[0]["span_id"], sent[0]["span_id"]);
    }

    #[test]
    fn console_ids_equal_exported_span_ids_with_an_exporter() {
        let (provider, exported) = crate::span_sink::exporting_provider();
        let output = Output::default();
        let (trace, provider) = super::Install::new(super::Console {
            format: super::ConsoleFormat::Json,
            writer: super::ConsoleWriter::Stderr,
            filter: console_filter(),
        })
        .with_traces(provider, "trace-test", EXPORT_FILTER)
        .traces
        .map(super::TraceExport::into_layer)
        .expect("trace layer");
        tracing::subscriber::with_default(
            registry().with(vec![output_console(&output), trace]),
            || {
                let span = tracing::info_span!(target: "dekopon_gatewayd", "gateway.message");
                let _entered = span.enter();
                tracing::info!(target: "dekopon_gatewayd", "turn");
            },
        );
        provider.shutdown().expect("shutdown");
        let spans = exported.0.lock().clone();
        assert_eq!(spans.len(), 1);
        let lines = json_lines(&output);
        assert_eq!(
            lines[0]["trace_id"],
            spans[0].span_context.trace_id().to_string().as_str()
        );
        assert_eq!(
            lines[0]["span_id"],
            spans[0].span_context.span_id().to_string().as_str()
        );
    }

    #[test]
    fn trace_settings_select_ids_without_a_block_export_with_one_and_nothing_when_it_fails_to_build()
     {
        let settings = crate::ExporterSettings::new(
            "http://127.0.0.1:4318",
            crate::Transport::Http,
            "trace-test",
            "trace-test",
            "",
            std::time::Duration::from_secs(1),
        )
        .expect("valid settings");
        let selected = |settings| {
            super::Install::new(super::Console {
                format: super::ConsoleFormat::Json,
                writer: super::ConsoleWriter::Stderr,
                filter: super::ConsoleFilter::Directive("info".into()),
            })
            .with_trace_settings(settings, "trace-test", EXPORT_FILTER)
            .traces
        };

        let ids = selected(None).expect("ids without a block");
        assert_eq!(ids.spans, super::Spans::Ids);
        ids.provider.shutdown().expect("shutdown");

        assert!(
            selected(Some(&settings)).is_none(),
            "outside a runtime the exporter fails to build"
        );

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _runtime = runtime.enter();
        let exported = selected(Some(&settings)).expect("an exporter with a block");
        assert_eq!(exported.spans, super::Spans::Filtered(EXPORT_FILTER.into()));
        exported.provider.shutdown().expect("shutdown");
    }
}
