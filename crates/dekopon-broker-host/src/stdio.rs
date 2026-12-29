use std::future::Future;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::time::Duration;

use dekopon_broker_protocol::Streams;
use dekopon_concurrency::Mutex;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::UnixStream;
use tokio::sync::Notify;
use tokio::time::Instant;
use wasmtime::component::Resource;

use crate::StoreState;
use crate::bindings::dekopon::stdio::streams as wit;

// Lowered before the read buffer is allocated, so a guest cannot ask the host for 4 GiB.
pub const MAX_READ_BYTES: u32 = 256 * 1024;
pub const MAX_STDERR_BYTES: usize = 64 * 1024;
pub const STDERR_TRUNCATION_MARKER: &str = "\u{2026}[truncated]";
pub const ZERO_FAILURE_STATUS_NOTE: &str =
    "provider reported failure with exit status 0; reported as status 1\n";
// Handles live in the host table, outside the guest's memory limit, so a guest may not mint them
// without bound.
const MAX_LIVE_HANDLES: u8 = 16;
const TRACE_PREFIX_BYTES: usize = 4096;

#[derive(Debug, Default)]
pub(crate) struct StreamTrace {
    pub(crate) bytes: u64,
    prefix: Vec<u8>,
    lost: bool,
}

impl StreamTrace {
    fn record(&mut self, bytes: &[u8]) {
        self.bytes = self.bytes.saturating_add(bytes.len() as u64);
        let remaining = TRACE_PREFIX_BYTES.saturating_sub(self.prefix.len());
        self.prefix
            .extend_from_slice(&bytes[..bytes.len().min(remaining)]);
    }

    pub(crate) fn complete(&self) -> Option<&[u8]> {
        (!self.lost && self.bytes == self.prefix.len() as u64).then_some(self.prefix.as_slice())
    }

    pub(crate) fn prefix(&self) -> String {
        let mut text = String::from_utf8_lossy(&self.prefix).into_owned();
        if text.len() > TRACE_PREFIX_BYTES {
            text.truncate(text.floor_char_boundary(TRACE_PREFIX_BYTES));
        }
        text
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StdioTrap {
    #[error("the provider held more than {MAX_LIVE_HANDLES} stdio handles at once")]
    TooManyHandles,
    #[error("the provider asked to read zero bytes, which would read as end of input")]
    ZeroRead,
    // A failed read is not end of input: a provider that saw one would act on a truncated stream.
    #[error("reading the provider's stdin failed: {kind}")]
    StdinReadFailed { kind: std::io::ErrorKind },
    #[error("reading the child script's output failed: {kind}")]
    ChildOutputReadFailed { kind: std::io::ErrorKind },
}

#[derive(Debug, thiserror::Error)]
pub enum StdioAdmissionError {
    #[error("a stdio descriptor is not a stream socket")]
    NotStreamSocket,
    #[error("a stdio descriptor could not be inspected or adopted")]
    Io(#[from] std::io::Error),
}

pub enum ReaderResource {
    Stdin,
    Child(u64),
}
pub struct WriterResource;

#[derive(Debug, Default)]
pub(crate) struct StdioState {
    pub(crate) stdin: Option<UnixStream>,
    stdout: Option<UnixStream>,
    stderr: String,
    stderr_truncated: bool,
    pub(crate) stdin_trace: StreamTrace,
    pub(crate) stdout_trace: StreamTrace,
    pub(crate) stderr_trace: StreamTrace,
    handles: u8,
    pub(crate) clock: WorkClock,
}

impl StdioState {
    pub(crate) fn none() -> Self {
        Self::default()
    }

    pub(crate) fn invoke(streams: Option<Streams>) -> Result<Self, StdioAdmissionError> {
        let Some(streams) = streams else {
            return Ok(Self::none());
        };
        Ok(Self {
            stdin: streams.stdin.map(admit).transpose()?,
            stdout: Some(admit(streams.stdout)?),
            ..Self::default()
        })
    }

    pub(crate) fn stderr(&self) -> &str {
        &self.stderr
    }

    pub(crate) fn take_stderr(&mut self) -> String {
        std::mem::take(&mut self.stderr)
    }

    pub(crate) fn append_stderr(&mut self, text: &str) {
        self.stderr_trace.record(text.as_bytes());
        if self.stderr_truncated {
            return;
        }
        if self.stderr.len() + text.len() <= MAX_STDERR_BYTES {
            self.stderr.push_str(text);
            return;
        }
        let keep = MAX_STDERR_BYTES - STDERR_TRUNCATION_MARKER.len();
        if self.stderr.len() > keep {
            self.stderr.truncate(self.stderr.floor_char_boundary(keep));
        } else {
            let room = keep - self.stderr.len();
            self.stderr
                .push_str(&text[..text.floor_char_boundary(room)]);
        }
        self.stderr.push_str(STDERR_TRUNCATION_MARKER);
        self.stderr_truncated = true;
    }

    pub(crate) async fn write_stdout(&mut self, bytes: &[u8]) -> Result<(), wit::WriteError> {
        let Some(stream) = self.stdout.as_mut() else {
            self.stdout_trace.lost = true;
            return Err(wit::WriteError::Closed);
        };
        let parked = self.clock.park();
        let written = stream.write_all(bytes).await;
        drop(parked);
        if written.is_err() {
            self.stdout = None;
            self.stdout_trace.lost = true;
            return Err(wit::WriteError::Closed);
        }
        self.stdout_trace.record(bytes);
        Ok(())
    }

    pub(crate) fn mint(&mut self) -> wasmtime::Result<()> {
        if self.handles >= MAX_LIVE_HANDLES {
            return Err(StdioTrap::TooManyHandles.into());
        }
        self.handles += 1;
        Ok(())
    }

    // The note is its own line and survives a full stderr, so the prefix gives way to it.
    pub(crate) fn note_zero_status(&mut self) {
        let room = MAX_STDERR_BYTES - ZERO_FAILURE_STATUS_NOTE.len() - 1;
        if self.stderr.len() > room {
            let keep = room - STDERR_TRUNCATION_MARKER.len();
            self.stderr.truncate(self.stderr.floor_char_boundary(keep));
            self.stderr.push_str(STDERR_TRUNCATION_MARKER);
        }
        if !self.stderr.is_empty() && !self.stderr.ends_with('\n') {
            self.stderr.push('\n');
            self.stderr_trace.record(b"\n");
        }
        self.stderr.push_str(ZERO_FAILURE_STATUS_NOTE);
        self.stderr_trace
            .record(ZERO_FAILURE_STATUS_NOTE.as_bytes());
    }

    pub(crate) fn release(&mut self) {
        self.handles = self.handles.saturating_sub(1);
    }

    // The peer sees end of output only once both ends are dropped here.
    pub(crate) fn close(&mut self) {
        self.stdin = None;
        self.stdout = None;
    }
}

// The gateway is a trusted peer, so this is hygiene rather than a boundary.
pub(crate) fn admit(descriptor: OwnedFd) -> Result<UnixStream, StdioAdmissionError> {
    let stat = rustix::fs::fstat(&descriptor).map_err(std::io::Error::from)?;
    if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::Socket {
        return Err(StdioAdmissionError::NotStreamSocket);
    }
    let kind = rustix::net::sockopt::socket_type(&descriptor).map_err(std::io::Error::from)?;
    if kind != rustix::net::SocketType::STREAM {
        return Err(StdioAdmissionError::NotStreamSocket);
    }
    let stream = std::os::unix::net::UnixStream::from(descriptor);
    stream.set_nonblocking(true)?;
    Ok(UnixStream::from_std(stream)?)
}

// A provider's deadline measures its own work, so time parked on a stdio peer is not charged.
#[derive(Clone, Debug, Default)]
pub(crate) struct WorkClock(Arc<WorkClockInner>);

#[derive(Debug)]
struct WorkClockInner {
    parked: Mutex<Parked>,
    changed: Notify,
}

impl Default for WorkClockInner {
    fn default() -> Self {
        Self {
            parked: Mutex::new("work.parked", Parked::default()),
            changed: Notify::new(),
        }
    }
}

#[derive(Debug, Default)]
struct Parked {
    total: Duration,
    since: Option<Instant>,
}

pub(crate) struct ParkGuard(WorkClock);

impl Drop for ParkGuard {
    fn drop(&mut self) {
        let inner = &self.0.0;
        let mut parked = inner.parked.lock();
        if let Some(since) = parked.since.take() {
            parked.total += since.elapsed();
        }
        drop(parked);
        inner.changed.notify_one();
    }
}

impl WorkClock {
    pub(crate) fn park(&self) -> ParkGuard {
        self.0.parked.lock().since = Some(Instant::now());
        self.0.changed.notify_one();
        ParkGuard(self.clone())
    }

    fn charged(&self, started: Instant) -> (Duration, bool) {
        let parked = self.0.parked.lock();
        let current = parked
            .since
            .map(|since| since.elapsed())
            .unwrap_or_default();
        (
            started.elapsed().saturating_sub(parked.total + current),
            parked.since.is_some(),
        )
    }

    pub(crate) fn remaining(&self, budget: Duration, started: Instant) -> Duration {
        budget.saturating_sub(self.charged(started).0)
    }

    // A parked guest is never timed out here; its peer closing is what releases it.
    pub(crate) async fn run<F: Future>(&self, budget: Duration, operation: F) -> Option<F::Output> {
        let started = Instant::now();
        tokio::pin!(operation);
        loop {
            let (charged, parked) = self.charged(started);
            let changed = self.0.changed.notified();
            if parked {
                tokio::select! {
                    biased;
                    output = &mut operation => return Some(output),
                    () = changed => {}
                }
                continue;
            }
            let remaining = budget.checked_sub(charged).filter(|left| !left.is_zero())?;
            tokio::select! {
                biased;
                output = &mut operation => return Some(output),
                () = changed => {}
                () = tokio::time::sleep(remaining) => {}
            }
        }
    }
}

impl ReaderResource {
    pub(crate) async fn read(
        &self,
        stdio: &mut StdioState,
        spawn: &mut crate::spawn::SpawnState,
        max: u32,
    ) -> wasmtime::Result<Vec<u8>> {
        if max == 0 {
            return Err(StdioTrap::ZeroRead.into());
        }
        let length = usize::try_from(max.min(MAX_READ_BYTES))?;
        match self {
            Self::Stdin => stdio.read_stdin(length).await,
            Self::Child(generation) => spawn.read_child(*generation, length).await,
        }
    }
}

impl StdioState {
    async fn read_stdin(&mut self, length: usize) -> wasmtime::Result<Vec<u8>> {
        let Some(stream) = self.stdin.as_mut() else {
            return Ok(Vec::new());
        };
        let mut buffer = vec![0; length];
        let read = stream.read(&mut buffer).await;
        match read {
            Ok(count) => {
                buffer.truncate(count);
                self.stdin_trace.record(&buffer);
                if count == 0 {
                    self.stdin = None;
                }
                Ok(buffer)
            }
            Err(error) => {
                self.stdin = None;
                Err(StdioTrap::StdinReadFailed { kind: error.kind() }.into())
            }
        }
    }
}

impl wit::HostReader for StoreState {
    async fn read(
        &mut self,
        resource: Resource<ReaderResource>,
        max: u32,
    ) -> wasmtime::Result<Vec<u8>> {
        let _parked = self.stdio.clock.park();
        self.table
            .get(&resource)?
            .read(&mut self.stdio, &mut self.spawn, max)
            .await
    }

    async fn drop(&mut self, resource: Resource<ReaderResource>) -> wasmtime::Result<()> {
        self.table.delete(resource)?;
        self.stdio.release();
        Ok(())
    }
}

impl wit::HostWriter for StoreState {
    async fn write(
        &mut self,
        resource: Resource<WriterResource>,
        bytes: Vec<u8>,
    ) -> wasmtime::Result<Result<(), wit::WriteError>> {
        self.table.get(&resource)?;
        Ok(self.stdio.write_stdout(&bytes).await)
    }

    async fn drop(&mut self, resource: Resource<WriterResource>) -> wasmtime::Result<()> {
        self.table.delete(resource)?;
        self.stdio.release();
        Ok(())
    }
}

impl wit::Host for StoreState {
    async fn stdin(&mut self) -> wasmtime::Result<Option<Resource<ReaderResource>>> {
        if self.stdio.stdin.is_none() {
            return Ok(None);
        }
        self.stdio.mint()?;
        Ok(Some(self.table.push(ReaderResource::Stdin)?))
    }

    async fn stdout(&mut self) -> wasmtime::Result<Resource<WriterResource>> {
        self.stdio.mint()?;
        Ok(self.table.push(WriterResource)?)
    }

    async fn write_stderr(&mut self, text: String) -> wasmtime::Result<()> {
        self.stdio.append_stderr(&text);
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::Duration;

    use wasmtime::component::Resource;

    use super::{
        MAX_STDERR_BYTES, ReaderResource, STDERR_TRUNCATION_MARKER, StdioState, StdioTrap,
        StreamTrace, WorkClock, ZERO_FAILURE_STATUS_NOTE, wit,
    };
    use crate::{
        BrokerHostLimits, BrokerHostOptions, Runtime, StoreState, clock::ClockState,
        http::HttpState, settings::SettingsState, storage::StorageState,
    };

    pub(crate) fn store() -> wasmtime::Store<StoreState> {
        let runtime =
            Runtime::new(BrokerHostLimits::default(), &BrokerHostOptions::default()).unwrap();
        let http = HttpState::describe(runtime.http_ceilings(), Duration::from_secs(5)).unwrap();
        runtime
            .store_for_provider(
                "test-provider",
                http,
                StorageState::disabled(),
                ClockState::invoke(None),
                SettingsState::describe(),
            )
            .unwrap()
    }

    /// A host end whose peer has delivered `sent` and will reset the connection when dropped.
    /// A Unix socket peer that closes reads as end of input on macOS, so a TCP reset stands in for
    /// the broken connection; the readers only call `read` on it.
    pub(crate) fn breaking_stream(sent: &[u8]) -> (tokio::net::UnixStream, std::net::TcpStream) {
        use std::io::Write as _;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let host = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut peer, _) = listener.accept().unwrap();
        rustix::net::sockopt::set_socket_linger(&peer, Some(Duration::ZERO)).unwrap();
        peer.write_all(sent).unwrap();
        host.set_nonblocking(true).unwrap();
        let host = std::os::unix::net::UnixStream::from(std::os::fd::OwnedFd::from(host));
        (tokio::net::UnixStream::from_std(host).unwrap(), peer)
    }

    pub(crate) async fn read(
        store: &mut wasmtime::Store<StoreState>,
        reader: &Resource<ReaderResource>,
    ) -> wasmtime::Result<Vec<u8>> {
        use wit::HostReader as _;
        let borrowed = Resource::new_borrow(reader.rep());
        store.data_mut().read(borrowed, 4096).await
    }

    #[tokio::test]
    async fn a_failed_stdin_read_traps_naming_stdin_and_a_clean_close_still_ends_input() {
        let mut store = store();
        let (stdin, peer) = breaking_stream(b"partial upload");
        store.data_mut().stdio.stdin = Some(stdin);
        let reader = store.data_mut().table.push(ReaderResource::Stdin).unwrap();
        assert_eq!(read(&mut store, &reader).await.unwrap(), b"partial upload");
        drop(peer);
        let error = read(&mut store, &reader)
            .await
            .expect_err("a broken stdin is not end of input");
        assert!(
            matches!(
                error.downcast_ref::<StdioTrap>(),
                Some(StdioTrap::StdinReadFailed {
                    kind: std::io::ErrorKind::ConnectionReset
                })
            ),
            "{error:?}"
        );
        // The audit record's error cause is this root cause.
        let cause = error.root_cause().to_string();
        assert_eq!(
            cause,
            "reading the provider's stdin failed: connection reset"
        );

        let (stdin, mut peer) = std::os::unix::net::UnixStream::pair().unwrap();
        stdin.set_nonblocking(true).unwrap();
        std::io::Write::write_all(&mut peer, b"whole upload").unwrap();
        peer.shutdown(std::net::Shutdown::Write).unwrap();
        store.data_mut().stdio.stdin = Some(tokio::net::UnixStream::from_std(stdin).unwrap());
        assert_eq!(read(&mut store, &reader).await.unwrap(), b"whole upload");
        assert!(read(&mut store, &reader).await.unwrap().is_empty());
        assert!(store.data().stdio.stdin.is_none());
    }

    #[test]
    fn stream_telemetry_counts_all_bytes_and_keeps_only_the_first_four_kib() {
        let mut stream = StreamTrace::default();
        stream.record(b"first");
        stream.record(&vec![b'x'; 8192]);
        assert_eq!(stream.bytes, 8197);
        assert_eq!(stream.prefix().len(), 4096);
        assert!(stream.prefix().starts_with("first"));
        stream.record(b"last");
        assert_eq!(stream.bytes, 8201);
        assert!(!stream.prefix().contains("last"));
        let mut split_utf8 = StreamTrace::default();
        split_utf8.record(&vec![b'x'; 4095]);
        split_utf8.record(&[0xc3]);
        assert!(split_utf8.prefix().len() <= 4096);
    }

    #[tokio::test]
    async fn only_a_whole_delivered_stdout_within_four_kib_is_complete() {
        let mut whole = StreamTrace::default();
        whole.record(&[b'x'; 4096]);
        assert_eq!(whole.complete().map(<[u8]>::len), Some(4096));
        whole.record(b"y");
        assert_eq!(whole.complete(), None);
        let mut closed = StdioState::none();
        assert!(closed.write_stdout(b"lost").await.is_err());
        assert_eq!(closed.stdout_trace.complete(), None);
    }

    #[test]
    fn the_zero_status_note_fits_after_a_truncated_stderr() {
        let mut state = StdioState::none();
        state.append_stderr(&"x".repeat(2 * MAX_STDERR_BYTES));
        state.note_zero_status();
        let stderr = state.take_stderr();
        assert!(stderr.len() <= MAX_STDERR_BYTES);
        assert!(stderr.ends_with(&format!(
            "{STDERR_TRUNCATION_MARKER}\n{ZERO_FAILURE_STATUS_NOTE}"
        )));
        assert_eq!(stderr.matches(STDERR_TRUNCATION_MARKER).count(), 1);
    }

    #[test]
    fn stderr_keeps_a_bounded_prefix_and_marks_the_cut_once() {
        let mut state = StdioState::none();
        state.append_stderr("first line\n");
        for _ in 0..100 {
            state.append_stderr(&"é".repeat(1000));
        }
        let stderr = state.take_stderr();
        assert!(stderr.len() <= MAX_STDERR_BYTES);
        assert!(stderr.starts_with("first line\n"));
        assert!(stderr.ends_with(STDERR_TRUNCATION_MARKER));
        assert_eq!(stderr.matches(STDERR_TRUNCATION_MARKER).count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn parked_time_is_not_charged_to_the_work_budget() {
        let clock = WorkClock::default();
        let parked_clock = clock.clone();
        let outcome = clock
            .run(Duration::from_secs(1), async move {
                let guard = parked_clock.park();
                tokio::time::sleep(Duration::from_secs(60)).await;
                drop(guard);
                tokio::time::sleep(Duration::from_millis(500)).await;
                "finished"
            })
            .await;
        assert_eq!(outcome, Some("finished"));
    }

    #[tokio::test(start_paused = true)]
    async fn unparked_work_still_times_out() {
        let clock = WorkClock::default();
        let outcome = clock
            .run(
                Duration::from_secs(1),
                tokio::time::sleep(Duration::from_secs(2)),
            )
            .await;
        assert_eq!(outcome, None);
    }
}
