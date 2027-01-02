use std::{
    fs::File,
    io::{self, Write as _},
    sync::Arc,
    time::Duration,
};

use crate::job::{Channels, JobRouting};
use crate::script_process::worker::Control;
use crate::window::{Counts, Window, ceiling};
use dekopon_broker_protocol::{MAX_STDERR_BYTES, STDERR_TRUNCATION_MARKER};
use dekopon_concurrency::{Mutex, MutexGuard};
use dekopon_core::spool::{CopyStatus, Receipt};
use dekopon_core::tool_output::{Form, Keep, Strategy, Text, Unit};
use dekopon_process::{CallBudget, JobArtifacts, JobId, LimitExceeded, Limits, TreeContext};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) enum Audience {
    Model,
    Internal,
    Child,
}

#[derive(Debug)]
pub struct Budget {
    pub(crate) audience: Audience,
    pub(crate) limits: Limits,
    tree: TreeContext,
    gateway: Option<Arc<Control>>,
}

impl Budget {
    #[cfg(test)]
    #[must_use]
    pub(crate) fn start(limits: Limits) -> Self {
        Self::start_tree(
            limits,
            TreeContext::new(
                limits,
                CallBudget::new(limits.max_capability_calls),
                crate::test_threads(),
            ),
        )
    }

    #[must_use]
    pub fn start_tree(limits: Limits, tree: TreeContext) -> Self {
        Self {
            audience: Audience::Model,
            limits,
            tree,
            gateway: None,
        }
    }

    pub(crate) fn through(mut self, gateway: Arc<Control>) -> Self {
        self.gateway = Some(gateway);
        self
    }

    pub(crate) fn gateway(&self) -> Option<&Arc<Control>> {
        self.gateway.as_ref()
    }

    pub(crate) fn read_by(mut self, audience: Audience) -> Self {
        self.audience = audience;
        self
    }

    pub(crate) fn capture_limit(&self) -> Option<usize> {
        match self.audience {
            Audience::Child => Some(ChildOutput::STDOUT_LIMIT),
            Audience::Model => self.tree.tool_output.as_ref().map(|_| spool_ceiling()),
            Audience::Internal => None,
        }
    }

    pub(crate) fn output(&self) -> OutputBuffer {
        let mut output = match self.strategy() {
            Some(strategy) => OutputBuffer::styled(Arc::clone(strategy)),
            None => OutputBuffer::new(&self.limits),
        };
        output.child = match self.audience {
            Audience::Child => Some(ChildOutput::default()),
            Audience::Model | Audience::Internal => None,
        };
        if let Some(gateway) = &self.gateway {
            output.copy = Spill::Disabled;
            output.gateway = Some(Arc::clone(gateway));
        }
        output
    }

    pub(crate) fn job_output(&self, progress: JobProgress) -> OutputBuffer {
        let mut output = OutputBuffer::over(progress.0);
        if let Some(gateway) = &self.gateway {
            output.copy = Spill::Disabled;
            output.gateway = Some(Arc::clone(gateway));
        }
        output
    }

    pub(crate) fn strategy(&self) -> Option<&Arc<Strategy>> {
        match self.audience {
            Audience::Model => self.tree.tool_output.as_ref(),
            Audience::Child | Audience::Internal => None,
        }
    }

    pub(crate) const fn tree(&self) -> &TreeContext {
        &self.tree
    }

    pub(crate) fn fork(&self) -> Self {
        Self {
            audience: self.audience,
            limits: self.limits,
            tree: self.tree.clone(),
            gateway: self.gateway.clone(),
        }
    }

    pub(crate) fn for_job(&self, artifacts: JobArtifacts) -> Self {
        let mut job = self.fork().read_by(Audience::Model);
        job.tree.job_artifacts = Some(artifacts);
        job
    }

    pub fn charge_step(&mut self) -> Result<(), LimitExceeded> {
        self.tree.charge_step()?;
        self.check_deadline()
    }

    pub fn check_deadline(&self) -> Result<(), LimitExceeded> {
        self.tree.check_active()
    }

    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.tree.remaining()
    }

    pub(crate) fn run(
        &self,
        invoker: &dyn crate::CapabilityInvoker,
        call: crate::RunCall,
        streams: crate::Streams,
    ) -> Result<crate::RunResult, LimitExceeded> {
        match &self.gateway {
            Some(gateway) => gateway.run(call, streams, &self.tree),
            None => Ok(crate::run_charged(invoker, call, streams, &self.tree)),
        }
    }

    fn local_calls(&self) -> Option<&CallBudget> {
        self.gateway.is_none().then_some(self.tree.calls())
    }

    pub fn charge_capability_call(&mut self) -> Result<(), LimitExceeded> {
        self.local_calls().map_or(Ok(()), CallBudget::charge)
    }

    pub fn refund_capability_call(&mut self) {
        if let Some(calls) = self.local_calls() {
            calls.refund();
        }
    }

    #[must_use]
    pub fn capability_calls(&self) -> u32 {
        self.tree.calls().used()
    }

    #[must_use]
    pub fn steps(&self) -> u64 {
        self.tree.steps()
    }
}

const MAX_STOPPED_CALL_BYTES: usize = 1024;
pub const SUMMARY_CHARS: usize = 200;

#[derive(Debug)]
pub struct OutputBuffer {
    whole: Arc<Mutex<Capture>>,
    copy: Spill,
    channels: Channels<Capture>,
    previewed: usize,
    child: Option<ChildOutput>,
    gateway: Option<Arc<Control>>,
}

#[derive(Clone, Copy, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) enum OutputStream {
    Stdout,
    Stderr,
}

#[derive(Deserialize, Serialize)]
pub(crate) enum Printed {
    Bytes(
        OutputStream,
        #[serde(with = "crate::script_process::bytes")] Vec<u8>,
    ),
    Omitted(OutputStream, Counts),
    Preview(JobId),
    Streamed(JobId, Placement),
    ShowPreviews,
    Reserve(usize),
    Stopped(String),
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub(crate) enum Placement {
    Terminal,
    Redirected,
}

#[derive(Clone, Debug)]
pub(crate) struct WaitMarker {
    id: JobId,
    receipts: Vec<Receipt>,
    end: Option<u64>,
}

#[derive(Debug, Default)]
struct ChildOutput {
    stdout: ChildStream,
    stderr: ChildStream,
}

#[derive(Debug, Default)]
struct ChildStream {
    prefix: Vec<u8>,
    dropped: u64,
}

impl ChildOutput {
    const STDOUT_LIMIT: usize = 8 * 1024 * 1024;

    fn push(&mut self, stream: OutputStream, bytes: &[u8], omitted: u64) {
        let (target, limit) = match stream {
            OutputStream::Stdout => (&mut self.stdout, Self::STDOUT_LIMIT),
            OutputStream::Stderr => (&mut self.stderr, MAX_STDERR_BYTES),
        };
        let room = if target.dropped == 0 {
            limit - target.prefix.len()
        } else {
            0
        };
        let (keep, drop) = bytes.split_at(room.min(bytes.len()));
        target.prefix.extend_from_slice(keep);
        target.dropped = target
            .dropped
            .saturating_add(drop.len() as u64)
            .saturating_add(omitted);
    }

    fn stderr(&self) -> String {
        let mut text = String::from_utf8_lossy(&self.stderr.prefix).into_owned();
        let notice = match self.stdout.dropped {
            0 => String::new(),
            n => format!("dekopon-shell: child output truncated, dropped {n} bytes"),
        };
        let room = MAX_STDERR_BYTES - notice.len();
        let separator = !notice.is_empty() && !text.is_empty() && !text.ends_with('\n');
        if self.stderr.dropped != 0 || text.len() + usize::from(separator) > room {
            let keep = room - STDERR_TRUNCATION_MARKER.len() - usize::from(!notice.is_empty());
            text.truncate(text.floor_char_boundary(keep));
            text.push_str(STDERR_TRUNCATION_MARKER);
        }
        if !notice.is_empty() && !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        text.push_str(&notice);
        text
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct Capture {
    strategy: Arc<Strategy>,
    total: Counts,
    bound: Option<Unit>,
    reserved: usize,
    #[serde(skip)]
    previews: Vec<JobPreview>,
    #[serde(skip)]
    job_receipts: Vec<WaitMarker>,
    #[serde(skip)]
    last_line: Option<LastLine>,
    head: Arc<Vec<u8>>,
    tail: Vec<u8>,
    gap: bool,
    stopped: String,
}

#[derive(Clone, Debug, Default)]
struct LastLine(Vec<u8>);

impl LastLine {
    fn push(&mut self, previous: &Counts, bytes: &[u8]) {
        // Inline output drops one final newline before taking the last line.
        if previous.bytes != 0 && !previous.open {
            self.append(b"\n");
        }
        let text = bytes.strip_suffix(b"\n").unwrap_or(bytes);
        for part in text.split_inclusive(|&byte| byte == b'\n') {
            self.append(part);
        }
    }

    fn append(&mut self, part: &[u8]) {
        const LIMIT: usize = (SUMMARY_CHARS + 1) * 4;
        if self.0.ends_with(b"\n") {
            self.0.clear();
        }
        let keep = part.len().min(LIMIT - self.0.len());
        self.0.extend_from_slice(&part[..keep]);
        if keep < part.len() && part.ends_with(b"\n") {
            self.0.truncate(LIMIT - 1);
            self.0.push(b'\n');
        }
    }
}

#[derive(Clone, Debug)]
struct JobPreview {
    at: usize,
    id: JobId,
    result: Arc<crate::JobResult>,
}

#[derive(Debug)]
enum Spill {
    Held,
    Disabled,
    Spilled(SpoolCopy),
    Lost(io::ErrorKind),
}

impl Spill {
    fn spill(&mut self, capture: MutexGuard<'_, Capture>, bytes: &[u8], rest: &[u8]) {
        *self = match std::mem::replace(self, Self::Held) {
            Self::Held if !capture.strategy.spool => Self::Disabled,
            Self::Held => {
                let head = Arc::clone(&capture.head);
                drop(capture);
                match SpoolCopy::open(&head) {
                    Ok(copy) => copy.append(rest),
                    Err(error) => lost(&error),
                }
            }
            Self::Spilled(copy) => {
                drop(capture);
                copy.append(bytes)
            }
            other @ (Self::Lost(_) | Self::Disabled) => other,
        };
    }
}

fn spool_ceiling() -> usize {
    usize::try_from(dekopon_core::MAX_SPOOLED_OUTPUT_BYTES).unwrap_or(usize::MAX)
}

pub(crate) fn byte_strategy(bytes: usize) -> Strategy {
    let half = (bytes.saturating_sub(5) / 2).max(1) as u64;
    Strategy {
        budget: [(Unit::Bytes, bytes as u64)].into(),
        keep: Keep {
            head: [(Unit::Bytes, half)].into(),
            tail: [(Unit::Bytes, half)].into(),
        },
        whole_lines: true,
        spool: true,
        text: Text {
            elision: Some(Form::Always("...".into())),
            ..Text::default()
        },
    }
}

impl Capture {
    fn new(strategy: Arc<Strategy>) -> Self {
        Self {
            strategy,
            total: Counts::default(),
            bound: None,
            reserved: 0,
            previews: Vec::new(),
            job_receipts: Vec::new(),
            last_line: None,
            head: Arc::default(),
            tail: Vec::new(),
            gap: false,
            stopped: String::new(),
        }
    }

    fn push<'a>(&mut self, bytes: &'a [u8]) -> &'a [u8] {
        if bytes.is_empty() {
            return bytes;
        }
        let mut total = self.total;
        total.push(bytes);
        if self.bound.is_none() && total.bytes > self.reserved as u64 {
            let bound = total.bound(&self.strategy.budget);
            if bound.is_some() && !self.previews.is_empty() {
                self.expand_previews();
                return self.push(bytes);
            }
            self.bound = bound;
        }
        if let Some(line) = &mut self.last_line {
            line.push(&self.total, bytes);
        }
        self.total = total;
        if !self.strategy.keep.tail.is_empty() {
            let limits = if self.strategy.keep.head.is_empty() && self.strategy.budget.len() > 1 {
                &self.strategy.budget
            } else {
                &self.strategy.keep.tail
            };
            let keep = ceiling(limits) + 4;
            if bytes.len() >= keep {
                self.tail.clear();
                self.tail.extend_from_slice(&bytes[bytes.len() - keep..]);
            } else {
                self.tail.extend_from_slice(bytes);
                if self.tail.len() > keep * 2 {
                    self.tail.drain(..self.tail.len() - keep);
                }
            }
        }
        if self.gap {
            return bytes;
        }
        let cap = ceiling(&self.strategy.budget).max(self.reserved) + 4;
        let n = bytes.len().min(cap.saturating_sub(self.head.len()));
        Arc::make_mut(&mut self.head).extend_from_slice(&bytes[..n]);
        &bytes[n..]
    }

    fn mark(&mut self, id: JobId, output: &crate::JobOutput, placement: Placement) {
        let receipts: Vec<_> = output.saved_receipts().cloned().collect();
        if !receipts.is_empty() {
            let end = match placement {
                Placement::Terminal => Some(self.total.bytes),
                Placement::Redirected => None,
            };
            self.job_receipts.push(WaitMarker { id, receipts, end });
        }
    }

    fn preview(&mut self, id: JobId, result: Arc<crate::JobResult>) {
        let at = self.head.len();
        self.previews.push(JobPreview { at, id, result });
    }

    fn expand_previews(&mut self) {
        if let Some(expanded) = self.expanded() {
            *self = expanded;
        }
    }

    fn expanded(&self) -> Option<Self> {
        if self.previews.is_empty() || self.bound.is_some() {
            return None;
        }
        if let Some(bound) = self.total.bound(&self.strategy.budget) {
            return Some(Self {
                total: self.total,
                bound: Some(bound),
                head: Arc::clone(&self.head),
                tail: self.tail.clone(),
                last_line: self.last_line.clone(),
                job_receipts: self.job_receipts.clone(),
                stopped: self.stopped.clone(),
                ..Self::new(Arc::clone(&self.strategy))
            });
        }
        let mut total = self.total;
        let mut full = Some(total);
        let mut order = Vec::with_capacity(self.previews.len());
        for (index, preview) in self.previews.iter().enumerate() {
            let size = preview.result.output.inline_size();
            full = full.zip(size).map(|(mut sum, size)| {
                sum.append(size);
                sum
            });
            order.push((index, size));
        }
        let bound = full.and_then(|sum| sum.bound(&self.strategy.budget));
        let shared = full.is_none() || bound.is_some();
        if shared {
            order.sort_by_key(|(_, size)| {
                size.map_or(u64::MAX, |size| match bound {
                    Some(Unit::Lines) => size.lines(),
                    Some(Unit::Chars) => size.chars,
                    Some(Unit::Bytes | Unit::Tokens) | None => size.bytes,
                })
            });
        }
        let mut expanded = Self::new(Arc::clone(&self.strategy));
        expanded.job_receipts.clone_from(&self.job_receipts);
        let mut rendered = vec![(String::new(), None); order.len()];
        for (position, (index, _)) in order.into_iter().enumerate() {
            let preview = &self.previews[index];
            let output = &preview.result.output;
            let copies = if shared {
                (self.previews.len() - position) as u64
            } else {
                1
            };
            let fits = |text: &str| {
                let mut size = Counts::default();
                size.push(text.as_bytes());
                let mut next = total;
                next.bytes += copies * size.bytes;
                next.chars += copies * size.chars;
                next.newlines += copies * size.newlines;
                next.open |= size.open;
                next.bound(&self.strategy.budget).is_none()
            };
            let (text, shown) = match output.fit_for(Some(preview.id), fits) {
                Ok((text, _)) => (text, Some(output)),
                Err(crate::NoRoom { .. }) => {
                    let hint = format!("[see jobs --result {}]\n", preview.id);
                    (if fits(&hint) { hint } else { String::new() }, None)
                }
            };
            let open = total.open;
            total.push(text.as_bytes());
            total.open |= open;
            rendered[index] = (text, shown);
        }
        expanded.last_line = self.last_line.as_ref().map(|_| LastLine::default());
        expanded.stopped.clone_from(&self.stopped);
        let mut cursor = 0;
        for (preview, (text, shown)) in self.previews.iter().zip(rendered) {
            expanded.push(&self.head[cursor..preview.at]);
            expanded.push(text.as_bytes());
            if let Some(output) = shown {
                expanded.mark(preview.id, output, Placement::Terminal);
            }
            cursor = preview.at;
        }
        expanded.push(&self.head[cursor..]);
        Some(expanded)
    }

    fn window(&self, bound: Unit) -> Window {
        Window::new(
            Arc::clone(&self.strategy),
            self.total,
            bound,
            &self.head,
            &self.tail,
        )
        .with_stopped(&self.stopped)
    }

    fn job_view(&self, reason: &str) -> crate::JobOutput {
        let receipt = Receipt {
            bytes: self.total.bytes,
            lines: self.total.lines(),
            copy: CopyStatus::NotKept {
                reason: reason.into(),
            },
        };
        match self.bound {
            Some(bound) => crate::JobOutput::cut(self.window(bound), receipt),
            None => crate::JobOutput::inline(
                self.render(None),
                receipt,
                Some(Arc::clone(&self.strategy)),
            ),
        }
    }

    fn omit(&mut self, omitted: Counts) {
        self.total.append(omitted);
        self.bound.get_or_insert(Unit::Bytes);
        self.gap = true;
        self.tail.clear();
        if let Some(line) = &mut self.last_line {
            line.0.clear();
        }
    }

    fn render(&self, path: Option<&str>) -> String {
        match self.bound {
            None => String::from_utf8_lossy(self.head.strip_suffix(b"\n").unwrap_or(&self.head))
                .into_owned(),
            Some(bound) => self.window(bound).render(path),
        }
    }
}

pub struct AssetText(Capture);

impl io::Write for AssetText {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.push(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl AssetText {
    pub fn new(strategy: &Strategy) -> Self {
        let mut strategy = strategy.clone();
        strategy.spool = false;
        Self(Capture::new(Arc::new(strategy)))
    }

    pub fn finish(self, id: u64, readable: bool) -> Result<(String, bool), std::str::Utf8Error> {
        let capture = self.0;
        let Some(bound) = capture.bound else {
            return Ok((std::str::from_utf8(&capture.head)?.to_owned(), false));
        };
        let path = format!("chat-asset:{id}");
        let window = capture.window(bound);
        window.check_utf8(&capture.head, &capture.tail)?;
        let preview = window.render(readable.then_some(&path));
        let read = if readable {
            format!("read it with asset cat {path} | head or asset cat {path} | tail")
        } else {
            "asset cat is unavailable".to_owned()
        };
        let text = format!(
            "{preview}\n[incomplete: {} bytes, {} lines; the whole output is in {path}; {read}]",
            capture.total.bytes,
            capture.total.lines()
        );
        Ok((text, true))
    }
}

fn lost(error: &io::Error) -> Spill {
    dekopon_core::warn_event!(
        event: "shell_output_spool_lost",
        class: error.kind(),
        error: error,
        errno = error.raw_os_error()
    );
    Spill::Lost(error.kind())
}

#[derive(Debug)]
struct SpoolCopy {
    file: File,
    kept: u64,
}

impl SpoolCopy {
    fn open(head: &[u8]) -> io::Result<Self> {
        let mut file = tempfile::tempfile()?;
        let held = &head[..head.len().min(spool_ceiling())];
        file.write_all(held)?;
        Ok(Self {
            file,
            kept: held.len() as u64,
        })
    }

    fn append(mut self, bytes: &[u8]) -> Spill {
        let room = dekopon_core::MAX_SPOOLED_OUTPUT_BYTES.saturating_sub(self.kept);
        let take = bytes.len().min(usize::try_from(room).unwrap_or(usize::MAX));
        match self.file.write_all(&bytes[..take]) {
            Ok(()) => {
                self.kept = self.kept.saturating_add(take as u64);
                Spill::Spilled(self)
            }
            Err(error) => lost(&error),
        }
    }
}

#[derive(Clone, Debug)]
pub struct JobProgress(Arc<Mutex<Capture>>);

impl Default for JobProgress {
    fn default() -> Self {
        Self(shared(Capture::default()))
    }
}

fn shared(capture: Capture) -> Arc<Mutex<Capture>> {
    Arc::new(Mutex::new("shell.capture", capture))
}

#[derive(Deserialize, Serialize)]
pub struct JobPrint(Piece);

#[derive(Deserialize, Serialize)]
enum Piece {
    Bytes(#[serde(with = "crate::script_process::bytes")] Vec<u8>),
    Omitted(Counts),
}

impl JobPrint {
    pub fn bytes(bytes: Vec<u8>) -> Self {
        Self(Piece::Bytes(bytes))
    }

    pub(crate) fn omitted(counts: Counts) -> Self {
        Self(Piece::Omitted(counts))
    }
}

#[derive(Deserialize, Serialize)]
pub struct JobTranscript(Capture);

impl JobTranscript {
    pub fn push(&mut self, print: &JobPrint) {
        match &print.0 {
            Piece::Bytes(bytes) => {
                self.0.push(bytes);
            }
            Piece::Omitted(counts) => self.0.omit(*counts),
        }
    }

    pub fn output(&self, reason: &str) -> crate::JobOutput {
        self.0.job_view(reason)
    }

    pub fn capacity(&self) -> usize {
        ceiling(&self.0.strategy.budget)
    }
}

impl JobProgress {
    pub fn transcript(&self) -> JobTranscript {
        JobTranscript(Capture::new(Arc::clone(&self.0.lock().strategy)))
    }

    pub(crate) fn for_job(tree: &TreeContext, limits: &Limits) -> Self {
        let strategy = tree
            .tool_output
            .clone()
            .unwrap_or_else(|| Arc::new(byte_strategy(limits.max_output_bytes)));
        Self(shared(Capture::new(strategy)))
    }

    #[must_use]
    pub fn snapshot(&self) -> crate::JobOutput {
        let capture = self.0.lock();
        let expanded = capture.expanded();
        let capture = expanded.as_ref().unwrap_or(&capture);
        capture.job_view("job still running")
    }
}

impl OutputBuffer {
    #[must_use]
    pub fn new(limits: &Limits) -> Self {
        Self::styled(Arc::new(Strategy {
            spool: false,
            ..byte_strategy(limits.max_output_bytes)
        }))
    }

    pub(crate) fn styled(strategy: Arc<Strategy>) -> Self {
        Self::over(shared(Capture::new(strategy)))
    }

    pub(crate) fn for_job(progress: JobProgress, routing: JobRouting) -> Self {
        progress.0.lock().last_line = Some(LastLine::default());
        let mut output = Self::over(progress.0);
        output.channels = match routing {
            JobRouting::Combined => Channels::Combined,
            JobRouting::Separate => Channels::Stdout,
        };
        output
    }

    fn channel(&mut self, stream: OutputStream) -> Option<&mut Capture> {
        if let Channels::Stdout = self.channels
            && stream == OutputStream::Stderr
        {
            let stdout = self.whole.lock().clone();
            let stderr = Capture::new(Arc::clone(&stdout.strategy));
            self.channels = Channels::Separate {
                stdout: Box::new(stdout),
                stderr: Box::new(stderr),
            };
        }
        match &mut self.channels {
            Channels::Combined | Channels::Stdout => None,
            Channels::Separate { stdout, stderr } => Some(match stream {
                OutputStream::Stdout => stdout,
                OutputStream::Stderr => stderr,
            }),
        }
    }

    fn over(whole: Arc<Mutex<Capture>>) -> Self {
        Self {
            whole,
            copy: Spill::Held,
            channels: Channels::Combined,
            previewed: 0,
            child: None,
            gateway: None,
        }
    }

    pub(crate) fn into_child(self, exit_code: dekopon_process::ExitCode) -> crate::ChildOutcome {
        let child = self.child.unwrap_or_default();
        crate::ChildOutcome {
            exit_code,
            stderr: child.stderr(),
            output: child.stdout.prefix,
            dropped_bytes: child.stdout.dropped,
        }
    }

    fn relay(&self, printed: impl FnOnce() -> Printed) {
        if let Some(gateway) = &self.gateway {
            gateway.print(printed());
        }
    }

    pub(crate) fn capture(&mut self, bytes: &[u8]) {
        self.write(OutputStream::Stdout, bytes);
    }

    pub(crate) fn diagnostic(&mut self, line: &str) {
        self.write(OutputStream::Stderr, line.as_bytes());
        self.write(OutputStream::Stderr, b"\n");
    }

    pub(crate) fn write(&mut self, stream: OutputStream, bytes: &[u8]) {
        for part in crate::script_process::bytes::parts(bytes) {
            self.relay(|| Printed::Bytes(stream, part.to_vec()));
        }
        if let Some(channel) = self.channel(stream) {
            channel.push(bytes);
        }
        if let Some(child) = &mut self.child {
            child.push(stream, bytes, 0);
            return;
        }
        let mut capture = self.whole.lock();
        let rest = capture.push(bytes);
        if capture.bound.is_some() && !capture.gap {
            self.copy.spill(capture, bytes, rest);
        }
    }

    pub(crate) fn omitted(&mut self, stream: OutputStream, omitted: Counts) {
        self.relay(|| Printed::Omitted(stream, omitted));
        if let Some(child) = &mut self.child {
            child.push(stream, &[], omitted.bytes);
            return;
        }
        if omitted.bytes == 0 {
            return;
        }
        if let Some(channel) = self.channel(stream) {
            channel.omit(omitted);
        }
        let mut capture = self.whole.lock();
        capture.omit(omitted);
        self.copy.spill(capture, &[], &[]);
    }

    pub(crate) fn reserve_preview(
        &mut self,
        id: JobId,
        result: &Arc<crate::JobResult>,
    ) -> Option<usize> {
        if self.child.is_some() || self.is_truncated() || result.output.receipt.bytes == 0 {
            return None;
        }
        if self.previewed == crate::FINISHED_JOBS {
            self.show_previews();
            return None;
        }
        self.previewed += 1;
        self.push_preview(id, Arc::clone(result));
        Some(result.output.retained_bytes())
    }

    pub(crate) fn show_previews(&mut self) {
        self.relay(|| Printed::ShowPreviews);
        self.whole.lock().expand_previews();
        if let Channels::Separate { stdout, .. } = &mut self.channels {
            stdout.expand_previews();
        }
    }

    pub(crate) fn push_preview(&mut self, id: JobId, result: Arc<crate::JobResult>) {
        self.relay(|| Printed::Preview(id));
        if let Channels::Separate { stdout, .. } = &mut self.channels {
            stdout.preview(id, Arc::clone(&result));
        }
        self.whole.lock().preview(id, result);
    }

    pub(crate) fn streamed(&mut self, id: JobId, job: &crate::JobOutput, placement: Placement) {
        if job.saved_receipts().next().is_some() {
            self.relay(|| Printed::Streamed(id, placement));
            self.whole.lock().mark(id, job, placement);
        }
    }

    pub(crate) fn take_markers(&mut self) -> Vec<WaitMarker> {
        std::mem::take(&mut self.whole.lock().job_receipts)
    }

    pub(crate) fn join_markers(&mut self, markers: Vec<WaitMarker>) {
        for marker in markers {
            self.relay(|| Printed::Streamed(marker.id, Placement::Redirected));
            self.whole.lock().job_receipts.push(marker);
        }
    }

    pub(crate) fn fit_job_metadata(&mut self, bytes: usize) {
        self.relay(|| Printed::Reserve(bytes));
        let mut capture = self.whole.lock();
        if capture.total.bytes == 0 {
            capture.reserved = bytes.min(spool_ceiling());
        }
    }

    pub(crate) fn fits_job(&self, text: &str) -> bool {
        if self.child.is_some() {
            return true;
        }
        let capture = self.whole.lock();
        let mut total = capture.total;
        total.push(text.as_bytes());
        total.bound(&capture.strategy.budget).is_none()
    }

    pub fn push_fragment(&mut self, fragment: &str) {
        self.capture(fragment.as_bytes());
    }

    pub fn push_block(&mut self, block: &str) {
        self.push_fragment(block);
        self.capture(b"\n");
    }

    pub(crate) fn hold_closing(&self) {
        if let Some(gateway) = &self.gateway {
            gateway.hold_closing();
        }
    }

    pub(crate) fn push_stopped(&mut self, calls: &[String]) {
        if calls.is_empty() {
            return;
        }
        let open = match &self.child {
            Some(child) => child
                .stderr
                .prefix
                .last()
                .is_some_and(|byte| *byte != b'\n'),
            None => self.whole.lock().total.open,
        };
        if open {
            self.diagnostic("");
        }
        self.diagnostic(&calls.join("\n"));
        let stopped = calls
            .iter()
            .map(|call| clamp_line(call, MAX_STOPPED_CALL_BYTES))
            .collect::<Vec<_>>()
            .join("\n");
        self.keep_stopped(stopped);
    }

    pub(crate) fn keep_stopped(&mut self, stopped: String) {
        self.relay(|| Printed::Stopped(stopped.clone()));
        self.whole.lock().stopped = stopped;
    }

    pub fn finish(&mut self) {
        if let Channels::Separate { stdout, .. } = &mut self.channels {
            stdout.expand_previews();
        }
        let mut capture = self.whole.lock();
        capture.expand_previews();
        if capture.bound.is_some()
            && let Spill::Held = self.copy
        {
            self.copy.spill(capture, &[], &[]);
        }
    }

    #[must_use]
    pub fn is_truncated(&self) -> bool {
        self.whole.lock().bound.is_some()
    }

    #[must_use]
    pub fn render(&self) -> String {
        self.whole.lock().render(None)
    }

    pub fn settle_job(mut self, keep: impl FnOnce(&WholeOutput) -> Kept) -> crate::JobOutput {
        let whole = self.take_whole();
        let nested = self.take_job_receipts(whole.as_ref());
        let mut result = if let Some(whole) = whole {
            let kept = if whole.copy().is_some() {
                keep(&whole)
            } else {
                Kept::Nowhere
            };
            let (mut window, receipt) = whole.settle_window(kept);
            if let Some(line) = self.whole.lock().last_line.take() {
                window.last_line = String::from_utf8_lossy(&line.0).into_owned();
            }
            crate::JobOutput::cut(window, receipt)
        } else {
            self.whole.lock().job_view("within the spool threshold")
        };
        result.nested = nested;
        result.channels = match self.channels {
            Channels::Combined => Channels::Combined,
            Channels::Stdout => Channels::Stdout,
            Channels::Separate { stdout, stderr } => Channels::Separate {
                stdout: Box::new(stdout.job_view("job output is kept together")),
                stderr: Box::new(stderr.job_view("job output is kept together")),
            },
        };
        result
    }

    pub(crate) fn take_job_receipts(&mut self, whole: Option<&WholeOutput>) -> Vec<Receipt> {
        let mut seen = std::collections::HashSet::new();
        self.take_markers()
            .into_iter()
            .filter(|marker| match (marker.end, whole) {
                (Some(end), Some(whole)) => whole.window.keeps_end(end),
                _ => true,
            })
            .flat_map(|marker| marker.receipts)
            .filter(|receipt| {
                receipt
                    .spool()
                    .is_some_and(|(id, _)| seen.insert(id.to_owned()))
            })
            .collect()
    }

    pub(crate) fn take_whole(&mut self) -> Option<WholeOutput> {
        let whole = self.whole.lock();
        Some(WholeOutput {
            window: whole.window(whole.bound?),
            bytes: whole.total.bytes,
            lines: whole.total.lines(),
            copy: std::mem::replace(&mut self.copy, Spill::Held),
        })
    }
}

#[derive(Debug)]
pub struct WholeOutput {
    copy: Spill,
    bytes: u64,
    lines: u64,
    window: Window,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Kept {
    Nowhere,
    Spooled { id: String },
    Failed { reason: String },
}

pub(crate) fn path(receipt: &Receipt) -> Option<String> {
    match &receipt.copy {
        CopyStatus::Whole { id } => Some(format!("spool/{id}")),
        CopyStatus::Prefix { .. } | CopyStatus::NotKept { .. } => None,
    }
}

impl WholeOutput {
    pub(crate) fn of_copy(file: File, kept: u64) -> Self {
        Self {
            copy: Spill::Spilled(SpoolCopy { file, kept }),
            bytes: kept,
            lines: 0,
            window: Window::new(Arc::default(), Counts::default(), Unit::Bytes, &[], &[]),
        }
    }

    #[must_use]
    pub fn copy(&self) -> Option<(&File, u64)> {
        match &self.copy {
            Spill::Spilled(copy) => Some((&copy.file, copy.kept)),
            Spill::Held | Spill::Disabled | Spill::Lost(_) => None,
        }
    }

    #[must_use]
    pub fn settle(self, kept: Kept) -> (String, Receipt) {
        let (window, receipt) = self.settle_window(kept);
        (window.render(path(&receipt).as_deref()), receipt)
    }

    fn settle_window(self, kept: Kept) -> (Window, Receipt) {
        let copy = match (self.copy, kept) {
            (Spill::Disabled | Spill::Held, _) => CopyStatus::NotKept {
                reason: "this route's strategy keeps no copy".into(),
            },
            (Spill::Lost(kind), _) => CopyStatus::NotKept {
                reason: format!("the shell's temporary copy failed ({kind})"),
            },
            (Spill::Spilled(_), Kept::Nowhere) => CopyStatus::NotKept {
                reason: "this conversation has no workspace".to_owned(),
            },
            (Spill::Spilled(_), Kept::Failed { reason }) => CopyStatus::NotKept { reason },
            (Spill::Spilled(copy), Kept::Spooled { id }) if copy.kept == self.bytes => {
                CopyStatus::Whole { id }
            }
            (Spill::Spilled(copy), Kept::Spooled { id }) => CopyStatus::Prefix {
                id,
                bytes: copy.kept,
            },
        };
        (
            self.window,
            Receipt {
                bytes: self.bytes,
                lines: self.lines,
                copy,
            },
        )
    }
}

fn clamp_line(line: &str, maximum: usize) -> String {
    if line.len() <= maximum {
        return line.to_owned();
    }
    const MARKER: &str = "...";
    let mut end = maximum.saturating_sub(MARKER.len());
    while end > 0 && !line.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{MARKER}", &line[..end])
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Budget, Kept, OutputBuffer, OutputStream, WholeOutput};
    use dekopon_process::{LimitExceeded, Limits};
    use std::{io::Read as _, num::NonZeroUsize};

    const SPOOL_OVER: NonZeroUsize = NonZeroUsize::MIN.saturating_add(16 * 1024 - 1);

    #[test]
    fn asset_text_decodes_a_character_split_across_writes() {
        use std::io::Write as _;

        let mut text = super::AssetText::new(&Default::default());
        text.write_all(b"caf\xc3").unwrap();
        text.write_all(b"\xa9\n").unwrap();
        assert_eq!(text.finish(1, false).unwrap(), ("café\n".into(), false));
    }

    fn omitted(bytes: &[u8]) -> super::Counts {
        let mut counts = super::Counts::default();
        counts.push(bytes);
        counts
    }

    #[test]
    fn omitted_child_bytes_end_only_their_own_stream() {
        let mut buffer = Budget::start(Limits::default())
            .read_by(super::Audience::Child)
            .output();
        buffer.write(OutputStream::Stderr, b"warn");
        buffer.omitted(OutputStream::Stderr, omitted(b"ing"));
        buffer.write(OutputStream::Stderr, b"later");
        buffer.capture(b"out");
        buffer.omitted(OutputStream::Stdout, omitted(b"put"));
        buffer.capture(b"later");
        let child = buffer.into_child(dekopon_process::ExitCode::SUCCESS);
        assert_eq!(child.output, b"out");
        assert_eq!(
            child.stderr,
            "warn…[truncated]\ndekopon-shell: child output truncated, dropped 8 bytes"
        );
    }

    fn spooling() -> OutputBuffer {
        OutputBuffer::styled(std::sync::Arc::new(super::byte_strategy(SPOOL_OVER.get())))
    }

    fn numbered(lines: usize, width: usize) -> String {
        (0..lines)
            .map(|index| format!("{index:0width$}\n"))
            .collect()
    }

    fn copied(whole: &WholeOutput) -> Vec<u8> {
        let (file, len) = whole.copy().expect("a copy");
        let mut bytes = Vec::new();
        let mut reader = file.try_clone().unwrap();
        std::io::Seek::seek(&mut reader, std::io::SeekFrom::Start(0)).unwrap();
        reader.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes.len() as u64, len);
        bytes
    }

    #[test]
    fn step_budget_trips_at_the_configured_ceiling() {
        let mut budget = Budget::start(Limits {
            max_steps: 3,
            ..Limits::default()
        });
        assert!(budget.charge_step().is_ok());
        assert!(budget.charge_step().is_ok());
        assert!(budget.charge_step().is_ok());
        assert_eq!(
            budget.charge_step(),
            Err(LimitExceeded::Steps { maximum: 3 })
        );
    }

    #[test]
    fn capability_calls_are_counted_separately_from_steps() {
        let mut budget = Budget::start(Limits {
            max_capability_calls: 1,
            ..Limits::default()
        });
        assert!(budget.charge_capability_call().is_ok());
        assert_eq!(
            budget.charge_capability_call(),
            Err(LimitExceeded::CapabilityCalls { maximum: 1 })
        );
        assert_eq!(budget.steps(), 0);
        assert_eq!(budget.capability_calls(), 1);
    }

    #[test]
    fn two_budgets_share_one_step_allowance() {
        let mut first = Budget::start(Limits {
            max_steps: 3,
            ..Limits::default()
        });
        let mut second = Budget::start_tree(Limits::default(), first.tree.clone());
        first.charge_step().expect("first");
        second.charge_step().expect("second");
        first.charge_step().expect("third");
        assert_eq!(
            second.charge_step(),
            Err(LimitExceeded::Steps { maximum: 3 })
        );
        assert_eq!(first.steps(), second.steps());
    }

    #[test]
    fn an_expired_deadline_is_reported_immediately() {
        let budget = Budget::start(Limits {
            timeout: Duration::ZERO,
            ..Limits::default()
        });
        std::thread::sleep(Duration::from_millis(2));
        assert!(matches!(
            budget.check_deadline(),
            Err(LimitExceeded::Deadline { .. })
        ));
        assert_eq!(budget.remaining(), Duration::ZERO);
    }

    #[test]
    fn charging_a_step_re_reads_the_deadline() {
        let mut budget = Budget::start(Limits {
            max_steps: u64::MAX,
            timeout: Duration::from_millis(5),
            ..Limits::default()
        });
        assert!(budget.charge_step().is_ok());
        std::thread::sleep(Duration::from_millis(10));
        assert!(matches!(
            budget.charge_step(),
            Err(LimitExceeded::Deadline { .. })
        ));
        assert_eq!(budget.steps(), 2);
    }

    #[test]
    fn output_over_the_spool_size_is_copied_whole_and_previewed_in_the_spool_size() {
        let printed = numbered(3_000, 33);
        assert_eq!(printed.len(), 102_000);
        let mut buffer = spooling();
        buffer.push_fragment(&printed);
        buffer.finish();
        let whole = buffer.take_whole().expect("spooled");

        assert_eq!(copied(&whole), printed.as_bytes());
        let (preview, receipt) = whole.settle(Kept::Spooled {
            id: "20261216T000000.000Z-call_1.txt".to_owned(),
        });
        let text = format!("{preview}\n{receipt}");
        let (preview, incomplete) = text.rsplit_once('\n').expect("an incomplete line");
        assert!(preview.len() <= SPOOL_OVER.get(), "{}", preview.len());
        assert!(preview.starts_with(&format!("{:033}\n", 0)), "{preview}");
        assert!(preview.ends_with(&format!("{:033}", 2_999)), "{preview}");
        assert_eq!(
            incomplete,
            "[incomplete: 102,000 bytes, 3,000 lines; the whole output is in \
             spool/20261216T000000.000Z-call_1.txt; read it with fs cat \
             spool/20261216T000000.000Z-call_1.txt --lines A:B or rg -n PATTERN \
             spool/20261216T000000.000Z-call_1.txt]"
        );
    }

    #[test]
    fn output_within_the_spool_size_passes_through_and_opens_no_copy() {
        let printed = "x".repeat(4 * 1024);
        let mut buffer = spooling();
        buffer.push_block(&printed);
        buffer.finish();

        assert_eq!(buffer.render(), printed);
        assert!(buffer.take_whole().is_none());
    }

    #[test]
    fn output_without_a_style_is_cut_at_its_limit_and_opens_no_copy() {
        let limits = Limits::default();
        let mut buffer = OutputBuffer::new(&limits);
        buffer.push_fragment(&"x".repeat(limits.max_output_bytes + 1));
        buffer.finish();

        assert!(buffer.is_truncated());
        let whole = buffer.take_whole().expect("cut");
        assert!(whole.copy().is_none());
    }

    #[test]
    fn output_within_the_spool_size_passes_through_whatever_its_line_count() {
        let printed = "x\n".repeat(2_048);
        let mut buffer = spooling();
        buffer.push_fragment(&printed);
        buffer.finish();

        assert!(!buffer.is_truncated());
        assert_eq!(Some(buffer.render().as_str()), printed.strip_suffix('\n'));
        assert!(buffer.take_whole().is_none());
    }

    #[test]
    fn the_preview_keeps_both_ends_of_the_stream_even_inside_one_line() {
        let preview = |printed: &str| {
            let mut buffer = spooling();
            buffer.push_fragment(printed);
            buffer.finish();
            let preview = buffer.take_whole().expect("spooled").window.render(None);
            assert!(preview.len() <= SPOOL_OVER.get(), "{}", preview.len());
            preview
        };
        let mut long_first = format!("START{}\n", "a".repeat(200_000));
        long_first.extend((0..100).map(|index| format!("line {index}\n")));
        let shown = preview(&long_first);
        assert!(shown.starts_with("STARTaaa"), "{shown}");
        assert!(shown.ends_with("\nline 98\nline 99"), "{shown}");

        let shown = preview(&format!("FIRST{}LAST", "b".repeat(131_000)));
        assert!(shown.starts_with("FIRSTbbb"), "{shown}");
        assert!(shown.ends_with("bbbLAST"), "{shown}");
    }

    #[test]
    fn the_copy_stops_at_the_ceiling_and_the_note_says_how_much_it_holds() {
        let ceiling = usize::try_from(dekopon_core::MAX_SPOOLED_OUTPUT_BYTES).unwrap();
        let line = format!("{}\n", "y".repeat(1023));
        let mut buffer = spooling();
        for _ in 0..(ceiling / line.len() + 2) {
            buffer.push_fragment(&line);
        }
        buffer.push_fragment("the last line\n");
        buffer.finish();
        let whole = buffer.take_whole().expect("spooled");

        assert_eq!(whole.copy().expect("a copy").1, ceiling as u64);
        let (preview, receipt) = whole.settle(Kept::Spooled {
            id: "a.txt".to_owned(),
        });
        let text = format!("{preview}\n{receipt}");
        assert!(text.contains("\nthe last line\n[incomplete: "), "{text}");
        assert!(
            text.ends_with(
                "the first 16,777,216 bytes are in spool/a.txt; read them with fs cat spool/a.txt \
                 --lines A:B or rg -n PATTERN spool/a.txt]"
            ),
            "{text}"
        );
    }

    #[test]
    fn a_gap_below_the_spool_ceiling_stops_the_copy_but_not_the_counts() {
        let mut buffer = spooling();
        buffer.push_fragment("first\n");
        buffer.omitted(OutputStream::Stdout, omitted(b"lost\npart"));
        buffer.push_fragment("last\n");
        let whole = buffer.take_whole().unwrap();
        assert_eq!(copied(&whole), b"first\n");
        let (preview, receipt) = whole.settle(Kept::Spooled {
            id: "example".into(),
        });
        assert_eq!(preview, "first\n...\nlast");
        assert_eq!(receipt.bytes, 20);
        assert_eq!(receipt.lines, 3);
        assert_eq!(receipt.spool(), Some(("example", 6)));
        assert!(
            receipt
                .to_string()
                .contains("the first 6 bytes are in spool/example")
        );
    }

    #[test]
    fn the_preview_resumes_after_each_gap_but_the_copy_stops_at_the_first() {
        let mut buffer = spooling();
        buffer.push_fragment("first\n");
        buffer.omitted(OutputStream::Stdout, omitted(b"gap\n"));
        buffer.push_fragment("middle\n");
        buffer.omitted(OutputStream::Stdout, omitted(b"lost\n"));
        buffer.push_fragment("error\n");
        buffer.push_fragment("details\n");
        let whole = buffer.take_whole().unwrap();
        assert_eq!(copied(&whole), b"first\n");
        assert_eq!(whole.window.render(None), "first\n...\nerror\ndetails");
        assert_eq!((whole.bytes, whole.lines), (36, 6));
    }

    #[test]
    fn an_unkept_copy_names_the_cause_and_the_produced_size() {
        for (kept, reason) in [
            (Kept::Nowhere, "this conversation has no workspace"),
            (
                Kept::Failed {
                    reason: "full".into(),
                },
                "full",
            ),
        ] {
            let mut buffer = spooling();
            buffer.push_fragment(&numbered(3_000, 33));
            buffer.finish();
            let cut = buffer.render();
            let (preview, receipt) = buffer.take_whole().expect("spooled").settle(kept);
            assert_eq!(preview, cut);
            assert_eq!(
                receipt.to_string(),
                format!(
                    "[incomplete: 102,000 bytes, 3,000 lines; not kept: {reason}; for a read, the missing part comes back by running it again through grep, head or tail]"
                )
            );
        }
    }

    #[test]
    fn line_only_windows_obey_the_file_ceiling_even_below_the_line_budget() {
        use dekopon_core::tool_output::{Form, Keep, Strategy, Text, Unit};
        let strategy = Strategy {
            budget: [(Unit::Lines, 400)].into(),
            keep: Keep {
                head: [(Unit::Lines, 100)].into(),
                tail: [(Unit::Lines, 200)].into(),
            },
            whole_lines: true,
            spool: true,
            text: Text {
                elision: Some(Form::Always("[{omittedLines} lines cut]".into())),
                ..Text::default()
            },
        };
        let mut output = OutputBuffer::styled(std::sync::Arc::new(strategy));
        let block = "x".repeat(64 * 1024);
        for _ in 0..320 {
            output.push_fragment(&block);
        }
        output.push_fragment(&format!("\n{}", "y\n".repeat(299)));
        let whole = output.take_whole().unwrap();
        assert_eq!(
            whole.copy().unwrap().1,
            dekopon_core::MAX_SPOOLED_OUTPUT_BYTES
        );
        let (shown, receipt) = whole.settle(Kept::Spooled {
            id: "sample".into(),
        });
        assert_eq!(receipt.lines, 300);
        assert_eq!(receipt.bytes, 20 * 1024 * 1024 + 599);
        assert!(shown.contains("[99 lines cut]"));
        assert_eq!(shown.matches('y').count(), 200);
        assert!(shown.len() <= super::spool_ceiling() + 32);
        assert!(shown.len() > super::spool_ceiling() - 1024);
    }

    #[test]
    fn pi_labels_the_limit_reached_from_the_tail_before_notice_fitting() {
        let short = "s\n".repeat(2100);
        let long = format!("{}\n", "l".repeat(99)).repeat(900);
        for (first, last, start, suffix) in [
            (&short, &long, 2489, " (50KB limit)"),
            (&long, &short, 1001, ""),
        ] {
            let strategy = dekopon_core::tool_output::builtins().remove("pi").unwrap();
            let mut output = OutputBuffer::styled(std::sync::Arc::new(strategy));
            for part in [first, last] {
                for chunk in part.as_bytes().chunks(513) {
                    output.capture(chunk);
                }
            }
            assert!(
                output
                    .render()
                    .ends_with(&format!("[Showing lines {start}-3000 of 3000{suffix}]"))
            );
            let job = output.settle_job(|_| Kept::Nowhere);
            let (notice, _) = job.fit(|s| s.len() <= 2048).unwrap();
            assert!(notice.contains(&format!("-3000 of 3000{suffix}]")));
        }
    }

    #[test]
    fn character_budgets_count_lossy_display_across_chunks_and_keep_raw_bytes() {
        let strategy = dekopon_core::tool_output::builtins()
            .remove("claude")
            .unwrap();
        let mut output = OutputBuffer::styled(std::sync::Arc::new(strategy));
        output.capture(&[0x80; 29999]);
        for b in "🙂".as_bytes() {
            output.capture(std::slice::from_ref(b));
        }
        assert!(!output.is_truncated());
        output.capture(&[0x80]);
        let whole = output.take_whole().unwrap();
        assert_eq!(whole.copy().unwrap().1, 30004);
        let (shown, receipt) = whole.settle(Kept::Nowhere);
        assert_eq!(receipt.bytes, 30004);
        assert_eq!(shown.matches('�').count(), 2000);
    }

    #[test]
    fn cut_job_lines_match_inline_output_across_writes() {
        let run = |before: &[u8], line: &str| {
            let mut output = OutputBuffer::for_job(Default::default(), super::JobRouting::Combined);
            output.capture(before);
            for chunk in line.as_bytes().chunks(11) {
                output.capture(chunk);
            }
            output.settle_job(|_| Kept::Nowhere)
        };
        let mut before = vec![b'x'; 41_000];
        before.push(b'\n');
        for line in [
            "finished🙂",
            "finished🙂\n",
            "finished🙂\r\n",
            "done\n\n",
            "done\n\n\n",
        ] {
            let inline = run(b"", line);
            let cut = run(&before, line);
            assert_eq!(cut.last_line(), inline.last_line(), "{line:?}");
        }
        assert_eq!(run(b"", "").last_line(), None);
        let long = "🙂".repeat(12_000);
        let output = run(b"", &long);
        let prefix = output.last_line().unwrap();
        assert!(long.starts_with(prefix));
        assert_eq!(prefix.chars().count(), super::SUMMARY_CHARS + 1);
    }

    #[test]
    fn a_terminal_wait_marker_leaves_with_its_receipt_when_more_output_arrives() {
        let loud = numbered(3000, 33);
        let mut job = spooling();
        job.push_fragment(&loud);
        let job = job.settle_job(|_| Kept::Spooled {
            id: "sample".into(),
        });
        let id = dekopon_process::JobId::new(1);
        let minimum = job.fit_for(Some(id), |_| false).unwrap_err().minimum;
        for later in ["", loud.as_str()] {
            let mut output = spooling();
            output.push_fragment(&loud);
            output.push_fragment(&minimum);
            output.streamed(id, &job, super::Placement::Terminal);
            output.push_fragment(later);
            output.finish();
            let whole = output.take_whole();
            let receipts = output.take_job_receipts(whole.as_ref());
            assert_eq!(output.render().contains("spool/sample"), later.is_empty());
            assert_eq!(receipts.first(), later.is_empty().then_some(&job.receipt));
        }
    }

    #[test]
    fn job_fitting_refuses_to_return_more_than_the_destination_accepts() {
        let mut buffer = OutputBuffer::styled(Default::default());
        buffer.push_fragment(&"x".repeat(50000));
        let job = buffer.settle_job(|_| Kept::Nowhere);
        let error = job.fit(|text| text.len() < 10).unwrap_err();
        assert!(error.minimum.ends_with(&job.receipt.to_string()));
        assert!(error.minimum.starts_with("Warning: truncated output"));
        assert!(error.minimum.contains("…12500 tokens truncated…"));
    }

    #[test]
    fn a_notice_cut_alone_does_not_claim_pi_hit_its_byte_budget() {
        let strategy = dekopon_core::tool_output::builtins().remove("pi").unwrap();
        let mut buffer = OutputBuffer::styled(std::sync::Arc::new(strategy));
        buffer.push_fragment(&numbered(1000, 20));
        let job = buffer.settle_job(|_| panic!("inline result"));
        let (text, cut) = job.fit(|text| text.len() <= 16 * 1024).unwrap();
        assert!(cut && text.len() <= 16 * 1024);
        assert!(text.contains("-1000 of 1000]\n[incomplete: 21,000 bytes, 1,000 lines;"));
        assert!(!text.contains("KB limit"));
    }

    #[test]
    fn a_prefix_never_selects_whole_file_wording() {
        for strategy in dekopon_core::tool_output::builtins().into_values() {
            let mut buffer = OutputBuffer::styled(std::sync::Arc::new(strategy));
            buffer.push_fragment(&"a".repeat(70_000));
            buffer.omitted(OutputStream::Stdout, omitted(&[b'x'; 1000]));
            buffer.push_fragment("last");
            let (text, receipt) = buffer.take_whole().unwrap().settle(Kept::Spooled {
                id: "sample".into(),
            });
            assert_eq!(receipt.spool(), Some(("sample", 70_000)));
            assert_eq!(receipt.bytes, 71_004);
            assert!(
                !text.contains("sample")
                    && !text.contains("Full output")
                    && !text.contains("saved to")
            );
        }
    }

    #[test]
    fn mixed_units_count_split_utf8_and_the_first_binding_limit() {
        use dekopon_core::tool_output::{Form, Keep, Strategy, Text, Unit};
        let strategy = Strategy {
            budget: [(Unit::Bytes,12),(Unit::Chars,6),(Unit::Lines,2)].into(),
            keep: Keep {head:[(Unit::Chars,2),(Unit::Bytes,3)].into(),tail:[(Unit::Chars,1)].into()},
            whole_lines:false,spool:false,
            text: Text {elision:Some(Form::Always("{bytes}/{chars}/{lines}/{tokens}/{omittedBytes}/{omittedTokens}/{boundBy}{bytesBound}".into())),bytes_bound: Some(Form::Always("={byteLimit}".into())),..Text::default()},
        };
        for step in [1, 3, 20] {
            let mut buffer = OutputBuffer::styled(std::sync::Arc::new(strategy.clone()));
            for bytes in "éé\nx\ny🙂".as_bytes().chunks(step) {
                buffer.capture(bytes);
            }
            assert_eq!(buffer.render(), "é\n12/7/3/3/6/2/lines\n🙂");
            assert!(buffer.take_whole().unwrap().copy().is_none());
        }
    }

    #[test]
    fn a_script_keeps_the_results_of_no_more_jobs_than_the_gateway_does() {
        use dekopon_core::spool::{CopyStatus, Receipt};
        let mut buffer = spooling();
        let result = std::sync::Arc::new(crate::JobResult {
            failed_commands: Default::default(),
            subagents: Vec::new(),
            outcome: dekopon_process::JobOutcome::Succeeded,
            exit: dekopon_process::ExitCode::SUCCESS,
            output: crate::JobOutput::inline(
                "said".to_owned(),
                Receipt {
                    bytes: 5,
                    lines: 1,
                    copy: CopyStatus::NotKept {
                        reason: "inline".to_owned(),
                    },
                },
                None,
            ),
            assets: Vec::new(),
            asset_errors: Vec::new(),
        });
        let mut ids = (1..).map(dekopon_process::JobId::new);
        for id in ids.by_ref().take(crate::FINISHED_JOBS) {
            assert!(buffer.reserve_preview(id, &result).is_some());
        }
        assert_eq!(
            std::sync::Arc::strong_count(&result),
            1 + crate::FINISHED_JOBS
        );
        for id in ids.take(2) {
            assert_eq!(buffer.reserve_preview(id, &result), None);
            assert_eq!(std::sync::Arc::strong_count(&result), 1);
        }
        assert_eq!(buffer.render(), ["said"; crate::FINISHED_JOBS].join("\n"));
    }
}
