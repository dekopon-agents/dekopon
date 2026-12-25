use std::{
    collections::VecDeque,
    fs::File,
    io::{self, Write as _},
    sync::Arc,
    time::Duration,
};

use crate::script_process::worker::Control;
use crate::window::{Counts, Window, ceiling};
use dekopon_concurrency::{Mutex, MutexGuard};
use dekopon_core::spool::{CopyStatus, Receipt};
use dekopon_core::tool_output::{Form, Keep, Strategy, Text, Unit};
use dekopon_process::{JobAssets, JobId, LimitExceeded, Limits, TreeContext};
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
                dekopon_process::CallBudget::new(limits.max_capability_calls),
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
            Audience::Child => Some(ChildOutput::LIMIT),
            Audience::Model => self.tree.tool_output.as_ref().map(|_| spool_ceiling()),
            Audience::Internal => None,
        }
    }

    pub(crate) fn output(&self) -> OutputBuffer {
        let mut output = OutputBuffer::new(&self.limits);
        match self.audience {
            Audience::Child => output.child = Some(ChildOutput::default()),
            Audience::Model | Audience::Internal => {
                output = output.spooling(self.strategy().cloned())
            }
        }
        if let Some(gateway) = &self.gateway {
            output.copy = Spill::Disabled;
            output.gateway = Some(Arc::clone(gateway));
        }
        output
    }

    // The gateway shows what a job prints while it runs, so a job's process keeps none of it back.
    pub(crate) fn job_output(&self, progress: JobProgress) -> OutputBuffer {
        let mut output = OutputBuffer::for_job(&self.limits, progress);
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

    pub(crate) fn for_job(&self, assets: JobAssets) -> Self {
        let mut job = self.fork().read_by(Audience::Model);
        job.tree.job_assets = Some(assets);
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

    pub fn charge_capability_call(&mut self) -> Result<(), LimitExceeded> {
        self.tree.calls().charge()
    }

    pub fn refund_capability_call(&mut self) {
        self.tree.calls().refund();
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

#[derive(Debug)]
pub struct OutputBuffer {
    max_bytes: usize,
    max_lines: usize,
    head: Vec<String>,
    head_bytes: usize,
    tail: VecDeque<String>,
    tail_bytes: usize,
    total_lines: usize,
    truncated: bool,
    pending: String,
    pending_truncated: bool,
    whole: Option<Arc<Mutex<Capture>>>,
    copy: Spill,
    previewed: usize,
    child: Option<ChildOutput>,
    gateway: Option<Arc<Control>>,
}

// What a script's process did to its output, for the gateway to do to its own.
#[derive(Deserialize, Serialize)]
pub(crate) enum Printed {
    Bytes(#[serde(with = "crate::script_process::bytes")] Vec<u8>),
    Omitted(Counts),
    Preview(JobId),
    ShowPreviews,
    Reserve(usize),
    Stopped(String),
}

#[derive(Debug, Default)]
struct ChildOutput {
    prefix: Vec<u8>,
    dropped: u64,
}

impl ChildOutput {
    const LIMIT: usize = 8 * 1024 * 1024;

    fn push(&mut self, bytes: &[u8]) {
        let room = if self.dropped == 0 {
            Self::LIMIT - self.prefix.len()
        } else {
            0
        };
        let (keep, drop) = bytes.split_at(room.min(bytes.len()));
        self.prefix.extend_from_slice(keep);
        self.dropped = self.dropped.saturating_add(drop.len() as u64);
    }
}

// Raw bytes as the script wrote them, before the display cut or lossy decoding touches them.
#[derive(Debug, Default)]
struct Capture {
    strategy: Arc<Strategy>,
    total: Counts,
    bound: Option<Unit>,
    reserved: usize,
    previews: Vec<JobPreview>,
    head: Arc<Vec<u8>>,
    tail: Vec<u8>,
    gap: bool,
    stopped: String,
}

#[derive(Debug)]
struct JobPreview {
    at: usize,
    id: JobId,
    result: Arc<crate::JobResult>,
}

// Held in memory until the output passes the spool size, so a short result never opens a file.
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

    fn expand_previews(&mut self) {
        if let Some(expanded) = self.expanded() {
            *self = expanded;
        }
    }

    fn expanded(&self) -> Option<Self> {
        if self.previews.is_empty() || self.bound.is_some() {
            return None;
        }
        // Reserved result metadata can already exceed the budget, leaving no room for previews.
        if let Some(bound) = self.total.bound(&self.strategy.budget) {
            return Some(Self {
                total: self.total,
                bound: Some(bound),
                head: Arc::clone(&self.head),
                tail: self.tail.clone(),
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
        let mut rendered = vec![String::new(); order.len()];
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
            let text = match output.fit_for(Some(preview.id), fits) {
                Ok((text, _)) => text,
                Err(crate::NoRoom { .. }) => {
                    let hint = format!("[see jobs --result {}]\n", preview.id);
                    if fits(&hint) { hint } else { String::new() }
                }
            };
            let open = total.open;
            total.push(text.as_bytes());
            total.open |= open;
            rendered[index] = text;
        }
        let mut expanded = Self::new(Arc::clone(&self.strategy));
        expanded.stopped.clone_from(&self.stopped);
        let mut cursor = 0;
        for (preview, text) in self.previews.iter().zip(rendered) {
            expanded.push(&self.head[cursor..preview.at]);
            expanded.push(text.as_bytes());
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

    pub fn finish(self, id: u64, readable: bool) -> (String, bool) {
        let capture = self.0;
        if capture.bound.is_none() {
            return (String::from_utf8_lossy(&capture.head).into_owned(), false);
        }
        let path = format!("chat-asset:{id}");
        let preview = capture.render(readable.then_some(&path));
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
        (text, true)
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

impl JobProgress {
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
        let receipt = Receipt {
            bytes: capture.total.bytes,
            lines: capture.total.lines(),
            copy: CopyStatus::NotKept {
                reason: "job still running".into(),
            },
        };
        match capture.bound {
            Some(bound) => crate::JobOutput::cut(capture.window(bound), receipt),
            None => crate::JobOutput::inline(
                capture.render(None),
                receipt,
                Some(Arc::clone(&capture.strategy)),
            ),
        }
    }
}

impl OutputBuffer {
    #[must_use]
    pub fn new(limits: &Limits) -> Self {
        Self {
            max_bytes: limits.max_output_bytes.max(1),
            max_lines: limits.max_output_lines.max(1),
            head: Vec::new(),
            head_bytes: 0,
            tail: VecDeque::new(),
            tail_bytes: 0,
            total_lines: 0,
            truncated: false,
            pending: String::new(),
            pending_truncated: false,
            whole: None,
            copy: Spill::Held,
            previewed: 0,
            child: None,
            gateway: None,
        }
    }

    #[must_use]
    pub(crate) fn spooling(mut self, strategy: Option<Arc<Strategy>>) -> Self {
        self.whole = strategy.map(|strategy| shared(Capture::new(strategy)));
        self
    }

    pub(crate) fn into_child(self, exit_code: dekopon_process::ExitCode) -> crate::ChildOutcome {
        let child = self.child.unwrap_or_default();
        crate::ChildOutcome {
            exit_code,
            output: child.prefix,
            dropped_bytes: child.dropped,
        }
    }

    pub(crate) fn for_job(limits: &Limits, progress: JobProgress) -> Self {
        Self {
            whole: Some(progress.0),
            ..Self::new(limits)
        }
    }

    fn relay(&self, printed: impl FnOnce() -> Printed) {
        if let Some(gateway) = &self.gateway {
            gateway.print(printed());
        }
    }

    pub(crate) fn capture(&mut self, bytes: &[u8]) -> bool {
        if self.child.is_none() && self.whole.is_none() {
            return false;
        }
        self.relay_bytes(bytes);
        if let Some(child) = &mut self.child {
            child.push(bytes);
        } else if let Some(whole) = &self.whole {
            let mut capture = whole.lock();
            let rest = capture.push(bytes);
            if capture.bound.is_some() && !capture.gap {
                self.copy.spill(capture, bytes, rest);
            }
        }
        true
    }

    pub(crate) fn omitted(&mut self, omitted: Counts) {
        self.relay(|| Printed::Omitted(omitted));
        if let Some(child) = &mut self.child {
            child.dropped = child.dropped.saturating_add(omitted.bytes);
        }
        if omitted.bytes != 0
            && let Some(whole) = &self.whole
        {
            let mut capture = whole.lock();
            capture.total.append(omitted);
            capture.bound.get_or_insert(Unit::Bytes);
            capture.gap = true;
            capture.tail.clear();
            self.copy.spill(capture, &[], &[]);
        }
    }

    fn tail_line_budget(&self) -> usize {
        (self.max_lines / 2).max(1)
    }

    fn tail_byte_budget(&self) -> usize {
        (self.max_bytes / 2).max(1)
    }

    pub(crate) fn reserve_preview(
        &mut self,
        id: JobId,
        result: &Arc<crate::JobResult>,
    ) -> Option<usize> {
        if self.whole.as_ref()?.lock().bound.is_some() || result.output.receipt.bytes == 0 {
            return None;
        }
        // Each preview keeps its job's result in the gateway until the script ends.
        if self.previewed == crate::FINISHED_JOBS {
            self.show_previews();
            return None;
        }
        self.previewed += 1;
        self.push_preview(id, Arc::clone(result));
        Some(result.output.retained_bytes())
    }

    // A result printed whole is fitted to the room left, which counts only what is already shown.
    pub(crate) fn show_previews(&mut self) {
        self.relay(|| Printed::ShowPreviews);
        if let Some(whole) = &self.whole {
            whole.lock().expand_previews();
        }
    }

    pub(crate) fn push_preview(&mut self, id: JobId, result: Arc<crate::JobResult>) {
        self.relay(|| Printed::Preview(id));
        if let Some(whole) = &self.whole {
            let mut capture = whole.lock();
            let at = capture.head.len();
            capture.previews.push(JobPreview { at, id, result });
        }
    }

    pub(crate) fn fit_job_metadata(&mut self, bytes: usize) {
        self.relay(|| Printed::Reserve(bytes));
        if let Some(capture) = &mut self.whole {
            let mut capture = capture.lock();
            if capture.total.bytes == 0 {
                capture.reserved = bytes.min(spool_ceiling());
            }
        } else if self.total_lines == 0 && self.pending.is_empty() {
            self.max_bytes = self.max_bytes.max(bytes);
        }
    }

    fn job_room(&self) -> usize {
        self.max_bytes
            .saturating_sub(self.head_bytes)
            .saturating_sub(self.pending.len())
    }

    pub(crate) fn fits_job(&self, text: &str) -> bool {
        match &self.whole {
            Some(capture) => {
                let capture = capture.lock();
                let mut total = capture.total;
                total.push(text.as_bytes());
                total.bound(&capture.strategy.budget).is_none()
            }
            None => text.len() <= self.job_room(),
        }
    }

    pub fn push_line(&mut self, line: &str) {
        self.total_lines = self.total_lines.saturating_add(1);

        if !self.truncated {
            let cost = line.len().saturating_add(1);
            let fits = self.head.len() < self.max_lines
                && self.head_bytes.saturating_add(cost) <= self.max_bytes;
            if fits {
                self.head_bytes = self.head_bytes.saturating_add(cost);
                self.head.push(line.to_owned());
                return;
            }
            self.begin_truncation();
        }

        let clamped = clamp_line(line, self.tail_byte_budget().saturating_sub(1));
        self.tail_bytes = self
            .tail_bytes
            .saturating_add(clamped.len().saturating_add(1));
        self.tail.push_back(clamped);
        self.evict_tail();
    }

    pub fn push_fragment(&mut self, fragment: &str) {
        if !self.capture(fragment.as_bytes()) {
            self.show_fragment(fragment);
        }
    }

    pub(crate) fn show_fragment(&mut self, fragment: &str) {
        self.relay_bytes(fragment.as_bytes());
        for (index, part) in fragment.split('\n').enumerate() {
            if index != 0 {
                self.flush_pending();
            }
            if !self.pending_truncated {
                let room = self.max_bytes.saturating_sub(self.pending.len());
                let mut end = part.len().min(room);
                while !part.is_char_boundary(end) {
                    end -= 1;
                }
                self.pending.push_str(&part[..end]);
                if end < part.len() {
                    self.pending_truncated = true;
                }
            }
        }
    }

    pub fn push_block(&mut self, block: &str) {
        self.push_fragment(block);
        if !self.capture(b"\n") {
            self.relay_bytes(b"\n");
            self.flush_pending();
        }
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
        let open = match (&self.child, &self.whole) {
            (Some(child), _) => child.prefix.last().is_some_and(|byte| *byte != b'\n'),
            (None, Some(whole)) => whole.lock().total.open,
            (None, None) => !self.pending.is_empty(),
        };
        if open {
            self.push_block("");
        }
        self.push_block(&calls.join("\n"));
        let stopped = calls
            .iter()
            .map(|call| clamp_line(call, MAX_STOPPED_CALL_BYTES))
            .collect::<Vec<_>>()
            .join("\n");
        self.keep_stopped(stopped);
    }

    pub(crate) fn keep_stopped(&mut self, stopped: String) {
        self.relay(|| Printed::Stopped(stopped.clone()));
        if let Some(whole) = &self.whole {
            whole.lock().stopped = stopped;
        }
    }

    fn relay_bytes(&self, bytes: &[u8]) {
        for part in crate::script_process::bytes::parts(bytes) {
            self.relay(|| Printed::Bytes(part.to_vec()));
        }
    }

    fn flush_pending(&mut self) {
        let line = std::mem::take(&mut self.pending);
        if std::mem::take(&mut self.pending_truncated) && !self.truncated {
            self.begin_truncation();
        }
        self.push_line(&line);
    }

    pub fn finish(&mut self) {
        if let Some(whole) = &self.whole {
            let mut capture = whole.lock();
            capture.expand_previews();
            if capture.bound.is_some()
                && let Spill::Held = self.copy
            {
                self.copy.spill(capture, &[], &[]);
            }
        }
        if !self.pending.is_empty() || self.pending_truncated {
            self.flush_pending();
        }
    }

    fn begin_truncation(&mut self) {
        self.truncated = true;
        let head_lines = self.max_lines.saturating_sub(self.tail_line_budget());
        let head_bytes = self.max_bytes.saturating_sub(self.tail_byte_budget());
        while self.head.len() > head_lines || self.head_bytes > head_bytes {
            let Some(dropped) = self.head.pop() else {
                break;
            };
            self.head_bytes = self
                .head_bytes
                .saturating_sub(dropped.len().saturating_add(1));
        }
    }

    fn evict_tail(&mut self) {
        while self.tail.len() > 1
            && (self.tail.len() > self.tail_line_budget()
                || self.tail_bytes > self.tail_byte_budget())
        {
            let Some(dropped) = self.tail.pop_front() else {
                break;
            };
            self.tail_bytes = self
                .tail_bytes
                .saturating_sub(dropped.len().saturating_add(1));
        }
    }

    #[must_use]
    pub fn is_truncated(&self) -> bool {
        self.whole
            .as_ref()
            .map_or(self.truncated, |c| c.lock().bound.is_some())
    }

    #[must_use]
    pub fn render(&self) -> String {
        if let Some(capture) = &self.whole {
            return capture.lock().render(None);
        }
        let mut lines = Vec::with_capacity(self.head.len() + self.tail.len() + 1);
        lines.extend(self.head.iter().cloned());
        if self.truncated {
            let total = self.total_lines;
            let omitted = total - self.head.len() - self.tail.len();
            lines.push(if omitted == 0 {
                format!("... Output truncated ({total} total lines) ...")
            } else {
                format!(
                    "... Output truncated ({omitted} of {total} lines omitted). \
                     Search with | grep -n PATTERN or select lines with | sed -n 'A,Bp' ..."
                )
            });
            lines.extend(self.tail.iter().cloned());
        }
        lines.join("\n")
    }

    pub fn settle_job(mut self, keep: impl FnOnce(&WholeOutput) -> Kept) -> crate::JobOutput {
        if let Some(whole) = self.take_whole() {
            let kept = if whole.copy().is_some() {
                keep(&whole)
            } else {
                Kept::Nowhere
            };
            let (window, receipt) = whole.settle_window(kept);
            return crate::JobOutput::cut(window, receipt);
        }
        let output = self.render();
        let (bytes, lines) =
            self.whole
                .as_ref()
                .map_or((output.len() as u64, self.total_lines as u64), |capture| {
                    let capture = capture.lock();
                    (capture.total.bytes, capture.total.lines())
                });
        crate::JobOutput::inline(
            output,
            Receipt {
                bytes,
                lines,
                copy: CopyStatus::NotKept {
                    reason: "within the spool threshold".into(),
                },
            },
            self.whole.map(|c| Arc::clone(&c.lock().strategy)),
        )
    }

    pub(crate) fn take_whole(&mut self) -> Option<WholeOutput> {
        let whole = self.whole.as_ref()?.lock();
        let output = WholeOutput {
            window: whole.window(whole.bound?),
            bytes: whole.total.bytes,
            lines: whole.total.lines(),
            copy: std::mem::replace(&mut self.copy, Spill::Held),
        };
        drop(whole);
        self.whole = None;
        Some(output)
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

    use super::{Budget, Kept, OutputBuffer, WholeOutput};
    use dekopon_process::{LimitExceeded, Limits};
    use std::{io::Read as _, num::NonZeroUsize};

    const SPOOL_OVER: NonZeroUsize = NonZeroUsize::MIN.saturating_add(16 * 1024 - 1);

    fn omitted(bytes: &[u8]) -> super::Counts {
        let mut counts = super::Counts::default();
        counts.push(bytes);
        counts
    }

    fn spooling() -> OutputBuffer {
        OutputBuffer::new(&Limits::default()).spooling(Some(std::sync::Arc::new(
            super::byte_strategy(SPOOL_OVER.get()),
        )))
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
    fn fragmented_line_never_grows_pending_past_the_output_ceiling() {
        let mut buffer = OutputBuffer::new(&Limits {
            max_output_bytes: 32,
            ..Limits::default()
        });
        for _ in 0..100_000 {
            buffer.push_fragment("abcdefgh");
            assert!(buffer.pending.len() <= 32);
        }
        buffer.push_fragment("\ntail");
        buffer.finish();
        assert!(buffer.is_truncated());
        assert!(buffer.render().ends_with("tail"));
    }

    #[test]
    fn output_under_both_ceilings_is_preserved_exactly() {
        let mut buffer = OutputBuffer::new(&Limits::default());
        buffer.push_line("first");
        buffer.push_block("second\nthird");
        assert!(!buffer.is_truncated());
        assert_eq!(buffer.render(), "first\nsecond\nthird");
    }

    #[test]
    fn the_line_ceiling_keeps_head_and_tail() {
        let mut buffer = OutputBuffer::new(&Limits {
            max_output_lines: 4,
            ..Limits::default()
        });
        for index in 0..20 {
            buffer.push_line(&format!("line-{index}"));
        }
        let rendered = buffer.render();
        assert!(buffer.is_truncated());
        assert!(rendered.starts_with("line-0\nline-1\n"), "{rendered}");
        assert!(rendered.ends_with("line-18\nline-19"), "{rendered}");
        assert!(rendered.contains("16 of 20 lines omitted"), "{rendered}");
    }

    #[test]
    fn a_multibyte_character_crossing_the_byte_limit_marks_output_incomplete() {
        let mut buffer = OutputBuffer::new(&Limits {
            max_output_bytes: 10,
            ..Limits::default()
        });
        buffer.push_fragment("123456789🦀");
        buffer.finish();
        assert!(buffer.is_truncated());
    }

    #[test]
    fn one_oversized_line_cannot_bypass_the_byte_ceiling() {
        let mut buffer = OutputBuffer::new(&Limits {
            max_output_bytes: 32,
            max_output_lines: 10_000,
            ..Limits::default()
        });
        buffer.push_line(&"x".repeat(4096));
        buffer.push_line("tail");
        assert!(buffer.is_truncated());
        let rendered = buffer.render();
        assert!(rendered.contains("1 of 2 lines omitted"), "{rendered}");
        assert!(rendered.len() < 200, "{rendered}");
        assert!(rendered.ends_with("tail"));
    }

    #[test]
    fn a_large_final_line_survives_as_a_clamped_prefix() {
        let mut buffer = OutputBuffer::new(&Limits {
            max_output_bytes: 64,
            max_output_lines: 100,
            ..Limits::default()
        });
        for index in 0..10 {
            buffer.push_line(&format!("diagnostic {index}"));
        }
        buffer.push_line(&format!("{{\"result\":\"{}\"}}", "y".repeat(4096)));

        let rendered = buffer.render();
        assert!(buffer.is_truncated());
        assert!(rendered.contains("{\"result\":\"yy"), "{rendered}");
        assert!(rendered.ends_with("..."), "{rendered}");
        assert!(rendered.len() < 4 * 64, "{rendered}");
    }

    #[test]
    fn a_line_longer_than_the_whole_ceiling_still_leaves_a_prefix() {
        let mut buffer = OutputBuffer::new(&Limits {
            max_output_bytes: 32,
            max_output_lines: 10_000,
            ..Limits::default()
        });
        buffer.push_line(&format!("head {}", "z".repeat(4096)));

        let rendered = buffer.render();
        assert!(buffer.is_truncated());
        assert_eq!(
            rendered,
            "... Output truncated (1 total lines) ...\nhead zzzzzzz..."
        );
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
    fn without_a_spool_size_nothing_is_copied() {
        let mut buffer = OutputBuffer::new(&Limits::default());
        buffer.push_fragment(&numbered(3_000, 33));
        buffer.finish();

        assert!(buffer.is_truncated());
        assert!(buffer.take_whole().is_none());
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
        buffer.omitted(omitted(b"lost\npart"));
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
        buffer.omitted(omitted(b"gap\n"));
        buffer.push_fragment("middle\n");
        buffer.omitted(omitted(b"lost\n"));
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
        let mut output =
            OutputBuffer::new(&Limits::default()).spooling(Some(std::sync::Arc::new(strategy)));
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
            let mut output =
                OutputBuffer::new(&Limits::default()).spooling(Some(std::sync::Arc::new(strategy)));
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
        let mut output =
            OutputBuffer::new(&Limits::default()).spooling(Some(std::sync::Arc::new(strategy)));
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
    fn job_fitting_refuses_to_return_more_than_the_destination_accepts() {
        let mut buffer = OutputBuffer::new(&Limits::default()).spooling(Some(Default::default()));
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
        let mut buffer =
            OutputBuffer::new(&Limits::default()).spooling(Some(std::sync::Arc::new(strategy)));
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
            let mut buffer =
                OutputBuffer::new(&Limits::default()).spooling(Some(std::sync::Arc::new(strategy)));
            buffer.push_fragment(&"a".repeat(70_000));
            buffer.omitted(omitted(&[b'x'; 1000]));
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
            let mut buffer = OutputBuffer::new(&Limits::default())
                .spooling(Some(std::sync::Arc::new(strategy.clone())));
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
