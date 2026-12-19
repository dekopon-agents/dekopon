use std::{
    collections::VecDeque,
    fs::File,
    io::{self, Write as _},
    num::NonZeroUsize,
    time::Duration,
};

use dekopon_core::spool::{CopyStatus, Receipt};
use dekopon_process::{LimitExceeded, Limits, RetainedBytes, TreeContext};

#[derive(Debug)]
pub struct Budget {
    limits: Limits,
    tree: TreeContext,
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
        Self { limits, tree }
    }

    pub(crate) const fn tree(&self) -> &TreeContext {
        &self.tree
    }

    pub(crate) fn fork(&self) -> Self {
        Self {
            limits: self.limits,
            tree: self.tree.clone(),
        }
    }

    pub fn charge_step(&mut self) -> Result<(), LimitExceeded> {
        self.tree.charge_step()?;
        self.check_deadline()
    }

    pub fn charge_value_bytes(&self, bytes: u64) -> Result<RetainedBytes, LimitExceeded> {
        self.tree.retain(bytes)
    }

    pub fn charge_entry<T>(
        &self,
        charge: Option<RetainedBytes>,
        bytes: u64,
    ) -> Result<RetainedBytes, LimitExceeded> {
        let bytes = bytes.saturating_add(size_of::<T>() as u64);
        match charge {
            Some(mut charge) => charge.grow(bytes).map(|()| charge),
            None => self.charge_value_bytes(bytes),
        }
    }

    pub fn check_deadline(&self) -> Result<(), LimitExceeded> {
        self.tree.check_deadline()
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

    #[must_use]
    pub fn value_bytes(&self) -> u64 {
        self.tree.value_bytes()
    }

    #[must_use]
    pub fn max_value_bytes(&self) -> u64 {
        self.tree.limits().max_value_bytes
    }
}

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
    whole: Option<Capture>,
}

// Raw bytes as the script wrote them, before the display cut or lossy decoding touches them.
#[derive(Debug)]
struct Capture {
    over: NonZeroUsize,
    bytes: u64,
    newlines: u64,
    open_line: bool,
    head: Vec<u8>,
    tail: Vec<u8>,
    copy: Spill,
    gap: bool,
}

// Held in memory until the output passes the spool size, so a short result never opens a file.
#[derive(Debug)]
enum Spill {
    Held,
    Spilled(SpoolCopy),
    Lost(io::ErrorKind),
}

pub(crate) const GAP: &str = "\n...\n";

fn spool_ceiling() -> usize {
    usize::try_from(dekopon_core::MAX_SPOOLED_OUTPUT_BYTES).unwrap_or(usize::MAX)
}

impl Capture {
    fn new(over: NonZeroUsize) -> Self {
        Self {
            over,
            bytes: 0,
            newlines: 0,
            open_line: false,
            head: Vec::new(),
            tail: Vec::new(),
            copy: Spill::Held,
            gap: false,
        }
    }

    fn half(&self) -> usize {
        self.over.get().saturating_sub(GAP.len()) / 2
    }

    fn push(&mut self, bytes: &[u8]) {
        let Some(&last) = bytes.last() else {
            return;
        };
        self.bytes = self.bytes.saturating_add(bytes.len() as u64);
        self.newlines = self
            .newlines
            .saturating_add(bytes.iter().filter(|byte| **byte == b'\n').count() as u64);
        self.open_line = last != b'\n';
        let keep = self.half().saturating_add(1);
        if bytes.len() >= keep {
            self.tail.clear();
            self.tail.extend_from_slice(&bytes[bytes.len() - keep..]);
        } else {
            self.tail.extend_from_slice(bytes);
            if self.tail.len() > keep.saturating_mul(2) {
                self.tail.drain(..self.tail.len() - keep);
            }
        }
        if self.gap {
            return;
        }
        let into_head = bytes
            .len()
            .min(self.over.get().saturating_sub(self.head.len()));
        let (first, rest) = bytes.split_at(into_head);
        self.head.extend_from_slice(first);
        self.copy = match std::mem::replace(&mut self.copy, Spill::Held) {
            Spill::Held if rest.is_empty() => Spill::Held,
            Spill::Held => match SpoolCopy::open(&self.head) {
                Ok(copy) => copy.append(rest),
                Err(error) => lost(&error),
            },
            Spill::Spilled(copy) => copy.append(rest),
            lost @ Spill::Lost(_) => lost,
        };
    }

    fn lines(&self) -> u64 {
        self.newlines.saturating_add(u64::from(self.open_line))
    }

    // Each end keeps whole lines when one fits, else the bytes nearest that end of the stream.
    fn preview(&self) -> String {
        let half = self.half();
        let window = &self.head[..self.head.len().min(half.saturating_add(1))];
        let first = match window.iter().rposition(|byte| *byte == b'\n') {
            Some(end) => &window[..end],
            None => &window[..window.len().min(half)],
        };
        let first = match std::str::from_utf8(first) {
            Err(error) if error.error_len().is_none() => &first[..error.valid_up_to()],
            Ok(_) | Err(_) => first,
        };
        let tail = self.tail.strip_suffix(b"\n").unwrap_or(&self.tail);
        let window = &tail[tail.len().saturating_sub(half.saturating_add(1))..];
        let mut last = match window.iter().position(|byte| *byte == b'\n') {
            Some(start) if window.len() > half => &window[start + 1..],
            Some(_) | None => &window[window.len().saturating_sub(half)..],
        };
        while let Some((byte, rest)) = last.split_first()
            && byte & 0xC0 == 0x80
        {
            last = rest;
        }
        format!("{}{GAP}{}", fitted(first, half), fitted(last, half))
    }
}

fn fitted(bytes: &[u8], budget: usize) -> String {
    let mut text = String::from_utf8_lossy(bytes).into_owned();
    text.truncate(text.floor_char_boundary(budget));
    text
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
        }
    }

    #[must_use]
    pub(crate) fn spooling(mut self, over: Option<NonZeroUsize>) -> Self {
        self.whole = over.map(Capture::new);
        self
    }

    pub(crate) fn capture(&mut self, bytes: &[u8]) {
        if let Some(whole) = &mut self.whole {
            whole.push(bytes);
        }
    }

    pub(crate) fn omitted(&mut self, bytes: u64, newlines: u64, open: bool) {
        if let Some(whole) = &mut self.whole {
            whole.bytes = whole.bytes.saturating_add(bytes);
            whole.newlines = whole.newlines.saturating_add(newlines);
            whole.open_line = open;
            whole.gap = true;
            whole.tail.clear();
            if let Spill::Held = whole.copy {
                whole.copy = match SpoolCopy::open(&whole.head) {
                    Ok(copy) => Spill::Spilled(copy),
                    Err(error) => lost(&error),
                };
            }
        }
    }

    fn held(&self) -> Option<&[u8]> {
        match &self.whole {
            Some(Capture {
                copy: Spill::Held,
                head,
                ..
            }) => Some(head),
            Some(Capture {
                copy: Spill::Spilled(_) | Spill::Lost(_),
                ..
            })
            | None => None,
        }
    }

    fn tail_line_budget(&self) -> usize {
        (self.max_lines / 2).max(1)
    }

    fn tail_byte_budget(&self) -> usize {
        (self.max_bytes / 2).max(1)
    }

    pub(crate) fn fit_job_metadata(&mut self, bytes: usize) {
        // A route can set a threshold smaller than a single result with an empty window.
        if let Some(capture) = &mut self.whole {
            if capture.bytes == 0
                && let Some(size) = NonZeroUsize::new(bytes)
            {
                capture.over = capture.over.max(size);
            }
        } else if self.head_bytes == 0 && self.pending.is_empty() {
            self.max_bytes = self.max_bytes.max(bytes);
        }
    }

    pub(crate) fn remaining_bytes(&self) -> usize {
        if let Some(whole) = &self.whole {
            return usize::try_from(whole.bytes)
                .map_or(0, |bytes| whole.over.get().saturating_sub(bytes));
        }
        self.max_bytes
            .saturating_sub(self.head_bytes)
            .saturating_sub(self.pending.len())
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
        self.capture(fragment.as_bytes());
        self.show_fragment(fragment);
    }

    pub(crate) fn show_fragment(&mut self, fragment: &str) {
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
        self.capture(b"\n");
        self.flush_pending();
    }

    fn flush_pending(&mut self) {
        let line = std::mem::take(&mut self.pending);
        if std::mem::take(&mut self.pending_truncated) && !self.truncated {
            self.begin_truncation();
        }
        self.push_line(&line);
    }

    pub fn finish(&mut self) {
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
        self.truncated && self.held().is_none()
    }

    #[must_use]
    pub fn render(&self) -> String {
        if let Some(held) = self.held() {
            return String::from_utf8_lossy(held.strip_suffix(b"\n").unwrap_or(held)).into_owned();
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
            let kept = keep(&whole);
            let (text, receipt) = whole.settle_preview(kept);
            return crate::JobOutput {
                text,
                receipt,
                truncated: true,
            };
        }
        let output = self.render();
        let (bytes, lines) = self
            .whole
            .as_ref()
            .map_or((output.len() as u64, self.total_lines as u64), |capture| {
                (capture.bytes, capture.lines())
            });
        crate::JobOutput {
            text: output,
            truncated: false,
            receipt: Receipt {
                bytes,
                lines,
                copy: CopyStatus::NotKept {
                    reason: "within the spool threshold".into(),
                },
            },
        }
    }

    pub(crate) fn take_whole(&mut self) -> Option<WholeOutput> {
        let whole = self.whole.take()?;
        let (bytes, lines, preview) = (whole.bytes, whole.lines(), whole.preview());
        let copy = match whole.copy {
            Spill::Held => {
                self.whole = Some(whole);
                return None;
            }
            Spill::Spilled(copy) => Ok(copy),
            Spill::Lost(kind) => Err(kind),
        };
        Some(WholeOutput {
            copy,
            bytes,
            lines,
            preview,
        })
    }
}

#[derive(Debug)]
pub struct WholeOutput {
    copy: Result<SpoolCopy, io::ErrorKind>,
    bytes: u64,
    lines: u64,
    preview: String,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Kept {
    Nowhere,
    Spooled { id: String },
    Failed { reason: String },
}

impl WholeOutput {
    #[must_use]
    pub fn copy(&self) -> Option<(&File, u64)> {
        self.copy.as_ref().ok().map(|copy| (&copy.file, copy.kept))
    }

    #[must_use]
    pub fn settle(self, kept: Kept, cut: String) -> (String, Receipt) {
        let (preview, receipt) = self.settle_preview(kept);
        let preview = match receipt.copy {
            CopyStatus::NotKept { .. } => cut,
            CopyStatus::Whole { .. } | CopyStatus::Prefix { .. } => preview,
        };
        (preview, receipt)
    }

    fn settle_preview(self, kept: Kept) -> (String, Receipt) {
        let copy = match (self.copy, kept) {
            (Err(kind), _) => CopyStatus::NotKept {
                reason: format!("the shell's temporary copy failed ({kind})"),
            },
            (Ok(_), Kept::Nowhere) => CopyStatus::NotKept {
                reason: "this conversation has no workspace".to_owned(),
            },
            (Ok(_), Kept::Failed { reason }) => CopyStatus::NotKept { reason },
            (Ok(copy), Kept::Spooled { id }) if copy.kept == self.bytes => CopyStatus::Whole { id },
            (Ok(copy), Kept::Spooled { id }) => CopyStatus::Prefix {
                id,
                bytes: copy.kept,
            },
        };
        (
            self.preview,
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

    fn spooling() -> OutputBuffer {
        OutputBuffer::new(&Limits::default()).spooling(Some(SPOOL_OVER))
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
    fn retained_bytes_are_shared_and_refunded_on_drop() {
        let first = Budget::start(Limits {
            max_value_bytes: 10,
            ..Limits::default()
        });
        let second = Budget::start_tree(Limits::default(), first.tree.clone());
        let retained = first.charge_value_bytes(6).expect("fits");
        assert!(matches!(
            second.charge_value_bytes(6),
            Err(LimitExceeded::ValueBytes { maximum: 10 })
        ));
        assert_eq!(second.value_bytes(), 6);
        drop(retained);
        assert_eq!(second.value_bytes(), 0);
        assert!(second.charge_value_bytes(6).is_ok());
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
        let (preview, receipt) = whole.settle(
            Kept::Spooled {
                id: "20261216T000000.000Z-call_1.txt".to_owned(),
            },
            buffer.render(),
        );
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
            let preview = buffer.take_whole().expect("spooled").preview;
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
        let (preview, receipt) = whole.settle(
            Kept::Spooled {
                id: "a.txt".to_owned(),
            },
            buffer.render(),
        );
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
        buffer.omitted(9, 1, true);
        buffer.push_fragment("last\n");
        let whole = buffer.take_whole().unwrap();
        assert_eq!(copied(&whole), b"first\n");
        let (preview, receipt) = whole.settle(
            Kept::Spooled {
                id: "example".into(),
            },
            buffer.render(),
        );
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
        buffer.omitted(4, 1, false);
        buffer.push_fragment("middle\n");
        buffer.omitted(5, 1, false);
        buffer.push_fragment("error\n");
        buffer.push_fragment("details\n");
        let whole = buffer.take_whole().unwrap();
        assert_eq!(copied(&whole), b"first\n");
        assert_eq!(whole.preview, "first\n...\nerror\ndetails");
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
            let (preview, receipt) = buffer
                .take_whole()
                .expect("spooled")
                .settle(kept, cut.clone());
            assert_eq!(preview, cut);
            assert_eq!(
                receipt.to_string(),
                format!("[incomplete: 102,000 bytes, 3,000 lines; not kept: {reason}]")
            );
        }
    }
}
