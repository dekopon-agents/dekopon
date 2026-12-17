use std::{
    collections::VecDeque,
    fs::File,
    io::{self, Write as _},
    num::NonZeroUsize,
    time::Duration,
};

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
    bytes: u64,
    capture: Capture,
}

// Held in memory until the output passes the spool size, so a short result never opens a file.
#[derive(Debug)]
enum Capture {
    Off,
    Held {
        over: NonZeroUsize,
        held: Vec<u8>,
    },
    Spilled(Spill),
    Lost {
        over: NonZeroUsize,
        kind: io::ErrorKind,
    },
}

#[derive(Debug)]
struct Spill {
    over: NonZeroUsize,
    file: File,
    kept: u64,
}

impl Spill {
    fn open(over: NonZeroUsize, held: &[u8]) -> io::Result<Self> {
        let mut file = tempfile::tempfile()?;
        file.write_all(held)?;
        Ok(Self {
            over,
            file,
            kept: held.len() as u64,
        })
    }

    fn append(mut self, bytes: &[u8]) -> Capture {
        let room = dekopon_core::MAX_SPOOLED_OUTPUT_BYTES.saturating_sub(self.kept);
        let take = bytes.len().min(usize::try_from(room).unwrap_or(usize::MAX));
        match self.file.write_all(&bytes[..take]) {
            Ok(()) => {
                self.kept = self.kept.saturating_add(take as u64);
                Capture::Spilled(self)
            }
            Err(error) => lost(self.over, &error),
        }
    }
}

fn lost(over: NonZeroUsize, error: &io::Error) -> Capture {
    dekopon_core::warn_event!(
        event: "shell_output_spool_lost",
        class: error.kind(),
        error: error,
        errno = error.raw_os_error()
    );
    Capture::Lost {
        over,
        kind: error.kind(),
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
            bytes: 0,
            capture: Capture::Off,
        }
    }

    #[must_use]
    pub(crate) fn spooling(mut self, over: Option<NonZeroUsize>) -> Self {
        self.capture = over.map_or(Capture::Off, |over| Capture::Held {
            over,
            held: Vec::new(),
        });
        self
    }

    fn capture(&mut self, bytes: &[u8]) {
        self.bytes = self.bytes.saturating_add(bytes.len() as u64);
        self.capture = match std::mem::replace(&mut self.capture, Capture::Off) {
            Capture::Off => Capture::Off,
            Capture::Held { over, mut held } => {
                if held.len().saturating_add(bytes.len()) <= over.get() {
                    held.extend_from_slice(bytes);
                    Capture::Held { over, held }
                } else {
                    match Spill::open(over, &held) {
                        Ok(spill) => spill.append(bytes),
                        Err(error) => lost(over, &error),
                    }
                }
            }
            Capture::Spilled(spill) => spill.append(bytes),
            lost @ Capture::Lost { .. } => lost,
        };
    }

    fn tail_line_budget(&self) -> usize {
        (self.max_lines / 2).max(1)
    }

    fn tail_byte_budget(&self) -> usize {
        (self.max_bytes / 2).max(1)
    }

    pub(crate) fn remaining_bytes(&self) -> usize {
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
        self.truncated
    }

    #[must_use]
    pub fn render(&self) -> String {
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

    pub(crate) fn take_whole(&mut self) -> Option<WholeOutput> {
        let (over, copy) = match std::mem::replace(&mut self.capture, Capture::Off) {
            Capture::Off | Capture::Held { .. } => return None,
            Capture::Spilled(Spill { over, file, kept }) => (over, Ok(SpoolCopy { file, kept })),
            Capture::Lost { over, kind } => (over, Err(kind)),
        };
        Some(WholeOutput {
            copy,
            bytes: self.bytes,
            lines: self.total_lines as u64,
            preview: self.preview(over),
        })
    }

    fn preview(&self, over: NonZeroUsize) -> String {
        const GAP: &str = "...";
        let half = (over.get().saturating_sub(GAP.len() + 2) / 2).max(1);
        let lines = self
            .head
            .iter()
            .chain(self.tail.iter())
            .map(String::as_str)
            .collect::<Vec<_>>();
        let (first, taken) = fit_lines(lines.iter().copied(), half);
        let (mut last, _) = fit_lines(lines[taken..].iter().rev().copied(), half);
        last.reverse();
        first
            .into_iter()
            .chain(std::iter::once(GAP.to_owned()))
            .chain(last)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

fn fit_lines<'a>(lines: impl Iterator<Item = &'a str>, budget: usize) -> (Vec<String>, usize) {
    let mut kept = Vec::new();
    let mut used = 0_usize;
    for line in lines {
        let cost = line.len().saturating_add(1);
        if used.saturating_add(cost) > budget {
            if kept.is_empty() {
                kept.push(clamp_line(line, budget.saturating_sub(1)));
            }
            break;
        }
        used = used.saturating_add(cost);
        kept.push(line.to_owned());
    }
    let taken = kept.len();
    (kept, taken)
}

#[derive(Debug)]
struct SpoolCopy {
    file: File,
    kept: u64,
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
    Spooled { path: String },
    Failed { reason: String },
}

impl WholeOutput {
    #[must_use]
    pub fn copy(&self) -> Option<(&File, u64)> {
        self.copy.as_ref().ok().map(|copy| (&copy.file, copy.kept))
    }

    #[must_use]
    pub fn settle(self, kept: Kept, cut: String) -> String {
        let copy = match self.copy {
            Ok(copy) => copy,
            Err(kind) => {
                return format!(
                    "{cut}\n[the whole output could not be kept: the shell's temporary copy failed ({kind})]"
                );
            }
        };
        let path = match kept {
            Kept::Nowhere => return cut,
            Kept::Failed { reason } => {
                return format!("{cut}\n[the whole output could not be kept: {reason}]");
            }
            Kept::Spooled { path } => path,
        };
        let held = if copy.kept < self.bytes {
            format!(
                "the first {} bytes are in {path}; read them",
                grouped(copy.kept)
            )
        } else {
            format!("the whole output is in {path}; read it")
        };
        format!(
            "{}\n[incomplete: {} bytes, {} lines; {held} with fs cat {path} --lines A:B or rg -n PATTERN {path}]",
            self.preview,
            grouped(self.bytes),
            grouped(self.lines),
        )
    }
}

fn grouped(value: u64) -> String {
    let digits = value.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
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
        let cut = buffer.render();
        let whole = buffer.take_whole().expect("spooled");

        assert_eq!(copied(&whole), printed.as_bytes());
        let text = whole.settle(
            Kept::Spooled {
                path: "spool/20261216T000000.000Z-call_1.txt".to_owned(),
            },
            cut,
        );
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
        let cut = buffer.render();
        let whole = buffer.take_whole().expect("spooled");

        assert_eq!(whole.copy().expect("a copy").1, ceiling as u64);
        let text = whole.settle(
            Kept::Spooled {
                path: "spool/a.txt".to_owned(),
            },
            cut,
        );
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
    fn an_unkept_copy_leaves_todays_cut_and_a_failure_names_its_cause() {
        let render = |kept| {
            let mut buffer = spooling();
            buffer.push_fragment(&numbered(3_000, 33));
            buffer.finish();
            let cut = buffer.render();
            (
                cut.clone(),
                buffer.take_whole().expect("spooled").settle(kept, cut),
            )
        };

        let (cut, nowhere) = render(Kept::Nowhere);
        assert_eq!(nowhere, cut);
        assert!(cut.contains("Output truncated"), "{cut}");
        let (cut, failed) = render(Kept::Failed {
            reason: "the workspace is full".to_owned(),
        });
        assert_eq!(
            failed,
            format!("{cut}\n[the whole output could not be kept: the workspace is full]")
        );
    }
}
