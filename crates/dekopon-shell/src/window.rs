use dekopon_core::{
    MAX_SPOOLED_OUTPUT_BYTES,
    tool_output::{Amounts, Form, Strategy, Unit},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(crate) fn ceiling(limits: &Amounts) -> usize {
    let bytes = limits
        .iter()
        .filter_map(|(unit, amount)| Some(unit.byte_width()?.saturating_mul(*amount)))
        .fold(MAX_SPOOLED_OUTPUT_BYTES, u64::min);
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Counts {
    pub bytes: u64,
    pub chars: u64,
    pub newlines: u64,
    pub open: bool,
    partial: [u8; 4],
    pending: usize,
    first: u64,
    last: u64,
}

impl Counts {
    pub fn lines(&self) -> u64 {
        self.newlines + u64::from(self.open)
    }

    fn count_chars(&mut self, mut bytes: &[u8]) {
        while self.pending > 0 && !bytes.is_empty() {
            self.partial[self.pending] = bytes[0];
            match std::str::from_utf8(&self.partial[..=self.pending]) {
                Ok(_) => self.pending = 0,
                Err(error) if error.error_len().is_none() => self.pending += 1,
                Err(_) => {
                    self.pending = 0;
                    break;
                }
            }
            bytes = &bytes[1..];
        }
        let mut last = &[][..];
        for chunk in bytes.utf8_chunks() {
            last = chunk.invalid();
            self.chars += chunk.valid().chars().count() as u64 + u64::from(!last.is_empty());
        }
        if std::str::from_utf8(last).is_err_and(|error| error.error_len().is_none()) {
            self.pending = last.len();
            self.partial[..self.pending].copy_from_slice(last);
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.count_chars(bytes);
        self.bytes += bytes.len() as u64;
        for &byte in bytes {
            if !self.open {
                self.last = 0;
            }
            self.open = byte != b'\n';
            if self.open {
                self.last += 1;
                if self.newlines == 0 {
                    self.first += 1;
                }
            } else {
                self.newlines += 1;
            }
        }
    }

    pub fn append(&mut self, other: Self) {
        if other.bytes == 0 {
            return;
        }
        if self.newlines == 0 {
            self.first += other.first;
        }
        self.last = if other.newlines == 0 && self.open {
            self.last + other.last
        } else {
            other.last
        };
        self.bytes += other.bytes;
        self.chars += other.chars;
        self.partial = other.partial;
        self.pending = other.pending;
        self.newlines += other.newlines;
        self.open = other.open;
    }

    pub fn bound(&self, budget: &Amounts) -> Option<Unit> {
        budget
            .iter()
            .find_map(|(&unit, &limit)| {
                let actual = match unit {
                    Unit::Chars => self.chars,
                    Unit::Bytes => self.bytes,
                    Unit::Lines => self.lines(),
                    Unit::Tokens => self.bytes.div_ceil(4),
                };
                (actual > limit).then_some(unit)
            })
            .or_else(|| (self.bytes > MAX_SPOOLED_OUTPUT_BYTES).then_some(Unit::Bytes))
    }
}

#[derive(Clone, Copy)]
enum Side {
    Head,
    Tail,
}

impl Side {
    fn slice(self, s: &str, bytes: usize) -> &str {
        match self {
            Self::Head => &s[..s.floor_char_boundary(bytes)],
            Self::Tail => &s[s.ceil_char_boundary(s.len().saturating_sub(bytes))..],
        }
    }

    fn take<'a>(self, s: &'a str, limits: &Amounts) -> (&'a str, Option<Unit>) {
        if limits.is_empty() {
            return ("", None);
        }
        let mut text = self.slice(
            s,
            usize::try_from(MAX_SPOOLED_OUTPUT_BYTES).unwrap_or(usize::MAX),
        );
        let mut bound = (text.len() < s.len()).then_some(Unit::Bytes);
        for (&unit, &amount) in limits {
            let n = usize::try_from(amount).unwrap_or(usize::MAX);
            let part = match (unit, self) {
                (Unit::Bytes, _) => self.slice(text, n),
                (Unit::Tokens, _) => self.slice(text, n.saturating_mul(4)),
                (Unit::Chars, Self::Head) => {
                    text.char_indices().nth(n).map_or(text, |(i, _)| &text[..i])
                }
                (Unit::Chars, Self::Tail) => text
                    .char_indices()
                    .rev()
                    .nth(n)
                    .map_or(text, |(i, c)| &text[i + c.len_utf8()..]),
                (Unit::Lines, Self::Head) => text
                    .match_indices('\n')
                    .nth(n.saturating_sub(1))
                    .map_or(text, |(i, _)| &text[..=i]),
                (Unit::Lines, Self::Tail) => text
                    .strip_suffix('\n')
                    .unwrap_or(text)
                    .rmatch_indices('\n')
                    .nth(n.saturating_sub(1))
                    .map_or(text, |(i, _)| &text[i + 1..]),
            };
            if part.len() < text.len() {
                bound = Some(unit);
                text = part;
            }
        }
        (text, bound)
    }

    fn align<'a>(self, original: &'a str, text: &'a str, whole_lines: bool) -> (&'a str, bool) {
        if !whole_lines || text.is_empty() {
            return (text, false);
        }
        match self {
            Self::Head if text.ends_with('\n') || original.len() == text.len() => (text, false),
            Self::Head => text
                .rfind('\n')
                .map_or((text, true), |i| (&text[..=i], false)),
            Self::Tail
                if original[..original.len() - text.len()].ends_with('\n')
                    || original.len() == text.len() =>
            {
                (text, false)
            }
            Self::Tail => text
                .strip_suffix('\n')
                .unwrap_or(text)
                .find('\n')
                .map_or((text, true), |i| (&text[i + 1..], false)),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Window {
    strategy: Arc<Strategy>,
    total: Counts,
    bound: Unit,
    head: String,
    tail: String,
    #[serde(skip)]
    pub(crate) last_line: String,
    long: Option<u64>,
    stopped: String,
}

#[derive(Debug, thiserror::Error)]
#[error("the fixed output text exceeds the available space")]
pub struct NoRoom {
    pub minimum: String,
}

impl Window {
    pub(crate) fn new(
        strategy: Arc<Strategy>,
        total: Counts,
        bound: Unit,
        first: &[u8],
        last: &[u8],
    ) -> Self {
        let first = String::from_utf8_lossy(first);
        let last = String::from_utf8_lossy(last);
        let bound = if strategy.budget.len() > 1 {
            let (side, source) = if strategy.keep.head.is_empty() {
                (Side::Tail, &last)
            } else {
                (Side::Head, &first)
            };
            side.take(source, &strategy.budget).1.unwrap_or(bound)
        } else {
            bound
        };
        let (head, _) = Side::Head.take(&first, &strategy.keep.head);
        let (tail, _) = Side::Tail.take(&last, &strategy.keep.tail);
        let room =
            ceiling(&strategy.budget).min(usize::try_from(total.bytes).unwrap_or(usize::MAX));
        let (head, tail) = if head.len() + tail.len() > room {
            let left =
                ((room as u64 * head.len() as u64) / (head.len() + tail.len()) as u64) as usize;
            (
                Side::Head.slice(head, left),
                Side::Tail.slice(tail, room - left),
            )
        } else {
            (head, tail)
        };
        let (head, long_head) = Side::Head.align(&first, head, strategy.whole_lines);
        let (tail, long_tail) = Side::Tail.align(&last, tail, strategy.whole_lines);
        let long = if long_head {
            Some(1)
        } else if long_tail {
            Some(total.lines())
        } else {
            None
        };
        Self {
            strategy,
            total,
            bound,
            head: head.into(),
            tail: tail.into(),
            last_line: String::new(),
            long,
            stopped: String::new(),
        }
    }

    pub(crate) fn with_stopped(mut self, calls: &str) -> Self {
        self.stopped = calls.to_owned();
        self
    }

    pub(crate) fn render(&self, path: Option<&str>) -> String {
        self.render_at(path, self.width())
    }

    pub(crate) fn keeps_end(&self, end: u64) -> bool {
        end <= self.head.len() as u64
            || end > self.total.bytes.saturating_sub(self.tail.len() as u64)
    }

    pub(crate) fn check_utf8(&self, first: &[u8], last: &[u8]) -> Result<(), std::str::Utf8Error> {
        std::str::from_utf8(first.get(..self.head.len()).unwrap_or(first))?;
        let (_, tail) = last.split_at(last.len().saturating_sub(self.tail.len()));
        std::str::from_utf8(tail)?;
        Ok(())
    }

    fn width(&self) -> usize {
        self.head.len().max(self.tail.len())
    }

    pub(crate) fn fit(
        &self,
        path: Option<&str>,
        mut fits: impl FnMut(&str) -> bool,
    ) -> Result<String, NoRoom> {
        let full = self.render(path);
        if fits(&full) {
            return Ok(full);
        }
        let mut low = 0;
        let mut high = self.width();
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits(&self.render_at(path, mid)) {
                low = mid;
            } else {
                high = mid;
            }
        }
        let text = self.render_at(path, low);
        if fits(&text) {
            Ok(text)
        } else {
            Err(NoRoom { minimum: text })
        }
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        self.head.len() + self.tail.len() + self.stopped.len()
    }

    fn render_at(&self, path: Option<&str>, width: usize) -> String {
        let shrink = |side: Side, s: &str| {
            let n = (s.len() as u64 * width as u64) / self.width().max(1) as u64;
            side.slice(s, usize::try_from(n).unwrap_or(usize::MAX))
                .len()
        };
        let (head, long_head) = Side::Head.align(
            &self.head,
            &self.head[..shrink(Side::Head, &self.head)],
            self.strategy.whole_lines,
        );
        let (tail, long_tail) = Side::Tail.align(
            &self.tail,
            &self.tail[self.tail.len() - shrink(Side::Tail, &self.tail)..],
            self.strategy.whole_lines,
        );
        let long = self.long.or_else(|| {
            if long_head {
                Some(1)
            } else if long_tail {
                Some(self.total.lines())
            } else {
                None
            }
        });
        let view = View {
            window: self,
            head,
            tail,
            long,
            path,
        };
        let text = &self.strategy.text;
        let mut parts = Vec::new();
        let header = view.expand(text.header.as_ref());
        let marker = view.expand(text.elision.as_ref());
        let footer = view.expand(if long.is_some() && text.long_line.is_some() {
            text.long_line.as_ref()
        } else {
            text.footer.as_ref()
        });
        if !header.is_empty() {
            parts.push(header.as_str());
        }
        if !head.is_empty() {
            parts.push(head.strip_suffix('\n').unwrap_or(head));
        }
        if !marker.is_empty() {
            parts.push(marker.as_str());
        }
        if !tail.is_empty() {
            parts.push(tail.strip_suffix('\n').unwrap_or(tail));
        }
        if !footer.is_empty() {
            parts.push(footer.as_str());
        }
        if !self.stopped.is_empty()
            && !head.contains(&self.stopped)
            && !tail.contains(&self.stopped)
        {
            parts.push(&self.stopped);
        }
        parts.join("\n")
    }
}

struct View<'a> {
    window: &'a Window,
    head: &'a str,
    tail: &'a str,
    long: Option<u64>,
    path: Option<&'a str>,
}

fn size(n: u64, precision: usize) -> String {
    if n < 1024 {
        return format!("{n}B");
    }
    let (divisor, unit) = if n >= 1024 * 1024 {
        (1024 * 1024, "MB")
    } else {
        (1024, "KB")
    };
    format!("{:.*}{unit}", precision, n as f64 / f64::from(divisor))
}

#[derive(Debug, thiserror::Error)]
pub enum TemplateError {
    #[error("invalid placeholder {{{0}}}")]
    Placeholder(String),
    #[error("{{path}} is only available in the whole form")]
    Path,
}

enum Placeholder {
    Bytes,
    Chars,
    Lines,
    Tokens,
    Size,
    KeptSize,
    ShownFirst,
    ShownLast,
    OmittedBytes,
    OmittedLines,
    OmittedTokens,
    LineNumber,
    LineBytes,
    BoundBy,
    BytesBound,
    ByteLimit,
    Path,
}

impl Placeholder {
    fn parse(key: &str) -> Result<Self, TemplateError> {
        match key {
            "bytes" => Ok(Self::Bytes),
            "chars" => Ok(Self::Chars),
            "lines" => Ok(Self::Lines),
            "tokens" => Ok(Self::Tokens),
            "size" => Ok(Self::Size),
            "keptSize" => Ok(Self::KeptSize),
            "shownFirst" => Ok(Self::ShownFirst),
            "shownLast" => Ok(Self::ShownLast),
            "omittedBytes" => Ok(Self::OmittedBytes),
            "omittedLines" => Ok(Self::OmittedLines),
            "omittedTokens" => Ok(Self::OmittedTokens),
            "lineNumber" => Ok(Self::LineNumber),
            "lineBytes" => Ok(Self::LineBytes),
            "boundBy" => Ok(Self::BoundBy),
            "bytesBound" => Ok(Self::BytesBound),
            "byteLimit" => Ok(Self::ByteLimit),
            "path" => Ok(Self::Path),
            _ => Err(TemplateError::Placeholder(key.to_owned())),
        }
    }
}

pub fn template_width(
    template: &str,
    path: Option<usize>,
    bytes_bound: Option<usize>,
    byte_limit: Option<u64>,
) -> Result<usize, TemplateError> {
    let mut rest = template;
    let mut width = 0usize;
    while let Some((before, suffix)) = rest.split_once('{') {
        if before.contains('}') {
            return Err(TemplateError::Placeholder("}".into()));
        }
        let Some((key, after)) = suffix.split_once('}') else {
            return Err(TemplateError::Placeholder(suffix.into()));
        };
        let n = match Placeholder::parse(key)? {
            Placeholder::Path => path.ok_or(TemplateError::Path)?,
            Placeholder::ByteLimit if bytes_bound.is_none() => {
                byte_limit.map_or(0, |n| size(n, 0).len())
            }
            Placeholder::BytesBound => {
                bytes_bound.ok_or_else(|| TemplateError::Placeholder(key.into()))?
            }
            Placeholder::ByteLimit => return Err(TemplateError::Placeholder(key.into())),
            Placeholder::BoundBy => Unit::Tokens.name().len(),
            Placeholder::Size => size(u64::MAX, 1).len(),
            Placeholder::KeptSize | Placeholder::LineBytes => size(u64::MAX, 0).len(),
            Placeholder::Bytes
            | Placeholder::Chars
            | Placeholder::Lines
            | Placeholder::Tokens
            | Placeholder::ShownFirst
            | Placeholder::ShownLast
            | Placeholder::OmittedBytes
            | Placeholder::OmittedLines
            | Placeholder::OmittedTokens
            | Placeholder::LineNumber => u64::MAX.ilog10() as usize + 1,
        };
        width = width.saturating_add(before.len()).saturating_add(n);
        rest = after;
    }
    if rest.contains('}') {
        return Err(TemplateError::Placeholder("}".into()));
    }
    Ok(width.saturating_add(rest.len()))
}

impl View<'_> {
    fn expand(&self, form: Option<&Form>) -> String {
        let mut rest = match form {
            None => return String::new(),
            Some(Form::Always(s)) => s.as_str(),
            Some(Form::Conditional { whole, otherwise }) => {
                if self.path.is_some() {
                    whole
                } else {
                    otherwise
                }
            }
        };
        let mut output = String::new();
        while let Some((before, suffix)) = rest.split_once('{') {
            let Some((key, after)) = suffix.split_once('}') else {
                break;
            };
            output.push_str(before);
            match Placeholder::parse(key) {
                Ok(placeholder) => output.push_str(&self.value(placeholder)),
                Err(error) => {
                    dekopon_core::warn_event!(event: "shell_output_invalid_placeholder", class: "template", error: &error)
                }
            }
            rest = after;
        }
        output.push_str(rest);
        output
    }

    fn value(&self, key: Placeholder) -> String {
        let w = self.window;
        let total = &w.total;
        let kept = (self.head.len() + self.tail.len()) as u64;
        let omitted = total.bytes.saturating_sub(kept);
        match key {
            Placeholder::Bytes => total.bytes.to_string(),
            Placeholder::Chars => total.chars.to_string(),
            Placeholder::Lines => total.lines().to_string(),
            Placeholder::Tokens => total.bytes.div_ceil(4).to_string(),
            Placeholder::Size => size(total.bytes, 1),
            Placeholder::KeptSize => size(kept, 0),
            Placeholder::ShownFirst if self.head.is_empty() => (total
                .lines()
                .saturating_sub(self.tail.lines().count() as u64)
                + 1)
            .to_string(),
            Placeholder::ShownFirst => "1".into(),
            Placeholder::ShownLast if self.tail.is_empty() => self.head.lines().count().to_string(),
            Placeholder::ShownLast => total.lines().to_string(),
            Placeholder::OmittedBytes => omitted.to_string(),
            Placeholder::OmittedTokens => omitted.div_ceil(4).to_string(),
            Placeholder::OmittedLines => total
                .lines()
                .saturating_sub((self.head.lines().count() + self.tail.lines().count()) as u64)
                .to_string(),
            Placeholder::LineNumber => self.long.unwrap_or(1).to_string(),
            Placeholder::LineBytes => size(
                if self.long == Some(1) {
                    total.first
                } else {
                    total.last
                },
                0,
            ),
            Placeholder::BoundBy => w.bound.name().into(),
            Placeholder::BytesBound
                if w.bound == Unit::Bytes
                    && w.strategy
                        .budget
                        .get(&Unit::Bytes)
                        .is_some_and(|&limit| total.bytes > limit) =>
            {
                self.expand(w.strategy.text.bytes_bound.as_ref())
            }
            Placeholder::ByteLimit => w
                .strategy
                .budget
                .get(&Unit::Bytes)
                .map_or_else(String::new, |n| size(*n, 0)),
            Placeholder::Path => self.path.unwrap_or_default().into(),
            Placeholder::BytesBound => String::new(),
        }
    }
}

pub fn context_slice(strategy: &Strategy, text: &str, room: usize) -> String {
    if text.len() <= room {
        return text.to_owned();
    }
    let mut total = Counts::default();
    total.push(text.as_bytes());
    let mut strategy = strategy.clone();
    strategy.text.header = None;
    strategy.text.footer = None;
    strategy.text.long_line = None;
    let window = Window::new(
        Arc::new(strategy),
        total,
        Unit::Bytes,
        text.as_bytes(),
        text.as_bytes(),
    );
    window
        .fit(None, |s| s.len() <= room)
        .unwrap_or_else(|NoRoom { .. }| Side::Head.slice(&window.head, room).into())
}
