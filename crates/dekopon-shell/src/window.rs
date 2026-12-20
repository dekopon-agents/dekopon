use dekopon_core::{
    MAX_SPOOLED_OUTPUT_BYTES,
    tool_output::{Amounts, Form, Strategy, Unit},
};
use std::sync::Arc;

pub(crate) fn ceiling(limits: &Amounts) -> usize {
    let bytes = limits
        .iter()
        .filter_map(|(unit, amount)| Some(unit.byte_width()?.saturating_mul(*amount)))
        .fold(MAX_SPOOLED_OUTPUT_BYTES, u64::min);
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Counts {
    pub bytes: u64,
    pub chars: u64,
    pub newlines: u64,
    pub open: bool,
    first: u64,
    last: u64,
}

impl Counts {
    pub fn lines(&self) -> u64 {
        self.newlines + u64::from(self.open)
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.bytes += bytes.len() as u64;
        for &byte in bytes {
            self.chars += u64::from(byte & 0xc0 != 0x80);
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
        self.newlines += other.newlines;
        self.open = other.open;
    }

    pub fn bound(&self, budget: &Amounts) -> Option<Unit> {
        budget
            .iter()
            .find_map(|(&unit, &limit)| {
                let actual = match unit {
                    Unit::Chars => self.chars.max(self.bytes.div_ceil(4)),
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

    fn take<'a>(self, s: &'a str, limits: &Amounts) -> &'a str {
        if limits.is_empty() {
            return "";
        }
        let mut text = self.slice(s, ceiling(limits));
        if let Some(&chars) = limits.get(&Unit::Chars) {
            let n = usize::try_from(chars).unwrap_or(usize::MAX);
            text = match self {
                Self::Head => text.char_indices().nth(n).map_or(text, |(i, _)| &text[..i]),
                Self::Tail => text
                    .char_indices()
                    .rev()
                    .nth(n)
                    .map_or(text, |(i, c)| &text[i + c.len_utf8()..]),
            };
        }
        if let Some(&lines) = limits.get(&Unit::Lines) {
            let n = usize::try_from(lines)
                .unwrap_or(usize::MAX)
                .saturating_sub(1);
            text = match self {
                Self::Head => text
                    .match_indices('\n')
                    .nth(n)
                    .map_or(text, |(i, _)| &text[..=i]),
                Self::Tail => text
                    .strip_suffix('\n')
                    .unwrap_or(text)
                    .rmatch_indices('\n')
                    .nth(n)
                    .map_or(text, |(i, _)| &text[i + 1..]),
            };
        }
        text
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Window {
    strategy: Arc<Strategy>,
    total: Counts,
    bound: Unit,
    head: String,
    tail: String,
    long: Option<u64>,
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
        let head = Side::Head.take(&first, &strategy.keep.head);
        let tail = Side::Tail.take(&last, &strategy.keep.tail);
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
            long,
        }
    }

    pub(crate) fn render(&self, path: Option<&str>) -> String {
        self.render_at(path, self.width())
    }

    fn width(&self) -> usize {
        self.head.len().max(self.tail.len())
    }

    pub(crate) fn fit(&self, path: Option<&str>, mut fits: impl FnMut(&str) -> bool) -> String {
        let full = self.render(path);
        if fits(&full) {
            return full;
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
        self.render_at(path, low)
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

pub fn invalid_placeholder(template: &str, whole: bool, bytes_bound: bool) -> Option<&str> {
    let mut rest = template;
    while let Some((before, suffix)) = rest.split_once('{') {
        if before.contains('}') {
            return Some("}");
        }
        let Some((key, after)) = suffix.split_once('}') else {
            return Some(suffix);
        };
        match key {
            "path" if whole => {}
            "byteLimit" if bytes_bound => {}
            "bytesBound" if !bytes_bound => {}
            "bytes" | "chars" | "lines" | "tokens" | "size" | "keptSize" | "shownFirst"
            | "shownLast" | "omittedBytes" | "omittedLines" | "omittedTokens" | "lineNumber"
            | "lineBytes" | "boundBy" => {}
            _ => return Some(key),
        }
        rest = after;
    }
    rest.contains('}').then_some("}")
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
            output.push_str(&self.value(key));
            rest = after;
        }
        output.push_str(rest);
        output
    }

    fn value(&self, key: &str) -> String {
        let w = self.window;
        let total = &w.total;
        let kept = (self.head.len() + self.tail.len()) as u64;
        let omitted = total.bytes.saturating_sub(kept);
        match key {
            "bytes" => total.bytes.to_string(),
            "chars" => total.chars.to_string(),
            "lines" => total.lines().to_string(),
            "tokens" => total.bytes.div_ceil(4).to_string(),
            "size" => size(total.bytes, 1),
            "keptSize" => size(kept, 0),
            "shownFirst" if self.head.is_empty() => (total
                .lines()
                .saturating_sub(self.tail.lines().count() as u64)
                + 1)
            .to_string(),
            "shownFirst" => "1".into(),
            "shownLast" if self.tail.is_empty() => self.head.lines().count().to_string(),
            "shownLast" => total.lines().to_string(),
            "omittedBytes" => omitted.to_string(),
            "omittedTokens" => omitted.div_ceil(4).to_string(),
            "omittedLines" => total
                .lines()
                .saturating_sub((self.head.lines().count() + self.tail.lines().count()) as u64)
                .to_string(),
            "lineNumber" => self.long.unwrap_or(1).to_string(),
            "lineBytes" => size(
                if self.long == Some(1) {
                    total.first
                } else {
                    total.last
                },
                0,
            ),
            "boundBy" => w.bound.name().into(),
            "bytesBound"
                if w.bound == Unit::Bytes
                    && w.strategy
                        .budget
                        .get(&Unit::Bytes)
                        .is_some_and(|&limit| total.bytes > limit) =>
            {
                self.expand(w.strategy.text.bytes_bound.as_ref())
            }
            "byteLimit" => w
                .strategy
                .budget
                .get(&Unit::Bytes)
                .map_or_else(String::new, |n| size(*n, 0)),
            "path" => self.path.unwrap_or_default().into(),
            _ => String::new(),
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
    let shown = window.fit(None, |s| s.len() <= room);
    if shown.len() > room {
        return Side::Head.slice(&window.head, room).into();
    }
    shown
}
