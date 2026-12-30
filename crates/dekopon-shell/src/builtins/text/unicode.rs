use std::ops::Range;

use dekopon_process::LimitExceeded;
use regex_syntax::hir::{Class, ClassUnicodeRange, Hir, HirKind, Look};

use super::{EXTENDED_PATTERN_SIZE_LIMIT, classes};
use crate::limits::Budget;

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error(transparent)]
    Syntax(#[from] Box<regex_syntax::Error>),
    #[error("compiled regex exceeded size limit; shorten the pattern or reduce repetition counts")]
    Size,
    #[error("use a UTF-8 pattern without byte mode")]
    Bytes,
    #[error("use a UTF-8 literal")]
    Literal(#[from] std::str::Utf8Error),
}

#[derive(Debug, Clone, Copy)]
struct StateId(usize);

#[derive(Debug, Clone, Copy)]
enum Step {
    Char(char, StateId),
    Class(usize, StateId),
    Assert(Look, StateId),
    Save(usize, StateId),
    Split(StateId, StateId),
    Match,
}

#[derive(Debug)]
pub(crate) struct Program {
    steps: Box<[Step]>,
    classes: Box<[Box<[ClassUnicodeRange]>]>,
    start: StateId,
    groups: usize,
    word: Option<usize>,
}

struct Compiler {
    steps: Vec<Step>,
    classes: Vec<Box<[ClassUnicodeRange]>>,
    remaining: usize,
}

impl Compiler {
    fn charge(&mut self, size: usize) -> Result<(), Error> {
        self.remaining = self.remaining.checked_sub(size).ok_or(Error::Size)?;
        Ok(())
    }

    fn emit(&mut self, step: Step) -> Result<StateId, Error> {
        self.charge(size_of::<Step>())?;
        let index = self.steps.len();
        self.steps.push(step);
        Ok(StateId(index))
    }

    fn class(&mut self, ranges: &[ClassUnicodeRange]) -> Result<usize, Error> {
        if let Some(id) = self.classes.iter().position(|r| r.as_ref() == ranges) {
            return Ok(id);
        }
        self.charge(size_of_val(ranges) + size_of::<Box<[ClassUnicodeRange]>>())?;
        let id = self.classes.len();
        self.classes.push(ranges.into());
        Ok(id)
    }

    fn compile(&mut self, hir: &Hir, mut next: StateId) -> Result<StateId, Error> {
        match hir.kind() {
            HirKind::Empty => Ok(next),
            HirKind::Literal(literal) => {
                let text = str::from_utf8(&literal.0)?;
                for c in text.chars().rev() {
                    next = self.emit(Step::Char(c, next))?;
                }
                Ok(next)
            }
            HirKind::Class(class) => {
                let id = match class {
                    Class::Unicode(set) => self.class(set.ranges())?,
                    Class::Bytes(set) => {
                        self.class(set.to_unicode_class().ok_or(Error::Bytes)?.ranges())?
                    }
                };
                self.emit(Step::Class(id, next))
            }
            HirKind::Look(look) => self.emit(Step::Assert(*look, next)),
            HirKind::Capture(group) => {
                let slot = 2 * group.index as usize;
                let end = self.emit(Step::Save(slot + 1, next))?;
                let body = self.compile(&group.sub, end)?;
                self.emit(Step::Save(slot, body))
            }
            HirKind::Concat(parts) => {
                for part in parts.iter().rev() {
                    next = self.compile(part, next)?;
                }
                Ok(next)
            }
            HirKind::Alternation(parts) => {
                let Some((last, rest)) = parts.split_last() else {
                    return Ok(next);
                };
                let mut start = self.compile(last, next)?;
                for part in rest.iter().rev() {
                    let branch = self.compile(part, next)?;
                    start = self.emit(Step::Split(branch, start))?;
                }
                Ok(start)
            }
            HirKind::Repetition(rep) => {
                let split = |take, skip| {
                    if rep.greedy {
                        Step::Split(take, skip)
                    } else {
                        Step::Split(skip, take)
                    }
                };
                let mut required = rep.min;
                if let Some(max) = rep.max {
                    let end = next;
                    for _ in rep.min..max {
                        let body = self.compile(&rep.sub, next)?;
                        next = self.emit(split(body, end))?;
                    }
                } else {
                    let repeat = self.emit(Step::Match)?;
                    let body = self.compile(&rep.sub, repeat)?;
                    self.steps[repeat.0] = split(body, next);
                    next = if required > 0 {
                        required -= 1;
                        body
                    } else if rep.sub.properties().minimum_len() == Some(0) {
                        // Enter a nullable loop separately so its first empty capture can win.
                        self.emit(split(body, next))?
                    } else {
                        repeat
                    };
                }
                for _ in 0..required {
                    next = self.compile(&rep.sub, next)?;
                }
                Ok(next)
            }
        }
    }
}

impl Program {
    pub(super) fn compile(source: &str, ignore_case: bool, groups: usize) -> Result<Self, Error> {
        let hir = regex_syntax::ParserBuilder::new()
            .case_insensitive(ignore_case)
            .build()
            .parse(&classes::translate(source, ignore_case))
            .map_err(Box::new)?;
        let mut compiler = Compiler {
            steps: Vec::new(),
            classes: Vec::new(),
            remaining: EXTENDED_PATTERN_SIZE_LIMIT - size_of::<Self>(),
        };
        let word = if hir.properties().look_set().contains_word_unicode() {
            let word = regex_syntax::parse(classes::WORD).map_err(Box::new)?;
            let HirKind::Class(Class::Unicode(set)) = word.kind() else {
                return Err(Error::Bytes);
            };
            Some(compiler.class(set.ranges())?)
        } else {
            None
        };
        let end = compiler.emit(Step::Match)?;
        let start = compiler.compile(&hir, end)?;
        Ok(Self {
            steps: compiler.steps.into(),
            classes: compiler.classes.into(),
            start,
            groups,
            word,
        })
    }

    pub(super) fn captures_len(&self) -> usize {
        self.groups
    }

    fn contains(&self, id: usize, c: char) -> bool {
        let ranges = &self.classes[id];
        let index = ranges.partition_point(|range| range.end() < c);
        ranges.get(index).is_some_and(|range| range.start() <= c)
    }

    fn assertion(&self, look: Look, before: Option<char>, after: Option<char>) -> bool {
        let word = |c| self.word.is_some_and(|id| self.contains(id, c));
        let ascii = |c: char| c.is_ascii_alphanumeric() || c == '_';
        match look {
            Look::Start => before.is_none(),
            Look::End => after.is_none(),
            Look::StartLF => before.is_none_or(|c| c == '\n'),
            Look::EndLF => after.is_none_or(|c| c == '\n'),
            Look::StartCRLF => before.is_none_or(|c| c == '\n' || c == '\r' && after != Some('\n')),
            Look::EndCRLF => after.is_none_or(|c| c == '\r' || c == '\n' && before != Some('\r')),
            Look::WordUnicode => before.is_some_and(word) != after.is_some_and(word),
            Look::WordUnicodeNegate => before.is_some_and(word) == after.is_some_and(word),
            Look::WordStartUnicode => !before.is_some_and(word) && after.is_some_and(word),
            Look::WordEndUnicode => before.is_some_and(word) && !after.is_some_and(word),
            Look::WordStartHalfUnicode => !before.is_some_and(word),
            Look::WordEndHalfUnicode => !after.is_some_and(word),
            Look::WordAscii => before.is_some_and(ascii) != after.is_some_and(ascii),
            Look::WordAsciiNegate => before.is_some_and(ascii) == after.is_some_and(ascii),
            Look::WordStartAscii => !before.is_some_and(ascii) && after.is_some_and(ascii),
            Look::WordEndAscii => before.is_some_and(ascii) && !after.is_some_and(ascii),
            Look::WordStartHalfAscii => !before.is_some_and(ascii),
            Look::WordEndHalfAscii => !after.is_some_and(ascii),
        }
    }

    fn search<const N: usize>(
        &self,
        text: &str,
        from: usize,
        budget: &Budget,
    ) -> Result<Option<[usize; N]>, LimitExceeded> {
        let Some(prefix) = text.get(..from) else {
            return Ok(None);
        };
        let mut before = prefix.chars().next_back();
        let mut steps = 0u16;
        let mut seen = vec![usize::MAX; self.steps.len()];
        let mut current = Vec::new();
        let mut next = Vec::new();
        let mut found = None;
        let mut at = from;
        for after in text[from..].chars().map(Some).chain([None]) {
            let mut slots = [usize::MAX; N];
            slots[0] = at;
            let mut start = found.is_none().then_some((self.start, slots));
            // First arrival wins at each state and offset, including on empty loops.
            while let Some((mut pc, mut slots)) = current.pop().or_else(|| start.take()) {
                while seen[pc.0] != at {
                    if steps == 0 {
                        budget.check_deadline()?;
                    }
                    steps = steps.wrapping_add(1);
                    seen[pc.0] = at;
                    match self.steps[pc.0] {
                        Step::Char(c, to) => {
                            if after == Some(c) {
                                next.push((to, slots));
                            }
                            break;
                        }
                        Step::Class(id, to) => {
                            if after.is_some_and(|c| self.contains(id, c)) {
                                next.push((to, slots));
                            }
                            break;
                        }
                        Step::Assert(look, to) => {
                            if !self.assertion(look, before, after) {
                                break;
                            }
                            pc = to;
                        }
                        Step::Save(slot, to) => {
                            if let Some(value) = slots.get_mut(slot) {
                                *value = at;
                            }
                            pc = to;
                        }
                        Step::Split(first, second) => {
                            current.push((second, slots));
                            pc = first;
                        }
                        Step::Match => {
                            slots[1] = at;
                            found = Some(slots);
                            current.clear();
                            start = None;
                            break;
                        }
                    }
                }
            }
            if found.is_some() && next.is_empty() {
                break;
            }
            next.reverse();
            std::mem::swap(&mut next, &mut current);
            before = after;
            at += after.map_or(0, char::len_utf8);
        }
        Ok(found)
    }

    pub(super) fn find_at(
        &self,
        text: &str,
        from: usize,
        budget: &Budget,
    ) -> Result<Option<Range<usize>>, LimitExceeded> {
        Ok(self
            .search(text, from, budget)?
            .map(|[start, end]| start..end))
    }

    pub(super) fn captures<'a>(
        &self,
        text: &'a str,
        from: usize,
        budget: &Budget,
    ) -> Result<[&'a str; 10], LimitExceeded> {
        let slots = self.search::<20>(text, from, budget)?;
        Ok(std::array::from_fn(|i| {
            slots
                .as_ref()
                .and_then(|s| text.get(s[2 * i]..s[2 * i + 1]))
                .unwrap_or_default()
        }))
    }
}
