use std::{num::NonZeroUsize, ops::Range};

use super::{ExpansionSpan, Protection, Value, quoted_text};

use crate::{
    ast::{MatchLength, Modifier, Parameter, ReplaceMode, Side, Word, WordPart},
    builtins::{CommandFailure, FatalError},
    limits::Budget,
};

#[derive(Clone, Copy)]
pub(super) enum PatternChar {
    Unquoted(char),
    Literal(char),
}

impl PatternChar {
    fn character(self) -> char {
        match self {
            Self::Unquoted(character) | Self::Literal(character) => character,
        }
    }

    fn is_unquoted(self, expected: char) -> bool {
        match self {
            Self::Unquoted(character) => character == expected,
            Self::Literal(_) => false,
        }
    }
}

pub(super) enum Token {
    Literal(char),
    Any,
    Star,
    Bracket {
        members: Box<[PatternChar]>,
        negated: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, thiserror::Error)]
pub(crate) enum UnsupportedBracket {
    #[error(
        "POSIX bracket classes are not supported. Use a range like `[a-z]` or quote the pattern for literal text"
    )]
    Class,
    #[error(
        "POSIX collating symbols are not supported. List the characters in brackets or quote the pattern for literal text"
    )]
    Collating,
    #[error(
        "POSIX equivalence classes are not supported. List the characters in brackets or quote the pattern for literal text"
    )]
    Equivalence,
}

impl From<UnsupportedBracket> for CommandFailure {
    fn from(cause: UnsupportedBracket) -> Self {
        Self::Fatal(FatalError::Unsupported(cause.to_string()))
    }
}

pub(crate) fn validate_pattern(word: &Word) -> Result<(), UnsupportedBracket> {
    let mut pattern = Vec::new();
    for part in &word.parts {
        match part {
            WordPart::Literal(text) => {
                if !pattern.is_empty() || text.contains('[') {
                    pattern.extend(text.chars().map(PatternChar::Unquoted));
                }
                continue;
            }
            WordPart::SingleQuoted(text) if text.is_empty() => continue,
            WordPart::DoubleQuoted(parts) if parts.is_empty() => continue,
            WordPart::Parameter(
                Parameter::Named {
                    modifier:
                        Modifier::Default { word, .. }
                        | Modifier::Alternate { word, .. }
                        | Modifier::Assign { word, .. },
                    ..
                }
                | Parameter::PositionalDefault { word, .. },
            ) => validate_pattern(word)?,
            WordPart::SingleQuoted(_)
            | WordPart::DoubleQuoted(_)
            | WordPart::Parameter(_)
            | WordPart::Arithmetic(_)
            | WordPart::CommandSubstitution(_)
            | WordPart::Asset(_) => {}
        }
        if !pattern.is_empty() {
            pattern.push(PatternChar::Literal(' '));
        }
    }
    if pattern.is_empty() {
        return Ok(());
    }
    read(&pattern, |_| Ok(())).map(drop)
}

pub(super) enum Pattern {
    Literal(String),
    Glob(Vec<Token>),
}

pub(super) enum PatternFields {
    First,
    Joined,
}

pub(super) fn compile(
    spans: Vec<ExpansionSpan>,
    fields: PatternFields,
    budget: &Budget,
) -> Result<Pattern, CommandFailure> {
    let mut parts = Vec::new();
    for span in spans {
        match span {
            ExpansionSpan::Text(text, protection) => parts.push((text, protection)),
            ExpansionSpan::Elements(items, _) => {
                parts.push((quoted_text(&Value::Array(items)), Protection::Unquoted));
            }
            ExpansionSpan::Boundary(_) => match fields {
                PatternFields::First => break,
                PatternFields::Joined => parts.push((" ".to_owned(), Protection::Quoted)),
            },
            ExpansionSpan::SplitSpace => continue,
        }
    }
    if parts.iter().all(|(text, protection)| match protection {
        Protection::Unquoted | Protection::EmptyIfs => !text.contains(['*', '?', '[', '\\']),
        Protection::Quoted | Protection::Checked => true,
    }) {
        return Ok(Pattern::Literal(
            parts.into_iter().map(|(text, _)| text).collect(),
        ));
    }
    let mut normalized = Vec::new();
    let mut input = parts.iter().flat_map(|(text, protection)| {
        text.chars().map(|character| match protection {
            Protection::Unquoted | Protection::EmptyIfs => PatternChar::Unquoted(character),
            Protection::Quoted | Protection::Checked => PatternChar::Literal(character),
        })
    });
    let mut pending = None;
    while let Some(character) = pending.take().or_else(|| input.next()) {
        check_deadline(normalized.len(), budget)?;
        match character {
            PatternChar::Unquoted('\\') => match input.next() {
                Some(PatternChar::Unquoted(character)) => {
                    normalized.push(PatternChar::Literal(character))
                }
                Some(PatternChar::Literal(character)) => {
                    normalized.push(PatternChar::Literal('\\'));
                    pending = Some(PatternChar::Unquoted(character));
                }
                None => normalized.push(PatternChar::Literal('\\')),
            },
            PatternChar::Unquoted(_) | PatternChar::Literal(_) => normalized.push(character),
        }
    }
    read(&normalized, |index| check_deadline(index, budget)).map(Pattern::Glob)
}

fn read<E: From<UnsupportedBracket>>(
    normalized: &[PatternChar],
    check: impl Fn(usize) -> Result<(), E>,
) -> Result<Vec<Token>, E> {
    let mut closers = vec![None; normalized.len() + 1];
    for index in (0..normalized.len()).rev() {
        check(index)?;
        closers[index] = match normalized[index] {
            PatternChar::Unquoted(']') => Some(index),
            PatternChar::Unquoted(_) | PatternChar::Literal(_) => closers[index + 1],
        };
    }
    let mut tokens = Vec::with_capacity(normalized.len());
    let mut index = 0;
    while index < normalized.len() {
        check(tokens.len())?;
        let token = match normalized[index] {
            PatternChar::Unquoted('*') => Token::Star,
            PatternChar::Unquoted('?') => Token::Any,
            PatternChar::Unquoted('[') => {
                let start = index + 1;
                let negated = normalized.get(start).is_some_and(|character| {
                    character.is_unquoted('!') || character.is_unquoted('^')
                });
                let members = start + usize::from(negated);
                let after_initial_close = members
                    + usize::from(
                        normalized
                            .get(members)
                            .is_some_and(|character| character.is_unquoted(']')),
                    );
                if let Some(end) = closers.get(after_initial_close).copied().flatten() {
                    let contents = &normalized[members..end];
                    reject_posix(contents, &check)?;
                    index = end;
                    Token::Bracket {
                        members: contents.into(),
                        negated,
                    }
                } else {
                    Token::Literal('[')
                }
            }
            PatternChar::Unquoted(character) | PatternChar::Literal(character) => {
                Token::Literal(character)
            }
        };
        tokens.push(token);
        index += 1;
    }
    Ok(tokens)
}

impl Pattern {
    pub(super) fn matches(&self, subject: &str, budget: &Budget) -> Result<bool, CommandFailure> {
        match self {
            Self::Literal(text) => Ok(text == subject),
            Self::Glob(tokens) => Ok(
                ranges(tokens, subject, MatchLength::Longest, budget)?.next()
                    == Some(0..subject.len()),
            ),
        }
    }

    pub(super) fn strip(
        &self,
        subject: String,
        side: Side,
        length: MatchLength,
        budget: &Budget,
    ) -> Result<String, CommandFailure> {
        budget.check_deadline()?;
        let remaining = match self {
            Self::Literal(text) => match side {
                Side::Prefix => subject.strip_prefix(text),
                Side::Suffix => subject.strip_suffix(text),
            },
            Self::Glob(tokens) => match side {
                Side::Prefix => ranges(tokens, &subject, length, budget)?
                    .next()
                    .filter(|m| m.start == 0)
                    .map(|m| &subject[m.end..]),
                Side::Suffix => {
                    let mut suffixes = ranges(tokens, &subject, MatchLength::Longest, budget)?
                        .filter(|m| m.end == subject.len());
                    match length {
                        MatchLength::Shortest => suffixes.last(),
                        MatchLength::Longest => suffixes.next(),
                    }
                    .map(|m| &subject[..m.start])
                }
            },
        };
        Ok(remaining.map(str::to_owned).unwrap_or(subject))
    }

    pub(super) fn replace(
        &self,
        subject: String,
        replacement: &str,
        mode: ReplaceMode,
        budget: &Budget,
    ) -> Result<String, CommandFailure> {
        budget.check_deadline()?;
        match self {
            Self::Literal(text) if text.is_empty() => Ok(subject),
            Self::Literal(text) => replace_ranges(
                &subject,
                subject.match_indices(text).map(|(i, s)| i..i + s.len()),
                replacement,
                mode,
                budget,
            ),
            Self::Glob(tokens) => replace_ranges(
                &subject,
                ranges(tokens, &subject, MatchLength::Longest, budget)?,
                replacement,
                mode,
                budget,
            ),
        }
    }
}

fn replace_ranges(
    subject: &str,
    matches: impl Iterator<Item = Range<usize>>,
    replacement: &str,
    mode: ReplaceMode,
    budget: &Budget,
) -> Result<String, CommandFailure> {
    let mut result = String::new();
    let mut copied = 0;
    for (index, range) in matches.enumerate() {
        check_deadline(index, budget)?;
        if range.start < copied {
            continue;
        }
        result.push_str(&subject[copied..range.start]);
        result.push_str(replacement);
        copied = range.end;
        match mode {
            ReplaceMode::First => break,
            ReplaceMode::All if copied == subject.len() => break,
            ReplaceMode::All => {}
        }
    }
    result.push_str(&subject[copied..]);
    Ok(result)
}

fn ranges<'a>(
    tokens: &[Token],
    subject: &'a str,
    length: MatchLength,
    budget: &Budget,
) -> Result<impl Iterator<Item = Range<usize>> + 'a, CommandFailure> {
    let starts = subject
        .char_indices()
        .map(|(start, _)| start)
        .chain([subject.len()]);
    // One-based offsets keep a missing match and a match at byte zero distinct in one word.
    let mut ends = Vec::with_capacity(subject.chars().count() + 1);
    for (index, start) in starts.clone().enumerate() {
        check_deadline(index, budget)?;
        ends.push(NonZeroUsize::new(start + 1));
    }
    // Each entry is the best byte end of the remaining pattern at one character boundary.
    for token in tokens.iter().rev() {
        budget.check_deadline()?;
        match token {
            Token::Star => {
                let mut best = None;
                for (index, end) in ends.iter_mut().rev().enumerate() {
                    check_deadline(index, budget)?;
                    best = match length {
                        MatchLength::Shortest => end.or(best),
                        MatchLength::Longest => best.or(*end),
                    };
                    *end = best;
                }
            }
            Token::Literal(_) | Token::Any | Token::Bracket { .. } => {
                for (index, character) in subject.chars().enumerate() {
                    check_deadline(index, budget)?;
                    ends[index] =
                        if ends[index + 1].is_some() && token.matches(character, budget)? {
                            ends[index + 1]
                        } else {
                            None
                        };
                }
                if let Some(last) = ends.last_mut() {
                    *last = None;
                }
            }
        }
    }
    budget.check_deadline()?;
    Ok(starts
        .zip(ends)
        .filter_map(|(start, end)| end.map(|end| start..end.get() - 1)))
}

fn check_deadline(index: usize, budget: &Budget) -> Result<(), CommandFailure> {
    if index.is_multiple_of(256) {
        budget.check_deadline()?;
    }
    Ok(())
}

fn reject_posix<E: From<UnsupportedBracket>>(
    contents: &[PatternChar],
    check: impl Fn(usize) -> Result<(), E>,
) -> Result<(), E> {
    for (index, pair) in contents.windows(2).enumerate() {
        check(index)?;
        if !pair[0].is_unquoted('[') {
            continue;
        }
        let unsupported = match pair[1] {
            PatternChar::Unquoted(':') => Some(UnsupportedBracket::Class),
            PatternChar::Unquoted('.') => Some(UnsupportedBracket::Collating),
            PatternChar::Unquoted('=') => Some(UnsupportedBracket::Equivalence),
            PatternChar::Unquoted(_) | PatternChar::Literal(_) => None,
        };
        if let Some(unsupported) = unsupported {
            return Err(unsupported.into());
        }
    }
    Ok(())
}

impl Token {
    fn matches(&self, character: char, budget: &Budget) -> Result<bool, CommandFailure> {
        Ok(match self {
            Self::Literal(literal) => *literal == character,
            Self::Any | Self::Star => true,
            Self::Bracket { members, negated } => {
                let mut matched = false;
                let mut index = 0;
                let mut visited = 0;
                while index < members.len() {
                    check_deadline(visited, budget)?;
                    visited += 1;
                    if index + 2 < members.len() && members[index + 1].is_unquoted('-') {
                        matched |= (members[index].character()..=members[index + 2].character())
                            .contains(&character);
                        index += 3;
                    } else {
                        matched |= members[index].character() == character;
                        index += 1;
                    }
                }
                matched != *negated
            }
        })
    }
}
