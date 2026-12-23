use std::ops::Range;

use regex_bites::{Regex, RegexBuilder};

use crate::builtins::CommandFailure;

pub(crate) mod cut;
pub(crate) mod extra;
#[cfg(test)]
mod extra_tests;
pub(crate) mod grep;
pub(crate) mod lines;
pub(crate) mod sed;
pub(crate) mod stream;

const METACHARACTERS: &[(char, &str)] = &[
    ('[', "a character class"),
    (']', "a character class"),
    ('*', "a repetition"),
    ('+', "a repetition"),
    ('?', "an optional match"),
    ('(', "a group"),
    (')', "a group"),
    ('|', "an alternation"),
    ('{', "a repetition count"),
    ('}', "a repetition count"),
];

pub(crate) fn literal_pattern(command: &str, pattern: &str) -> Result<String, CommandFailure> {
    let mut literal = String::with_capacity(pattern.len());
    let mut characters = pattern.chars();
    while let Some(character) = characters.next() {
        if character == '\\' {
            match characters.next() {
                Some(escaped @ ('b' | 'B' | 's' | 'S' | 'w' | 'W' | '<' | '>')) => {
                    return Err(CommandFailure::usage(format!(
                        "{command}: {pattern:?} uses `\\{escaped}`, which is a word or space class in GNU regular expressions, not the character {escaped:?}; patterns here are literal text, so use `-E` for a regular expression"
                    )));
                }
                Some(escaped) => literal.push(escaped),
                None => literal.push('\\'),
            }
            continue;
        }
        if let Some((_, meaning)) = METACHARACTERS
            .iter()
            .find(|(candidate, _)| *candidate == character)
        {
            return Err(CommandFailure::usage(format!(
                "{command}: {pattern:?} uses {character:?}, which would mean {meaning} in a regular expression; patterns here are literal text, so write `\\{character}` for the character itself, or use `-E` for a regular expression"
            )));
        }
        literal.push(character);
    }
    Ok(literal)
}

pub(crate) fn ends_with_anchor(pattern: &str) -> bool {
    if !pattern.ends_with('$') {
        return false;
    }
    let escapes = pattern[..pattern.len() - 1]
        .chars()
        .rev()
        .take_while(|character| *character == '\\')
        .count();
    escapes % 2 == 0
}

const EXTENDED_PATTERN_MAX_BYTES: usize = 1024;

const EXTENDED_PATTERN_SIZE_LIMIT: usize = 64 * 1024;

const EXTENDED_PATTERN_NEST_LIMIT: u32 = 16;

pub(crate) fn extended_pattern(
    command: &str,
    pattern: &str,
    ignore_case: bool,
) -> Result<Regex, CommandFailure> {
    check_extended_length(command, pattern)?;
    build_extended(command, pattern, pattern, ignore_case)
}

pub(crate) fn check_extended_length(command: &str, pattern: &str) -> Result<(), CommandFailure> {
    if pattern.len() > EXTENDED_PATTERN_MAX_BYTES {
        return Err(CommandFailure::usage(format!(
            "{command}: -E pattern is {} bytes; the limit is {EXTENDED_PATTERN_MAX_BYTES}",
            pattern.len()
        )));
    }
    Ok(())
}

const MAX_LIST_ENTRIES: usize = 65_536;

pub(crate) fn check_list_entries(
    command: &str,
    list: &str,
    separator: char,
    entries: &str,
    instead: &str,
) -> Result<(), CommandFailure> {
    let count = list.split(separator).count();
    if count > MAX_LIST_ENTRIES {
        return Err(CommandFailure::usage(format!(
            "{command}: {count} {entries}; the limit is {MAX_LIST_ENTRIES}, so {instead}"
        )));
    }
    Ok(())
}

pub(crate) fn build_extended(
    command: &str,
    compiled: &str,
    pattern: &str,
    ignore_case: bool,
) -> Result<Regex, CommandFailure> {
    RegexBuilder::new(compiled)
        .case_insensitive(ignore_case)
        .size_limit(EXTENDED_PATTERN_SIZE_LIMIT)
        .nest_limit(EXTENDED_PATTERN_NEST_LIMIT)
        .build()
        .map_err(|error| {
            CommandFailure::usage(format!(
                "{command}: -E pattern {pattern:?} did not compile: {error}"
            ))
        })
}

#[derive(Clone, Debug)]
pub(crate) enum Pattern {
    Literal {
        needle: String,
        anchored_start: bool,
        anchored_end: bool,
        ignore_case: bool,
    },
    Extended(Regex),
}

impl Pattern {
    pub(crate) fn compile(
        command: &str,
        pattern: &str,
        ignore_case: bool,
        extended: bool,
    ) -> Result<Self, CommandFailure> {
        if extended {
            return Ok(Self::Extended(extended_pattern(
                command,
                pattern,
                ignore_case,
            )?));
        }
        let mut needle = pattern;
        let anchored_start = needle.starts_with('^');
        if anchored_start {
            needle = &needle[1..];
        }
        let anchored_end = (anchored_start || needle.len() > 1) && ends_with_anchor(needle);
        if anchored_end {
            needle = &needle[..needle.len() - 1];
        }
        let needle = literal_pattern(command, needle)?;
        Ok(Self::Literal {
            needle: if ignore_case {
                folded_chars(&needle).collect()
            } else {
                needle
            },
            anchored_start,
            anchored_end,
            ignore_case,
        })
    }

    pub(crate) fn fixed(needle: &str, ignore_case: bool) -> Self {
        Self::Literal {
            needle: if ignore_case {
                folded_chars(needle).collect()
            } else {
                needle.to_owned()
            },
            anchored_start: false,
            anchored_end: false,
            ignore_case,
        }
    }

    pub(crate) fn first_match(
        &self,
        line: &str,
        from: usize,
        budget: &crate::limits::Budget,
    ) -> Result<Option<Range<usize>>, dekopon_process::LimitExceeded> {
        let (needle, anchored_start, anchored_end, ignore_case) = match self {
            Self::Extended(regex) => {
                return Ok(regex.find_at(line, from).map(|found| found.range()));
            }
            Self::Literal {
                needle,
                anchored_start,
                anchored_end,
                ignore_case,
            } => (
                needle.as_str(),
                *anchored_start,
                *anchored_end,
                *ignore_case,
            ),
        };
        let at = |start: usize| -> Option<usize> {
            if ignore_case {
                folded_match_end(line, start, needle)
            } else {
                line[start..]
                    .starts_with(needle)
                    .then_some(start + needle.len())
            }
        };
        let fits = |end: usize| !anchored_end || end == line.len();
        if anchored_start {
            return Ok((from == 0)
                .then(|| at(0))
                .flatten()
                .filter(|end| fits(*end))
                .map(|end| 0..end));
        }
        let Some(rest) = line.get(from..) else {
            return Ok(None);
        };
        if !ignore_case && !anchored_end {
            return Ok(rest
                .find(needle)
                .map(|offset| from + offset..from + offset + needle.len()));
        }
        for start in rest
            .char_indices()
            .map(|(offset, _)| from + offset)
            .chain(std::iter::once(line.len()))
        {
            budget.check_deadline()?;
            if let Some(end) = at(start).filter(|end| fits(*end)) {
                return Ok(Some(start..end));
            }
        }
        Ok(None)
    }

    pub(crate) fn matches_charged(
        &self,
        line: &str,
        budget: &crate::limits::Budget,
    ) -> Result<bool, dekopon_process::LimitExceeded> {
        let (needle, anchored_start, anchored_end, ignore_case) = match self {
            Self::Extended(regex) => return Ok(regex.is_match(line)),
            Self::Literal {
                needle,
                anchored_start,
                anchored_end,
                ignore_case,
            } => (needle, *anchored_start, *anchored_end, *ignore_case),
        };
        let folded_len = if ignore_case {
            folded_chars(line).map(char::len_utf8).sum::<usize>()
        } else {
            0
        };
        let _charge = budget.charge_value_bytes(folded_len as u64)?;
        let folded = ignore_case.then(|| folded_chars(line).collect::<String>());
        let candidate = folded.as_deref().unwrap_or(line);
        Ok(match (anchored_start, anchored_end) {
            (true, true) => candidate == needle,
            (true, false) => candidate.starts_with(needle),
            (false, true) => candidate.ends_with(needle),
            (false, false) => candidate.contains(needle),
        })
    }

    #[cfg(test)]
    fn matches(&self, line: &str) -> bool {
        self.matches_charged(
            line,
            &crate::limits::Budget::start(dekopon_process::Limits::default()),
        )
        .expect("test pattern fits the default retention budget")
    }
}

fn folded_chars(text: &str) -> impl Iterator<Item = char> {
    text.chars().flat_map(char::to_lowercase)
}

fn folded_match_end(line: &str, start: usize, needle: &str) -> Option<usize> {
    let mut rest = needle;
    for (offset, character) in line[start..].char_indices() {
        if rest.is_empty() {
            return Some(start + offset);
        }
        for lower in character.to_lowercase() {
            rest = rest.strip_prefix(lower)?;
        }
    }
    rest.is_empty().then_some(line.len())
}

#[cfg(test)]
mod tests {
    use super::{EXTENDED_PATTERN_MAX_BYTES, Pattern};

    fn compile(pattern: &str, ignore_case: bool) -> Pattern {
        Pattern::compile("grep", pattern, ignore_case, false).expect("a literal pattern")
    }

    fn compile_extended(pattern: &str, ignore_case: bool) -> Pattern {
        Pattern::compile("grep", pattern, ignore_case, true).expect("an extended pattern")
    }

    #[test]
    fn unanchored_patterns_match_substrings() {
        let pattern = compile("ell", false);
        assert!(pattern.matches("hello"));
        assert!(!pattern.matches("world"));
    }

    #[test]
    fn anchors_constrain_both_ends() {
        assert!(compile("^he", false).matches("hello"));
        assert!(!compile("^he", false).matches("the hen"));
        assert!(compile("lo$", false).matches("hello"));
        assert!(!compile("lo$", false).matches("hello there"));
        assert!(compile("^hello$", false).matches("hello"));
        assert!(!compile("^hello$", false).matches("hello there"));
    }

    #[test]
    fn case_folding_is_opt_in() {
        assert!(!compile("HELLO", false).matches("hello"));
        assert!(compile("HELLO", true).matches("hello"));
    }

    #[test]
    fn a_lone_dollar_stays_literal() {
        assert!(compile("$", false).matches("cost: $5"));
    }

    #[test]
    fn caret_dollar_matches_only_the_empty_line() {
        let pattern = compile("^$", false);
        assert!(pattern.matches(""));
        assert!(!pattern.matches("$5"));
        assert!(!pattern.matches("a"));
        assert!(compile(r"^\$", false).matches("$5"));
    }

    #[test]
    fn an_escaped_dollar_is_a_literal_rather_than_an_anchor() {
        let pattern = compile(r"price\$", false);
        assert!(pattern.matches("total price$ here"));
        assert!(!pattern.matches(r"total price\"));

        let anchored = compile(r"price\\$", false);
        assert!(anchored.matches(r"total price\"));
        assert!(!anchored.matches("total price$ here"));
    }

    #[test]
    fn regex_syntax_is_rejected_by_name_rather_than_matched_literally() {
        for pattern in ["[0-9]", "a|b", "^ *", "colou?r", "(a)", "x{2}", "a.*b"] {
            let failure = Pattern::compile("grep", pattern, false, false)
                .expect_err("regex syntax is rejected");
            let message = format!("{failure:?}");
            assert!(message.contains("literal text"), "{pattern}: {message}");
            assert!(message.contains("`-E`"), "{pattern}: {message}");
        }
    }

    #[test]
    fn gnu_escape_classes_are_refused_by_name() {
        for pattern in [r"\bfoo\b", r"\<foo\>", r"o\s", r"foo\w"] {
            let failure = Pattern::compile("grep", pattern, false, false)
                .expect_err("an escape class is not its letter");
            let message = format!("{failure:?}");
            assert!(message.contains("`-E`"), "{pattern}: {message}");
        }
        assert!(compile(r"\[warn\]", false).matches("a [warn] line"));
        assert!(compile(r"price\$", false).matches("total price$ here"));
    }

    #[test]
    fn extended_patterns_are_the_regexes_the_literal_path_refuses() {
        assert!(compile_extended("[0-9]", false).matches("port 8080"));
        assert!(!compile_extended("[0-9]", false).matches("no digits"));
        assert!(compile_extended("colou?r", false).matches("color"));
        assert!(compile_extended("^a|b$", false).matches("about"));
        assert!(compile_extended("a.c", false).matches("abc"));
        assert!(!compile_extended("HELLO", false).matches("hello"));
        assert!(compile_extended("HELLO", true).matches("hello"));
    }

    #[test]
    fn an_uncompilable_extended_pattern_reports_the_engine_error_by_name() {
        let failure =
            Pattern::compile("grep", "a(", false, true).expect_err("an unclosed group is refused");
        let message = format!("{failure:?}");
        assert!(message.contains("closing ')'"), "{message}");
        assert!(message.contains("did not compile"), "{message}");

        let backreference = Pattern::compile("grep", r"(a)\1", false, true)
            .expect_err("backreferences are refused");
        assert!(
            format!("{backreference:?}").contains("backreferences"),
            "{backreference:?}"
        );
    }

    #[test]
    fn extended_patterns_are_bounded_before_they_ever_see_input() {
        let long = "a".repeat(EXTENDED_PATTERN_MAX_BYTES + 1);
        let failure = Pattern::compile("grep", &long, false, true).expect_err("too long");
        assert!(
            format!("{failure:?}").contains("the limit is"),
            "{failure:?}"
        );

        let big = "[0-9]{1,1000000}";
        let failure = Pattern::compile("grep", big, false, true).expect_err("too big");
        assert!(format!("{failure:?}").contains("size limit"), "{failure:?}");

        let deep = format!("{}a{}", "(".repeat(64), ")".repeat(64));
        let failure = Pattern::compile("grep", &deep, false, true).expect_err("too deep");
        assert!(format!("{failure:?}").contains("nesting"), "{failure:?}");
    }

    #[test]
    fn escaping_recovers_a_metacharacter_as_ordinary_text() {
        assert!(compile(r"\[warn\]", false).matches("a [warn] line"));
        assert!(compile(r"2 \+ 2", false).matches("2 + 2"));
        assert!(compile("example.com", false).matches("host example.com here"));
        assert!(!compile("example.com", false).matches("exampleXcom"));
    }
}
