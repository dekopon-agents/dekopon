use std::ops::Range;

use regex_automata::{Input, meta, util::syntax};

use crate::builtins::CommandFailure;
use basic::{Basic, Plain, Refusal};

pub(crate) mod basic;
#[cfg(test)]
mod basic_tests;
mod classes;
pub(crate) mod cut;
pub(crate) mod extra;
#[cfg(test)]
mod extra_tests;
pub(crate) mod grep;
pub(crate) mod lines;
pub(crate) mod sed;
pub(crate) mod stream;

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

pub(crate) fn basic_pattern(
    command: &str,
    pattern: &str,
    used_bytes: &mut usize,
) -> Result<Basic, CommandFailure> {
    let basic = basic::translate(pattern, *used_bytes)
        .map_err(|refusal| refused(command, pattern, refusal))?;
    if basic.plain.is_none() {
        *used_bytes += pattern.len();
    }
    Ok(basic)
}

fn refused(command: &str, pattern: &str, refusal: Refusal) -> CommandFailure {
    CommandFailure::usage(if pattern.len() > EXTENDED_PATTERN_MAX_BYTES {
        format!("{command}: a pattern {refusal}")
    } else {
        format!("{command}: `{pattern}` {refusal}")
    })
}

pub(crate) fn basic_regex(
    command: &str,
    pattern: &str,
    extended: &str,
    ignore_case: bool,
) -> Result<Regex, CommandFailure> {
    if pattern.len() > EXTENDED_PATTERN_MAX_BYTES {
        return Err(refused(command, pattern, Refusal::TooLong));
    }
    build(extended, ignore_case, || format!("{command}: `{pattern}`"))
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
    build(compiled, ignore_case, || {
        format!("{command}: -E pattern {pattern:?}")
    })
}

#[derive(Clone, Debug)]
pub(crate) enum Regex {
    Scalar(regex_bites::Regex),
    Unicode(meta::Regex),
}

impl Regex {
    pub(crate) fn captures_len(&self) -> usize {
        match self {
            Self::Scalar(regex) => regex.captures_len(),
            Self::Unicode(regex) => regex.captures_len(),
        }
    }

    pub(crate) fn find_at(&self, text: &str, at: usize) -> Option<Range<usize>> {
        match self {
            Self::Scalar(regex) => regex.find_at(text, at).map(|found| found.range()),
            Self::Unicode(regex) => regex
                .find(Input::new(text).range(at..))
                .map(|found| found.range()),
        }
    }

    pub(crate) fn is_match(&self, text: &str) -> bool {
        match self {
            Self::Scalar(regex) => regex.is_match(text),
            Self::Unicode(regex) => regex.is_match(text),
        }
    }
}

fn build(
    compiled: &str,
    ignore_case: bool,
    label: impl FnOnce() -> String,
) -> Result<Regex, CommandFailure> {
    let failure = |error: &dyn std::error::Error| {
        CommandFailure::usage(format!(
            "{} did not compile: {}",
            label(),
            dekopon_core::error_chain(error)
        ))
    };
    // A scalar dot takes one state, so long runs still fit the compiled size limit.
    if !ignore_case
        && !compiled.contains('\\')
        && !compiled.contains("[:")
        && compiled
            .split("(?")
            .skip(1)
            .all(|flags| flags.starts_with(':') || flags.starts_with("s)"))
    {
        return regex_bites::RegexBuilder::new(compiled)
            .size_limit(EXTENDED_PATTERN_SIZE_LIMIT)
            .nest_limit(EXTENDED_PATTERN_NEST_LIMIT)
            .build()
            .map(Regex::Scalar)
            .map_err(|error| failure(&error));
    }
    // A reverse automaton for two Unicode words would exceed the pattern budget.
    meta::Regex::builder()
        .configure(
            meta::Regex::config()
                .nfa_size_limit(Some(EXTENDED_PATTERN_SIZE_LIMIT))
                .dfa(false)
                .hybrid(false)
                .onepass(false),
        )
        .syntax(
            syntax::Config::new()
                .case_insensitive(ignore_case)
                .nest_limit(EXTENDED_PATTERN_NEST_LIMIT),
        )
        .build(&classes::translate(compiled))
        .map(Regex::Unicode)
        .map_err(|error| failure(&error))
}

#[derive(Clone, Debug)]
pub(crate) enum Pattern {
    Literal {
        needle: String,
        anchored_start: bool,
        anchored_end: bool,
        ignore_case: bool,
    },
    Regex(Regex),
}

impl Pattern {
    pub(crate) fn extended(
        command: &str,
        pattern: &str,
        ignore_case: bool,
    ) -> Result<Self, CommandFailure> {
        extended_pattern(command, pattern, ignore_case).map(Self::Regex)
    }

    pub(crate) fn basic(
        command: &str,
        pattern: &str,
        ignore_case: bool,
        used_bytes: &mut usize,
    ) -> Result<Self, CommandFailure> {
        let Basic { extended, plain } = basic_pattern(command, pattern, used_bytes)?;
        match plain {
            Some(plain) => Ok(Self::plain(plain, ignore_case)),
            None => basic_regex(command, pattern, &extended, ignore_case).map(Self::Regex),
        }
    }

    pub(crate) fn fixed(needle: &str, ignore_case: bool) -> Self {
        let plain = Plain {
            needle: needle.to_owned(),
            anchored_start: false,
            anchored_end: false,
        };
        Self::plain(plain, ignore_case)
    }

    fn plain(plain: Plain, ignore_case: bool) -> Self {
        Self::Literal {
            needle: if ignore_case {
                folded_chars(&plain.needle).collect()
            } else {
                plain.needle
            },
            anchored_start: plain.anchored_start,
            anchored_end: plain.anchored_end,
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
            Self::Regex(regex) => return Ok(regex.find_at(line, from)),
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

    pub(crate) fn matches(&self, line: &str) -> bool {
        let (needle, anchored_start, anchored_end, ignore_case) = match self {
            Self::Regex(regex) => return regex.is_match(line),
            Self::Literal {
                needle,
                anchored_start,
                anchored_end,
                ignore_case,
            } => (needle, *anchored_start, *anchored_end, *ignore_case),
        };
        let folded = ignore_case.then(|| folded_chars(line).collect::<String>());
        let candidate = folded.as_deref().unwrap_or(line);
        match (anchored_start, anchored_end) {
            (true, true) => candidate == needle,
            (true, false) => candidate.starts_with(needle),
            (false, true) => candidate.ends_with(needle),
            (false, false) => candidate.contains(needle),
        }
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
        Pattern::basic("grep", pattern, ignore_case, &mut 0).expect("a literal pattern")
    }

    fn compile_extended(pattern: &str, ignore_case: bool) -> Pattern {
        Pattern::extended("grep", pattern, ignore_case).expect("an extended pattern")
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
    fn a_lone_anchor_matches_every_line() {
        for pattern in ["$", "^"] {
            assert!(compile(pattern, false).matches("no dollar"), "{pattern}");
            assert!(compile(pattern, false).matches(""), "{pattern}");
        }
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
    fn extended_patterns_match_with_the_regex_engine() {
        assert!(compile_extended("[0-9]", false).matches("port 8080"));
        assert!(!compile_extended("[0-9]", false).matches("no digits"));
        assert!(compile_extended("colou?r", false).matches("color"));
        assert!(compile_extended("^a|b$", false).matches("about"));
        assert!(compile_extended("a.c", false).matches("abc"));
        assert!(!compile_extended("HELLO", false).matches("hello"));
        assert!(compile_extended("HELLO", true).matches("hello"));
    }

    #[test]
    fn basic_and_extended_classes_agree_with_gnu_in_a_utf8_locale() {
        for (source, inside, outside) in [
            ("[[:alpha:]]", "éЖ日", "1_"),
            ("[[:alnum:]]", "éЖ日1", "_—"),
            ("[[:lower:]]", "éж", "ÉЖ日"),
            ("[[:upper:]]", "ÉЖ", "éж日"),
            ("[[:space:]]", "\u{2028}\u{3000}", "\u{85}\u{a0}"),
            ("[[:blank:]]", "\t\u{3000}", "\u{2028}\u{a0}"),
            ("[[:cntrl:]]", "\u{85}\u{2028}", "\u{3000}é"),
            ("[[:graph:]]", "日🙂\u{a0}", "\u{3000}\u{85}"),
            ("[[:print:]]", "日🙂\u{3000}", "\u{2028}\u{85}"),
            ("[[:punct:]]", "—🙂\u{301}", "日\u{3000}"),
            (r"\w", "éЖ日_", "—\u{301}"),
            (r"\W", "—\u{301}", "éЖ日_"),
            (r"\s", "\u{2028}\u{3000}", "\u{85}\u{a0}"),
            (r"\S", "\u{85}\u{a0}", "\u{2028}\u{3000}"),
        ] {
            for pattern in [compile(source, false), compile_extended(source, false)] {
                for c in inside.chars().chain(outside.chars()) {
                    assert_eq!(
                        pattern.matches(&c.to_string()),
                        inside.contains(c),
                        "{source} on {c:?}"
                    );
                }
            }
        }
        assert!(compile_extended(r"^\\w[[:alpha:][:digit:]]+$", false).matches(r"\wé9"));
        assert!(compile_extended(r"(?i)école|x", false).matches("ÉCOLE"));
    }

    #[test]
    fn an_uncompilable_extended_pattern_reports_the_engine_error_by_name() {
        let failure =
            Pattern::extended("grep", "a(", false).expect_err("an unclosed group is refused");
        let message = format!("{failure:?}");
        assert!(message.contains("closing ')'"), "{message}");
        assert!(message.contains("did not compile"), "{message}");

        let backreference =
            Pattern::extended("grep", r"(a)\1", false).expect_err("backreferences are refused");
        assert!(
            format!("{backreference:?}").contains("backreferences"),
            "{backreference:?}"
        );
    }

    #[test]
    fn extended_patterns_are_bounded_before_they_ever_see_input() {
        let long = "a".repeat(EXTENDED_PATTERN_MAX_BYTES + 1);
        let failure = Pattern::extended("grep", &long, false).expect_err("too long");
        assert!(
            format!("{failure:?}").contains("the limit is"),
            "{failure:?}"
        );

        let big = "[0-9]{1,1000000}";
        let failure = Pattern::extended("grep", big, false).expect_err("too big");
        assert!(format!("{failure:?}").contains("size limit"), "{failure:?}");

        let deep = format!("{}a{}", "(".repeat(64), ")".repeat(64));
        let failure = Pattern::extended("grep", &deep, false).expect_err("too deep");
        assert!(format!("{failure:?}").contains("nesting"), "{failure:?}");

        for pattern in [
            r"\w{100}".to_owned(),
            format!(r"{}\w{}", "(".repeat(17), ")".repeat(17)),
        ] {
            assert!(matches!(
                Pattern::extended("grep", &pattern, false),
                Err(crate::builtins::CommandFailure::Status {
                    status: dekopon_process::ExitCode::SYNTAX,
                    ..
                })
            ));
        }
    }
}
