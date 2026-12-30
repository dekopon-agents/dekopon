use std::ops::Range;

use crate::{builtins::CommandFailure, limits::Budget};
use basic::{Basic, Plain, Refusal};
use dekopon_process::LimitExceeded;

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
pub(crate) mod nl;
pub(crate) mod sed;
pub(crate) mod stream;
pub(crate) mod tr;
mod unicode;

fn utf8_prefix(bytes: &[u8]) -> Result<&str, std::str::Utf8Error> {
    match std::str::from_utf8(bytes) {
        Err(error) if error.error_len().is_none() => {
            std::str::from_utf8(&bytes[..error.valid_up_to()])
        }
        result => result,
    }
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
    Unicode(std::sync::Arc<unicode::Program>),
}

impl Regex {
    pub(crate) fn captures_len(&self) -> usize {
        match self {
            Self::Scalar(regex) => regex.captures_len(),
            Self::Unicode(regex) => regex.captures_len(),
        }
    }

    pub(crate) fn find_at(
        &self,
        text: &str,
        at: usize,
        budget: &Budget,
    ) -> Result<Option<Range<usize>>, LimitExceeded> {
        match self {
            Self::Scalar(regex) => Ok(regex.find_at(text, at).map(|found| found.range())),
            Self::Unicode(regex) => regex.find_at(text, at, budget),
        }
    }

    #[cfg(test)]
    pub(crate) fn is_match(&self, text: &str) -> bool {
        self.find_at(text, 0, &Budget::start(Default::default()))
            .unwrap()
            .is_some()
    }
}

fn build(
    compiled: &str,
    ignore_case: bool,
    label: impl Fn() -> String,
) -> Result<Regex, CommandFailure> {
    let failure = |error: &dyn std::error::Error| {
        CommandFailure::usage(format!(
            "{} did not compile: {}",
            label(),
            dekopon_core::error_chain(error)
        ))
    };
    // Check the source grammar and depth before introducing nested Unicode classes.
    let scalar = regex_bites::RegexBuilder::new(compiled)
        .size_limit(EXTENDED_PATTERN_SIZE_LIMIT)
        .nest_limit(EXTENDED_PATTERN_NEST_LIMIT)
        .build()
        .map_err(|error| failure(&error))?;
    if !ignore_case
        && !compiled.contains('\\')
        && !compiled.contains("[:")
        && compiled
            .split("(?")
            .skip(1)
            .all(|flags| flags.starts_with(':') || flags.starts_with("s)"))
    {
        return Ok(Regex::Scalar(scalar));
    }
    unicode::Program::compile(compiled, ignore_case, scalar.captures_len())
        .map(|program| Regex::Unicode(program.into()))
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
        budget: &Budget,
    ) -> Result<Option<Range<usize>>, LimitExceeded> {
        let (needle, anchored_start, anchored_end, ignore_case) = match self {
            Self::Regex(regex) => return regex.find_at(line, from, budget),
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

    #[cfg(test)]
    fn matches(&self, line: &str) -> bool {
        self.is_match(line, &Budget::start(Default::default()))
            .unwrap()
    }

    fn is_match(&self, line: &str, budget: &Budget) -> Result<bool, LimitExceeded> {
        let (needle, anchored_start, anchored_end, ignore_case) = match self {
            Self::Regex(regex) => return Ok(regex.find_at(line, 0, budget)?.is_some()),
            Self::Literal {
                needle,
                anchored_start,
                anchored_end,
                ignore_case,
            } => (needle, *anchored_start, *anchored_end, *ignore_case),
        };
        let folded = ignore_case.then(|| folded_chars(line).collect::<String>());
        let candidate = folded.as_deref().unwrap_or(line);
        Ok(match (anchored_start, anchored_end) {
            (true, true) => candidate == needle,
            (true, false) => candidate.starts_with(needle),
            (false, true) => candidate.ends_with(needle),
            (false, false) => candidate.contains(needle),
        })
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
    fn repeated_unicode_classes_fit_the_pattern_budget() {
        for (source, input) in [
            (r"^[[:alpha:]]{4}$", "café"),
            (r"\w{4,}", "Núñez"),
            (r"\w{5}", "Núñez"),
            (r"\b\w{4,8}\b", "Núñez"),
            (r"[[:alpha:]]{4,}", "abcd"),
            (
                r"[[:alnum:]._%+-]+@[[:alnum:].-]+\.[[:alpha:]]{2,}",
                "a.b@example.org",
            ),
            (r"^\w+ \w+ \w+ \w+$", "é Ж 日 café"),
            (r".{0,100}\bfailed\b.{0,100}", "日 failed é"),
            (r#""[^"]{1,200}"\s*"#, "\"Ж\" "),
        ] {
            let pattern = compile_extended(source, false);
            let budget = super::Budget::start(Default::default());
            assert_eq!(
                pattern.first_match(input, 0, &budget).unwrap(),
                Some(0..input.len()),
                "{source}"
            );
        }
        for source in [".{0,80}error.{0,80}", ".{0,80}(error|fail|timeout).{0,80}"] {
            assert!(compile_extended(source, true).matches("é ERROR 日"));
        }
        assert!(compile(r".\{0,80\}error.\{0,80\}", true).matches("é ERROR 日"));
    }

    #[test]
    fn only_distinct_unicode_ranges_consume_space_again() {
        let repeated = r"\w{100}";
        assert!(compile_extended(repeated, false).matches(&"日".repeat(100)));
        let distinct = ('\u{1f600}'..='\u{1f61f}')
            .map(|c| format!(r"[\w{c}]"))
            .collect::<String>();
        assert!(matches!(
            super::unicode::Program::compile(&distinct, false, 1),
            Err(super::unicode::Error::Size)
        ));
    }

    #[test]
    fn ignoring_case_includes_uncased_letters_before_negation() {
        for name in ["upper", "lower"] {
            for parse in [compile, compile_extended] {
                assert!(parse(&format!("^[[:{name}:]]*$"), true).matches("東京Parisالقاهرة"));
                assert!(!parse(&format!("[^[:{name}:]]"), true).matches("東京Parisالقاهرة"));
                assert!(parse(&format!("[^[:{name}:]]"), true).matches("1"));
            }
        }
    }

    #[test]
    fn word_assertions_and_classes_agree_around_join_controls() {
        for parse in [compile, compile_extended] {
            for source in [r"\bمی\b\W\bروم\b", r"\<می\>\W\<روم\>", r"\bم\Bی\b"] {
                assert!(parse(source, false).matches("می\u{200c}روم"), "{source}");
            }
            assert!(!parse(r"می\B", false).matches("می\u{200c}روم"));
        }
    }

    #[test]
    fn only_source_nesting_counts_towards_the_limit() {
        for atom in [r"\w", "[[:digit:]]"] {
            let source = format!("{}{atom}{}", "(".repeat(15), ")".repeat(15));
            assert!(compile_extended(&source, false).matches("1"));
        }
    }

    #[test]
    fn extended_digits_and_bracket_syntax_do_not_depend_on_case_folding() {
        for fold in [false, true] {
            assert!(!compile_extended(r"\d+", fold).matches("۱۲۱"));
            assert!(compile_extended(r"\D+", fold).matches("۱۲۱"));
            for source in [r"[a&&b]", r"[a-z--b]+\s", r"[a~~b]\w"] {
                assert!(Pattern::extended("grep", source, fold).is_err(), "{source}");
            }
        }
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
            r"\w{1000000}".to_owned(),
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
