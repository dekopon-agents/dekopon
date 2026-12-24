use clap::{Arg, ArgAction, Command};

use crate::builtins::{
    CommandFailure, files, named_files, parse_flags_or, text::lines::parse_count, unsupported_flag,
};

use super::{Pattern, check_extended_length, check_list_entries};

#[derive(Clone, Copy)]
pub(crate) enum GrepMode {
    Lines,
    Count,
    Names,
    Quiet,
}

#[derive(Clone, Copy)]
pub(crate) enum ContextFlag {
    Absent,
    Given,
}

#[derive(Clone, Copy)]
enum Matcher {
    Basic,
    Extended,
    Fixed,
}

pub(crate) struct GrepConfig {
    invert: bool,
    number: bool,
    pub(crate) only_matching: bool,
    pub(crate) max_count: usize,
    pub(crate) mode: GrepMode,
    pub(crate) before: usize,
    pub(crate) after: usize,
    pub(crate) context: ContextFlag,
    patterns: Vec<Pattern>,
}

impl GrepConfig {
    pub(crate) fn parse(
        arguments: &[String],
        directory_search: Option<&str>,
    ) -> Result<(Self, Vec<String>), CommandFailure> {
        let mut grammar = Command::new("grep");
        for (id, short, long) in [
            ("invert", 'v', "invert-match"),
            ("ignore", 'i', "ignore-case"),
            ("count", 'c', "count"),
            ("number", 'n', "line-number"),
            ("extended", 'E', "extended-regexp"),
            ("fixed", 'F', "fixed-strings"),
            ("only", 'o', "only-matching"),
            ("quiet", 'q', "quiet"),
            ("names", 'l', "files-with-matches"),
        ] {
            grammar = grammar.arg(
                Arg::new(id)
                    .short(short)
                    .long(long)
                    .action(ArgAction::SetTrue),
            );
        }
        for (id, short, long) in [
            ("after", 'A', "after-context"),
            ("before", 'B', "before-context"),
            ("context", 'C', "context"),
            ("max", 'm', "max-count"),
        ] {
            grammar = grammar.arg(Arg::new(id).short(short).long(long).num_args(1));
        }
        let grammar = grammar
            .arg(
                Arg::new("expression")
                    .short('e')
                    .long("regexp")
                    .num_args(1)
                    .allow_hyphen_values(true)
                    .action(ArgAction::Append),
            )
            .arg(Arg::new("pattern").required_unless_present("expression"))
            .arg(files());
        let matches = parse_flags_or(grammar, arguments, "grep", |flag| {
            match (flag, directory_search) {
                (
                    "-r" | "-R" | "--recursive" | "--dereference-recursive",
                    Some(directory_search),
                ) => CommandFailure::usage(format!(
                    "grep: option not yet supported: {flag}; {directory_search}"
                )),
                (_, Some(_) | None) => {
                    unsupported_flag("grep", flag, crate::builtins::Builtin::Grep.help())
                }
            }
        })?;
        let first_word = matches.get_one::<String>("pattern").cloned();
        let mut files = named_files(&matches);
        let pattern = match matches.get_many::<String>("expression") {
            Some(expressions) => {
                files.splice(0..0, first_word);
                let expressions: Vec<_> = expressions.map(String::as_str).collect();
                expressions.join("\n")
            }
            None => {
                first_word.ok_or_else(|| CommandFailure::usage("grep: a pattern is required"))?
            }
        };
        let count = |id: &'static str| {
            matches
                .get_one::<String>(id)
                .map(|n| parse_count("grep", n))
                .transpose()
        };
        let matcher = match (matches.get_flag("extended"), matches.get_flag("fixed")) {
            (true, true) => {
                return Err(CommandFailure::usage("grep: -E and -F cannot be combined"));
            }
            (true, false) => Matcher::Extended,
            (false, true) => Matcher::Fixed,
            (false, false) => Matcher::Basic,
        };
        let context = count("context")?.unwrap_or(0);
        let common = matches.index_of("context");
        let side = |id: &'static str| -> Result<usize, CommandFailure> {
            Ok(if matches.index_of(id) > common {
                count(id)?.unwrap_or(0)
            } else {
                context
            })
        };
        Ok((
            Self {
                mode: if matches.get_flag("quiet") {
                    GrepMode::Quiet
                } else if matches.get_flag("names") {
                    GrepMode::Names
                } else if matches.get_flag("count") {
                    GrepMode::Count
                } else {
                    GrepMode::Lines
                },
                before: side("before")?,
                after: side("after")?,
                context: if ["after", "before", "context"]
                    .iter()
                    .any(|id| matches.contains_id(id))
                {
                    ContextFlag::Given
                } else {
                    ContextFlag::Absent
                },
                invert: matches.get_flag("invert"),
                number: matches.get_flag("number"),
                only_matching: matches.get_flag("only"),
                max_count: count("max")?.unwrap_or(usize::MAX),
                patterns: compile_patterns(&pattern, matches.get_flag("ignore"), matcher)?,
            },
            files,
        ))
    }

    pub(crate) fn selects(
        &self,
        line: &str,
        budget: &crate::limits::Budget,
    ) -> Result<bool, CommandFailure> {
        for pattern in &self.patterns {
            budget.check_deadline()?;
            if pattern.matches_charged(line, budget)? {
                return Ok(!self.invert);
            }
        }
        Ok(self.invert)
    }

    pub(crate) fn number(&self) -> bool {
        self.number
    }

    pub(crate) fn next_match(
        &self,
        line: &str,
        from: usize,
        budget: &crate::limits::Budget,
    ) -> Result<Option<std::ops::Range<usize>>, dekopon_process::LimitExceeded> {
        let mut next = None;
        for pattern in &self.patterns {
            budget.check_deadline()?;
            next = next
                .into_iter()
                .chain(pattern.first_match(line, from, budget)?)
                .min_by_key(|range| (range.start, std::cmp::Reverse(range.end)));
        }
        Ok(next)
    }
}

fn compile_patterns(
    pattern: &str,
    ignore_case: bool,
    matcher: Matcher,
) -> Result<Vec<Pattern>, CommandFailure> {
    match matcher {
        Matcher::Extended => check_extended_length("grep", pattern)?,
        Matcher::Basic | Matcher::Fixed => check_list_entries(
            "grep",
            pattern,
            '\n',
            "patterns, one per line",
            "split them between several greps",
        )?,
    }
    let mut used_bytes = 0;
    pattern
        .split('\n')
        .map(|line| match matcher {
            Matcher::Basic => Pattern::basic("grep", line, ignore_case, &mut used_bytes),
            Matcher::Extended => Pattern::extended("grep", line, ignore_case),
            Matcher::Fixed => Ok(Pattern::fixed(line, ignore_case)),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use dekopon_process::ExitCode;
    use serde_json::{Value, json};

    use crate::builtins::{Builtin, CommandFailure, CommandResult, text::stream::run_test};

    fn grep(arguments: &[&str], input: Value) -> CommandResult {
        run_test(Builtin::Grep, arguments, input).expect("grep runs")
    }

    #[test]
    fn selects_matching_lines_from_a_string() {
        let result = grep(&["ell"], json!("hello\nworld\nshell"));
        assert_eq!(result.value, json!("hello\nshell"));
        assert_eq!(result.status, ExitCode::SUCCESS);
    }

    #[test]
    fn accepts_separate_text_lines() {
        let result = grep(&["b"], json!("alpha\nbravo"));
        assert_eq!(result.value, json!("bravo"));
    }

    #[test]
    fn no_match_exits_one_and_emits_nothing_like_real_grep() {
        let result = grep(&["zzz"], json!("hello"));
        assert_eq!(result.status, ExitCode::FAILURE);
        assert_eq!(result.value, Value::Null);
    }

    #[test]
    fn supports_invert_ignore_case_count_and_number() {
        assert_eq!(grep(&["-v", "o"], json!("foo\nbar")).value, json!("bar"));
        assert_eq!(grep(&["-i", "FOO"], json!("foo")).value, json!("foo"));
        assert_eq!(grep(&["-c", "o"], json!("foo\nbar\nboo")).value, json!(2));
        assert_eq!(
            grep(&["-n", "o"], json!("foo\nbar\nboo")).value,
            json!("1:foo\n3:boo")
        );
    }

    #[test]
    fn each_line_of_a_pattern_is_its_own_pattern() {
        let input = json!("apple\nbanana\ncherry");
        for flags in [&[][..], &["-E"][..]] {
            let with = |extra: &[&'static str]| {
                let mut arguments = flags.to_vec();
                arguments.extend_from_slice(extra);
                arguments.push("apple\ncherry");
                grep(&arguments, input.clone()).value
            };
            assert_eq!(with(&[]), json!("apple\ncherry"), "{flags:?}");
            assert_eq!(with(&["-c"]), json!(2), "{flags:?}");
            assert_eq!(with(&["-v"]), json!("banana"), "{flags:?}");
        }
    }

    #[test]
    fn each_line_of_an_e_pattern_compiles_on_its_own() {
        let failure = run_test(Builtin::Grep, &["-E", "a(\n)b"], json!("a\nb"))
            .expect_err("neither line is a regex on its own");
        assert!(
            format!("{failure:?}").contains("closing ')'"),
            "{failure:?}"
        );
        let input = json!("apple\nbanana\ncherry");
        for pattern in [
            "(?x)apple # note\ncherry",
            "(?P<fruit>apple)\n(?P<fruit>cherry)",
        ] {
            assert_eq!(
                grep(&["-E", pattern], input.clone()).value,
                json!("apple\ncherry"),
                "{pattern:?}"
            );
        }
    }

    #[test]
    fn the_e_length_limit_covers_the_whole_multi_line_argument() {
        let pattern = vec!["a"; 600].join("\n");
        let failure = run_test(Builtin::Grep, &["-E", &pattern], json!("a"))
            .expect_err("the limit is on the argument, not each line");
        assert!(format!("{failure:?}").contains("the limit"), "{failure:?}");
    }

    #[test]
    fn patterns_past_the_limit_are_refused_by_count() {
        for flags in [&[][..], &["-F"][..]] {
            let with = |newlines: usize| {
                let pattern = format!("{}b", "a\n".repeat(newlines));
                let mut arguments = flags.to_vec();
                arguments.push(&pattern);
                run_test(Builtin::Grep, &arguments, json!("b\nc"))
            };
            assert_eq!(with(65_535).expect("at the limit").value, json!("b"));
            assert_eq!(
                with(65_536).expect_err("one over"),
                CommandFailure::usage(
                    "grep: 65537 patterns, one per line; the limit is 65536, so split them between several greps"
                )
            );
        }
    }

    #[test]
    fn operators_are_limited_over_all_patterns_together_and_plain_lines_are_not_counted() {
        let plain = "plain text\n".repeat(1000);
        let with = |operators: usize| {
            let pattern = format!("{plain}{}", "[0-9]{9}.\n".repeat(operators));
            run_test(Builtin::Grep, &["-e", &pattern, "-e", "a.c"], json!("x"))
        };
        assert!(with(100).is_ok());
        assert_eq!(
            with(200).expect_err("2000 bytes of operators"),
            CommandFailure::usage(
                "grep: `[0-9]{9}.` takes the patterns with an operator such as `.` or `*` past 1024 bytes together, which is the limit; use `grep -F` for plain text"
            )
        );
        let half = ".".repeat(600);
        assert!(run_test(Builtin::Grep, &["-e", &half], json!("x")).is_ok());
        assert!(
            run_test(Builtin::Grep, &["-e", &half, "-e", &half], json!("x")).is_err(),
            "each expression fits and the two together do not"
        );
    }

    #[test]
    fn a_basic_pattern_folds_letters_outside_ascii() {
        for (pattern, line) in [
            ("zoë.x", "ZOË.X"),
            ("[é]a", "ÉA"),
            (r"[а-я]\{2,\}!", "ПРИВЕТ!"),
            ("[à-ÿ]b", "ÉB"),
            ("ος.*", "ΟΣ"),
        ] {
            assert_eq!(
                grep(&["-oi", pattern], json!(line)).value,
                json!(line),
                "{pattern}"
            );
            assert_eq!(
                grep(&[pattern], json!(line)).status,
                ExitCode::FAILURE,
                "{pattern}"
            );
        }
    }

    #[test]
    fn e_gives_one_pattern_or_several_and_leaves_every_word_a_file() {
        let input = json!("apple\nbanana\n--flag");
        for (arguments, expected) in [
            (&["-e", "apple"][..], "apple"),
            (&["-e", "apple", "-e", "b.n"], "apple\nbanana"),
            (&["-e", "--flag"], "--flag"),
            (&["-ne--flag"], "3:--flag"),
            (&["--regexp=banana"], "banana"),
            (&["-F", "-e", "b.n", "-e", "le"], "apple"),
            (&["-E", "-e", "b(a|x)n", "-e", "z"], "banana"),
            (&["-v", "-e", "a", "-e", "z"], ""),
        ] {
            let result = grep(arguments, input.clone());
            let shown = result.value.as_str().unwrap_or_default();
            assert_eq!(shown, expected, "{arguments:?}");
        }
        let words = ["one.txt", "-e", "x", "two.txt"].map(str::to_owned);
        let (_, files) = super::GrepConfig::parse(&words, None).expect("both words are files");
        assert_eq!(files, ["one.txt", "two.txt"]);
    }

    #[test]
    fn grouped_flags_apply_and_two_hyphens_end_the_options() {
        let input = json!("apple\n--=X\n-in");
        for (arguments, expected) in [
            (&["-in", "APPLE"][..], "1:apple"),
            (&["-in", "--", "--=x"], "2:--=X"),
            (&["--", "-in"], "-in"),
        ] {
            assert_eq!(
                grep(arguments, input.clone()).value,
                json!(expected),
                "{arguments:?}"
            );
        }
        assert!(run_test(Builtin::Grep, &["-in", "--=x"], input).is_err());
    }

    #[test]
    fn unsupported_flags_are_rejected_by_name() {
        let failure = run_test(Builtin::Grep, &["-w", "a"], json!("a"))
            .expect_err("word matching is not implemented");
        assert!(format!("{failure:?}").contains("-w"), "{failure:?}");
    }

    #[test]
    fn the_e_flag_matches_with_the_regex_engine() {
        assert_eq!(
            grep(&["-E", "[0-9]"], json!("port 8080\nno digits")).value,
            json!("port 8080")
        );
        assert_eq!(
            grep(&["-E", "^ba(r|z)$"], json!("bar\nbaz\nbarn")).value,
            json!("bar\nbaz")
        );
        assert_eq!(
            grep(&["-c", "-E", r"\d"], json!("a1\nb2\ncc")).value,
            json!(2)
        );
        assert_eq!(
            grep(&["-v", "-E", "[0-9]"], json!("a1\ncc")).value,
            json!("cc")
        );
        assert_eq!(
            grep(&["-i", "-E", "^A+$"], json!("aaa")).value,
            json!("aaa")
        );
    }

    #[test]
    fn an_uncompilable_e_pattern_fails_rather_than_matching_nothing() {
        let failure = run_test(Builtin::Grep, &["-E", "a("], json!("a("))
            .expect_err("an unclosed group is not a literal");
        assert!(
            format!("{failure:?}").contains("closing ')'"),
            "{failure:?}"
        );
    }
}
