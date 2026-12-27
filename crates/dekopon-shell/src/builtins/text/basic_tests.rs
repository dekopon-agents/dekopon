use dekopon_process::ExitCode;

use super::{
    basic::{Refusal, translate},
    stream::run_bytes,
};
use crate::builtins::{Builtin, CommandFailure};

// What GNU grep 3.12 and GNU sed 4.10 print in a UTF-8 locale, with ⏎ for a newline:
// pattern ¦ input ¦ grep ¦ grep -o ¦ grep -v ¦ sed 's%pattern%X%g'
const GNU: &str = r#"
foo\|bar¦foo⏎bar⏎baz⏎¦foo⏎bar⏎¦foo⏎bar⏎¦baz⏎¦X⏎X⏎baz⏎
a.c¦abc⏎ac⏎a.c⏎¦abc⏎a.c⏎¦abc⏎a.c⏎¦ac⏎¦X⏎ac⏎X⏎
a\|b¦ab⏎xyz⏎¦ab⏎¦a⏎b⏎¦xyz⏎¦XX⏎xyz⏎
a*¦baa⏎x⏎⏎¦baa⏎x⏎⏎¦aa⏎¦¦XbX⏎XxX⏎X⏎
*a¦*a⏎a⏎**a⏎¦*a⏎**a⏎¦*a⏎*a⏎¦a⏎¦X⏎a⏎*X⏎
a**b¦aab⏎a*b⏎¦aab⏎a*b⏎¦aab⏎b⏎¦¦X⏎a*X⏎
\(*a\)¦*a⏎a⏎¦*a⏎¦*a⏎¦a⏎¦X⏎a⏎
x\|*a¦*a⏎x⏎¦*a⏎x⏎¦*a⏎x⏎¦¦X⏎X⏎
^*a¦*a⏎a⏎¦*a⏎¦*a⏎¦a⏎¦X⏎a⏎
a\{2\}¦aaa⏎a⏎¦aaa⏎¦aa⏎¦a⏎¦Xa⏎a⏎
a\{,2\}b¦aaab⏎b⏎¦aaab⏎b⏎¦aab⏎b⏎¦¦aX⏎X⏎
a\{2,\}¦aaaa⏎a⏎¦aaaa⏎¦aaaa⏎¦a⏎¦X⏎a⏎
a\{1,2\}\{2\}¦aaaaa⏎a⏎¦aaaaa⏎¦aaaa⏎¦a⏎¦Xa⏎a⏎
a*\?¦aab⏎b⏎¦aab⏎b⏎¦aa⏎¦¦XbX⏎XbX⏎
a\+¦baa⏎a+⏎¦baa⏎a+⏎¦aa⏎a⏎¦¦bX⏎X+⏎
ab\?c¦abc⏎ac⏎abbc⏎¦abc⏎ac⏎¦abc⏎ac⏎¦abbc⏎¦X⏎X⏎abbc⏎
\+a¦+a⏎a⏎¦+a⏎¦+a⏎¦a⏎¦X⏎a⏎
^\{1\}¦{1}⏎a⏎¦{1}⏎¦{1}⏎¦a⏎¦X⏎a⏎
(x)¦(x)⏎x⏎¦(x)⏎¦(x)⏎¦x⏎¦X⏎x⏎
f(a|b)¦f(a|b)⏎fa⏎¦f(a|b)⏎¦f(a|b)⏎¦fa⏎¦X⏎fa⏎
a+b¦a+b⏎aab⏎¦a+b⏎¦a+b⏎¦aab⏎¦X⏎aab⏎
colou?r¦colou?r⏎color⏎¦colou?r⏎¦colou?r⏎¦color⏎¦X⏎color⏎
a{2}¦a{2}⏎aa⏎¦a{2}⏎¦a{2}⏎¦aa⏎¦X⏎aa⏎
fn main()¦fn main() {⏎main⏎¦fn main() {⏎¦fn main()⏎¦main⏎¦X {⏎main⏎
\(ab\)*c¦ababc⏎c⏎ab⏎¦ababc⏎c⏎¦ababc⏎c⏎¦ab⏎¦X⏎X⏎ab⏎
\(ab\|cd\)\{2\}¦abcd⏎ab⏎¦abcd⏎¦abcd⏎¦ab⏎¦X⏎ab⏎
\(\)a¦a⏎b⏎¦a⏎¦a⏎¦b⏎¦X⏎b⏎
[]a]¦a]⏎b⏎¦a]⏎¦a⏎]⏎¦b⏎¦XX⏎b⏎
[^]a]¦a]b⏎]⏎¦a]b⏎¦b⏎¦]⏎¦a]X⏎]⏎
[\.]¦a.b\⏎ab⏎¦a.b\⏎¦.⏎\⏎¦ab⏎¦aXbX⏎ab⏎
[a\]b¦\b⏎a]b⏎¦\b⏎¦\b⏎¦a]b⏎¦X⏎a]b⏎
[a[]¦[a⏎b⏎¦[a⏎¦[⏎a⏎¦b⏎¦XX⏎b⏎
[a&&b]¦&⏎a⏎c⏎¦&⏎a⏎¦&⏎a⏎¦c⏎¦X⏎X⏎c⏎
[+--]¦a-b⏎,⏎.⏎¦a-b⏎,⏎¦-⏎,⏎¦.⏎¦aXb⏎X⏎.⏎
[a-]¦b-a⏎b⏎¦b-a⏎¦-⏎a⏎¦b⏎¦bXX⏎b⏎
[~~x]¦~⏎y⏎¦~⏎¦~⏎¦y⏎¦X⏎y⏎
[[:digit:]_]\+¦a_12⏎b⏎¦a_12⏎¦_12⏎¦b⏎¦aX⏎b⏎
[^[:space:]]*$¦a b⏎c ⏎¦a b⏎c ⏎¦b⏎¦¦a X⏎c X⏎
[$^*.]¦a$b⏎ab⏎¦a$b⏎¦$⏎¦ab⏎¦aXb⏎ab⏎
a^b¦a^b⏎ab⏎¦a^b⏎¦a^b⏎¦ab⏎¦X⏎ab⏎
a$b¦a$b⏎ab⏎¦a$b⏎¦a$b⏎¦ab⏎¦X⏎ab⏎
^$¦a⏎⏎b⏎¦⏎¦¦a⏎b⏎¦a⏎X⏎b⏎
^^¦^⏎a⏎¦^⏎¦^⏎¦a⏎¦X⏎a⏎
a$*¦a$$⏎a⏎¦a$$⏎a⏎¦a$$⏎a⏎¦¦X⏎X⏎
\(^a\)¦ba⏎ab⏎¦ab⏎¦a⏎¦ba⏎¦ba⏎Xb⏎
\(a$\)¦ab⏎ba⏎¦ba⏎¦a⏎¦ab⏎¦ab⏎bX⏎
b\|^a¦ca⏎ab⏎¦ab⏎¦a⏎b⏎¦ca⏎¦ca⏎XX⏎
$¦a⏎⏎¦a⏎⏎¦¦¦aX⏎X⏎
\^a\$¦^a$⏎a⏎¦^a$⏎¦^a$⏎¦a⏎¦X⏎a⏎
\.rs$¦a.rs⏎ars⏎a.rs.bak⏎¦a.rs⏎¦.rs⏎¦ars⏎a.rs.bak⏎¦aX⏎ars⏎a.rs.bak⏎
\bfoo\b¦a foo b⏎food⏎¦a foo b⏎¦foo⏎¦food⏎¦a X b⏎food⏎
\<foo¦foo⏎afoo⏎¦foo⏎¦foo⏎¦afoo⏎¦X⏎afoo⏎
foo\>¦afoo⏎foo1⏎¦afoo⏎¦foo⏎¦foo1⏎¦aX⏎foo1⏎
\Boo¦foo⏎oo⏎¦foo⏎¦oo⏎¦oo⏎¦fX⏎oo⏎
\w\+\s\w¦ab c⏎ab⏎¦ab c⏎¦ab c⏎¦ab⏎¦X⏎ab⏎
\W¦a-b⏎ab⏎¦a-b⏎¦-⏎¦ab⏎¦aXb⏎ab⏎
\b\w\+\b¦Núñez Ж日⏎!⏎¦Núñez Ж日⏎¦Núñez⏎Ж日⏎¦!⏎¦X X⏎!⏎
\W\+¦é—日⏎Ж⏎¦é—日⏎¦—⏎¦Ж⏎¦éX日⏎Ж⏎
[^[:alpha:]_]¦é_日!⏎Ж⏎¦é_日!⏎¦!⏎¦Ж⏎¦é_日X⏎Ж⏎
\bez\b¦Núñez⏎ez⏎¦ez⏎¦ez⏎¦Núñez⏎¦Núñez⏎X⏎
\S*¦a b⏎⏎¦a b⏎⏎¦a⏎b⏎¦¦X X⏎X⏎
\`a\'¦a⏎ab⏎¦a⏎¦a⏎¦ab⏎¦X⏎ab⏎
....-..-..¦on 2026-01-02⏎2026-1-2⏎¦on 2026-01-02⏎¦2026-01-02⏎¦2026-1-2⏎¦on X⏎2026-1-2⏎
2 \* 3\.5¦2 * 3.5⏎2  3x5⏎¦2 * 3.5⏎¦2 * 3.5⏎¦2  3x5⏎¦X⏎2  3x5⏎
\/\-\,\"¦/-,"⏎/⏎¦/-,"⏎¦/-,"⏎¦/⏎¦X⏎/⏎
é.¦xéa⏎ea⏎¦xéa⏎¦éa⏎¦ea⏎¦xX⏎ea⏎
[à-ü]¦é⏎e⏎¦é⏎¦é⏎¦e⏎¦X⏎e⏎
a\\b¦a\b⏎ab⏎¦a\b⏎¦a\b⏎¦ab⏎¦X⏎ab⏎
"#;

#[test]
fn basic_patterns_find_and_replace_what_gnu_grep_and_sed_do() {
    let rows: Vec<Vec<String>> = GNU
        .trim()
        .lines()
        .map(|row| {
            row.split('¦')
                .map(|field| field.replace('⏎', "\n"))
                .collect()
        })
        .collect();
    assert!(rows.len() >= 40);
    for row in &rows {
        let [pattern, input, found, only, inverted, replaced] = row.as_slice() else {
            panic!("a row has six fields: {row:?}");
        };
        let status = |selected: &str| match selected {
            "" => ExitCode::FAILURE,
            _ => ExitCode::SUCCESS,
        };
        let script = format!("s%{pattern}%X%g");
        for (command, arguments, expected, status) in [
            (Builtin::Grep, vec![pattern.as_str()], found, status(found)),
            (Builtin::Grep, vec!["-o", pattern], only, status(found)),
            (
                Builtin::Grep,
                vec!["-v", pattern],
                inverted,
                status(inverted),
            ),
            (Builtin::Sed, vec![&script], replaced, ExitCode::SUCCESS),
        ] {
            let (output, exit) =
                run_bytes(command, &arguments, input.as_bytes()).expect("the pattern is accepted");
            assert_eq!(
                (std::str::from_utf8(&output), exit),
                (Ok(expected.as_str()), status),
                "{arguments:?} on {input:?}"
            );
        }
    }
}

#[test]
fn a_plain_pattern_never_reaches_the_engine_or_its_length_limit() {
    let long = "a".repeat(100_000);
    for (pattern, input) in [
        (long.clone(), long.clone()),
        (format!("^{long}$"), long.clone()),
        (format!("{long}(b)"), format!("x{long}(b)")),
        (format!(r"{long}\."), format!("{long}.")),
    ] {
        let (output, _) = run_bytes(Builtin::Grep, &["-c", &pattern], input.as_bytes())
            .expect("a plain pattern has no length limit");
        assert_eq!(output, b"1\n");
    }
}

#[test]
fn what_a_basic_pattern_cannot_say_is_refused_by_name() {
    for (pattern, refusal) in [
        (r"\(a\)\1", Refusal::BackReference('1')),
        (r"\d", Refusal::Digit),
        (r"\t", Refusal::Tab),
        (r"\x41", Refusal::Escape('x')),
        (r"\A", Refusal::Escape('A')),
        (r"a\", Refusal::TrailingBackslash),
        (r"main\(", Refusal::UnclosedGroup),
        (r"main\)", Refusal::UnopenedGroup),
        (r"a\{x\}", Refusal::Count),
        (r"a\{1", Refusal::Count),
        (r"a\{\}", Refusal::Count),
        ("[ab", Refusal::UnclosedBracket),
        ("[]", Refusal::UnclosedBracket),
        ("[[:alpha:]", Refusal::UnclosedBracket),
        ("[:space:]", Refusal::BareClass("space".to_owned())),
        ("[[:word:]]", Refusal::ClassName("word".to_owned())),
        ("[[.-.]]", Refusal::Collation('.')),
        ("[z-a]", Refusal::Range),
        ("[[:alpha:]-z]", Refusal::Range),
    ] {
        assert_eq!(translate(pattern, 0).err(), Some(refusal), "{pattern}");
    }
    for (command, pattern) in [(Builtin::Grep, r"\(a\)\1"), (Builtin::Sed, r"s/\(a\)\1/x/")] {
        assert_eq!(
            run_bytes(command, &[pattern], b"aa\n"),
            Err(CommandFailure::usage(format!(
                r"{}: `\(a\)\1` uses the back-reference `\1`, which is not supported; split the line with `awk` and compare its parts there",
                command.name()
            )))
        );
    }
    for pattern in [r"[0-9]\{99999\}", r"a\{2,1\}"] {
        assert!(
            run_bytes(Builtin::Grep, &[pattern], b"a\n").is_err(),
            "{pattern}"
        );
    }
}

#[test]
fn a_line_of_operators_past_the_limit_is_refused_before_it_is_translated() {
    let ranges = "[!-\u{10ffff}]".repeat(200_000);
    let one_bracket = format!("[{}]", "!-\u{10ffff}".repeat(200_000));
    let anchored = format!("s/^{}/x/", "a".repeat(100_000));
    for (command, arguments) in [
        (Builtin::Grep, vec!["-i", ranges.as_str()]),
        (Builtin::Grep, vec!["-i", one_bracket.as_str()]),
        (Builtin::Sed, vec![anchored.as_str()]),
    ] {
        assert_eq!(
            run_bytes(command, &arguments, b"a\n"),
            Err(CommandFailure::usage(format!(
                "{}: a pattern takes the patterns with an operator such as `.` or `*` past 1024 bytes together, which is the limit; use `grep -F` for plain text",
                command.name()
            )))
        );
    }
}
