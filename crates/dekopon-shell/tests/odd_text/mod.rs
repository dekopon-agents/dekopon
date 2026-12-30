use std::collections::BTreeMap;

use crate::{builtins::test_support::NoCapabilities, in_place::Interpreter};
use dekopon_process::{CallBudget, Limits, TreeContext};
use serde::Deserialize;

#[path = "../../../dekopon-provider-sdk-testkit/src/odd_texts.rs"]
mod corpus;
mod record;

fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}

fn places(text: &str) -> Vec<(&'static str, String)> {
    let single = quote(text);
    let json = if serde_json::from_str::<serde_json::Value>(text).is_ok() {
        single.clone()
    } else {
        quote(&serde_json::to_string(text).unwrap())
    };
    let double = text
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('$', "\\$")
        .replace('`', "\\`");
    let mut end = "EOF".to_owned();
    while text.lines().any(|line| line == end) {
        end.push('_');
    }
    let mut scripts = vec![
        ("single", format!("printf '%s' {single}")),
        ("double", format!("printf '%s' \"{double}\"")),
        (
            "capture",
            format!("x=$(printf '%s' {single}); printf '%s' \"$x\""),
        ),
        ("heredoc", format!("cat <<'{end}'\n{text}\n{end}\n")),
        ("jq-pass", format!("printf '%s' {json} | jq -c .")),
    ];
    for (place, command) in [
        ("variable", r#"printf '%s' "$x""#),
        ("split", r#"printf '<%s>' $x"#),
        ("expanded-heredoc", "cat <<EOF\n$x\nEOF\n"),
        ("printf", r#"printf '<%s>' "$x" "" "$x""#),
        ("length", r#"printf '%s' "${#x}""#),
        ("list", r#"a=("$x" "" z); printf '<%s>' "${a[@]}""#),
        (
            "list-suffix",
            r#"a=("$x.rs" y.rs); printf '<%s>' "${a[@]%.rs}""#,
        ),
        (
            "list-prefix",
            r#"a=("p/$x" p/y); printf '<%s>' "${a[@]#p/}""#,
        ),
        (
            "list-replace",
            r#"a=("p$x" pp); printf '<%s>' "${a[@]/p/Y}""#,
        ),
        (
            "list-pattern",
            r#"a=("a$x" "b$x"); printf '<%s>' "${a[@]%"$x"}""#,
        ),
        ("suffix", r#"w="a$x"; printf '%s' "${w%"$x"}""#),
        ("prefix", r#"w="${x}a"; printf '%s' "${w#"$x"}""#),
        ("replace", r#"w="a${x}b"; printf '%s' "${w/"$x"/Y}""#),
        ("replacement", r#"w=a-b; printf '%s' "${w/-/"$x"}""#),
        ("equal", r#"[[ "$x" == "$x" ]]"#),
        ("literal", r#"[[ abc == "$x" ]]"#),
        (
            "case",
            r#"case "$x" in "$x") printf yes;; *) printf no;; esac"#,
        ),
        (
            "case-literal",
            r#"case abc in "$x") printf yes;; *) printf no;; esac"#,
        ),
        (
            "case-pattern",
            r#"case abc in $x) printf yes;; *) printf no;; esac"#,
        ),
        ("grep-fixed", r#"printf '%s\n' "x$x" abc | grep -F -- "$x""#),
        ("grep-empty", r#"printf '%s\n' "$x" | grep -q '^$'"#),
        (
            "grep-letter",
            r#"printf '%s\n' "$x" | grep -oE '[[:alpha:]]+'"#,
        ),
        ("sed", r#"printf '%s\n' "$x" | sed 's/./X/g'"#),
        (
            "sed-letter",
            r#"printf '%s\n' "$x" | sed -E 's/[^[:alpha:]]//g'"#,
        ),
        (
            "awk",
            r#"printf '%s\n' "$x" | awk '{ print length($0), $0 }'"#,
        ),
        (
            "awk-letter",
            r#"printf '%s\n' "$x" | awk '/[[:alpha:]]/ { print }'"#,
        ),
        ("cut", r#"printf '%s\n' "$x" | cut -f 2"#),
        ("jq-arg", r#"jq -nr --arg x "$x" '$x'"#),
        ("jq-word", r#"jq -nc --arg x "$x" '$x | [scan("\\w+")]'"#),
        ("jq-json", r#"jq -nc --arg x "$x" '$x | fromjson?'"#),
        (
            "jq-number",
            r#"jq -nc --arg x "$x" 'try ($x | tonumber) catch "invalid"'"#,
        ),
    ] {
        scripts.push((place, format!("x={single}\n{command}")));
    }
    scripts
}

#[derive(Deserialize)]
struct Difference {
    reason: String,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Case {
    texts: Vec<String>,
    places: Vec<String>,
    status: u8,
    output: String,
}

#[test]
fn odd_text_matches_bash() {
    let mut answers = BTreeMap::new();
    for row in include_str!("bash.jsonl").lines() {
        let (name, place, status, output): (&str, &str, u8, String) =
            serde_json::from_str(row).unwrap();
        assert!(
            answers.insert((name, place), (status, output)).is_none(),
            "duplicate answer for {name}/{place}"
        );
    }
    let differences: Vec<Difference> = serde_json::from_str(include_str!("known.json")).unwrap();
    let mut known = BTreeMap::new();
    for Difference { reason, cases } in &differences {
        assert!(!reason.trim().is_empty() && !cases.is_empty());
        for case in cases {
            assert!(
                !case.texts.is_empty() && !case.places.is_empty(),
                "{reason}"
            );
            for name in &case.texts {
                for place in &case.places {
                    let key = (name.as_str(), place.as_str());
                    assert!(
                        known.insert(key, (case, reason)).is_none(),
                        "duplicate exception for {key:?}"
                    );
                }
            }
        }
    }
    let limits = Limits::default();
    let threads = crate::test_threads();
    let shell = Interpreter::new(limits, threads.clone());
    let mut failures = Vec::new();
    for (name, text) in corpus::odd_texts() {
        for (place, script) in places(text) {
            let key = (name, place);
            let bash = answers
                .remove(&key)
                .unwrap_or_else(|| panic!("missing {key:?}"));
            let tree = TreeContext::new(limits, CallBudget::new(1), threads.clone());
            let result = shell.run_child(&script, None, &NoCapabilities, &tree);
            assert_eq!(result.dropped_bytes, 0, "{key:?}");
            let actual = (
                result.exit_code.get(),
                String::from_utf8(result.output).unwrap(),
            );
            match known.remove(&key) {
                Some((_, reason)) if actual == bash => failures.push(format!(
                    "{name}/{place} now matches Bash, remove the exception for {reason}"
                )),
                Some((case, reason)) if actual.0 != case.status || actual.1 != case.output => {
                    failures.push(format!(
                        "{name}/{place} got {actual:?}, expected ({}, {:?}) because {reason}",
                        case.status, case.output
                    ));
                }
                None if actual != bash => failures.push(format!(
                    "{name}/{place} got {actual:?}, Bash returned {bash:?}"
                )),
                Some(_) | None => {}
            }
        }
    }
    failures.extend(
        answers
            .keys()
            .map(|key| format!("unused Bash answer {key:?}")),
    );
    failures.extend(known.keys().map(|key| format!("unused exception {key:?}")));
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}
