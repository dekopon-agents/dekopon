// Unlike Bash on purpose: pipeline diagnostics follow stdout unless a redirect joins the streams,
// a syntax error on any line stops the whole script, the last stage of a pipe keeps its variables,
// and outside $(...) nounset, like wait for an unknown job, exits 1 and not 127.

use super::*;
use std::{
    io::Read,
    process::{Command, Stdio},
    time::Instant,
};

const IFS_TEST: dekopon_process::ThreadName = dekopon_process::ThreadName::new("sh-ifs-test");
const ORACLE_LOCALE: &str = if cfg!(target_os = "macos") {
    "en_US.UTF-8"
} else {
    "C.UTF-8"
};

fn bash_output(script: &str, directory: &std::path::Path) -> std::process::Output {
    let prefix = r#"[[ ${BASH_VERSINFO[0]}.${BASH_VERSINFO[1]} == 5.2 ]] || exit 98
shopt -s lastpipe
set +m
probe() { [[ $1 == args ]] || return 99; shift; printf '%s\0' "$#"; for arg in "$@"; do printf '%s\0' "$arg"; done; }
"#;
    let mut child = Command::new(dekopon_test_support::bash_52())
        .current_dir(directory)
        .args(["--noprofile", "--norc", "-c", &format!("{prefix}{script}")])
        .env_remove("BASH_ENV")
        .env("LC_ALL", ORACLE_LOCALE)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start the Bash 5.2 oracle");
    let deadline = Instant::now() + Duration::from_secs(10);
    let stdout = child.stdout.take().expect("Bash stdout");
    let stderr = child.stderr.take().expect("Bash stderr");
    let (stdout, stderr, status) = std::thread::scope(|scope| {
        let collect = |stream: Box<dyn Read + Send>| {
            let mut bytes = Vec::new();
            stream
                .take(64 * 1024)
                .read_to_end(&mut bytes)
                .expect("Bash output");
            bytes
        };
        let [out, err] = super::shell_threads().reserve().unwrap();
        let out = out
            .spawn(scope, IFS_TEST, move || collect(Box::new(stdout)))
            .unwrap();
        let err = err
            .spawn(scope, IFS_TEST, move || collect(Box::new(stderr)))
            .unwrap();
        let status = loop {
            if let Some(status) = child.try_wait().expect("Bash status") {
                break status;
            }
            if Instant::now() >= deadline {
                child.kill().expect("kill the owned Bash process");
                child.wait().expect("reap Bash");
                panic!("Bash oracle exceeded its deadline: {script}");
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        (
            out.join().expect("stdout reader"),
            err.join().expect("stderr reader"),
            status,
        )
    });
    assert!(stdout.len() < 64 * 1024, "bounded oracle output");
    std::process::Output {
        stdout,
        stderr,
        status,
    }
}

fn bash(script: &str) -> Vec<Vec<Vec<u8>>> {
    let std::process::Output {
        stdout,
        stderr,
        status,
    } = bash_output(script, std::path::Path::new("."));
    assert!(
        status.success(),
        "Bash 5.2 oracle status {status}: {script}: {stderr:?}"
    );
    assert!(stderr.is_empty(), "Bash diagnostic: {script}: {stderr:?}");
    let mut parts = stdout.split(|byte| *byte == 0);
    let mut calls = Vec::new();
    while let Some(count) = parts.next().filter(|part| !part.is_empty()) {
        let count: usize = std::str::from_utf8(count)
            .expect("argument count")
            .parse()
            .expect("numeric count");
        calls.push(
            (0..count)
                .map(|_| parts.next().expect("argument bytes").to_vec())
                .collect(),
        );
    }
    calls
}

enum Diagnostics {
    Compare,
    AgentOnly,
}

fn compare_result(script: &str, diagnostics: Diagnostics) {
    compare_result_pair(script, script, diagnostics);
}

fn compare_result_pair(script: &str, reference: &str, diagnostics: Diagnostics) {
    let scratch = tempfile::tempdir().expect("Bash scratch directory");
    let expected = bash_output(reference, scratch.path());
    let actual = run(script);
    let stdout = run(&format!("{{ {script}\n}} 2>/dev/null")).output;
    assert_eq!(
        stdout.as_bytes(),
        expected
            .stdout
            .strip_suffix(b"\n")
            .unwrap_or(&expected.stdout),
        "stdout: {script}"
    );
    assert_eq!(
        Some(i32::from(actual.exit_code.get())),
        expected.status.code(),
        "exit code: {script}"
    );
    if let Diagnostics::Compare = diagnostics {
        assert_eq!(
            actual.output == stdout,
            expected.stderr.is_empty(),
            "empty stderr: {script}"
        );
    }
}

#[test]
fn short_option_values_keep_the_leading_equals_as_in_bash() {
    for script in [
        r#"printf 'token=abc\nmode=fast\nfast\n' > f
v=$(head -n 1 f | cut -d= -f2); echo "token: [$v]"
grep -c -e=fast f
printf 'x\ny\n' | nl -s="#,
        "echo a=b | cut -d= -f1",
        r#"echo a=b | cut -d"=" -f1"#,
        "echo a=b | cut -f2 -d=",
        r"printf 'a=1\n1\n' | grep -oe=.",
        r"printf 'a=1\n1\n' | grep -ce=1",
        "echo b | xargs -I= echo a=c",
        "echo a=b | cut -d '=' -f2",
        "echo a,b | cut -d, -f2",
        r"printf 'a=1\n1\n' | grep -e '=1'",
        r"printf 'a\nb\n' | grep -ea",
        "echo a=b | awk -F= '{print $2}'",
        r"printf 'a\nb\nc\n' | head -n2",
        r"printf 'a==é\r\na=é\nb=2' | grep -c -e==é -e=2",
        "echo ae=b | grep -eae=b",
        "echo x-e=1 | grep -e -e=1",
        "echo x-e=1 | grep -- -e=1",
        "echo b | xargs -I= echo -I=",
    ] {
        compare_result(script, Diagnostics::Compare);
    }
    assert_eq!(output("echo a=b | cut --delimiter== -f2"), "b");
    assert_eq!(output(r"printf 'a\nb\n' | grep --regexp=a"), "a");
    assert_eq!(output("echo x-e=1 | grep --regexp -e=1"), "x-e=1");
    assert_eq!(output(r"printf 'a\nb\nc\n' | head --lines=2"), "a\nb");
    assert_eq!(code("cut -d"), 2);
}

#[test]
fn file_input_and_piping_both_streams_match_bash() {
    for script in [
        "sort < f",
        "while read -r l; do echo \"[$l]\"; done < f",
        "x=$(< f); echo \"$x\"",
        "cat < nope; echo $?",
        "{ echo a; echo b >&2; } |& sort",
        "cat < /dev/null",
        "if true; then cat; fi < f",
        "case x in x) cat;; esac < f",
        "{ cat; } < f",
        "[[ a < b ]] < f && echo yes",
        "name=f; < \"$name\" sort",
        "{ echo a; echo b >&2; } 2>/dev/null |& sort",
        "{ echo err >&2; echo out; } |& cat",
        "cat nope 2>/dev/null |& grep -q .; echo $?",
        "{ echo a; echo b >&2; } > out |& cat; echo marker; cat out",
        "x=$(< nope); echo \"$? [$x]\"",
    ] {
        compare_result(
            &format!("printf 'b\\na\\n' > f; {script}"),
            Diagnostics::Compare,
        );
    }
}

#[test]
fn later_redirects_leave_earlier_files_created_or_truncated_as_in_bash() {
    for script in [
        "echo stale > log; echo hello 2>log |& cat; cat log",
        "echo stale > log; echo hello 2>log 2>&1 | cat; cat log",
        "echo stale > a; echo new > a > b; cat a; cat b",
        "echo hidden > created > /dev/null; cat created",
    ] {
        compare_result(script, Diagnostics::Compare);
    }
}

#[test]
fn a_later_redirect_can_log_to_an_earlier_target_as_in_bash() {
    for command in ["echo body", "{ echo body; }"] {
        for redirects in [r#"2>>log >"$(pick)" 2>&1"#, r#"2>log >"$(pick)""#] {
            compare_result(
                &format!(
                    "pick() {{ echo selected >>log; echo out; }}; {command} {redirects}; cat log; cat out"
                ),
                Diagnostics::Compare,
            );
        }
    }
}

#[test]
fn an_inner_pipeline_inherits_the_enclosing_redirect_as_in_bash() {
    let group = r#"{ printf 'x\ny\n' | while read l; do echo "p $l" >&2; echo "$l"; done; }"#;
    for script in [
        format!("{group} 2>&1 | tail -n 1"),
        format!("f() {group}; f >log 2>&1; cat log"),
        format!(r#"echo "$({group} 2>&1)""#),
        format!(r#"echo "$({group} 2>&1 | tail -n 1)""#),
        format!("{{ {group}; }} 2>&1 | cat"),
        format!("{group} 2>/dev/null"),
        format!("{group} 2>err; echo ---; cat err"),
        r#"{ echo x | { read l; echo progress >&2; echo "$l"; false; }; } 2>&1"#.to_owned(),
    ] {
        compare_result(&script, Diagnostics::Compare);
    }
}

#[test]
fn an_inner_pipeline_reports_errors_before_later_inputs_as_in_bash() {
    for script in [
        "{ echo result | head -n 1 missing -; } 2>&1 | tail -n 1",
        r"echo result >ok; { printf 'missing\nok\n' | xargs -n 1 cat; } 2>&1 | tail -n 1",
        "echo result >ok; { echo x | cat ok missing ok; } >log 2>&1; sed 's/.*missing.*/missing/' log",
        r#"echo "$({ echo result | head -n 1 missing -; } 2>&1)" | tail -n 1"#,
        "{ echo x | type echo ./missing true; } 2>&1 | sed 's/.*missing.*/missing/'",
        r#"declare -A m; k=; { echo x | echo "${m[$k]:-result}"; } 2>&1 | tail -n 1"#,
    ] {
        compare_result(script, Diagnostics::Compare);
    }
}

#[test]
fn a_redirected_pipeline_keeps_output_and_file_errors_in_operand_order_as_in_bash() {
    for command in ["head -n 1", "grep result"] {
        for operands in ["- missing", "missing -"] {
            let pipeline = format!("echo result | {command} {operands} >log");
            compare_result(
                &format!(
                    "{pipeline} 2>&1; status=$?; sed 's/.*missing.*/missing/' log; exit $status"
                ),
                Diagnostics::Compare,
            );
            for separate in [
                format!("{pipeline} 2>err; status=$?"),
                format!("{{ {pipeline}; status=$?; }} >err 2>&1"),
            ] {
                compare_result(
                    &format!(
                        "{separate}; cat log; echo ---; sed 's/.*missing.*/missing/' err; exit $status"
                    ),
                    Diagnostics::Compare,
                );
            }
        }
    }
}

#[test]
fn lines_sent_to_stderr_keep_operand_order_in_a_combined_pipeline_as_in_bash() {
    for (name, args) in [("grep", "result"), ("head", "-n 1")] {
        let normalize = format!("sed 's/^{name}: .*missing.*/missing/'");
        for operands in ["- missing", "missing -"] {
            let pipeline = format!("echo result | {name} {args} {operands} >&2");
            for (open, close) in [("{", "}"), ("f() {", "}; f")] {
                let enclosing = format!("{open} {pipeline}; {close}");
                for script in [
                    format!("{enclosing} 2>&1 | tail -n 1 | {normalize}"),
                    format!(
                        "{open} {pipeline}; status=$?; echo status=$status; {close} 2>&1 | {normalize}"
                    ),
                    format!("{enclosing} >log 2>&1; {normalize} log"),
                    format!("{enclosing} 2>/dev/null | cat"),
                ] {
                    compare_result(&script, Diagnostics::Compare);
                }
            }
        }
    }
}

#[test]
fn a_stderr_only_pipe_keeps_file_errors_in_operand_order_as_in_bash() {
    for (name, args, status, result) in [
        ("grep", "result", 2, "ok:result"),
        ("head", "-n 1", 1, "==> ok <==\nresult"),
    ] {
        for (operands, stream) in [
            ("ok missing", format!("{result}\nmissing")),
            ("missing ok", format!("missing\n{result}")),
        ] {
            let command = format!("{name} {args} {operands} >&2");
            let producer = format!("{{ {command}; echo done; }} | sort");
            let report = format!("echo hidden; {command}; s=$?; echo status=$s >&2");
            let reported = format!("{stream}\nstatus={status}");
            let last = stream.lines().last().unwrap();
            for (body, reader, expected) in [
                (&command, "cat", stream.as_str()),
                (&command, "tail -n 1", last),
                (&producer, "cat", stream.as_str()),
                (&producer, "tail -n 1", last),
                (&report, "cat", reported.as_str()),
            ] {
                let script = format!(
                    "echo result >ok; {{ {body}; }} 2>&1 >/dev/null | {reader} >out; \
                     p=$?; sed 's/^{name}: .*missing.*/missing/' out; exit $p"
                );
                compare_result(&script, Diagnostics::Compare);
                let actual = run(&script);
                assert_eq!(actual.exit_code, ExitCode::SUCCESS, "{script}");
                assert_eq!(actual.output, expected, "{script}");
            }
        }
    }
}

#[test]
fn a_stderr_only_pipe_limits_lines_and_file_errors_together() {
    let result = run_with(
        r"echo result >ok; { grep result ok missing >&2; echo extra >&2; } 2>&1 >/dev/null |
          sed 's/^grep: .*missing.*/missing/' | tr '\n' ':'",
        Limits {
            max_output_lines: 2,
            ..Limits::default()
        },
    );
    assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
    assert_eq!(
        result.output,
        "ok:result:missing:... redirected diagnostics truncated ...:"
    );
}

#[test]
fn lines_sent_to_stderr_keep_operand_order_in_a_separate_log_as_in_bash() {
    for (name, args, status, result) in [
        ("grep", "result", 2, "(standard input):result"),
        ("head", "-n 1", 1, "==> standard input <==\nresult"),
    ] {
        let normalize = format!("sed 's/^{name}: .*missing.*/missing/'");
        for (operands, log) in [
            ("- missing", format!("{result}\nmissing")),
            ("missing -", format!("missing\n{result}")),
        ] {
            let last = log.lines().last().unwrap();
            let expected = format!("{status}\n{last}\n{log}\n---\n{log}");
            let pipeline = format!("echo result | {name} {args} {operands}");
            let read = format!("tail -n 1 log | {normalize}; {normalize} log");
            for (open, close) in [("{", "}"), ("f() {", "}; f")] {
                let report = r#"status=$?; echo "$status""#;
                for group in [
                    format!("{open} {pipeline} >&2; {report}; {read}; {close} 2>log"),
                    format!("{open} {pipeline} 2>log >&2; {report}; {read}; {close}"),
                    format!("{{ {open} {pipeline} >&2; {report}; {close} | cat; {read}; }} 2>log"),
                ] {
                    let script = format!("{group}; echo ---; {normalize} log");
                    compare_result(&script, Diagnostics::Compare);
                    assert_eq!(output(&script), expected, "{script}");
                }
            }
        }
    }
}

#[test]
fn a_pipeline_producer_reads_its_inherited_error_log_as_in_bash() {
    let twice = "bad\n---\nbad";
    for (script, expected) in [
        (
            "{ echo x | while read x; do echo bad >&2; cat log; done | sort; } 2>log; echo ---; cat log",
            twice,
        ),
        (
            "{ echo x | while read x; do echo bad >&2; cat log; done; } 2>log; echo ---; cat log",
            twice,
        ),
        (
            "echo x | while read x; do echo bad >&2; cat log; done 2>log | sort; echo ---; cat log",
            twice,
        ),
        (
            "echo old >log; { echo x | while read x; do echo bad >&2; cat log; done | sort; } 2>>log; echo ---; cat log",
            "bad\nold\n---\nold\nbad",
        ),
        (
            "{ { echo bad >&2; cat log; } | sort; } 2>log; echo ---; cat log",
            twice,
        ),
        (
            "f() { echo bad >&2; cat log; }; { f | sort; } 2>log; echo ---; cat log",
            twice,
        ),
        (
            "{ { echo first >&2; cat log; echo last >&2; } | sort; echo after >&2; } 2>log; echo ---; cat log",
            "first\n---\nfirst\nlast\nafter",
        ),
        (
            "{ { echo first >&2; { echo inner >&2; true; } | { sort; echo last >&2; }; cat log; } | sort; } 2>log; echo ---; cat log",
            "first\ninner\nlast\n---\nfirst\ninner\nlast",
        ),
    ] {
        compare_result(script, Diagnostics::Compare);
        let result = run(script);
        assert_eq!(result.exit_code, ExitCode::SUCCESS, "{script}");
        assert_eq!(result.output, expected, "{script}");
    }
}

#[test]
fn a_piped_loop_can_report_a_failed_operand_from_its_inherited_log_as_in_bash() {
    let script = r#"{ echo missing | while read x; do grep ok "$x" || tail -n 1 log; done | sort; } 2>log; echo ---; cat log"#;
    let scratch = tempfile::tempdir().unwrap();
    let reference = bash_output(script, scratch.path());
    assert!(reference.status.success());
    assert!(reference.stderr.is_empty());
    let missing = "grep: missing: No such file or directory";
    assert_eq!(
        reference.stdout,
        format!("{missing}\n---\n{missing}\n").as_bytes()
    );
    let result = run(script);
    assert_eq!(result.exit_code, ExitCode::SUCCESS);
    assert_eq!(
        result.output,
        output(&format!("{{ {script}; }} 2>/dev/null"))
    );
    let missing = MISSING_DIAGNOSTIC.replacen("cat:", "grep:", 1);
    assert_eq!(result.output, format!("{missing}\n---\n{missing}"));
}

#[test]
fn pipeline_stages_keep_flushed_and_pending_diagnostics_in_order() {
    for tail in ["", " | sort"] {
        let script = format!(
            "echo old >log; {{ echo before >&2;
                {{ echo a >&2; true; echo b >&2; }} |
                {{ sort >/dev/null; echo c >&2; true; echo d >&2; }}{tail};
                echo after >&2; }} 2>>log; cat log"
        );
        compare_result(&script, Diagnostics::Compare);
        assert_eq!(output(&script), "old\nbefore\na\nb\nc\nd\nafter");
    }
}

#[test]
fn pipeline_stages_keep_the_final_commands_error_after_eof() {
    for (extra, status) in [("", 2), ("true;", 0)] {
        let script = format!(
            "{{ {{ echo first >&2; cat log; }} | {{ sort; grep ok missing; {extra} }};
                echo status=$?; }} 2>log; echo ---; sed 's/^grep: .*missing.*/missing/' log"
        );
        compare_result(&script, Diagnostics::Compare);
        assert_eq!(
            output(&script),
            format!("first\nstatus={status}\n---\nfirst\nmissing")
        );
    }
}

fn compare_failure_report(finish: &str, expected: &str) {
    let script = format!(
        r#"{{ printf 'a\nb\n' | while read x; do
        echo "checking $x" >>log; grep ok "$x" || tail -n 1 log
    done | {finish}; }} 2>>log;
    sed 's/^grep: \([ab]\): .*/missing \1/' log"#
    );
    compare_result(&script, Diagnostics::Compare);
    for shell in [
        Interpreter::new(Limits::default(), shell_threads()),
        Interpreter::new(Limits::default(), shell_threads()).with_tool_output(Default::default()),
    ] {
        let result = shell.run(&script, &Fixture::default());
        assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
        assert_eq!(result.output, expected, "{script}");
    }
}

#[test]
fn mixed_appends_keep_progress_and_errors_in_pipeline_order_as_in_bash() {
    compare_failure_report(
        "{ sort >report; echo done >>log; }",
        "checking a\nmissing a\nchecking b\nmissing b\ndone",
    );
}

#[test]
fn replacing_the_log_after_sort_keeps_each_failure_once_as_in_bash() {
    for tail in ["", " | cat"] {
        compare_failure_report(
            &format!("{{ sort -u >report; cat report >log; }}{tail}"),
            "missing a\nmissing b",
        );
    }
}

#[test]
fn replacing_the_log_in_a_nested_pipeline_keeps_only_the_last_report_and_later_writes() {
    let script = "echo original >log; { {
        { echo first >&2; echo progress >>log; } |
        { sort; echo draft >log; echo second >&2; echo progress >>log; } |
        { sort; echo report >log; echo third >&2; };
        cat log;
    } | { sort; echo done >>log; }; } 2>>log; echo ---; cat log";
    compare_result(script, Diagnostics::Compare);
    assert_eq!(output(script), "report\nthird\n---\nreport\nthird\ndone");
}

#[test]
fn replacing_the_log_keeps_the_budget_spent_on_earlier_diagnostics() {
    for limits in [
        Limits {
            max_output_lines: 2,
            ..Limits::default()
        },
        Limits {
            max_output_bytes: 128,
            ..Limits::default()
        },
    ] {
        for (start, end) in [
            ("{ echo first >&2; } | { sort;", "}"),
            ("{ echo first >&2; true; } | { sort;", "} | cat"),
            ("{ echo first >&2;", "} | cat"),
            (
                "{ { echo first >&2; echo progress >>log; } | { sort;",
                "}; } | cat",
            ),
        ] {
            let script = format!(
                r"echo original >log; {{ {start} echo progress >>log; echo report >log;
                    echo second{} >&2; echo done >>log; {end};
                    echo after >&2; }} 2>>log;
                sed 's/^second0*$/second/' log | tr '\n' ':'",
                "0".repeat(115)
            );
            let result = run_with(&script, limits);
            assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
            assert_eq!(
                result.output, "report:second:done:... redirected diagnostics truncated ...:",
                "{script}"
            );
        }
    }
}

#[test]
fn mixed_appends_survive_nested_joins_as_in_bash() {
    let script = "echo old >log; { {
        { echo first >&2; echo progress >>log; } |
        { sort; echo second >&2; echo done >>log; echo last >&2; };
        cat log;
    } | { sort; echo end >>log; }; } 2>>log; echo ---; cat log";
    compare_result(script, Diagnostics::Compare);
    assert_eq!(
        output(script),
        "done\nfirst\nlast\nold\nprogress\nsecond\n---\nold\nfirst\nprogress\nsecond\ndone\nlast\nend"
    );
}

#[test]
fn mixed_appends_charge_only_diagnostics_to_the_shared_budget() {
    let second = format!("echo second{} >&2", "0".repeat(115));
    for limits in [
        Limits {
            max_output_lines: 2,
            ..Limits::default()
        },
        Limits {
            max_output_bytes: 128,
            ..Limits::default()
        },
    ] {
        for (extra, log) in [
            ("", "done:... redirected diagnostics truncated ...:"),
            (
                "echo third >&2;",
                "... redirected diagnostics truncated ...:done:",
            ),
        ] {
            let first = "echo first >&2; echo progress >>log";
            let rest = format!("{second}; {extra} echo done >>log");
            for pipeline in [
                format!("{{ {first}; {rest}; }} | sort"),
                format!("{{ {first}; }} | {{ sort; {rest}; }}"),
            ] {
                let script = format!(
                    r"{{ {pipeline}; echo after >&2; }} 2>>log;
                    sed 's/^second0*$/second/' log | tr '\n' ':'"
                );
                let result = run_with(&script, limits);
                assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
                assert_eq!(
                    result.output,
                    format!("first:progress:second:{log}"),
                    "{script}"
                );
            }
        }
    }
}

#[test]
fn pipeline_stages_spend_one_log_budget_even_after_eof() {
    for limits in [
        Limits {
            max_output_lines: 2,
            ..Limits::default()
        },
        Limits {
            max_output_bytes: 128,
            ..Limits::default()
        },
    ] {
        let script = format!(
            r"{{ {{ echo first >&2; cat log; }} |
                {{ sort >/dev/null; echo second{} >&2; echo third >&2; true; }};
                echo after >&2; }} 2>log; sed 's/^second0*$/second/' log | tr '\n' ':'",
            "0".repeat(115)
        );
        let result = run_with(&script, limits);
        assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
        assert_eq!(
            result.output,
            "first:second:... redirected diagnostics truncated ...:"
        );
    }
}

#[test]
fn a_pipeline_producer_shares_the_inherited_log_budget_through_join() {
    for limits in [
        Limits {
            max_output_lines: 2,
            ..Limits::default()
        },
        Limits {
            max_output_bytes: 128,
            ..Limits::default()
        },
    ] {
        for extra in ["", "echo é >&2;", "echo é >&2; true;"] {
            let result = run_with(
                &format!(
                    r"{{ echo before >&2; {{ echo {} >&2; cat log >snapshot; {extra} }} | sort;
                    echo é >&2 | sort; echo after >&2; }} 2>log;
                  cat snapshot log | sed 's/^00*$/zeros/' | tr '\n' ':'",
                    "0".repeat(119)
                ),
                limits,
            );
            assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
            assert_eq!(
                result.output,
                "before:zeros:before:zeros:... redirected diagnostics truncated ...:",
                "{extra}"
            );
        }
    }
}

#[test]
fn lines_sent_to_stderr_share_the_file_errors_budget_across_flushes() {
    for (pipe, redirect) in [("", ">log 2>&1"), ("", "2>log"), (" | cat", "2>log")] {
        let result = run_with(
            &format!(
                r"echo result >ok; {{ echo result | grep result - missing ok >&2{pipe}; echo extra >&2; }} {redirect};
                  sed 's/^grep: .*missing.*/missing/' log | tr '\n' ':'"
            ),
            Limits {
                max_output_lines: 2,
                ..Limits::default()
            },
        );
        assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
        assert_eq!(
            result.output,
            "(standard input):result:missing:... redirected diagnostics truncated ...:"
        );
    }
}

#[test]
fn a_separate_redirect_inside_a_shared_group_defers_lines_until_all_inputs_are_read() {
    let result = run("{ echo result | head -n 1 - log >log; } >outer 2>&1; cat log");
    assert_eq!(
        result.output,
        "==> standard input <==\nresult\n\n==> log <=="
    );
}

#[test]
fn xargs_reports_a_child_diagnostic_before_the_next_child_writes() {
    let result = run("{ echo bogus list | xargs -n 1 probe; } 2>&1");
    assert_eq!(result.exit_code.get(), 123);
    assert_eq!(
        result.output,
        "error: unrecognized subcommand 'bogus'\n\nUsage: probe <COMMAND>\n[\"a\",\"b\"]"
    );
}

#[test]
fn an_inner_pipeline_spends_one_stderr_budget_across_flushes() {
    let script = r#"{ printf '1\n2\n3\n' | while read l; do
        echo "processing input line number #$l" >&2
        echo "$l"
    done; } >log 2>&1; sed 's/^processing.*#/p /' log | tr '\n' ':'"#;
    compare_result(script, Diagnostics::Compare);
    for limits in [
        Limits {
            max_output_lines: 2,
            ..Limits::default()
        },
        Limits {
            max_output_bytes: 64,
            ..Limits::default()
        },
    ] {
        let result = run_with(script, limits);
        assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
        assert_eq!(
            result.output,
            "p 1:1:p 2:2:3:... redirected diagnostics truncated ...:"
        );
    }
}

#[test]
fn script_results_match_bash_even_on_failure() {
    for script in ["false & wait", "set -e; false; echo no"] {
        compare_result(script, Diagnostics::AgentOnly);
    }
    for script in [
        "false",
        "false | true",
        "set -o pipefail; false | true",
        "exit 3",
        r#"set -u; x=$(echo $nope); echo "$? on""#,
        r#"set -u; echo "[$(echo $nope)]"; echo "$? on""#,
        "set -eu; x=$(echo $nope); echo on",
        r#"x=$(echo ${nope?gone}); echo "$? on""#,
        r#"printf 'two\n\n'; exit 3"#,
    ] {
        compare_result(script, Diagnostics::Compare);
    }
}

#[test]
#[should_panic(expected = "stdout:")]
fn the_result_comparison_rejects_different_stdout() {
    compare_result_pair("echo a", "echo b", Diagnostics::Compare);
}

#[test]
#[should_panic(expected = "exit code:")]
fn the_result_comparison_rejects_different_exits() {
    compare_result_pair("false", "true", Diagnostics::Compare);
}

#[test]
#[should_panic(expected = "empty stderr:")]
fn the_result_comparison_rejects_extra_stderr() {
    compare_result_pair("echo error >&2", "true", Diagnostics::Compare);
}

pub(super) fn compare(script: &str) {
    compare_pair(script, script, "named regression");
}

fn argv_calls(fixture: &Fixture) -> Vec<Vec<Vec<u8>>> {
    fixture
        .calls
        .lock()
        .iter()
        .filter(|(capability, _)| capability == "fixture.argv")
        .map(|(_, args)| {
            args.as_array()
                .expect("argv")
                .iter()
                .map(|arg| arg.as_str().expect("text").as_bytes().to_vec())
                .collect()
        })
        .collect()
}

pub(super) fn compare_pair(script: &str, reference: &str, context: &str) -> bool {
    let expected = bash(reference);
    let fixture = Fixture::default();
    let result = Interpreter::new(Limits::default(), super::shell_threads()).run(script, &fixture);
    let actual = argv_calls(&fixture);
    if let Some(first_invalid) = expected
        .iter()
        .position(|call| call.iter().any(|bytes| std::str::from_utf8(bytes).is_err()))
    {
        assert_eq!(
            actual,
            expected[..first_invalid],
            "{context}: refuse before invoking malformed argv"
        );
        assert_eq!(
            result.exit_code,
            ExitCode::SYNTAX,
            "{context}: {script}: {result:?}"
        );
        assert_eq!(
            result.output, "dekopon-shell: IFS: Bash would produce a field that is not valid UTF-8",
            "{context}: {script}"
        );
        eprintln!("{context}: explicit UTF-8 refusal; raw Bash={expected:?}");
        true
    } else {
        assert_eq!(
            result.exit_code,
            ExitCode::SUCCESS,
            "{context}: {script}: {result:?}"
        );
        assert_eq!(
            actual, expected,
            "{context}: exact argument counts and bytes: {script}"
        );
        false
    }
}

#[test]
fn selected_default_literals_split_but_command_literals_and_quoted_defaults_do_not() {
    let script = r#"IFS=,; unset x; probe args ${x:-a,b}; probe args a,b; probe args ${x:-"a,b"}"#;
    assert_eq!(
        bash(script),
        vec![
            vec![b"a".to_vec(), b"b".to_vec()],
            vec![b"a,b".to_vec()],
            vec![b"a,b".to_vec()]
        ]
    );
    compare(script);
}

#[test]
fn ifs_delimiters_and_read_remainders_match_bash() {
    for script in [
        r#"IFS=,; v=',a,,b,'; probe args $v "$v""#,
        "IFS=' ,'; v=' , a , , b, '; probe args $v",
        r#"IFS=; f() { probe args $@; probe args $*; probe args "$@"; probe args "$*"; }; f 'a b' '' c"#,
        r#"printf '%s\n' 'a,b,' | { IFS=, read x; probe args "$?" "$x"; }"#,
        r#"printf '%s\n' 'a,b,' | { IFS=, read x y; probe args "$?" "$x" "$y"; }"#,
        r#"printf '%s\n' ' a,b ' | { IFS=, read; probe args "$?" "$REPLY"; }"#,
        r#"printf '%s' 'a,b' | { IFS=, read x y; probe args "$?" "$x" "$y"; }"#,
        r#"printf '%s\n' 'a\,b,c' | { IFS=, read x y; probe args "$?" "$x" "$y"; }"#,
        r#"printf '%s\n%s\n' 'a\' 'b,c' | { IFS=, read x y; probe args "$?" "$x" "$y"; }"#,
        r#"IFS=,; f() { local IFS; v='a,b c'; probe args $v; unset IFS; probe args $v; }; f; probe args "$IFS""#,
        r#"IFS=,; v=$(IFS=:; printf 'a:b'); probe args "$IFS" "$v""#,
        r#"probe args "${x:-pre$(printf 'a\nb')post}""#,
    ] {
        compare(script);
    }
}

fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\"'\"'"))
}

fn array_of(elements: &[&str]) -> String {
    let words: Vec<_> = elements.iter().copied().map(quote).collect();
    format!("arr=({});", words.join(" "))
}

#[test]
fn generated_ifs_expansions_reads_and_scopes_match_real_bash() {
    const SEED: u64 = 0x4946_535f_4241_5348;
    let mut state = SEED;
    let policies = [
        None,
        Some(""),
        Some(" "),
        Some("\t"),
        Some("\n"),
        Some(" \t\n"),
        Some(","),
        Some(":"),
        Some(" ,"),
        Some(", \t\n"),
        Some(":,"),
        Some(";;"),
        Some("é"),
        Some("é, "),
        Some("💠"),
        Some("\r\u{b}"),
    ];
    let alphabet = [
        "a", "b", " ", "\t", "\n", ",", ":", ";", "é", "💠", "\\", "'", "\r", "\u{b}",
    ];
    let mut cases = 0;
    let mut utf8_refusals = 0;
    eprintln!("IFS corpus seed={SEED:#x}; generated scenarios=4096");
    for (policy, ifs) in policies.iter().enumerate() {
        for form in 0..32 {
            for edge in 0..8 {
                let mut random = String::new();
                for _ in 0..12 {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    random.push_str(alphabet[(state as usize) % alphabet.len()]);
                }
                let separator = ifs.unwrap_or(" \t\n");
                let value = match edge {
                    0 => String::new(),
                    1 => separator.repeat(3),
                    2 => format!("{separator}{random}"),
                    3 => format!("{random}{separator}"),
                    4 => format!("a{separator}{separator}b"),
                    5 => format!("{separator}a{separator}b{separator}"),
                    6 => "a\\,b\\ c\\\nd\\".to_owned(),
                    7 => random,
                    _ => unreachable!(),
                };
                let setup = match ifs {
                    Some(ifs) => format!("IFS={};", quote(ifs)),
                    None => "unset IFS;".to_owned(),
                };
                let mut prefix = format!("{setup}v={};", quote(&value));
                if (15..=18).contains(&form) {
                    prefix.push_str(&array_of(&[&value, "", "tail ,é"]));
                }
                let body = match form {
                    0 => "probe args $v".to_owned(),
                    1 => "probe args ${v}".to_owned(),
                    2 => "probe args ${missing:-$v}".to_owned(),
                    3 => "probe args $(printf '%s' \"$v\")".to_owned(),
                    4 => "probe args pre${v}post".to_owned(),
                    5 => "probe args ${v}${v}".to_owned(),
                    6 => "probe args ${v}\"\"".to_owned(),
                    7 => "probe args \"\"${v}".to_owned(),
                    8 => "probe args \"$v\"".to_owned(),
                    9 => "probe args \"${missing:-$v}\"".to_owned(),
                    10 => "probe args \"$(printf '%s' \"$v\")\"".to_owned(),
                    11..=14 => {
                        let expansion = ["$@", "$*", "\"$@\"", "\"$*\""][form - 11];
                        format!("f() {{ probe args {expansion}; }}; f \"$v\" '' 'tail ,é'")
                    }
                    15..=18 => {
                        let expansion = ["${arr[@]}", "${arr[*]}", "\"${arr[@]}\"", "\"${arr[*]}\""][form - 15];
                        format!("probe args {expansion}")
                    }
                    19..=24 => {
                        let (read, variables) = match form {
                            19 => ("read a", "\"$a\""),
                            20 => ("read a b", "\"$a\" \"$b\""),
                            21 => ("read a b c", "\"$a\" \"$b\" \"$c\""),
                            22 => ("read a b c d", "\"$a\" \"$b\" \"$c\" \"$d\""),
                            23 => ("read", "\"$REPLY\""),
                            24 => ("read -r a", "\"$a\""),
                            _ => unreachable!(),
                        };
                        let format = if edge % 2 == 0 { "%s\\n" } else { "%s" };
                        format!("printf '{format}' \"$v\" | {{ {read}; probe args \"$?\" {variables}; }}")
                    }
                    25 => "printf '%s\\n' \"$v\" | { IFS=: read a b; probe args \"$?\" \"$a\" \"$b\"; }; probe args \"${IFS-unset}\"".to_owned(),
                    26 => "f() { local IFS=,; probe args $v; unset IFS; probe args $v; }; f; probe args $v \"${IFS-unset}\"".to_owned(),
                    27 => "g() { probe args $v; }; f() { local IFS=:; g; }; f; g".to_owned(),
                    28 => "x=$(IFS=:; printf '%s' \"$v\"); probe args $x \"${IFS-unset}\"".to_owned(),
                    29 => "printf '%s\\n%s\\n' \"$v\" 'tail' | while read -r a b; do probe args \"$a\" \"$b\"; done".to_owned(),
                    30 => "copy=pre${v}post; [[ $copy == \"pre${v}post\" ]] && probe args \"$copy\"; case $v in \"$v\") probe args \"$v\";; esac; captured=$(cat <<EOF\n$v\nEOF\n); probe args \"$captured\"".to_owned(),
                    31 => "probe args ${missing:-a,b:é} ${missing:-\"a,b:é\"} a,b:é".to_owned(),
                    _ => unreachable!(),
                };
                let context =
                    format!("seed={SEED:#x} case={cases} policy={policy} form={form} edge={edge}");
                let script = format!("{prefix}{body}");
                if compare_pair(&script, &script, &context) {
                    utf8_refusals += 1;
                }
                cases += 1;
            }
        }
    }
    eprintln!(
        "IFS corpus: {cases} scenarios; {} exact Bash agreements; {utf8_refusals} explicit UTF-8 refusals",
        cases - utf8_refusals
    );
    assert!(cases - utf8_refusals >= 2000);
    assert_eq!(cases, 4096, "fixed generated corpus size; seed={SEED:#x}");
}

#[test]
fn quoted_arrays_refuse_when_bash_would_emit_invalid_utf8() {
    let script = r#"IFS='é'; arr=('' '' 'tail ,é'); probe args "${arr[@]}""#;
    assert!(compare_pair(
        script,
        script,
        "Bash 5.2 multibyte quoted array"
    ));
}

#[test]
fn protected_defaults_refuse_when_bash_would_emit_invalid_utf8() {
    let script = r#"IFS='é'; probe args ${missing:-"a,b:é"}"#;
    assert!(compare_pair(
        script,
        script,
        "Bash 5.2 multibyte protected default"
    ));
}

#[test]
fn adjacent_empty_ifs_fields_spend_the_step_budget() {
    let script = format!("IFS=,; v='{}'; probe args $v", ",".repeat(100));
    let outcome = run_with(
        &script,
        Limits {
            max_steps: 20,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(
        outcome.output.contains("step budget exhausted"),
        "{outcome:?}"
    );
}

#[test]
fn a_read_joins_its_continued_lines() {
    use std::io::Write as _;

    // The writer must fit its payload into macOS's 8,192-byte socket buffer before reading starts.
    for lines in [3, 200] {
        let limits = Limits::default();
        let (reader, mut writer) = std::os::unix::net::UnixStream::pair().expect("script stdin");
        let stdin = dekopon_shell::ChildStdin::adopt(reader).expect("adopt script stdin");
        writer.set_nonblocking(true).expect("bound stdin write");
        writer
            .write_all(b"12345678\\\n".repeat(lines).as_slice())
            .expect("continued input lines");
        drop(writer);
        let tree = dekopon_process::TreeContext::new(
            limits,
            dekopon_process::CallBudget::new(1),
            super::shell_threads(),
        );
        let outcome = Interpreter::new(limits, super::shell_threads()).run_child(
            "read x; echo \"$x\"",
            Some(stdin),
            &Fixture::default(),
            &tree,
        );
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
        assert_eq!(
            outcome.output,
            format!("{}\n", "12345678".repeat(lines)).as_bytes()
        );
    }
}

#[test]
fn review_post_whitespace_leading_byte_collision_refuses_expansion() {
    assert!(compare_pair(
        "IFS=' é'; v='a à'; probe args $v",
        "IFS=' é'; v='a à'; probe args $v",
        "shared UTF-8 leading byte in expansion"
    ));
}

#[test]
fn review_post_whitespace_leading_byte_collision_refuses_read() {
    let script = "IFS=' é'; printf '%s' 'a à' | { read a b; probe args \"$a\" \"$b\"; }";
    assert!(compare_pair(
        script,
        script,
        "shared UTF-8 leading byte in read"
    ));
}

#[test]
fn review_word_splits_after_later_ifs_assignment() {
    for script in [
        "unset IFS; v=a,b; probe args $v${IFS:=,}",
        "unset IFS; v=a,b; probe args ${v}${IFS:=,}",
        "unset IFS; v=a,b; probe args ${missing:-$v}${IFS:=,}",
        "unset IFS; v=a,b; probe args $(printf '%s' \"$v\")${IFS:=,}",
        "unset IFS; v=a,b; probe args \"$v\"${IFS:=,}",
        "unset IFS; probe args a,b${IFS:=,}",
        "unset IFS; probe args ${missing:-\"a,b\"}${IFS:=,}",
        "unset IFS; v=a,b; probe args $v$(IFS=:; printf ':')${IFS:=,}; probe args \"$IFS\"",
    ] {
        compare(script);
    }
}

#[test]
fn review_descendant_unset_removes_the_outer_local_binding() {
    compare("IFS=,; g() { unset IFS; IFS=';'; }; f() { local IFS=:; g; }; f; probe args \"$IFS\"");
}

#[test]
fn review_repeated_bare_local_preserves_the_existing_value() {
    compare("IFS=,; f() { local IFS=:; local IFS; probe args \"$IFS\"; }; f; probe args \"$IFS\"");
}

#[test]
fn review_unset_function_prefix_reveals_the_enclosing_binding() {
    for script in [
        "IFS=,; f() { unset IFS; probe args \"${IFS-unset}\"; }; IFS=: f; probe args \"$IFS\"",
        "IFS=,; f() { local IFS; probe args \"${IFS-unset}\"; }; IFS=: f; probe args \"$IFS\"",
        "IFS=,; f() { IFS=: local IFS; probe args \"${IFS-unset}\"; }; f; probe args \"$IFS\"",
        "IFS=,; f() { local IFS=:; IFS=';' unset IFS; probe args \"${IFS-unset}\"; }; f; probe args \"$IFS\"",
        "IFS=,; f() { unset IFS; IFS=';'; }; IFS=: f; probe args \"$IFS\"",
        "IFS=,; g() { unset IFS; probe args \"${IFS-unset}\"; }; f() { local IFS=';'; IFS=: g; probe args \"$IFS\"; }; f; probe args \"$IFS\"",
    ] {
        compare(script);
    }
}

// Bash 5.2 splits on IFS bytes, so when a character shares a byte with IFS its fields depend on the
// C library and on the signedness of `char`: these rows pin what x86_64 glibc gives and are
// compared with Bash only there.
const SHARED_BYTE_RESULTS: &[(usize, Option<&[&str]>)] = &[
    (0, None),
    (1, Some(&["a à"])),
    (2, None),
    (3, None),
    (4, None),
    (5, Some(&["a", ""])),
    (6, Some(&["a é"])),
    (7, Some(&["a", ""])),
    (8, Some(&["a", "", ""])),
    (9, Some(&["a", "", "", ""])),
    (20, None),
    (21, Some(&["a à b"])),
    (22, None),
    (23, None),
    (24, None),
    (25, Some(&["a", ""])),
    (26, Some(&["a à"])),
    (27, Some(&["a", ""])),
    (28, Some(&["a", "", ""])),
    (29, Some(&["a", "", "", ""])),
    (30, Some(&["a", ""])),
    (31, Some(&["a é"])),
    (32, Some(&["a", ""])),
    (33, Some(&["a", "", ""])),
    (34, Some(&["a", "", "", ""])),
    (40, Some(&["a", "💠"])),
    (41, Some(&["a 💠"])),
    (42, Some(&["a", "💠"])),
    (43, Some(&["a", "💠", ""])),
    (44, Some(&["a", "💠", "", ""])),
    (45, Some(&["a", "", "b"])),
    (46, Some(&["a à b"])),
    (47, None),
    (48, Some(&["a", "", "b"])),
    (49, Some(&["a", "", "b", ""])),
    (50, Some(&["a", "à"])),
    (51, Some(&["a à"])),
    (52, Some(&["a", "à"])),
    (53, Some(&["a", "à", ""])),
    (54, Some(&["a", "à", "", ""])),
    (60, None),
    (61, Some(&["a 💡"])),
    (62, None),
    (63, None),
    (64, None),
    (65, Some(&["a", "", "", ""])),
    (66, Some(&["a 💠"])),
    (67, None),
    (68, None),
    (69, Some(&["a", "", "", ""])),
    (70, Some(&["a", "à", "b"])),
    (71, Some(&["a à b"])),
    (72, Some(&["a", "à b"])),
    (73, Some(&["a", "à", "b"])),
    (74, Some(&["a", "à", "b", ""])),
    (75, Some(&["a", ""])),
    (76, Some(&["a à"])),
    (77, Some(&["a", ""])),
    (78, Some(&["a", "", ""])),
    (79, Some(&["a", "", "", ""])),
    (80, Some(&["a", ""])),
    (81, Some(&["a é"])),
    (82, Some(&["a", ""])),
    (83, Some(&["a", "", ""])),
    (84, Some(&["a", "", "", ""])),
    (85, None),
    (86, Some(&["a 💡"])),
    (87, None),
    (88, None),
    (89, None),
    (90, Some(&["a", "", "", ""])),
    (91, Some(&["a 💠"])),
    (92, None),
    (93, None),
    (94, Some(&["a", "", "", ""])),
    (95, Some(&["a", "", "b"])),
    (96, Some(&["a à b"])),
    (97, None),
    (98, Some(&["a", "", "b"])),
    (99, Some(&["a", "", "b", ""])),
];

fn shares_ifs_bytes(ifs: &str, value: &str) -> bool {
    value
        .chars()
        .filter(|character| !character.is_ascii())
        .any(|character| {
            let mut encoded = [0; 4];
            character
                .encode_utf8(&mut encoded)
                .bytes()
                .any(|byte| ifs.as_bytes().contains(&byte))
        })
}

fn assert_pinned(script: &str, expected: Option<&[&str]>, context: &str) {
    let fixture = Fixture::default();
    let result = Interpreter::new(Limits::default(), super::shell_threads()).run(script, &fixture);
    let actual = argv_calls(&fixture);
    if let Some(args) = expected {
        assert_eq!(
            result.exit_code,
            ExitCode::SUCCESS,
            "{context}: {script}: {result:?}"
        );
        let args: Vec<Vec<u8>> = args.iter().map(|arg| arg.as_bytes().to_vec()).collect();
        assert_eq!(actual, vec![args], "{context}: pinned fields: {script}");
    } else {
        assert!(
            actual.is_empty(),
            "{context}: refuse before invoking: {script}"
        );
        assert_eq!(
            result.exit_code,
            ExitCode::SYNTAX,
            "{context}: {script}: {result:?}"
        );
        assert_eq!(
            result.output, "dekopon-shell: IFS: Bash would produce a field that is not valid UTF-8",
            "{context}: {script}"
        );
    }
}

#[test]
fn generated_ifs_review_edges_match_real_bash() {
    let mut cases = 0;
    let mut refused = 0;
    let mut pinned = SHARED_BYTE_RESULTS.iter().copied();
    for ifs in [" é", " éĠ", " 💠", " é💠"] {
        for value in ["a à", "a é", "a 💡", "a 💠", " a à b "] {
            for names in 0..=4 {
                let prefix = format!("IFS={};v={};", quote(ifs), quote(value));
                let body = if names == 0 {
                    "probe args $v".to_owned()
                } else {
                    let names = ["a", "b", "c", "d"][..names].join(" ");
                    let args = names
                        .split(' ')
                        .map(|name| format!("\"${name}\""))
                        .collect::<Vec<_>>()
                        .join(" ");
                    format!("printf '%s' \"$v\" | {{ read {names}; probe args {args}; }}")
                };
                let script = format!("{prefix}{body}");
                let context = format!("UTF-8 review case={cases}");
                if shares_ifs_bytes(ifs, value) {
                    let (case, expected) =
                        pinned.next().expect("a pinned result per shared-byte row");
                    assert_eq!(case, cases, "pinned rows follow the matrix order");
                    assert_pinned(&script, expected, &context);
                    if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
                        compare_pair(&script, &script, &context);
                    }
                    refused += usize::from(expected.is_none());
                } else {
                    refused += usize::from(compare_pair(&script, &script, &context));
                }
                cases += 1;
            }
        }
    }
    assert_eq!(pinned.next(), None, "every pinned row has a matrix case");
    for initial in [None, Some(""), Some(",")] {
        for final_ifs in [",", ":", "é", " "] {
            for form in 0..14 {
                let setup = initial.map_or_else(
                    || "unset IFS;".to_owned(),
                    |ifs| format!("IFS={};", quote(ifs)),
                );
                let change = format!("${{IFS:={}}}", quote(final_ifs));
                let prefix = format!("{setup}v='a,b:é c';");
                let body = match form {
                    0 => format!("probe args $v{change}"),
                    1 => format!("probe args a,b:é{change}"),
                    2 => format!("probe args \"$v\"{change}"),
                    3 => format!("probe args ${{missing:-$v}}{change}"),
                    4 => format!("probe args ${{missing:-\"a,b:é\"}}{change}"),
                    5 => format!("probe args $(printf '%s' \"$v\"){change}"),
                    6 => format!("probe args $v$(IFS=:; printf ':'){change}; probe args \"$IFS\""),
                    7..=9 => {
                        let expansion = ["$@", "$*", "\"$@\""][form - 7];
                        format!("f() {{ probe args {expansion}{change}; }}; f \"$v\" '' tail")
                    }
                    10..=13 => {
                        let expansion =
                            ["${arr[@]}", "${arr[*]}", "\"${arr[@]}\"", "\"${arr[*]}\""][form - 10];
                        format!("probe args {expansion}{change}")
                    }
                    _ => unreachable!(),
                };
                let array = if form >= 10 {
                    "arr=('a,b:é c' '' tail);"
                } else {
                    ""
                };
                let script = format!("{prefix}{array}{body}");
                refused += usize::from(compare_pair(
                    &script,
                    &script,
                    &format!("final-IFS review case={cases}"),
                ));
                cases += 1;
            }
        }
    }
    eprintln!(
        "IFS review matrix: {cases} scenarios; {} exact Bash agreements; {refused} explicit UTF-8 refusals",
        cases - refused
    );
    assert_eq!(cases, 268);
}

#[test]
fn quoted_array_assignments_do_not_resplit_multibyte_characters() {
    compare("IFS=é; arr=(é tail); value=\"${arr[@]}\"; probe args \"$value\"");
}

#[test]
fn compound_quoted_positionals_refuse_malformed_bash_fields() {
    for form in [r#""x$@""#, r#""$@x""#, r#"x"$@""#, r#""$@"x"#, r#""$@$@""#] {
        let script = format!("IFS=é; f() {{ probe args {form}; }}; f é");
        assert!(compare_pair(
            &script,
            &script,
            "compound quoted positional expansion"
        ));
    }
    compare("IFS=é; f() { probe args \"$@\"; }; f é '' tail");
    compare("IFS=,; f() { probe args \"x$@\"; }; f a,b '' tail");
}

#[test]
fn prefix_bindings_do_not_authorize_top_level_return() {
    let result = run("IFS=: return 7; echo reached:$?");
    assert_eq!(result.exit_code, ExitCode::SUCCESS);
    assert_eq!(
        result.output,
        "dekopon-shell: return: only valid inside a function or a file run with `source`\nreached:2"
    );
    compare("f() { IFS=: return 7; probe args unreachable; }; f; probe args \"$?\"");
}

#[test]
fn generated_initial_ifs_round_trips_match_real_bash() {
    let mut cases = 0;
    for setup in [
        "IFS=$IFS;",
        "IFS=$IFS,;",
        "saved=$IFS; IFS=,; IFS=$saved;",
        "saved=$IFS; unset IFS; IFS=$saved;",
        "saved=\"$IFS\"; IFS=é; IFS=\"$saved\";",
    ] {
        for value in ["", " ", "\t", "\n", "a b", "a\tb", "a\nb", " a,é:\tb\n "] {
            for body in [
                "probe args $v",
                "probe args $(printf '%s' \"$v\")",
                "f() { probe args \"$*\" $*; }; f \"$v\" '' tail",
                "printf '%s\\n' \"$v\" | { read a b; probe args \"$a\" \"$b\"; }",
            ] {
                let script = format!("{setup}v={}; probe args \"$IFS\"; {body}", quote(value));
                assert!(!compare_pair(
                    &script,
                    &script,
                    &format!("initial IFS round-trip case={cases}")
                ));
                cases += 1;
            }
        }
    }
    assert_eq!(cases, 160);
    eprintln!("Initial IFS corpus: {cases} exact Bash agreements");
}

#[test]
fn generated_escaped_read_remainders_match_real_bash() {
    let mut cases = 0;
    for ifs in [None, Some(""), Some(" "), Some("\t"), Some(" ,")] {
        let setup = ifs.map_or_else(
            || "unset IFS;".to_owned(),
            |ifs| format!("IFS={};", quote(ifs)),
        );
        for value in [
            "a\\ ", "a b\\ ", "x a b\\ ", "a\\ b\\ ", "a b\\  ", "a b \\ ", "a b\\\t", "a,b\\ ",
            "a,b\\,",
        ] {
            for count in 0..=4 {
                let names = ["a", "b", "c", "d"][..count].join(" ");
                let args = if count == 0 {
                    "\"$REPLY\"".to_owned()
                } else {
                    names
                        .split(' ')
                        .map(|name| format!("\"${name}\""))
                        .collect::<Vec<_>>()
                        .join(" ")
                };
                for option in ["", "-r"] {
                    let script = format!(
                        "{setup}printf '%s\\n' {} | {{ read {option} {names}; probe args {args}; }}",
                        quote(value)
                    );
                    assert!(!compare_pair(
                        &script,
                        &script,
                        &format!("escaped read remainder case={cases}")
                    ));
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 450);
    eprintln!("Escaped read corpus: {cases} exact Bash agreements");
}

#[test]
fn generated_array_defaults_match_real_bash() {
    let mut cases = 0;
    for setup in [
        "",
        "unset IFS;",
        "IFS=' \t\n';",
        "IFS=;",
        "IFS=,;",
        "IFS=é;",
    ] {
        for elements in [vec![], vec![""], vec!["", ""]] {
            let array = array_of(&elements);
            for expansion in [
                "${arr[*]:-d e}",
                "${arr[@]:-d e}",
                "\"${arr[*]:-d e}\"",
                "\"${arr[@]:-d e}\"",
            ] {
                let script = format!("{setup}{array}probe args {expansion}");
                assert!(!compare_pair(
                    &script,
                    &script,
                    &format!("array default case={cases}")
                ));
                cases += 1;
            }
        }
    }
    assert_eq!(cases, 72);
    eprintln!("Array default corpus: {cases} exact Bash agreements");
}
