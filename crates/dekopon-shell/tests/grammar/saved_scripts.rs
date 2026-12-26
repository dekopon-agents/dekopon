use dekopon_process::{ExitCode, Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, Interpreter, Questions, Streams,
};

use super::ifs::compare_pair;
use super::{output, run, run_with, shell_threads};

fn compare(script: &str) {
    let reference = format!(
        "d=$(mktemp -d) || exit; trap 'rm -rf \"$d\"' EXIT; cd \"$d\" || exit; {{ {script}\n}}"
    );
    compare_pair(script, &reference, "saved script");
}

#[test]
fn bash_runs_a_file_apart_from_its_caller_as_bash_does() {
    for script in [
        r#"echo 'echo "$0|$#|$1|$2|$*"' > f.sh; probe args "$(bash f.sh 'a b' c)" "$(sh f.sh)""#,
        r#"echo 'probe args "$@"' > in.sh; echo 'probe args "$@"; source in.sh "$@"' > f.sh; f() { source f.sh "$@"; source f.sh; }; f 'a b' '' c"#,
        r#"echo 'for a in "$@"; do echo "[$a]"; done' > in.sh; echo 'bash in.sh "$@"' > f.sh; probe args "$(bash f.sh 'a b' '' c)" "$(sh f.sh '')""#,
        "printf '#!/bin/bash\\n# note\\necho ran\\n' > f.sh; probe args \"$(bash f.sh)\"",
        r#"echo 'echo "<$x$1>"; x=inner; f() { :; }; set -u' > f.sh; x=outer; f() { echo mine; }; probe args "$(bash f.sh)"; bash f.sh > /dev/null; probe args "$x" "$(f)" "$unset""#,
        "echo 'exit 7' > f.sh; bash f.sh; probe args $?; bash f.sh || probe args failed $?",
        "echo false > f.sh; bash f.sh; probe args $?; echo '# nothing' > f.sh; false; bash f.sh; probe args $?",
        "echo 'echo $?' > f.sh; false; probe args \"$(false; bash f.sh)\"",
        "printf 'set -e\\nfalse\\necho after\\n' > f.sh; if bash f.sh 2> /dev/null; then probe args yes; else probe args no; fi",
        "printf 'shift\\necho \"$1\"; shift 2; echo \"$?$#\"\\n' > f.sh; probe args \"$(bash f.sh a b)\"",
        "echo 'while read -r l; do echo \"[$l]\"; done' > f.sh; probe args \"$(printf 'a\\nb\\n' | bash f.sh)\"",
        "echo 'cat in; echo out > made' > f.sh; echo in > in; probe args \"$(bash f.sh)\"; bash f.sh > got; probe args \"$(cat made got)\"",
        "echo 'for i in 1 2; do bash in.sh $i; done' > f.sh; echo 'echo \"$0$1\"; exit 4' > in.sh; probe args \"$(bash f.sh)\" $?",
        "echo 'f() { return 5; }; f; echo $?; f' > f.sh; probe args \"$(bash f.sh; echo $?)\"",
    ] {
        compare(script);
    }
}

#[test]
fn an_error_in_a_file_ends_only_the_file_and_its_caller_reads_the_status_as_in_bash() {
    let fallback = "2> /dev/null || probe args failed $?; probe args next";
    for script in [
        format!(r#"echo 'set -u; echo "$1"; echo never' > f.sh; bash f.sh {fallback}"#),
        format!(r#"echo 'set -u; echo $((nope + 1)); echo never' > f.sh; bash f.sh {fallback}"#),
        format!("echo 'echo ${{x:?gone}}; echo never' > f.sh; x=set; bash f.sh {fallback}; probe args $x"),
        format!("echo 'f() {{ local x=1; for i in 1; do {{ echo ${{y?}}; }} > out; done; }}; f; echo never' > f.sh; bash f.sh {fallback}; for i in 1 2; do bash f.sh 2> /dev/null; probe args $i $?; done"),
        r#"echo 'echo said; echo ${x?}' > f.sh; probe args "$(bash f.sh 2> /dev/null; echo $?)"; v=$(bash f.sh 2> /dev/null) || probe args "$v" $?"#.to_owned(),
        "echo 'echo ${x?}' > in.sh; echo '. in.sh; echo never' > f.sh; echo 'bash f.sh; echo $?' > out.sh; probe args \"$(bash out.sh 2> /dev/null)\" $?".to_owned(),
        "echo 'echo ${x?}' > f.sh; set -e; if bash f.sh 2> /dev/null; then probe args yes; else probe args no; fi; bash f.sh 2> /dev/null | cat; probe args \"${PIPESTATUS[*]}\"".to_owned(),
        "echo 'read -r a; echo $a; { read -r b; echo $b; echo ${x?}; } | cat' > f.sh; probe args \"$(printf '1\\n2\\n3\\n' | { bash f.sh 2> /dev/null; cat; })\"".to_owned(),
    ] {
        compare(&script);
    }
    let unset = "dekopon-shell: 1: unbound variable, and `set -u` is on";
    let file = r#"echo 'set -u; echo "$1"' > f.sh; "#;
    for runner in ["bash", "sh"] {
        let outcome = run(&format!("{file}{runner} f.sh; echo \"next $?\""));
        assert_eq!(outcome.output, format!("{unset}\nnext 1"), "{runner}");
    }
    let outcome = run(&format!("{file}bash f.sh 2> err; cat err; cat err | wc -l"));
    assert_eq!(outcome.output, format!("{unset}\n1"));
    let outcome = run("echo 'eval x' > f.sh; bash f.sh 2> /dev/null || echo \"failed $?\"");
    assert_eq!(outcome.output, "failed 2");
    for runner in ["source", "."] {
        let outcome = run(&format!("{file}{runner} f.sh || echo never; echo never"));
        assert_eq!(outcome.output, unset, "{runner}");
        assert_eq!(outcome.exit_code, ExitCode::FAILURE, "{runner}");
    }
}

#[derive(Default)]
struct Asker(Questions);

impl CapabilityInvoker for Asker {
    fn granted(&self) -> Vec<String> {
        vec!["gateway-actions.ask".to_owned()]
    }

    fn questions(&self) -> Option<&Questions> {
        Some(&self.0)
    }

    fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
        CapabilityCallResult::Succeeded
    }
}

#[test]
fn a_question_asked_in_a_file_ends_the_caller_even_beside_an_error_of_the_file() {
    for file in [
        "ask Which A B; echo never",
        "echo ${x?} | ask Which A B; echo never",
        "ask Which A B | echo ${x?}; echo never",
    ] {
        let asker = Asker::default();
        let script = format!("echo '{file}' > f.sh; bash f.sh || echo never; echo never");
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(&script, &asker);
        assert_eq!(outcome.output, "Question requested.", "{file}");
        assert!(asker.0.take().is_some(), "{file}");
    }
}

#[test]
fn source_runs_a_file_in_its_callers_shell_as_bash_does() {
    for script in [
        r#"echo 'greet() { echo "hi $1"; }; y=2' > lib.sh; source lib.sh; probe args "$(greet Ann)" "$y"; y=3; . lib.sh; probe args "$y""#,
        r#"echo 'probe args "$#" "$1"; shift; probe args "$#"' > f.sh; f() { source f.sh; probe args "$1"; source f.sh x y; probe args "$1"; }; f a b"#,
        "echo 'return 4; probe args never' > f.sh; . f.sh; probe args $?; f() { . f.sh; probe args $?; return 9; }; f; probe args $?",
        "echo 'probe args $?; false' > f.sh; . f.sh; probe args $?; : > e.sh; false; . e.sh; probe args $?",
        "echo 'v=in' > f.sh; f() { local v=out; . f.sh; probe args \"$v\"; }; v=top; f; probe args \"$v\"",
        "echo 'probe args $i; break' > f.sh; for i in 1 2; do . f.sh; done; probe args $i",
        "echo 'exit 0' > f.sh; probe args before; . f.sh; probe args never",
        "echo 'v=2' > f.sh; v=1; . f.sh | cat; probe args \"$v\"; probe args \"$(. f.sh; echo $v)\" \"$v\"",
    ] {
        compare(script);
    }
}

#[test]
fn a_command_in_a_file_is_refused_in_the_words_it_is_refused_in_outside() {
    for command in ["probe denied", "probe refused", "nosuch", "eval x"] {
        let typed = run(command);
        assert_ne!(typed.exit_code, ExitCode::SUCCESS, "{command}");
        for runner in ["bash", "source"] {
            let saved = run(&format!("echo '{command}' > f.sh; {runner} f.sh"));
            assert_eq!(saved.output, typed.output, "{command}");
            assert_eq!(saved.exit_code, typed.exit_code, "{command}");
            assert_eq!(saved.capability_calls, typed.capability_calls, "{command}");
        }
    }
}

#[test]
fn a_file_shares_the_callers_steps_and_output_limit() {
    let limits = Limits {
        max_steps: 200,
        ..Limits::default()
    };
    let outcome = run_with(
        "echo 'while true; do :; done' > f.sh; bash f.sh; echo unreached",
        limits,
    );
    assert_eq!(
        outcome.output,
        "dekopon-shell: step budget exhausted after 200 steps; the script is doing too much work or looping without progress"
    );
    let limits = Limits {
        max_output_bytes: 64,
        ..Limits::default()
    };
    let loops = "i=0; while [ $i -lt 30 ]; do echo line-$i; i=$((i + 1)); done";
    let saved = run_with(
        &format!("echo '{loops}' > f.sh; bash f.sh; bash f.sh"),
        limits,
    );
    assert_eq!(
        saved.output,
        run_with(&format!("{loops}; {loops}"), limits).output
    );
    assert!(saved.truncated);
}

#[test]
fn a_file_waits_for_its_own_jobs_and_leaves_its_callers() {
    assert_eq!(
        output("echo 'echo mine & wait; echo \"file $!\"' > f.sh; echo early & bash f.sh; echo \"after $!\"; wait")
        .replace("no background slots here, so this job runs in the foreground\n", ""),
        "[1]\n[2]\nmine\nfile 2\nafter 1\nearly"
    );
    assert_eq!(
        output("echo '{ echo late; } & true' > f.sh; { bash f.sh; } 2> /dev/null; wait"),
        "late"
    );
}

#[test]
fn every_other_way_to_start_bash_is_refused_with_what_to_write() {
    let save = "no file is named, and a script can't be piped in; save it first: `CMD > NAME`, or `CMD | fs put NAME` to keep it, then `bash NAME`";
    for (script, said) in [
        (
            "bash -c 'echo hi'",
            "`-c` is not supported: write the commands here, or save them and run `bash FILE`",
        ),
        (
            "bash -lc 'echo hi'",
            "`-lc` is not supported: write the commands here, or save them and run `bash FILE`",
        ),
        (
            "bash -e f.sh",
            "`-e` is not supported: put `set -e` in the file",
        ),
        (
            "bash -euo pipefail f.sh",
            "`-euo` is not supported: put `set -euo pipefail` in the file",
        ),
        (
            "bash -o nounset f.sh",
            "`-o` is not supported: put `set -o nounset` in the file",
        ),
        (
            "bash -eo xtrace f.sh",
            "`-eo` is not supported: put `set -e` in the file",
        ),
        (
            "bash -o f.sh",
            "`-o` is not supported: write `bash FILE [ARG]...`",
        ),
        (
            "bash -x f.sh",
            "`-x` is not supported: there is no trace, so print what you need with `echo`",
        ),
        (
            "bash -ex f.sh",
            "`-ex` is not supported: there is no trace, so print what you need with `echo`; put `set -e` in the file",
        ),
        (
            "bash --login f.sh",
            "`--login` is not supported: write `bash FILE [ARG]...`",
        ),
        ("bash", save),
        ("echo 'echo hi' | bash", save),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.output, format!("bash: {said}"), "{script}");
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
    }
    assert_eq!(
        output("source"),
        "source: no file is named: write `source FILE [ARG]...`"
    );
    assert_eq!(
        output(". -x f"),
        ".: `-x` is not supported: write `. FILE [ARG]...`"
    );
    assert_eq!(
        output("source chat-asset:3"),
        "source: chat-asset:3 is an attachment; save it first: `asset cat chat-asset:3 > NAME`, then `source NAME`"
    );
    let path = run("echo 'echo hi' > check.sh; ./check.sh main");
    assert_eq!(
        path.output,
        "dekopon-shell: ./check.sh: a file isn't run by its path; run it as `bash check.sh`"
    );
    assert_eq!(path.exit_code, ExitCode::DENIED);
}

#[test]
fn the_examples_on_the_help_pages_print_what_they_say() {
    for (page, printed) in [("bash", "hi Ann\n3"), ("source", "hi Ann")] {
        let help = output(&format!("{page} --help"));
        let example = help
            .lines()
            .find_map(|line| line.strip_prefix("`echo ")?.split("` prints").next())
            .unwrap();
        assert_eq!(output(&format!("echo {example}")), printed, "{example}");
    }
}
