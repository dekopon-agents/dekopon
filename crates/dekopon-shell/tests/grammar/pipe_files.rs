use super::*;

const APPEND_THEN_REPLACE: &str = "echo a > f; { echo b >> f; } | { cat; echo c > f; }; cat f";

const SCRIPTS: [(&str, &str); 5] = [
    ("echo old > f; echo new > f | cat; cat f", "new"),
    (
        "echo old > f; { echo new > f; echo log; } | cat; cat f",
        "log\nnew",
    ),
    (
        r"printf '1\n2\n' | while read -r n; do echo $n >> log; done | cat; cat log",
        "1\n2",
    ),
    (
        "w() { echo new > f; echo log; }; w | cat >/dev/null; cat f",
        "new",
    ),
    (APPEND_THEN_REPLACE, "c"),
];

#[test]
fn a_file_written_before_the_last_pipe_is_read_back_wherever_the_pipe_runs() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in SCRIPTS {
        for (wrapped, expected) in [
            (script.to_owned(), expected.to_owned()),
            (format!("x=$({script}); echo \"$x\""), expected.to_owned()),
            (
                format!("outer() {{ {script}; }}; outer"),
                expected.to_owned(),
            ),
            (
                format!("for i in 1; do {script}; done"),
                expected.to_owned(),
            ),
            (format!("{{ {script}; }} | cat"), expected.to_owned()),
            (
                format!("{{ {script}; }} & wait"),
                format!("[1]\n{expected}"),
            ),
        ] {
            let outcome = shell.run(&wrapped, &WithJobs::default());
            assert_eq!(outcome.output, expected, "{wrapped}");
            assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{wrapped}");
        }
    }
}

#[test]
fn a_file_written_inside_a_pipe_leaves_every_enclosing_scope() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        ("x=$(echo new > f | cat); cat f", "new"),
        ("{ { echo new > f | cat; } | cat; } | cat; cat f", "new"),
        ("echo old > f; true | { echo new > f | cat; }; cat f", "new"),
        (
            "echo old > f; { echo new > f; true | cat; } | cat; cat f",
            "new",
        ),
        ("{ echo new > f | cat; } & wait; cat f", "[1]\nnew"),
        ("{ echo new > f; true | cat; } & wait; cat f", "[1]\nnew"),
        ("{ true | echo new > f; } & wait; cat f", "[1]\nnew"),
        ("{ true | echo new > f; } | cat; cat f", "new"),
        ("f() { echo new > g | return 3; }; f; cat g", "new"),
        ("echo old > f; { echo new > f; false; } | cat; cat f", "new"),
        (
            "echo old > f; { echo new > f; exit 4; } | cat; cat f",
            "new",
        ),
    ] {
        let outcome = shell.run(script, &WithJobs::default());
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn the_later_command_of_a_pipe_wins_a_file_only_when_it_changed_it() {
    for (script, expected) in [
        (
            "echo a > f | { cat; echo b > f; } | { cat; true; }; cat f",
            "b",
        ),
        (
            "echo old > f; echo new > f | { cat f; cat; } >/dev/null; cat f",
            "new",
        ),
        (
            "echo old > f; echo new > f | { cat; cat f; } >/dev/null | cat; cat f",
            "new",
        ),
        ("{ echo bad >&2; } 2>>err | cat 2>>err; cat err", "bad"),
        (
            "echo old > err; { echo bad >&2; } 2>>err | cat 2>>err | cat; cat err",
            "old\nbad",
        ),
        (
            "{ echo bad >&2; } 2>>err | cat 2>>err | cat; cat err",
            "bad",
        ),
        ("echo old > f; echo new > f | { cat; true > f; }; cat f", ""),
        (
            "echo old > f; true > f | cat; cat f; echo status=$?",
            "status=0",
        ),
        ("true >> f | cat; cat f; echo status=$?", "status=0"),
        (
            "echo s > s; echo old > f; { cat s >> f; } | cat; cat f",
            "old\ns",
        ),
        ("echo old > f; echo new | cat >> f | cat; cat f", "old\nnew"),
        (
            "true > s; echo old > f; echo new > f | { cat; cat s >> f; }; cat f",
            "new",
        ),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn a_pipe_commands_own_write_lands_on_top_of_the_jobs_it_waited_for() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        (
            "{ echo first > x & wait; } | { cat; echo c > x; }; cat x",
            "[1]\nc",
        ),
        (
            "{ echo first > x & wait; echo second > x; } | cat; cat x",
            "[1]\nsecond",
        ),
        (
            "{ echo first > x & echo $!; } | { read n; wait $n; echo c > x; }; cat x",
            "[1]\nc",
        ),
        (
            "echo one > x & echo two > x & { wait 2; } | { cat; wait 1; } | cat; cat x",
            "[1]\n[2]\ntwo",
        ),
        (
            "echo one > x & echo two > x & { wait 2; } | { cat; wait 1; }; cat x",
            "[1]\n[2]\ntwo",
        ),
        (
            "echo old > err & echo new > err & { wait 2; echo ok; } | { cat; wait 1; } 2>>err; cat err",
            "[1]\n[2]\nok\nnew",
        ),
        (
            "echo one > x & { { echo two & } >>x; echo $!; } | { read n; wait 1; wait $n; } 2>>x; cat x",
            "[1]\n[2]\none\ntwo",
        ),
    ] {
        let outcome = shell.run(script, &WithJobs::default());
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn a_wait_after_a_pipe_publishes_a_jobs_file_as_it_does_after_a_plain_command() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for write in ["echo mine > x", "true | echo mine > x"] {
        let script = format!("echo job > x & {write}; cat x; wait; cat x");
        let outcome = shell.run(&script, &WithJobs::default());
        assert_eq!(outcome.output, "[1]\nmine\njob", "{script}");
    }
}

#[test]
fn a_job_that_appended_nothing_leaves_a_newer_file_alone() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "echo old > x; true >> x & echo new > x; wait; cat x",
        &WithJobs::default(),
    );
    assert_eq!(outcome.output, "[1]\nnew");
}

#[test]
fn a_limit_inside_a_background_pipe_keeps_the_files_already_written() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "recurse() { recurse; }; { { echo first > f; recurse; } | cat; } & wait; cat f",
        &WithJobs::default(),
    );
    assert!(outcome.output.contains("recursion"), "{outcome:?}");
    assert!(outcome.output.ends_with("\nfirst"), "{outcome:?}");
}

#[test]
fn a_reader_that_stops_early_still_ends_a_writer_and_keeps_its_file() {
    let outcome = run("{ echo kept > f; while true; do echo y; done; } | head -1; cat f");
    assert_eq!(outcome.output, "y\nkept");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
}

#[test]
fn a_file_handed_over_by_a_pipe_keeps_its_bytes() {
    let fill = r#"awk 'BEGIN { for (i = 0; i < 960; i++) printf "%01024d", i }'"#;
    let outcome = run(&format!(
        "{{ {fill} > a; {fill} > b; }} | cat; {fill} > c; wc -c a"
    ));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
    assert_eq!(outcome.output, (960 * 1024).to_string());
}

#[test]
fn a_job_the_last_command_waited_for_keeps_its_file_over_an_earlier_command() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        (
            "echo first > x | { cat; echo last > x & wait; cat x; }; cat x",
            "last\n[1]\nlast",
        ),
        (
            "echo p > x | { cat; echo own > x; { echo job >> x; } & wait; }; cat x",
            "[1]\nown\njob",
        ),
        (
            "echo p > x | { cat; true | { echo job > x & wait; }; }; cat x",
            "[1]\njob",
        ),
        (
            "echo p > x | { cat; { echo job > x & wait; } | cat; }; cat x",
            "[1]\njob",
        ),
        (
            "echo p > x | { cat; echo job > x & wait; } | cat; cat x",
            "[1]\njob",
        ),
        (
            "{ echo job > x & wait; } | { cat; true >> x & wait; }; cat x",
            "[1]\n[2]\njob",
        ),
        (
            "echo one > x & echo two > x & { wait 2; } | { cat; echo own > x; wait 1; }; cat x",
            "[1]\n[2]\none",
        ),
    ] {
        let outcome = shell.run(script, &WithJobs::default());
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn a_file_the_last_command_replaced_takes_no_output_of_an_earlier_job() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        (
            "{ { echo job & } > x; echo $!; } | { read n; wait $n; echo c > x; }; cat x",
            "[1]\nc",
        ),
        (
            "{ echo job & } > x; { wait; } | { cat; echo c > x; }; cat x",
            "[1]\nc",
        ),
        (
            "{ echo job & } 2> x >&2; { wait; } | { cat; echo c > x; }; cat x",
            "c",
        ),
        (
            "{ echo job & } > x; { wait 1; } | { cat; echo c > x & wait 2; }; cat x",
            "[1]\n[2]\nc",
        ),
        (
            "{ echo job & } > x; { wait; } | { cat; echo c > x; true | echo d >> x; }; cat x",
            "[1]\nc\nd",
        ),
        (
            "{ echo job & } > x; { wait; } | { cat; echo c > x; } | cat; cat x",
            "[1]\nc",
        ),
        ("{ echo job & } > x; { wait; } | cat; cat x", "[1]\njob"),
        (
            "{ echo job & } > x; { wait; } | { cat; echo c >> x; }; sort x",
            "[1]\nc\njob",
        ),
    ] {
        let outcome = shell.run(script, &WithJobs::default());
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn a_pipe_is_as_wide_as_the_thread_limit() {
    let pipe = |readers: usize| run(&format!("echo hi{}", " | cat".repeat(readers)));
    assert_eq!(pipe(16).output, "hi");
    assert_eq!(
        pipe(17).output,
        "dekopon-shell: all 17 shell threads this process allows are busy; run fewer pipeline stages or provider calls at once, or retry later"
    );
}

#[test]
fn a_refused_redirect_leaves_a_newer_file_alone() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        &format!(
            "echo old > x; {{ true > x{}; }} & echo new > x; wait; cat x",
            " | cat".repeat(17)
        ),
        &WithJobs::default(),
    );
    assert!(
        outcome.output.contains("all 17 shell threads"),
        "{outcome:?}"
    );
    assert!(outcome.output.ends_with("\nnew"), "{outcome:?}");
}

#[test]
fn functions_and_options_of_an_earlier_command_stay_its_own() {
    for (script, expected) in [
        (
            "f() { echo outer; }; { f() { echo inner; }; f; } | cat; f",
            "inner\nouter",
        ),
        (
            "{ set -o pipefail; echo ok; } | cat; false | true; echo $?",
            "ok\n0",
        ),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}
