#![allow(
    clippy::disallowed_methods,
    reason = "tests spawn, sleep and join freely; production sites carry their own expectation"
)]
use std::{
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use dekopon_process::{CancelSignal, ExitCode, Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, ScriptOutcome, Streams,
};
use dekopon_test_support::{assert_child_test_passed, run_here};

const ROW: &str = "DEKOPON_TEST_LONG_MATCH";
const LINE: usize = 131_000;
const ENDS_WITHIN: Duration = Duration::from_secs(10);

type Row = (&'static str, fn() -> String);

const DEADLINE_ROWS: &[Row] = &[
    ("sed", sed),
    ("grep -oi", || {
        format!(
            "echo {}b | grep -oi {}b",
            "a".repeat(LINE),
            "a".repeat(65_000)
        )
    }),
    ("grep -F", || {
        format!("echo {} | grep -F '{}'", "a".repeat(1_000_000), absent())
    }),
    ("grep -oF", || {
        format!(
            "echo {}c | grep -oF 'c\n{}'",
            "a".repeat(1_000_000),
            absent()
        )
    }),
];

const STOP_ROWS: &[Row] = &[
    ("sed", sed),
    ("awk", || {
        format!(
            "echo {} | awk '{{ gsub(/a.*b|a/, \"\"); print }}'",
            "a".repeat(LINE)
        )
    }),
    ("case", || {
        format!(
            "case {} in {}b) echo matched ;; esac",
            "a".repeat(LINE),
            "*a".repeat(10_000)
        )
    }),
];

fn sed() -> String {
    format!("echo {} | sed -E 's/a.*b|a//g'", "a".repeat(LINE))
}

fn absent() -> String {
    (0..60_000)
        .map(|index| format!("ab{index}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn shell_threads() -> dekopon_process::ShellThreads {
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-shell-jq-worker").into());
    dekopon_test_support::shell_threads()
}

struct Stoppable(CancelSignal);

impl CapabilityInvoker for Stoppable {
    fn cancel_signals(&self) -> Vec<CancelSignal> {
        vec![self.0.clone()]
    }

    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

fn run(timeout: Duration, script: &str, stop_after: Option<Duration>) -> ScriptOutcome {
    let (stop, stopped) = CancelSignal::pair();
    let limits = Limits {
        timeout,
        ..Limits::default()
    };
    std::thread::scope(|scope| {
        if let Some(delay) = stop_after {
            scope.spawn(move || {
                std::thread::sleep(delay);
                stop.cancel();
            });
        }
        // The gateway would kill a script's own process; here only the match's own checks end it.
        run_here(script, limits, shell_threads(), &Stoppable(stopped))
    })
}

fn each_row_in_a_killable_process(test: &str, rows: &[Row], check: fn(&str)) {
    if let Some(row) = std::env::var_os(ROW) {
        let (_, script) = rows
            .iter()
            .find(|(name, _)| row == *name)
            .expect("the parent names a row");
        check(&script());
        return;
    }
    for (name, _) in rows {
        let started = Instant::now();
        let mut child = Command::new(std::env::current_exe().expect("locate the test executable"))
            .args(["--exact", test])
            .env(ROW, name)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start the child test");
        while child.try_wait().expect("inspect the child test").is_none() {
            if started.elapsed() >= ENDS_WITHIN {
                child.kill().expect("kill the child test");
                child.wait().expect("reap the child test");
                panic!("{name}: still running after {ENDS_WITHIN:?}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_child_test_passed(&child.wait_with_output().expect("read the child test"));
    }
}

#[test]
fn a_long_match_ends_at_the_time_limit() {
    each_row_in_a_killable_process(
        "a_long_match_ends_at_the_time_limit",
        DEADLINE_ROWS,
        |script| {
            let outcome = run(Duration::from_secs(1), script, None);
            assert_eq!(outcome.exit_code, ExitCode::TIMEOUT, "{outcome:?}");
            assert!(
                outcome.output.contains("exceeded its 1000ms deadline"),
                "{outcome:?}"
            );
        },
    );
}

#[test]
fn stop_ends_a_long_match() {
    each_row_in_a_killable_process("stop_ends_a_long_match", STOP_ROWS, |script| {
        let outcome = run(
            Duration::from_secs(60),
            script,
            Some(Duration::from_secs(1)),
        );
        assert_eq!(outcome.exit_code, ExitCode::CANCELLED, "{outcome:?}");
        assert!(outcome.output.contains("script cancelled"), "{outcome:?}");
    });
}

#[test]
fn sed_deletes_more_matches_than_a_script_has_steps() {
    each_row_in_a_killable_process(
        "sed_deletes_more_matches_than_a_script_has_steps",
        &[("sed", || {
            format!("echo {}b | sed 's/a//g'", "a".repeat(LINE))
        })],
        |script| {
            let outcome = run(Limits::default().timeout, script, None);
            assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
            assert_eq!(outcome.output, "b");
        },
    );
}
