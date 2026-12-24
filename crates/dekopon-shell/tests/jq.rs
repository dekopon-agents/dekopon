#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
use parking_lot::Mutex;
use std::{
    io::{BufRead as _, Write as _},
    process::{Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

use dekopon_core::env_file::JQ_WORKER_MARKER;
use dekopon_process::{LimitExceeded, Limits};
use dekopon_shell::{CapabilityCallResult, CapabilityInvoker, Interpreter, ScriptOutcome};
use serde_json::{Value, json};

const JQ_TEST: dekopon_process::ThreadName = dekopon_process::ThreadName::new("jq-test");

fn shell_threads() -> dekopon_process::ShellThreads {
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-shell-jq-worker").into());
    dekopon_test_support::shell_threads()
}

struct Invoker;
impl CapabilityInvoker for Invoker {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }
    fn invoke(
        &self,
        _: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

fn filter(source: &str, input: Value) -> dekopon_shell::ScriptOutcome {
    Interpreter::new(Limits::default(), shell_threads())
        .run(&format!("echo '{}' | jq '{}'", input, source), &Invoker)
}

#[test]
fn numbers_and_standard_filters_keep_their_json_values() {
    for (source, input, expected) in [
        (".a", json!({"a": 1}), json!(1)),
        ("map(. * 2)", json!([1, 2, 3]), json!([2, 4, 6])),
        ("3 / 2", json!(null), json!(1.5)),
        ("1e3", json!(null), json!(1000.0)),
        (
            "10000000000000000000 + 1",
            json!(null),
            json!(10_000_000_000_000_000_001_u64),
        ),
        (
            "to_entries | map(.key) | sort",
            json!({"b":2,"a":1}),
            json!(["a", "b"]),
        ),
        (".[0]", json!([1, 2, 3]), json!(1)),
    ] {
        let outcome = filter(source, input);
        assert_eq!(outcome.exit_code.get(), 0, "{source}: {outcome:?}");
        assert_eq!(
            serde_json::from_str::<Value>(&outcome.output).expect("JSON"),
            expected,
            "{source}"
        );
    }
}

#[test]
fn a_computed_whole_number_prints_without_a_fraction_and_a_written_one_as_written() {
    for (input, arguments, expected) in [
        ("10", "'./5'", "2"),
        ("[2,4]", "add/length", "3"),
        ("[4]", "'map(-./2)'", "[-2]"),
        (r#"{"a":4}"#, "'{b:(.a/2)}'", r#"{"b":2}"#),
        (r#"{"a":4}"#, r#"-r '"n=\(.a/2)"'"#, "n=2"),
        (r#"{"a":4}"#, r#"-r '"\("\(.a/2)")é\(.a/8)"'"#, "2é0.5"),
        (r#"{"a2":7}"#, r#"'."a\(4/2)"'"#, "7"),
        (
            "[4]",
            "-r '.[0]/2 | tostring, tojson, @text, @json'",
            "2\n2\n2\n2",
        ),
        (
            "[4]",
            r#"-r '@sh "\(.[0]/2)", @base64 "\(.[0]/2)"'"#,
            "2\nMg==",
        ),
        (
            "[4,3]",
            "-r 'map(./2) | join(\"-\"), tojson'",
            "2-1.5\n[2,1.5]",
        ),
        ("1e17", "'.+0, .*10'", "100000000000000000\n1e+18"),
        (
            "100000000000000018",
            r#"-r './2, "\(./2)"'"#,
            "50000000000000010\n50000000000000010",
        ),
        ("-0.0", "'., 1.5'", "-0.0\n1.5"),
        ("100000000000000000000", ".", "1e+20"),
        ("9007199254740993", ".", "9007199254740993"),
        (r#"{"v":1.0}"#, "-c .", r#"{"v":1.0}"#),
        ("1.0", r#"-r '., "\(.)", tojson, .+0'"#, "1.0\n1.0\n1.0\n1"),
    ] {
        let outcome = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("echo '{input}' | jq {arguments}"), &Invoker);
        assert_eq!(outcome.output, expected, "{input} | {arguments}");
        assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    }
}

#[test]
fn a_refused_filter_is_quoted_as_it_was_written() {
    let outcome = filter(r#"1 "\(4/2)""#, json!(null));
    assert_eq!(outcome.exit_code.get(), 1, "{outcome:?}");
    assert!(
        outcome.output.contains("expected nothing near"),
        "{outcome:?}"
    );
    assert!(!outcome.output.contains("@text"), "{outcome:?}");
}

#[test]
fn an_empty_filter_result_does_not_supply_a_null_document() {
    let outcome = filter("empty", json!(1));
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "");
    let piped = Interpreter::new(Limits::default(), shell_threads())
        .run("echo 1 | jq empty | jq type", &Invoker);
    assert_eq!(piped.output, "", "{piped:?}");
}

#[test]
fn one_document_producing_several_results_emits_separate_lines() {
    let outcome = filter(".[]", json!([1, 2, 3]));
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "1\n2\n3");
}

#[test]
fn several_input_documents_produce_separate_output_lines() {
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run("printf '1\\n2\\n' | jq '. + 1'", &Invoker);
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "2\n3");
}

#[test]
fn string_results_are_quoted_unless_raw_output_is_requested() {
    let strings = Interpreter::new(Limits::default(), shell_threads())
        .run("printf '\"a\"\\n' | jq .", &Invoker);
    assert_eq!(strings.output, "\"a\"");
    let raw = Interpreter::new(Limits::default(), shell_threads())
        .run("printf '\"a\"\\n' | jq -r .", &Invoker);
    assert_eq!(raw.output, "a");
}

#[test]
fn invalid_json_input_has_status_two_even_after_a_valid_result() {
    for flag in ["", "-s "] {
        let invalid = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("printf '1\\nnot json' | jq {flag}."), &Invoker);
        assert_eq!(invalid.exit_code.get(), 2, "{flag}: {invalid:?}");
        if flag.is_empty() {
            assert!(invalid.output.starts_with("1\n"), "{invalid:?}");
        }
    }
}

#[test]
fn a_downstream_early_close_kills_a_busy_jq_worker_and_joins_its_stage() {
    let outcome = Interpreter::new(
        Limits {
            timeout: Duration::from_secs(3),
            ..Limits::default()
        },
        shell_threads(),
    )
    .run(
        "set -o pipefail; jq -n 'range(1000000000)' | head -1",
        &Invoker,
    );
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "0");
    assert_eq!(filter(".", json!(1)).exit_code.get(), 0);
}

#[test]
fn slurp_of_empty_input_emits_an_empty_array() {
    let slurp = Interpreter::new(Limits::default(), shell_threads()).run("jq -s .", &Invoker);
    assert_eq!(slurp.exit_code.get(), 0, "{slurp:?}");
    assert_eq!(slurp.output, "[]");
}

#[test]
fn null_input_ignores_stdin() {
    let null = Interpreter::new(Limits::default(), shell_threads())
        .run("printf 'not json' | jq -n '1'", &Invoker);
    assert_eq!(null.exit_code.get(), 0, "{null:?}");
    assert_eq!(null.output, "1");
}

#[test]
fn null_input_with_slurp_is_one_null() {
    let null = Interpreter::new(Limits::default(), shell_threads())
        .run("printf '1\\n2\\n' | jq -n -s .", &Invoker);
    assert_eq!(null.exit_code.get(), 0, "{null:?}");
    assert_eq!(null.output, "null");
}

#[test]
fn raw_output_decodes_strings_and_leaves_every_other_result_as_it_is() {
    let object = json!({"b": "\"q\"", "a": 1.50});
    let run = |flag: &str| {
        Interpreter::new(Limits::default(), shell_threads()).run(
            &format!(
                "jq -n {flag} '\"a\\n\\\"é\", {object}, [\"x\"], null, 1.50, 1e20, -0.0, \"\"'"
            ),
            &Invoker,
        )
    };
    let rest = format!("{object}\n[\"x\"]\nnull\n1.5\n1e+20\n-0.0");
    assert_eq!(run("-r").output, format!("a\n\"é\n{rest}\n"));
    assert_eq!(run("-c").output, format!("\"a\\n\\\"é\"\n{rest}\n\"\""));
}

#[test]
fn a_raw_string_is_charged_as_json_until_decoded_and_then_as_text() {
    let run = |max_value_bytes| {
        let limits = Limits {
            max_value_bytes,
            ..Limits::default()
        };
        Interpreter::new(limits, shell_threads())
            .run(r#"jq -n -r '"\n" * 1500' > saved; wc -c saved"#, &Invoker)
    };
    let fits = run(4096);
    assert_eq!(fits.exit_code.get(), 0, "{fits:?}");
    assert_eq!(fits.output.trim(), "1501");
    let refused = ScriptOutcome::refused(LimitExceeded::ValueBytes { maximum: 2048 });
    let outcome = run(2048);
    assert_eq!(outcome.exit_code, refused.exit_code, "{outcome:?}");
    assert_eq!(outcome.output, refused.output);
}

#[test]
fn slurp_collects_multiple_documents() {
    let grouped = Interpreter::new(Limits::default(), shell_threads())
        .run("printf '1\\n2\\n' | jq -s .", &Invoker);
    assert_eq!(grouped.exit_code.get(), 0, "{grouped:?}");
    assert_eq!(grouped.output, "[1,2]");
}

#[test]
fn slurp_refuses_documents_past_the_retained_budget() {
    let refused = Interpreter::new(
        Limits {
            max_value_bytes: 1024,
            ..Limits::default()
        },
        shell_threads(),
    )
    .run(
        &format!("jq -s . <<EOF\n{}\nEOF", "1\n".repeat(1100)),
        &Invoker,
    );
    assert!(
        refused.output.contains("more than 1024 bytes"),
        "{refused:?}"
    );
}

#[test]
fn the_interpreter_forwards_a_jq_result_while_the_producer_is_still_open() {
    struct HeldProducer {
        release: Mutex<mpsc::Receiver<()>>,
        observed: mpsc::SyncSender<String>,
    }

    impl HeldProducer {
        fn parse_command(
            &self,
            word: &str,
            _: &[String],
            _: bool,
        ) -> Option<Result<dekopon_shell::CommandProposal, dekopon_shell::CommandRun>> {
            (word == "hold").then(|| {
                Ok(dekopon_shell::CommandProposal {
                    capability: "test.hold".to_owned(),
                    input: Value::Null,
                    secret_use: None,
                    report: None,
                })
            })
        }
    }

    impl CapabilityInvoker for HeldProducer {
        fn granted(&self) -> Vec<String> {
            vec!["test.hold".to_owned()]
        }
        fn has_command_word(&self, word: &str) -> bool {
            word == "hold"
        }
        fn run(
            &self,
            call: dekopon_shell::RunCall,
            streams: dekopon_shell::Streams,
            tree: &dekopon_process::TreeContext,
        ) -> dekopon_shell::RunResult {
            let argv = call
                .argv
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            match self.parse_command(&call.word, &argv, streams.stdin.is_some()) {
                Some(Ok(proposal)) => {
                    let capability = proposal.capability.clone();
                    let input = proposal.input.clone();
                    let secret_use = proposal.secret_use.clone();
                    if !self.is_granted(&capability) {
                        return dekopon_shell::render_command(
                            streams,
                            "",
                            format!(
                                "dekopon-shell: {}: requires capability {}, which is not granted in this session\n",
                                call.word, capability
                            ),
                            127,
                        );
                    }
                    let result = self.invoke(proposal, streams, tree);
                    dekopon_shell::RunResult::Invoked {
                        capability,
                        input,
                        secret_use,
                        result,
                    }
                }
                Some(Err(rendered)) => dekopon_shell::render_run(call, Some(rendered), streams),
                None => dekopon_shell::render_run(call, None, streams),
            }
        }
        fn invoke(
            &self,
            _: dekopon_shell::CommandProposal,
            streams: dekopon_shell::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            self.release
                .lock()
                .recv_timeout(Duration::from_secs(5))
                .expect("release producer after first result");
            streams.reply(&Value::Null)
        }
        fn note(&self, text: &str, _: Option<Duration>) {
            self.observed
                .send(text.to_owned())
                .expect("signal first jq result");
        }
    }
    let (release, released) = mpsc::sync_channel(1);
    let (observed, first) = mpsc::sync_channel(1);
    let invoker = HeldProducer {
        release: Mutex::new(released),
        observed,
    };
    let [permit] = shell_threads().reserve().unwrap();
    std::thread::scope(|scope| {
        let run = permit.spawn(scope, JQ_TEST, || Interpreter::new(Limits::default(), shell_threads()).run(
            "{ printf '1\\n'; hold; printf '2\\n'; } | jq . | { read first; progress \"$first\"; cat; }",
            &invoker,
        )).unwrap();
        let arrived = first.recv_timeout(Duration::from_secs(3));
        release.send(()).expect("release producer");
        let outcome = run.join().expect("join interpreter");
        assert_eq!(arrived.expect("jq output before input closes"), "1");
        assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
        assert_eq!(outcome.output, "2");
    });
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "owner: this test joins its reader before returning; bound: two output lines from two documents"
)]
fn worker_emits_the_first_document_before_stdin_ends() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_dekopon-shell-jq-worker"))
        .env_clear()
        .env(JQ_WORKER_MARKER, "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start worker");
    let mut stdin = child.stdin.take().expect("worker stdin");
    let stdout = child.stdout.take().expect("worker stdout");
    let (sender, receiver) = mpsc::sync_channel(2);
    let reader = std::thread::spawn(move || {
        let mut lines = std::io::BufReader::new(stdout).lines();
        sender
            .send(lines.next().expect("first line").expect("read first line"))
            .expect("send first line");
        sender
            .send(
                lines
                    .next()
                    .expect("second line")
                    .expect("read second line"),
            )
            .expect("send second line");
    });
    stdin
        .write_all(b"[\". + 1\",false,[]]\n1\n")
        .expect("send first document");
    stdin.flush().expect("flush first document");
    let first = receiver.recv_timeout(Duration::from_secs(5));
    stdin.write_all(b"2\n").expect("send second document");
    drop(stdin);
    let second = receiver.recv_timeout(Duration::from_secs(5));
    let _kill = child.kill();
    let _wait = child.wait();
    reader.join().expect("join output reader");
    assert_eq!(first.expect("first output before end of input"), "2");
    assert_eq!(second.expect("second output after second input"), "3");
}

#[test]
fn arg_bindings_are_exact_strings_with_last_wins_order() {
    for (value, expected) in [("''", "\"\""), ("'a b'", "\"a b\""), ("'-x'", "\"-x\"")] {
        let outcome = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("jq -n --arg s {value} '$s'"), &Invoker);
        assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
        assert_eq!(outcome.output, expected);
    }
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "jq -n --arg s first --arg t two --arg s last '[$t,$s]'",
        &Invoker,
    );
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "[\"two\",\"last\"]");
    for args in ["--arg 1bad x", "--arg '' x", "--arg s", "--argjson s 1"] {
        let outcome = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("jq -n {args} '$s'"), &Invoker);
        assert_eq!(outcome.exit_code.get(), 2, "{args}: {outcome:?}");
    }
}

#[test]
fn old_and_malformed_worker_headers_are_refused() {
    for header in ["[\".\",false]", "not json"] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_dekopon-shell-jq-worker"))
            .env_clear()
            .env(JQ_WORKER_MARKER, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start worker");
        writeln!(child.stdin.take().expect("worker stdin"), "{header}").expect("send header");
        let result = child.wait_with_output().expect("wait for refusal");
        assert!(!result.status.success(), "{header}");
        assert!(result.stdout.is_empty(), "{header}");
        assert!(
            String::from_utf8_lossy(&result.stderr).contains("invalid worker request"),
            "{header}"
        );
    }
}

#[test]
fn binding_header_is_charged_before_worker_input() {
    let outcome = Interpreter::new(
        Limits {
            max_value_bytes: 117,
            ..Limits::default()
        },
        shell_threads(),
    )
    .run(
        &format!("jq -n --arg s '{}' '1'", "\u{1}".repeat(16)),
        &Invoker,
    );
    assert_eq!(outcome.exit_code.get(), 2, "{outcome:?}");
    assert!(
        outcome.output.contains("more than 117 bytes"),
        "{outcome:?}"
    );
}

#[test]
fn non_json_values_and_deep_outputs_are_refused() {
    for source in [
        "nan",
        "infinite",
        "{(1): 2}",
        "reduce range(140) as $i (.; [.])",
    ] {
        let outcome = filter(source, json!({}));
        assert_eq!(outcome.exit_code.get(), 1, "{source}: {outcome:?}");
        assert!(outcome.output.contains("jq:"), "{source}: {outcome:?}");
    }
}

#[test]
fn host_filters_and_halt_do_not_escape_the_worker() {
    for source in ["env", "now", "halt", "halt(3)", ".[", "no_such_function"] {
        let outcome = filter(source, json!({}));
        assert_eq!(outcome.exit_code.get(), 1, "{source}: {outcome:?}");
    }
    assert_eq!(filter("length", json!([1, 2])).exit_code.get(), 0);
}

#[test]
fn output_steps_and_bytes_are_charged() {
    let outcome = Interpreter::new(
        Limits {
            max_steps: 16,
            ..Limits::default()
        },
        shell_threads(),
    )
    .run("jq -n 'range(1000000)'", &Invoker);
    assert!(
        outcome.output.contains("step budget exhausted"),
        "{outcome:?}"
    );
    let outcome = Interpreter::new(
        Limits {
            max_value_bytes: 1024,
            ..Limits::default()
        },
        shell_threads(),
    )
    .run("jq -n '[range(5000)]'", &Invoker);
    assert!(
        outcome.output.contains("more than 1024 bytes"),
        "{outcome:?}"
    );
}

#[test]
fn a_custom_value_byte_ceiling_refuses_a_single_jq_output_at_its_configured_maximum() {
    let outcome = Interpreter::new(
        Limits {
            max_value_bytes: 1024,
            ..Limits::default()
        },
        shell_threads(),
    )
    .run("jq -n '[range(5000)]'", &Invoker);
    assert!(
        outcome.output.contains("more than 1024 bytes"),
        "{outcome:?}"
    );
}

#[test]
fn worker_framing_does_not_count_against_the_emitted_result_ceiling() {
    let limits = Limits {
        max_value_bytes: 128,
        ..Limits::default()
    };
    let number = Interpreter::new(limits, shell_threads()).run("jq -n 1234", &Invoker);
    assert_eq!(number.exit_code.get(), 0, "{number:?}");
    assert_eq!(number.output, "1234");
    let raw = Interpreter::new(limits, shell_threads()).run("jq -n -r '\"abcd\"'", &Invoker);
    assert_eq!(raw.exit_code.get(), 0, "{raw:?}");
    assert_eq!(raw.output, "abcd");
    let escaped = Interpreter::new(limits, shell_threads())
        .run("jq -n -r '\"\\u0001\\u0002\\u0003\\u0004\"'", &Invoker);
    assert_eq!(escaped.exit_code.get(), 0, "{escaped:?}");
    assert_eq!(escaped.output, "\u{1}\u{2}\u{3}\u{4}");
    let too_large = Interpreter::new(limits, shell_threads())
        .run(&format!("jq -n -r '\"{}\"'", "x".repeat(129)), &Invoker);
    assert!(
        too_large.output.contains("more than 128 bytes"),
        "{too_large:?}"
    );
}

#[test]
fn raw_compact_flags_and_piped_json_text_keep_working() {
    for flag in ["-r", "-c", "--raw-output", "--compact-output"] {
        let outcome = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("echo '{{\"a\":\"x\"}}' | jq {flag} .a"), &Invoker);
        assert_eq!(
            outcome.output,
            if flag.contains('r') { "x" } else { "\"x\"" },
            "{flag}: {outcome:?}"
        );
    }
    assert_eq!(
        Interpreter::new(Limits::default(), shell_threads())
            .run("echo '\"abc\"' | jq -r 'ltrimstr(\"a\")'", &Invoker)
            .output,
        "bc"
    );
}

#[test]
fn a_filter_that_never_yields_is_killed_at_the_deadline() {
    let started = Instant::now();
    let outcome = Interpreter::new(
        Limits {
            timeout: Duration::from_millis(250),
            ..Limits::default()
        },
        shell_threads(),
    )
    .run("jq -n 'def f: f; f'", &Invoker);
    assert_eq!(outcome.exit_code.get(), 124, "{outcome:?}");
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(filter(".", json!(1)).exit_code.get(), 0);
}

struct Cancelled(dekopon_process::CancelSignal);
impl CapabilityInvoker for Cancelled {
    fn cancel_signals(&self) -> Vec<dekopon_process::CancelSignal> {
        vec![self.0.clone()]
    }
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }
    fn invoke(
        &self,
        _: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

#[test]
fn a_cancelled_turn_kills_its_jq_stage() {
    let start = Instant::now();
    let (handle, signal) = dekopon_process::CancelSignal::pair();
    let [permit] = shell_threads().reserve().unwrap();
    let outcome = std::thread::scope(|scope| {
        permit
            .spawn(scope, JQ_TEST, move || {
                std::thread::sleep(Duration::from_millis(200));
                handle.cancel();
            })
            .unwrap();
        Interpreter::new(Limits::default(), shell_threads())
            .run("jq -n 'def f: f; f'", &Cancelled(signal))
    });
    assert_eq!(outcome.exit_code.get(), 130, "{outcome:?}");
    assert!(start.elapsed() < Duration::from_secs(2));
}

#[cfg(target_os = "linux")]
#[test]
fn an_unbounded_allocation_fails_the_stage_and_the_process_lives() {
    let outcome = filter("[range(0;1000000000)]", json!({}));
    assert_eq!(outcome.exit_code.get(), 1, "{outcome:?}");
    assert!(outcome.output.contains("jq: worker exited"), "{outcome:?}");
    assert_eq!(filter(".", json!(1)).exit_code.get(), 0);
}

#[test]
fn a_max_value_bytes_sized_input_passes() {
    let script = r#"
        awk 'BEGIN {
            text = sprintf("%1024s", ""); gsub(/ /, "x", text)
            for (i = 0; i < 30000; i++) printf "%s\"%s\"", i ? "," : "[", text
            print "]"
        }' | jq length"#;
    let limits = Limits {
        max_steps: u64::MAX,
        ..Limits::default()
    };
    let outcome = Interpreter::new(limits, shell_threads()).run(script, &Invoker);
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "30000");
}

#[cfg(target_os = "linux")]
#[test]
fn a_script_and_its_jq_worker_start_with_only_their_markers() {
    const SYNTHETIC: &str = "DEKOPON_TEST_SYNTHETIC_PARENT_SECRET";

    struct WorkerEnvironment {
        observed: Mutex<Option<[Vec<u8>; 2]>>,
    }

    fn child_of(parent: &str) -> Option<(String, Vec<u8>)> {
        let worker = std::path::Path::new(env!("CARGO_BIN_EXE_dekopon-shell-jq-worker"))
            .canonicalize()
            .unwrap();
        std::fs::read_dir("/proc").unwrap().find_map(|entry| {
            let process = entry.ok()?.path();
            let stat = std::fs::read_to_string(process.join("stat")).ok()?;
            let ppid = stat.rsplit_once(')')?.1.split_whitespace().nth(1)?;
            (ppid == parent && std::fs::read_link(process.join("exe")).ok()? == worker)
                .then_some(())?;
            let environ = std::fs::read(process.join("environ")).ok()?;
            Some((process.file_name()?.to_str()?.to_owned(), environ))
        })
    }

    impl CapabilityInvoker for WorkerEnvironment {
        fn granted(&self) -> Vec<String> {
            Vec::new()
        }
        fn invoke(
            &self,
            _: dekopon_shell::CommandProposal,
            _streams: dekopon_shell::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            CapabilityCallResult::NotFound
        }
        fn command_words(&self) -> Vec<String> {
            vec!["look".to_owned()]
        }
        // The script waits for this answer, so its `jq` is still running.
        fn run(
            &self,
            _: dekopon_shell::RunCall,
            streams: dekopon_shell::Streams,
            _: &dekopon_process::TreeContext,
        ) -> dekopon_shell::RunResult {
            *self.observed.lock() = child_of(&std::process::id().to_string())
                .and_then(|(script, environ)| Some([environ, child_of(&script)?.1]));
            dekopon_shell::render_command(streams, "", String::new(), 0)
        }
    }

    if std::env::var_os(SYNTHETIC).is_none() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_script_and_its_jq_worker_start_with_only_their_markers",
            ])
            .env(SYNTHETIC, "synthetic-parent-value")
            .env_remove("TMPDIR")
            .output()
            .unwrap();
        dekopon_test_support::assert_child_test_passed(&output);
        return;
    }
    let parent = std::fs::read("/proc/self/environ").unwrap();
    assert!(
        parent
            .split(|byte| *byte == 0)
            .any(|entry| entry == b"DEKOPON_TEST_SYNTHETIC_PARENT_SECRET=synthetic-parent-value")
    );
    let invoker = WorkerEnvironment {
        observed: Mutex::new(None),
    };
    let outcome = Interpreter::new(
        Limits {
            timeout: Duration::from_secs(3),
            ..Limits::default()
        },
        shell_threads(),
    )
    .run(
        "jq -n 'range(1000000000)' | { read first; look; }",
        &invoker,
    );
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    let environs = invoker
        .observed
        .lock()
        .take()
        .expect("a running script and its jq worker were found");
    assert_eq!(
        environs,
        [
            dekopon_core::env_file::SCRIPT_PROCESS_MARKER,
            JQ_WORKER_MARKER
        ]
        .map(|marker| format!("{marker}=1\0").into_bytes())
    );
}

#[test]
fn help_names_each_way_this_jq_differs_and_each_example_still_does() {
    enum Shows {
        Exactly(&'static str),
        Saying(&'static str),
    }
    use Shows::{Exactly, Saying};
    let run =
        |script: &str| Interpreter::new(Limits::default(), shell_threads()).run(script, &Invoker);
    let help = run("jq --help");
    assert_eq!(help.exit_code.get(), 0, "{help:?}");
    let help = help.output;
    let cases = [
        (
            "each JSON result prints on one line, with or without -c",
            "echo '{\"a\": [1, 2]}' | jq .",
            0,
            Exactly("{\"a\":[1,2]}"),
        ),
        (
            "each JSON result prints on one line, with or without -c",
            "echo '{\"a\": [1, 2]}' | jq -c .",
            0,
            Exactly("{\"a\":[1,2]}"),
        ),
        (
            "100000000000000000001 prints 1e+20",
            "jq -n 100000000000000000001",
            0,
            Exactly("1e+20"),
        ),
        (
            "debug and stderr print nothing extra",
            "jq -n '1 | debug | stderr'",
            0,
            Exactly("1"),
        ),
        (
            "a failing filter exits 1, not 5",
            "jq -n 'error(\"x\")'",
            1,
            Saying("jq: \"x\""),
        ),
        (
            "the FILE operands after the filter",
            "echo '{\"a\": 3}' > doc; jq .a doc",
            0,
            Exactly("3"),
        ),
        (
            "--argjson",
            "jq -n --argjson s 1 '$s'",
            2,
            Saying("not yet supported: --argjson"),
        ),
        ("-e", "jq -e -n 1", 2, Saying("not yet supported: -e")),
        ("-j", "jq -j -n 1", 2, Saying("not yet supported: -j")),
        ("-R", "echo a | jq -R .", 2, Saying("not yet supported: -R")),
        ("-S", "jq -S -n 1", 2, Saying("not yet supported: -S")),
        (
            "input",
            "jq -n input",
            1,
            Saying("undefined filter \"input\""),
        ),
        (
            "inputs",
            "jq -n '[inputs]'",
            1,
            Saying("undefined filter \"inputs\""),
        ),
        ("now", "jq -n now", 1, Saying("undefined filter \"now\"")),
        ("env", "jq -n env", 1, Saying("undefined filter \"env\"")),
        (
            "$ENV",
            "jq -n '$ENV'",
            1,
            Saying("undefined variable \"$ENV\""),
        ),
        (
            "@csv",
            "jq -n '[1] | @csv'",
            1,
            Saying("undefined filter \"@csv\""),
        ),
        (
            "@tsv",
            "jq -n '[1] | @tsv'",
            1,
            Saying("undefined filter \"@tsv\""),
        ),
        (
            "IN",
            "jq -n '1 | IN(1)'",
            1,
            Saying("undefined filter \"IN\""),
        ),
        (
            "INDEX",
            "jq -n 'INDEX(.)'",
            1,
            Saying("undefined filter \"INDEX\""),
        ),
        (
            "tostream",
            "jq -n '[1] | tostream'",
            1,
            Saying("undefined filter \"tostream\""),
        ),
        (
            "regex look-around",
            "jq -n '\"ab\" | test(\"a(?=b)\")'",
            1,
            Saying("look-around is not supported"),
        ),
    ];
    let words: Vec<&str> = help
        .split_whitespace()
        .map(|word| word.trim_matches(|c| matches!(c, '(' | ')' | ';' | ',' | '.')))
        .collect();
    for (claim, script, code, shows) in cases {
        let said = if claim.contains(' ') {
            help.contains(claim)
        } else {
            words.contains(&claim)
        };
        assert!(said, "jq --help no longer says {claim:?}: {help}");
        let outcome = run(script);
        let shown = match shows {
            Exactly(output) => outcome.output == output,
            Saying(text) => outcome.output.contains(text),
        };
        assert!(
            outcome.exit_code.get() == code && shown,
            "{script} no longer matches the help's {claim:?}; change the help: {outcome:?}"
        );
    }
    let refused = run("jq --argjson s 1 .");
    assert_eq!(
        refused.output,
        "jq: option not yet supported: --argjson (supported: -r -c -n -s --arg NAME VALUE)"
    );
}
