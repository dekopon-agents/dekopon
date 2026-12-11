#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
use std::{
    io::{BufRead, BufReader, Write},
    num::NonZeroU8,
    os::unix::net::UnixStream,
};

use parking_lot::Mutex;
use serde_json::{Value, json};

use dekopon_process::Limits;
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, CommandRun, Interpreter, Streams,
};

fn shell_threads() -> dekopon_process::ShellThreads {
    static RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> = std::sync::LazyLock::new(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    });
    dekopon_process::ShellThreads::new(16, RUNTIME.handle().clone())
}

const BROKEN_PIPE: NonZeroU8 = NonZeroU8::new(141).expect("nonzero");

#[derive(Default)]
struct Processes {
    seen: Mutex<Vec<(String, bool, bool)>>,
}

impl Processes {
    fn parse_command(
        &self,
        word: &str,
        argv: &[String],
        stdin_piped: bool,
    ) -> Option<Result<dekopon_shell::CommandProposal, CommandRun>> {
        Some(Ok(dekopon_shell::CommandProposal {
            capability: format!("proc.{word}"),
            input: json!({ "stdinPiped": stdin_piped, "argv": argv }),
            secret_use: None,
            report: None,
        }))
    }
}

impl CapabilityInvoker for Processes {
    fn granted(&self) -> Vec<String> {
        ["flood", "relay", "probe", "note", "asset"]
            .map(|word| format!("proc.{word}"))
            .to_vec()
    }

    fn command_words(&self) -> Vec<String> {
        ["flood", "relay", "probe", "note", "asset"]
            .map(str::to_owned)
            .to_vec()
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
        proposal: CommandProposal,
        streams: Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        self.seen.lock().push((
            proposal.capability.clone(),
            proposal.input["stdinPiped"] == Value::Bool(true),
            streams.stdin.is_some(),
        ));
        let mut stdout = UnixStream::from(streams.stdout);
        let wrote = match proposal.capability.as_str() {
            "proc.flood" => (0_u64..).try_for_each(|line| writeln!(stdout, "line {line}")),
            "proc.note" => {
                writeln!(stdout, "provider bytes").expect("stdout reader is open");
                return CapabilityCallResult::SucceededWithStderr("asset note\n".to_owned());
            }
            "proc.asset" => {
                let bytes = match proposal.input["argv"][1].as_str() {
                    Some("chat-asset:1") => SMALL_ASSET_BYTES,
                    _ => LARGE_ASSET_BYTES,
                };
                stdout.write_all(synthetic_text(bytes).as_bytes())
            }
            "proc.relay" => {
                let Some(stdin) = streams.stdin else {
                    return CapabilityCallResult::Exited {
                        status: NonZeroU8::new(2).expect("nonzero"),
                        stderr: "relay: nothing piped in\n".to_owned(),
                    };
                };
                BufReader::new(UnixStream::from(stdin))
                    .lines()
                    .map_while(Result::ok)
                    .try_for_each(|line| writeln!(stdout, "{line}"))
            }
            _ => writeln!(stdout, "probed"),
        };
        match wrote {
            Ok(()) => CapabilityCallResult::Succeeded,
            Err(_closed) => CapabilityCallResult::Exited {
                status: BROKEN_PIPE,
                stderr: String::new(),
            },
        }
    }
}

const SMALL_ASSET_BYTES: usize = 131_073;
const LARGE_ASSET_BYTES: usize = 262_145;
const ANSWER: &str = "ANSWER=forty-two";
const ELIDED_HINT: &str = "more lines; narrow with | grep -n PATTERN or | sed -n 'A,Bp']";

fn synthetic_text(bytes: usize) -> String {
    let filler = bytes - ANSWER.len() - 1;
    let mut text = String::with_capacity(bytes);
    if filler % 64 > 0 {
        text.push_str(&"p".repeat(filler % 64 - 1));
        text.push('\n');
    }
    for line in 0..filler / 64 {
        text.push_str(&format!("{line:063}\n"));
    }
    text.push_str(ANSWER);
    text.push('\n');
    text
}

#[test]
fn line_tools_select_the_answer_from_raw_asset_text_past_both_ceilings() {
    for (handle, bytes, elided) in [
        ("chat-asset:1", SMALL_ASSET_BYTES, 1_000),
        ("chat-asset:2", LARGE_ASSET_BYTES, 2_097),
    ] {
        let text = synthetic_text(bytes);
        assert_eq!(text.len(), bytes);
        let lines = text.lines().count();
        assert!(lines > 2_000, "{lines}");

        let found = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("asset cat {handle} | grep -n ANSWER"), &Processes::default());
        assert_eq!(found.output, format!("{lines}:{ANSWER}"), "{found:?}");

        let selected = Interpreter::new(Limits::default(), shell_threads()).run(
            &format!("asset cat {handle} | sed -n '{lines},{lines}p'"),
            &Processes::default(),
        );
        assert_eq!(selected.output, ANSWER, "{selected:?}");

        let whole = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("asset cat {handle}"), &Processes::default());
        assert!(whole.truncated, "{}", whole.output);
        assert!(
            whole
                .output
                .contains(&format!("\n[truncated: {elided} {ELIDED_HINT}\n")),
            "{}",
            whole.output
        );
        assert!(whole.output.ends_with(ANSWER), "{}", whole.output);
        assert_eq!(whole.output.lines().count() - 1, lines - elided);
    }
}

#[test]
fn a_byte_clamp_that_elides_no_whole_line_carries_no_hint() {
    let outcome = Interpreter::new(
        Limits {
            max_output_bytes: 32,
            ..Limits::default()
        },
        shell_threads(),
    )
    .run("printf '%0100d\\n' 7", &Processes::default());
    assert!(outcome.truncated, "{}", outcome.output);
    assert!(
        outcome
            .output
            .starts_with("... Output truncated (1 total lines) ...\n"),
        "{}",
        outcome.output
    );
    assert!(!outcome.output.contains(ELIDED_HINT), "{}", outcome.output);
}

#[test]
fn head_ends_an_asset_read_with_0_and_141_only_under_pipefail() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "asset cat chat-asset:2 | head -n 5 > /dev/null; echo $?\nset -o pipefail\nasset cat chat-asset:2 | head -n 5 > /dev/null; echo $?",
        &Processes::default(),
    );
    assert_eq!(outcome.output, "0\n141", "{outcome:?}");
}

#[test]
fn an_asset_note_is_stage_stderr_not_piped_stdout() {
    let processes = Processes::default();
    let outcome =
        Interpreter::new(Limits::default(), shell_threads()).run("note | cat", &processes);
    assert_eq!(outcome.output, "provider bytes\nasset note", "{outcome:?}");
}

#[test]
fn head_closing_a_provider_pipeline_exits_141_upstream_and_eof_reaches_every_stage() {
    let processes = Processes::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run("flood | relay | head -1\necho ${PIPESTATUS[@]}", &processes);
    assert_eq!(outcome.output, "line 0\n141 141 0", "{outcome:?}");
    let mut seen = processes.seen.lock().clone();
    seen.sort();
    assert_eq!(
        seen,
        vec![
            ("proc.flood".to_owned(), false, false),
            ("proc.relay".to_owned(), true, true),
        ]
    );
}

#[test]
fn named_operand_leaves_provider_pipe_unread() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "printf 'one\\ntwo\\n' > buf; flood | wc -l buf; echo ${PIPESTATUS[@]}",
        &Processes::default(),
    );
    assert_eq!(outcome.output, "2\n141 0", "{outcome:?}");
}

#[test]
fn quiet_grep_drops_the_flood_reader_after_the_first_match() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "flood | grep -q 'line 0'; echo ${PIPESTATUS[@]}",
        &Processes::default(),
    );
    assert_eq!(outcome.output, "141 0", "{outcome:?}");
}

#[test]
fn sed_prints_a_line_range_of_piped_input() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "printf '1\\n2\\n3\\n4\\n5\\n' | sed -n '2,4p'",
        &Processes::default(),
    );
    assert_eq!(outcome.output, "2\n3\n4", "{outcome:?}");
}

#[test]
fn sed_reads_a_named_buffer_and_refuses_a_missing_one() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "printf 'a\\nb\\nc\\n' > buf; sed -n '2p' buf",
        &Processes::default(),
    );
    assert_eq!(outcome.output, "b", "{outcome:?}");
    let missing = Interpreter::new(Limits::default(), shell_threads())
        .run("sed -n 2p nobuf", &Processes::default());
    assert_eq!(missing.exit_code.get(), 1, "{missing:?}");
    assert!(missing.output.contains("no such buffer"), "{missing:?}");
}

#[test]
fn sed_quit_drops_the_flood_reader_as_head_does() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "flood | sed 3q; echo ${PIPESTATUS[@]}",
        &Processes::default(),
    );
    assert_eq!(
        outcome.output, "line 0\nline 1\nline 2\n141 0",
        "{outcome:?}"
    );
}

#[test]
fn head_bytes_closes_a_flood_after_the_exact_prefix() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "flood | head -c 2 | base64; echo ${PIPESTATUS[@]}",
        &Processes::default(),
    );
    assert_eq!(outcome.output, "bGk=141 0 0", "{outcome:?}");
    let zero = Interpreter::new(Limits::default(), shell_threads()).run(
        "flood | head -c 0; echo ${PIPESTATUS[@]}",
        &Processes::default(),
    );
    assert_eq!(zero.output, "141 0", "{zero:?}");
}

#[test]
fn a_provider_with_nothing_piped_sees_no_stdin_and_its_exit_status_is_the_stage_s() {
    let processes = Processes::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "probe | relay\necho ${PIPESTATUS[@]}\nrelay\necho $?",
        &processes,
    );
    assert_eq!(
        outcome.output, "probed\n0 0\nrelay: nothing piped in\n2",
        "{outcome:?}"
    );
    let seen = processes.seen.lock().clone();
    assert!(
        seen.contains(&("proc.probe".to_owned(), false, false)),
        "{seen:?}"
    );
    assert!(
        seen.contains(&("proc.relay".to_owned(), true, true)),
        "{seen:?}"
    );
    assert_eq!(seen.last(), Some(&("proc.relay".to_owned(), false, false)));
}
