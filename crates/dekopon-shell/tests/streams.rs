#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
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
        _: &[String],
        stdin_piped: bool,
    ) -> Option<Result<dekopon_shell::CommandProposal, CommandRun>> {
        Some(Ok(dekopon_shell::CommandProposal {
            capability: format!("proc.{word}"),
            input: json!({ "stdinPiped": stdin_piped }),
            secret_use: None,
            report: None,
        }))
    }
}

const WORDS: &[&str] = &[
    "flood",
    "relay",
    "probe",
    "note",
    #[cfg(target_os = "macos")]
    "child",
];

impl CapabilityInvoker for Processes {
    fn granted(&self) -> Vec<String> {
        WORDS.iter().map(|word| format!("proc.{word}")).collect()
    }

    fn command_words(&self) -> Vec<String> {
        WORDS.iter().copied().map(str::to_owned).collect()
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
            #[cfg(target_os = "macos")]
            "proc.child" => forward_child(&mut stdout, _tree),
            "proc.flood" => (0_u64..).try_for_each(|line| writeln!(stdout, "line {line}")),
            "proc.note" => {
                writeln!(stdout, "provider bytes").expect("stdout reader is open");
                return CapabilityCallResult::SucceededWithStderr("asset note\n".to_owned());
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

#[cfg(target_os = "macos")]
fn forward_child(
    stdout: &mut UnixStream,
    tree: &dekopon_process::TreeContext,
) -> std::io::Result<()> {
    use dekopon_broker_protocol::{
        BrokerResponse, DescriptorStream, FrameLimits, ProtocolVersion, ResponseEnvelope,
        UpcallStdin, UpcallStreams,
    };
    use std::os::fd::AsFd as _;

    let (mut reader, writer) = Streams::socket_pair()?;
    reader.set_read_timeout(Some(tree.limits().timeout))?;
    let (script, streams) = tokio::runtime::Handle::current().block_on(async {
        let (broker, gateway) = tokio::net::UnixStream::pair().unwrap();
        let frame = ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Upcall {
                parent: "invoke-parent".parse().unwrap(),
                script: "echo '[1,2]'".to_owned(),
                trace_parent: None,
                stdin: UpcallStdin::None,
            },
        };
        DescriptorStream::new(broker)
            .write_frame(&frame, &[writer.as_fd()], FrameLimits::default())
            .await
            .unwrap();
        drop(writer);
        let (frame, descriptors) = DescriptorStream::new(gateway)
            .read_frame_when_ready::<ResponseEnvelope>(FrameLimits::default())
            .await
            .unwrap();
        let BrokerResponse::Upcall { script, stdin, .. } = frame.response else {
            panic!("expected a child upcall");
        };
        (script, UpcallStreams::receive(stdin, descriptors).unwrap())
    });
    let child = Interpreter::new(*tree.limits(), tree.shell_threads().clone()).run_child(
        &script,
        None,
        &Processes::default(),
        tree,
    );
    assert_eq!(child.exit_code.get(), 0, "{child:?}");
    writeln!(UnixStream::from(streams.stdout), "{}", child.output)?;
    std::io::copy(&mut reader, stdout)?;
    Ok(())
}

#[test]
#[cfg(target_os = "macos")]
fn jq_does_not_keep_provider_streams_open() {
    stress_jq(
        "echo '[1,2]' | relay | jq length; echo ${PIPESTATUS[@]}",
        "2\n0 0 0",
    );
}

#[test]
#[cfg(target_os = "macos")]
fn jq_does_not_keep_child_upcall_stdout_open() {
    stress_jq("child | jq length; echo ${PIPESTATUS[@]}", "2\n0 0");
}

#[cfg(target_os = "macos")]
fn stress_jq(script: &str, expected: &str) {
    static WORKER: std::sync::Once = std::sync::Once::new();
    WORKER.call_once(|| {
        dekopon_shell::set_jq_worker_executable(
            env!("CARGO_BIN_EXE_dekopon-shell-jq-worker").into(),
        )
        .expect("set jq worker");
    });
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let shell = Interpreter::new(
                    Limits {
                        timeout: std::time::Duration::from_secs(5),
                        ..Limits::default()
                    },
                    shell_threads(),
                );
                for _ in 0..125 {
                    let outcome = shell.run(script, &Processes::default());
                    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
                    assert_eq!(outcome.output, expected, "{outcome:?}");
                }
            });
        }
    });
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
fn the_truncation_hints_find_and_read_an_omitted_line() {
    let run = |filter: &str| {
        let limits = Limits {
            max_output_lines: 4,
            ..Limits::default()
        };
        let script = format!("printf '%s\\n' 1 2 3 4 answer=42 6 7 8 9 10 {filter}");
        Interpreter::new(limits, shell_threads()).run(&script, &Processes::default())
    };
    let whole = run("");
    assert!(whole.truncated);
    assert!(!whole.output.contains("answer"));
    assert!(whole.output.contains("6 of 10 lines omitted"), "{whole:?}");
    assert!(whole.output.contains("| grep -n PATTERN"), "{whole:?}");
    assert!(whole.output.contains("| sed -n 'A,Bp'"), "{whole:?}");

    assert_eq!(run("| grep -n answer").output, "5:answer=42");
    assert_eq!(run("| sed -n '4,6p'").output, "4\nanswer=42\n6");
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
    assert!(
        missing.output.contains(
            "sed: nobuf: no such buffer, nor a readable workspace file: this agent has no `fs.read`"
        ),
        "{missing:?}"
    );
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
