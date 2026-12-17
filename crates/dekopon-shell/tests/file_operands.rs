#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
use std::{
    io::{BufWriter, Write},
    num::NonZeroU8,
    os::unix::net::UnixStream,
};

use dekopon_process::{Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, Interpreter, RunCall, RunResult,
    ScriptOutcome, Streams, render_command,
};
use parking_lot::Mutex;
use serde_json::{Value, json};

const READ_LIMIT: usize = 16 * 1024 * 1024;
const COMMANDS: [&str; 10] = [
    "cat",
    "head",
    "tail",
    "grep -c e",
    "sed -n '$p'",
    "cut -c 1",
    "wc -l",
    "sort",
    "uniq -c",
    "awk 'END{print NR}'",
];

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

struct Workspace {
    word: bool,
    granted: bool,
    proposals: Mutex<Vec<Value>>,
}

impl Default for Workspace {
    fn default() -> Self {
        Self {
            word: true,
            granted: true,
            proposals: Mutex::default(),
        }
    }
}

fn big_text() -> String {
    (1..=5_000)
        .map(|line| {
            let mark = if line == 2_501 { "NEEDLE" } else { "filler" };
            format!("{line:05} {mark} {}\n", "x".repeat(48))
        })
        .collect()
}

fn failed(stderr: &str) -> CapabilityCallResult {
    CapabilityCallResult::Exited {
        status: NonZeroU8::MIN,
        stderr: stderr.to_owned(),
    }
}

fn reader_gone(_closed: std::io::Error) -> CapabilityCallResult {
    CapabilityCallResult::Exited {
        status: NonZeroU8::new(141).unwrap(),
        stderr: String::new(),
    }
}

fn cat(input: &Value, stdout: UnixStream) -> Result<(), CapabilityCallResult> {
    let path = input["path"].as_str().unwrap();
    let text = match path {
        "big.txt" => big_text(),
        "unended.txt" => "a\nb".to_owned(),
        "empty.txt" => String::new(),
        "huge.txt" => "0123456789abcde\n".repeat(READ_LIMIT / 16 + 1),
        "cut-off.txt" => "one\ntwo\n".to_owned(),
        "denied.txt" => {
            return Err(CapabilityCallResult::Denied {
                reason: "policy refused this path".to_owned(),
            });
        }
        "src" => return Err(failed("fs: src: is a directory\n")),
        _ => return Err(failed(&format!("fs: {path}: not found\n"))),
    };
    let mut stdout = BufWriter::new(stdout);
    if let Some(lines) = input["lines"].as_str() {
        let last = lines.strip_prefix("1:").unwrap().parse::<usize>().unwrap();
        for line in text.split_inclusive('\n').take(last.max(1)) {
            stdout.write_all(line.as_bytes()).map_err(reader_gone)?;
        }
    } else {
        let limit = input["limit"].as_str().map(|limit| limit.parse().unwrap());
        let end = limit.unwrap_or(text.len()).min(text.len());
        if end > READ_LIMIT {
            return Err(failed(&format!(
                "fs: {path}: {end} bytes is over the read limit; read it in --offset/--limit slices\n"
            )));
        }
        stdout
            .write_all(&text.as_bytes()[..end])
            .map_err(reader_gone)?;
    }
    stdout.flush().map_err(reader_gone)?;
    if path == "cut-off.txt" {
        return Err(failed("fs: cut-off.txt: read failed at byte 8\n"));
    }
    Ok(())
}

impl CapabilityInvoker for Workspace {
    fn granted(&self) -> Vec<String> {
        self.granted
            .then(|| "fs.read".to_owned())
            .into_iter()
            .collect()
    }

    fn command_words(&self) -> Vec<String> {
        self.word.then(|| "fs".to_owned()).into_iter().collect()
    }

    fn run(&self, call: RunCall, streams: Streams, tree: &TreeContext) -> RunResult {
        assert_eq!(call.word, "fs");
        let argv = call
            .argv
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        let words = argv.iter().map(String::as_str).collect::<Vec<_>>();
        let mut input = match words.as_slice() {
            ["cat", path, ..] if path.contains("..") => {
                return render_command(streams, "", format!("fs: {path}: leaves the workspace"), 2);
            }
            ["cat", path] => json!({ "path": path }),
            ["cat", path, "--lines", lines] => json!({ "path": path, "lines": lines }),
            ["cat", path, "--limit", limit] => json!({ "path": path, "limit": limit }),
            other => panic!("unexpected fs command {other:?}"),
        };
        if streams.stdin.is_some() {
            input["stdin"] = Value::Bool(true);
        }
        let result = self.invoke(
            CommandProposal::new("fs.read", input.clone(), None),
            streams,
            tree,
        );
        RunResult::Invoked {
            capability: "fs.read".to_owned(),
            input,
            secret_use: None,
            result,
        }
    }

    fn invoke(
        &self,
        proposal: CommandProposal,
        streams: Streams,
        _tree: &TreeContext,
    ) -> CapabilityCallResult {
        assert_eq!(proposal.capability, "fs.read");
        self.proposals.lock().push(proposal.input.clone());
        match cat(&proposal.input, UnixStream::from(streams.stdout)) {
            Ok(()) => CapabilityCallResult::Succeeded,
            Err(result) => result,
        }
    }
}

fn run_in(workspace: &Workspace, script: &str) -> ScriptOutcome {
    Interpreter::new(Limits::default(), shell_threads()).run(script, workspace)
}

fn run(script: &str) -> (ScriptOutcome, Vec<Value>) {
    let workspace = Workspace::default();
    let outcome = run_in(&workspace, script);
    (outcome, workspace.proposals.into_inner())
}

#[test]
fn a_file_operand_prints_what_the_command_prints_over_fs_cat() {
    for (command, expected) in [
        ("head -n 3", None),
        ("head -c 100", None),
        ("tail -n 3", None),
        ("tail -n +4999", None),
        ("sed -n '2500,2502p'", None),
        ("sed 3q", None),
        ("grep -n NEEDLE", None),
        ("grep -q NEEDLE", Some("")),
        ("wc -l", Some("5000")),
        ("cut -d ' ' -f 2", None),
        ("uniq -d", Some("")),
        ("sort -r", None),
        ("awk 'NR == 7 {print $1}'", Some("00007")),
        ("cat", None),
    ] {
        for file in ["big.txt", "unended.txt", "empty.txt"] {
            let status = "; echo $?; printf end";
            let (named, proposals) = run(&format!("{command} {file} | base64{status}"));
            let (piped, _) = run(&format!("fs cat {file} | {command} | base64{status}"));
            assert_eq!(named.output, piped.output, "{command} {file}");
            assert_eq!(proposals.len(), 1, "{command} {file}: {proposals:?}");
            assert_eq!(named.capability_calls, 1, "{command} {file}");

            let (terminal, _) = run(&format!("{command} {file}"));
            let (piped, _) = run(&format!("fs cat {file} | {command}"));
            assert_eq!(terminal.output, piped.output, "{command} {file}");
            assert_eq!(terminal.exit_code, piped.exit_code, "{command} {file}");
            if file == "big.txt"
                && let Some(expected) = expected
            {
                assert_eq!(terminal.output, expected, "{command}");
            }
        }
    }
}

#[test]
fn only_the_selected_lines_of_a_big_file_are_output() {
    let (outcome, _) = run(
        "head -n 3 big.txt; sed -n '2500,2502p' big.txt; grep -n NEEDLE big.txt; tail -n 3 big.txt; wc -l big.txt",
    );
    let lines = outcome.output.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 3 + 3 + 1 + 3 + 1, "{outcome:?}");
    assert!(lines[0].starts_with("00001 filler"), "{outcome:?}");
    assert!(lines[3].starts_with("02500 filler"), "{outcome:?}");
    assert!(lines[6].starts_with("2501:02501 NEEDLE"), "{outcome:?}");
    assert!(lines[9].starts_with("05000 filler"), "{outcome:?}");
    assert_eq!(lines[10], "5000");
    assert_eq!(outcome.capability_calls, 5);
}

#[test]
fn head_asks_fs_for_its_slice_and_other_commands_for_the_file() {
    for (script, proposal) in [
        (
            "head -n 3 big.txt",
            json!({"path": "big.txt", "lines": "1:3"}),
        ),
        (
            "head -c 5 big.txt",
            json!({"path": "big.txt", "limit": "5"}),
        ),
        ("tail -n 3 big.txt", json!({"path": "big.txt"})),
        ("cat big.txt", json!({"path": "big.txt"})),
    ] {
        assert_eq!(run(script).1, [proposal], "{script}");
    }
}

#[test]
fn a_buffer_wins_over_a_workspace_file_of_the_same_name() {
    for command in COMMANDS {
        let (outcome, proposals) = run(&format!("echo buffered > big.txt; {command} big.txt"));
        assert_eq!(outcome.exit_code.get(), 0, "{command}: {outcome:?}");
        assert!(proposals.is_empty(), "{command}: {proposals:?}");
    }
}

#[test]
fn an_attachment_operand_is_refused_without_a_call() {
    for command in COMMANDS {
        let (outcome, proposals) = run(&format!("{command} chat-asset:3"));
        assert!(
            outcome
                .output
                .contains("chat-asset:3 is an attachment, not a buffer; read it with `asset cat"),
            "{command}: {outcome:?}"
        );
        assert!(proposals.is_empty(), "{command}: {proposals:?}");
    }
}

#[test]
fn without_the_fs_word_or_its_read_grant_the_error_says_so_and_nothing_is_called() {
    for (word, granted) in [(false, true), (true, false), (false, false)] {
        for command in COMMANDS {
            let workspace = Workspace {
                word,
                granted,
                ..Workspace::default()
            };
            let outcome = run_in(&workspace, &format!("{command} big.txt"));
            let name = command.split(' ').next().unwrap();
            assert_eq!(
                outcome.output,
                format!(
                    "{name}: big.txt: no such buffer, nor a readable workspace file: this agent has no `fs.read`"
                )
            );
            assert_eq!(outcome.exit_code.get(), 1, "{command}: {outcome:?}");
            assert_eq!(outcome.capability_calls, 0, "{command}: {outcome:?}");
            assert!(workspace.proposals.lock().is_empty(), "{command}");
        }
    }
}

#[test]
fn a_file_fs_cannot_read_fails_with_its_message_and_status_and_no_result() {
    for command in COMMANDS {
        let name = command.split(' ').next().unwrap();
        for (path, message, status) in [
            ("gone.txt", "fs: gone.txt: not found", 1),
            ("src", "fs: src: is a directory", 1),
            ("../up", "fs: ../up: leaves the workspace", 2),
            (
                "denied.txt",
                "fs.read: denied: policy refused this path",
                126,
            ),
        ] {
            let (outcome, _) = run(&format!("{command} {path}"));
            assert_eq!(outcome.output, format!("{name}: {message}"), "{command}");
            assert_eq!(outcome.exit_code.get(), status, "{command} {path}");
            let refused_before_the_call = path == "../up";
            assert_eq!(
                outcome.capability_calls,
                u32::from(!refused_before_the_call),
                "{command} {path}"
            );
        }
    }
}

#[test]
fn a_read_that_fails_part_way_yields_no_result_computed_from_the_part() {
    for command in ["tail -n 1", "wc -l", "sort", "grep -c o", "sed -n '$p'"] {
        let name = command.split(' ').next().unwrap();
        let (outcome, _) = run(&format!("{command} cut-off.txt"));
        assert_eq!(
            outcome.output,
            format!("{name}: fs: cut-off.txt: read failed at byte 8")
        );
        assert_eq!(outcome.exit_code.get(), 1, "{command}: {outcome:?}");
    }
    let (outcome, _) = run("cat cut-off.txt");
    assert_eq!(
        outcome.output,
        "one\ntwo\ncat: fs: cut-off.txt: read failed at byte 8"
    );
    assert_eq!(outcome.exit_code.get(), 1, "{outcome:?}");
}

#[test]
fn head_reads_the_start_of_a_file_past_the_read_limit_and_tail_relays_the_limit() {
    let (head, _) = run("head -n 5 huge.txt; head -c 4 huge.txt");
    assert_eq!(head.exit_code.get(), 0, "{head:?}");
    assert_eq!(
        head.output,
        format!("{}0123", "0123456789abcde\n".repeat(5))
    );
    let (tail, _) = run("tail -n 5 huge.txt");
    assert_eq!(tail.exit_code.get(), 1, "{tail:?}");
    assert!(tail.output.starts_with("tail: fs: huge.txt: "), "{tail:?}");
    assert!(tail.output.contains("--offset"), "{tail:?}");
    assert_eq!(tail.output.lines().count(), 1, "{tail:?}");
}

#[test]
fn a_file_operand_neither_consumes_nor_forwards_the_pipe_before_it() {
    let (outcome, proposals) = run("echo piped | { wc -l unended.txt; cat; }");
    assert_eq!(outcome.output, "2\npiped", "{outcome:?}");
    assert_eq!(proposals, [json!({"path": "unended.txt"})]);
}

#[test]
fn each_file_operand_spends_one_call_of_the_script_budget() {
    let workspace = Workspace::default();
    let outcome = Interpreter::new(
        Limits {
            max_capability_calls: 2,
            ..Limits::default()
        },
        shell_threads(),
    )
    .run(
        "cat unended.txt empty.txt; wc -l unended.txt; echo unreached",
        &workspace,
    );
    assert_eq!(outcome.exit_code.get(), 2, "{outcome:?}");
    assert!(!outcome.output.contains("unreached"), "{outcome:?}");
    assert_eq!(workspace.proposals.lock().len(), 2);
}

#[test]
fn cat_joins_files_and_buffers_into_a_buffer_a_capture_or_a_pipe() {
    for script in [
        "echo kept > buf; cat unended.txt buf > both; cat both",
        "echo kept > buf; x=$(cat unended.txt buf); echo \"$x\"",
        "echo kept > buf; cat unended.txt buf | cat",
        "echo kept > buf; cat unended.txt buf",
    ] {
        assert_eq!(run(script).0.output, "a\nbkept", "{script}");
    }
}

#[test]
fn a_lone_dash_stays_a_buffer_name_for_cat() {
    let (outcome, proposals) = run("echo a | cat -");
    assert!(
        outcome.output.contains("cat: -: no such buffer"),
        "{outcome:?}"
    );
    assert!(proposals.is_empty(), "{proposals:?}");
}
