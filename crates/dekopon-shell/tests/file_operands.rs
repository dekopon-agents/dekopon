#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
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
const COMMANDS: [&str; 14] = [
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
    "cat -n",
    "nl",
    "tail -c 5",
    "grep -o -F e",
];

// Each row's expected bytes and status are what GNU grep 3.12, coreutils and jq print on its input.
#[rustfmt::skip]
const SIPS: &[(&str, &[u8], &[u8], u8)] = &[
    ("grep -F '(a.b)'", b"(a.b)\n(axb)\n", b"(a.b)\n", 0),
    ("grep -F -i 'a.b'", b"A.B\naxb\n", b"A.B\n", 0),
    ("grep -F x", b"a\nb\n", b"", 1),
    ("grep -m 2 -c a", b"a\na\na\nb\n", b"2\n", 0),
    ("grep -m 2 -n a", b"a\nb\na\na\n", b"1:a\n3:a\n", 0),
    ("grep -n -m 1 -A 3 a", b"a\nb\na\nc\nd\n", b"1:a\n2-b\n3-a\n4-c\n", 0),
    ("grep -m 2 -B 1 a", b"x\na\ny\na\nz\na\n", b"x\na\ny\na\n", 0),
    ("grep -F a", b"a", b"a\n", 0),
    ("grep -m 1 -A 1 a", b"a\nb", b"a\nb\n", 0),
    ("grep -v -m 2 a", b"a\nb\nc\nd\n", b"b\nc\n", 0),
    ("grep -o -n foo", b"xx foo bar foo\nnone\nfoo\n", b"1:foo\n1:foo\n3:foo\n", 0),
    ("grep -o -i foo", b"FooBAR foo\n", b"Foo\nfoo\n", 0),
    ("grep -oiF ΣΟΣ", "ΣΟΣ\n".as_bytes(), "ΣΟΣ\n".as_bytes(), 0),
    (r"grep -o '\b[[:alpha:]]\+\b'", "é Ж 日\n".as_bytes(), "é\nЖ\n日\n".as_bytes(), 0),
    (r"grep -oE '\w+'", "Núñez!日本\n".as_bytes(), "Núñez\n日本\n".as_bytes(), 0),
    ("grep -iE 'école|ж'", "ÉCOLE\nЖ\n".as_bytes(), "ÉCOLE\nЖ\n".as_bytes(), 0),
    (r"sed -n '/[[:upper:]]/s/\bж\b/X/ip'", "Ж ж\nж\n".as_bytes(), "X ж\n".as_bytes(), 0),
    (r"sed -En '/[[:alpha:]]/s/(\w+)\s+(\w+)/\2 \1/p'", "春\u{3000}été\n".as_bytes(), "été 春\n".as_bytes(), 0),
    (r"awk -F '[[:alpha:]]+' '{print $1, $2}'", "1日Жé2\n".as_bytes(), b"1 2\n", 0),
    (r"grep -oE '\b\w{4,8}\b'", "Núñez abcd 日\n".as_bytes(), "Núñez\nabcd\n".as_bytes(), 0),
    (r"grep -o '[[:alpha:]]\{4,\}'", "1café2\n".as_bytes(), "café\n".as_bytes(), 0),
    (r"grep -oiE '.{0,80}(error|fail|timeout).{0,80}'", "é ERROR 日\n".as_bytes(), "é ERROR 日\n".as_bytes(), 0),
    (r"grep -oiE '[[:upper:]]+'", "東京 Paris القاهرة 123\n".as_bytes(), "東京\nParis\nالقاهرة\n".as_bytes(), 0),
    (r"grep -o '\<\w\+\>'", "می\u{200c}روم\n".as_bytes(), "می\nروم\n".as_bytes(), 0),
    (r"sed -E 's/\w{4,}/X/g'", "Núñez abcd 日\n".as_bytes(), "X X 日\n".as_bytes(), 0),
    (r"sed -n '/[[:alpha:]]\{4,\}/s/[[:alpha:]]\{4,\}/X/gp'", "café\n日\n".as_bytes(), b"X\n", 0),
    (r"sed -E 's/^(\w+) (\w+) (\w+) (\w+)/\4 \3/'", "one two Ж 日\n".as_bytes(), "日 Ж\n".as_bytes(), 0),
    (r"sed -E 's/[^[:lower:]]//gi'", "東京 Paris القاهرة 123\n".as_bytes(), "東京Parisالقاهرة\n".as_bytes(), 0),
    (r"sed -E 's/\b\w+\b/X/g'", "می\u{200c}روم\n".as_bytes(), "X\u{200c}X\n".as_bytes(), 0),
    (r"awk 'match($0,/[[:alpha:]]{4,}/){print RSTART}'", "1café\n".as_bytes(), b"2\n", 0),
    (r"awk '/^\w+ \w+ \w+ \w+$/'", "one two Ж 日\n".as_bytes(), "one two Ж 日\n".as_bytes(), 0),
    (r#"awk '{r="[[:alpha:]]{4,}"; gsub(r,"X"); print}'"#, "1café2\n".as_bytes(), b"1X2\n", 0),
    (r"awk -F '[[:alpha:]]{4,}' '{print $1, $2}'", "1café2\n".as_bytes(), b"1 2\n", 0),
    (r"awk '{print gsub(/\y\w+\y/,1)}'", "می\u{200c}روم\n".as_bytes(), b"2\n", 0),
    (r#"awk '{r="\\y\\w+\\y"; print gsub(r,1)}'"#, "می\u{200c}روم\n".as_bytes(), b"2\n", 0),
    (r"awk -F '\\y\\w+\\y' '{print NF,$2}'", "می\u{200c}روم\n".as_bytes(), "3 \u{200c}\n".as_bytes(), 0),
    ("grep -n -o -C 1 a", b"x\na\nb\nc\nd\na\ne\n", b"2:a\n--\n6:a\n", 0),
    ("grep -o -c a", b"aa\nb\n", b"1\n", 0),
    ("grep -o -E '[0-9]+'", b"a1b22\nc333", b"1\n22\n333\n", 0),
    ("grep -o 'ab$'", b"abab\n", b"ab\n", 0),
    ("grep -o -v a", b"a\nb\n", b"", 0),
    ("grep -o -F .", b"a.b.c\n", b".\n.\n", 0),
    ("grep -o -m 1 -n o", b"foo\nboo\n", b"1:o\n1:o\n", 0),
    ("tail -c 5", b"a\xc3\xa9xyz\n", b"\xa9xyz\n", 0),
    ("tail -c +3", b"hello", b"llo", 0),
    ("tail -c +0", b"hello", b"hello", 0),
    ("tail -c 0", b"hello", b"", 0),
    ("tail -c 100", b"hello\nworld\n", b"hello\nworld\n", 0),
    ("cat -n", b"a\n\n", b"     1\ta\n     2\t\n", 0),
    ("cat -n", b"one\ntwo", b"     1\tone\n     2\ttwo", 0),
    ("cat -n", b"", b"", 0),
    ("nl", b"a\n\nb\n", b"     1\ta\n       \n     2\tb\n", 0),
    ("nl -ba -w2 -s': '", b"a\n\nb\n", b" 1: a\n 2: \n 3: b\n", 0),
    ("nl -v10 -i5 -nrz -w4", b"a\n\nb", b"0010\ta\n     \n0015\tb\n", 0),
    ("jq '.output'", b"{\"output\":\"done\",\"n\":[1,2]}\n", b"\"done\"\n", 0),
    ("jq -r '.output'", b"{\"output\":\"done\",\"n\":[1,2]}\n", b"done\n", 0),
    ("jq -c '.n'", b"{\"output\":\"done\",\"n\":[1,2]}\n", b"[1,2]\n", 0),
    ("jq -s 'length'", b"1\n2\n", b"2\n", 0),
    ("jq -n '.'", b"1\n2\n", b"null\n", 0),
];

fn shell_threads() -> dekopon_process::ShellThreads {
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-script-process").into());
    dekopon_test_support::shell_threads()
}

struct Workspace {
    word: bool,
    grants: &'static [&'static str],
    rg: bool,
    first_run: Mutex<Option<RunResult>>,
    proposals: Mutex<Vec<Value>>,
}

impl Default for Workspace {
    fn default() -> Self {
        Self {
            word: true,
            grants: &["fs.read"],
            rg: false,
            first_run: Mutex::default(),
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

fn long_name() -> String {
    format!("a': not-found: {}", "b".repeat(1_100))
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

fn substitution_input(path: &str) -> Option<&'static str> {
    Some(match path {
        "count" => "41\n",
        "count.1" => "4",
        "count.2" => "1\n",
        "names" => "alpha\nbeta\n",
        "names.1" => "alpha\n",
        "names.2" => "beta\n",
        "state" => "ready\n",
        "state.1" => "rea",
        "state.2" => "dy\n",
        _ => return None,
    })
}

fn cat(input: &Value, stdout: UnixStream) -> Result<(), CapabilityCallResult> {
    let path = input["path"].as_str().unwrap();
    if let Some(text) = substitution_input(path) {
        return serve(text.as_bytes(), stdout);
    }
    let text = match path {
        "big.txt" => big_text(),
        "notes" => "b\na\n".to_owned(),
        "unended.txt" => "a\nb".to_owned(),
        "empty.txt" => String::new(),
        "gaps.txt" => "a\n\n\nb\n\n".to_owned(),
        "one.rs" => "x\nhit 1\ny\nz\nhit 2\n".to_owned(),
        "two.rs" => "hit b\nq\n".to_owned(),
        "none.rs" => "none\n".to_owned(),
        "a.json" => "{\"a\":1}".to_owned(),
        "seven" => "7".to_owned(),
        "eight" => "8".to_owned(),
        "huge.txt" => "0123456789abcde\n".repeat(READ_LIMIT / 16 + 1),
        "cut-off.txt" => "one\ntwo\n".to_owned(),
        "big.json" => r#"{"a":2}"#.to_owned(),
        "denied.txt" => {
            return Err(CapabilityCallResult::Denied {
                reason: "policy refused this path".to_owned(),
            });
        }
        "src" => return Err(failed("fs: src: is a directory\n")),
        "a': not-found: b" => {
            return Err(failed("fs cat: 'a': not-found: b': is-a-directory\n"));
        }
        "./-n" => "dashed\n".to_owned(),
        "stopped-early.txt" => {
            serve(b"one\n", stdout)?;
            return Err(CapabilityCallResult::Exited {
                status: NonZeroU8::new(141).unwrap(),
                stderr: String::new(),
            });
        }
        path if path == long_name() => {
            let whole = format!("fs cat: '{path}': name-too-long\n");
            return Err(failed(
                &dekopon_core::ProviderFailureDetail::new("provider-exit", &whole).message,
            ));
        }
        "check.sh" => "#!/bin/bash\necho \"$0 $# $1\"\nexit 3\n".to_owned(),
        "reads.sh" => "wc -l two.rs; cat denied.txt\n".to_owned(),
        "broken.sh" => "echo one\necho two\nif true; fi\n".to_owned(),
        "bytes.bin" => return serve(b"\xff\n", stdout),
        "unanswered.txt" => {
            return Err(CapabilityCallResult::Unanswered {
                reason: "nobody answered".to_owned(),
            });
        }
        _ => match path
            .strip_prefix("sip-")
            .and_then(|index| index.parse::<usize>().ok())
        {
            Some(index) => return serve(SIPS[index].1, stdout),
            None => {
                return Err(failed(&format!(
                    "fs cat: '{path}': not-found: no such file or directory\n"
                )));
            }
        },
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

fn serve(bytes: &[u8], stdout: UnixStream) -> Result<(), CapabilityCallResult> {
    let mut stdout = BufWriter::new(stdout);
    stdout.write_all(bytes).map_err(reader_gone)?;
    stdout.flush().map_err(reader_gone)
}

impl CapabilityInvoker for Workspace {
    fn granted(&self) -> Vec<String> {
        self.grants.iter().map(ToString::to_string).collect()
    }

    fn command_words(&self) -> Vec<String> {
        [(self.word, "fs"), (self.rg, "rg")]
            .into_iter()
            .filter(|(offered, _)| *offered)
            .map(|(_, word)| word.to_owned())
            .collect()
    }

    fn run(&self, call: RunCall, streams: Streams, tree: &TreeContext) -> RunResult {
        assert_eq!(call.word, "fs");
        if let Some(result) = self.first_run.lock().take() {
            return result;
        }
        let argv = call
            .argv
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        let words = argv.iter().map(String::as_str).collect::<Vec<_>>();
        let mut input = match words.as_slice() {
            ["cat", "lost.txt"] => {
                return RunResult::Uncertain(CapabilityCallResult::Unanswered {
                    reason: "the broker went away".to_owned(),
                });
            }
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
fn file_input_reads_the_workspace_once_unless_a_buffer_supplies_it() {
    for (script, expected, path) in [
        ("sort < notes", "a\nb", Some("notes")),
        ("x=$(< notes); echo \"$x\"", "b\na", Some("notes")),
        ("wc -l < notes", "2", Some("notes")),
        ("cat < -n", "dashed", Some("./-n")),
        (
            "while read -r line; do echo \"[$line]\"; done < notes",
            "[b]\n[a]",
            Some("notes"),
        ),
        ("echo local > notes; cat < notes", "local", None),
        ("cat < /dev/null", "", None),
    ] {
        let (outcome, calls) = run(script);
        assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
        assert_eq!(outcome.output, expected, "{script}");
        assert_eq!(
            calls,
            path.into_iter()
                .map(|path| json!({"path": path}))
                .collect::<Vec<_>>(),
            "{script}"
        );
    }
    let workspace = Workspace {
        grants: &[],
        ..Workspace::default()
    };
    let outcome = run_in(&workspace, "sort < notes");
    assert_eq!(outcome.exit_code.get(), 1);
    assert!(
        outcome.output.contains("this agent has no `fs.read`"),
        "{outcome:?}"
    );
    assert!(workspace.proposals.lock().is_empty());
}

#[test]
fn failed_file_input_preserves_the_cause_and_skips_the_command_and_its_outputs() {
    for (path, reason) in [
        ("nope", "not-found: no such file or directory"),
        ("denied.txt", "policy refused this path"),
        ("cut-off.txt", "read failed at byte 8"),
        ("src", "is a directory"),
        ("lost.txt", "the broker went away"),
    ] {
        for command in ["fs cat notes", "{ echo ran; }", "[[ a < b ]]"] {
            let (outcome, calls) = run(&format!(
                "echo kept > out; {command} > out < {path}; echo $?; cat out"
            ));
            assert!(
                outcome
                    .output
                    .starts_with(&format!("`< {path}` did not run")),
                "{outcome:?}"
            );
            assert!(outcome.output.contains(reason), "{outcome:?}");
            assert!(outcome.output.ends_with("\n1\nkept"), "{outcome:?}");
            assert!(calls.iter().all(|call| call["path"] == path), "{calls:?}");
            assert_eq!(outcome.capability_calls, 1, "{outcome:?}");
        }
    }
}

#[test]
fn only_an_explicit_retry_reads_again_after_a_failed_input_redirect() {
    let workspace = Workspace {
        first_run: Mutex::new(Some(RunResult::NotRun(failed("busy")))),
        ..Workspace::default()
    };
    let outcome = run_in(&workspace, "sort < notes; echo $?; sort < notes");
    assert_eq!(outcome.output, "`< notes` did not run: cat: busy\n1\na\nb");
    assert_eq!(outcome.capability_calls, 1);
    assert_eq!(workspace.proposals.into_inner(), [json!({"path": "notes"})]);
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
        ("sed '/NEEDLE/,$!d;s/x//g;2502q'", None),
        ("grep -n NEEDLE", None),
        ("grep -q NEEDLE", Some("")),
        ("wc -l", Some("5000")),
        ("cut -d ' ' -f 2", None),
        ("uniq -d", Some("")),
        ("sort -r", None),
        ("awk 'NR == 7 {print $1}'", Some("00007")),
        ("cat", None),
        ("cat -n", None),
        ("tail -c 100", None),
        ("tail -c +299990", None),
        ("grep -m 1 -o -n filler", Some("1:filler")),
        ("grep -F -c filler", Some("4999")),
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

fn unread_status(command: &str) -> u8 {
    match command {
        "grep" => 2,
        _ => 1,
    }
}

#[test]
fn without_the_fs_word_or_its_read_grant_the_error_says_so_and_nothing_is_called() {
    for (word, grants) in [(false, &["fs.read"][..]), (true, &[]), (false, &[])] {
        for command in COMMANDS {
            let workspace = Workspace {
                word,
                grants,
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
            assert_eq!(
                outcome.exit_code.get(),
                unread_status(name),
                "{command}: {outcome:?}"
            );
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
            (
                "gone.txt",
                "fs cat: 'gone.txt': not-found: no such file or directory",
                unread_status(name),
            ),
            ("src", "fs: src: is a directory", unread_status(name)),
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
fn a_saved_script_is_read_as_cat_reads_a_file_with_the_same_refusals() {
    for command in ["bash", "sh", "source", "."] {
        for (path, message, status) in [
            (
                "gone.sh",
                "fs cat: 'gone.sh': not-found: no such file or directory",
                1,
            ),
            ("src", "fs: src: is a directory", 1),
            (
                "denied.txt",
                "fs.read: denied: policy refused this path",
                126,
            ),
            (
                "bytes.bin",
                "bytes.bin: this file isn't text: invalid utf-8 sequence of 1 bytes from index 0",
                1,
            ),
            (
                "broken.sh",
                "broken.sh: syntax error: line 3: expected `then` in an `if` statement",
                2,
            ),
        ] {
            let (outcome, _) = run(&format!("{command} {path}"));
            assert_eq!(outcome.output, format!("{command}: {message}"));
            assert_eq!(outcome.exit_code.get(), status, "{command} {path}");
            assert_eq!(outcome.capability_calls, 1, "{command} {path}");
        }
        let workspace = Workspace {
            grants: &[],
            ..Workspace::default()
        };
        let outcome = run_in(&workspace, &format!("{command} check.sh"));
        assert_eq!(
            outcome.output,
            format!(
                "{command}: check.sh: no such buffer, nor a readable workspace file: this agent has no `fs.read`"
            )
        );
        assert_eq!(outcome.capability_calls, 0);
    }
}

#[test]
fn a_saved_script_gives_no_permission_and_spends_the_callers_calls() {
    let (typed, _) = run("wc -l two.rs; cat denied.txt");
    let (saved, _) = run("bash reads.sh");
    assert_eq!(saved.output, typed.output);
    assert_eq!(saved.exit_code, typed.exit_code);
    assert_eq!(saved.capability_calls, typed.capability_calls + 1);

    let (outcome, _) =
        run("bash check.sh 'a b' c; echo $?; echo echo mine > check.sh; sh check.sh");
    assert_eq!(outcome.output, "check.sh 2 a b\n3\nmine");
    assert_eq!(outcome.capability_calls, 1);

    let limits = Limits {
        max_capability_calls: 2,
        ..Limits::default()
    };
    let outcome = Interpreter::new(limits, shell_threads())
        .run("bash reads.sh; echo unreached", &Workspace::default());
    assert_eq!(
        outcome.output,
        "2\ndekopon-shell: the turn's capability-call budget of 2 is spent"
    );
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
        assert_eq!(
            outcome.exit_code.get(),
            unread_status(name),
            "{command}: {outcome:?}"
        );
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
    assert_eq!(outcome.output, "1\npiped", "{outcome:?}");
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
fn a_substitution_in_a_pipeline_captures_cat_from_buffers_and_files() {
    for (name, script, expected) in [
        (
            "count",
            r#"echo "total: $(cat FILES)" | tail -n 1"#,
            "total: 41",
        ),
        (
            "names",
            r#"for n in $(cat FILES); do echo "checking $n"; done | tail -n 1"#,
            "checking beta",
        ),
        (
            "state",
            r#"if [ "$(cat FILES)" = ready ]; then echo yes; else echo no; fi | cat"#,
            "yes",
        ),
    ] {
        for files in [name.to_owned(), format!("{name}.1 {name}.2")] {
            let script = script.replace("FILES", &files);
            let mut setup = String::new();
            let mut reads = Vec::new();
            for path in files.split_whitespace() {
                let text = substitution_input(path).unwrap();
                setup.push_str(&format!("printf '{text}' > {path}; "));
                reads.push(json!({"path": path}));
            }
            let local = format!("{setup}{script}");
            for (script, expected_reads) in [(script, reads), (local, vec![])] {
                let (outcome, calls) = run(&script);
                assert_eq!(calls, expected_reads, "{script}");
                assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
                assert_eq!(outcome.output, expected, "{script}");
            }
        }
    }
}

#[test]
fn cat_writes_to_the_innermost_substitution_or_pipe() {
    for (script, expected) in [
        ("cat names | tail -n 1", "beta"),
        (r#"y=$(cat names | tail -n 1); echo "$y""#, "beta"),
        ("cat names count | cat", "alpha\nbeta\n41"),
        (
            r#"f() { v=$(cat names); echo "got $v"; }; f | cat"#,
            "got alpha\nbeta",
        ),
        (
            r#"y="$(echo "$(cat count)" | tail -n 1)"; echo "[$y]""#,
            "[41]",
        ),
        (r#"echo in | { echo "[$(cat count)]"; } | cat"#, "[41]"),
    ] {
        let (outcome, calls) = run(&format!(
            r"echo 41 >count; printf 'alpha\nbeta\n' >names; {script}"
        ));
        assert!(calls.is_empty(), "{script}: {calls:?}");
        assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
        assert_eq!(outcome.output, expected, "{script}");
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

#[test]
fn sipping_commands_print_what_gnu_prints_over_a_buffer_and_a_file() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    for (index, (command, input, expected, status)) in SIPS.iter().enumerate() {
        let file = format!("sip-{index}");
        let encoded = STANDARD.encode(expected);
        let end = if expected.is_empty() { "" } else { "\n" };
        let want = format!("{encoded}{end}{status}");
        let exit = "echo ${PIPESTATUS[0]}";
        let (named, proposals) = run(&format!("{command} {file} | base64; {exit}"));
        assert_eq!(named.output, want, "{command} on a file");
        assert_eq!(proposals, [json!({"path": file})], "{command}");
        let (buffered, proposals) = run(&format!(
            "printf %s {} | base64 -d > {file}; {command} {file} | base64; {exit}",
            STANDARD.encode(input)
        ));
        assert_eq!(buffered.output, want, "{command} on a buffer");
        assert!(proposals.is_empty(), "{command}: {proposals:?}");
    }
}

#[test]
fn grep_zero_limit_skips_the_operand_even_in_count_mode() {
    for flags in ["-m 0", "-m 0 -c"] {
        for setup in ["", "printf hit > big.txt; "] {
            let (outcome, proposals) = run(&format!("{setup}grep {flags} hit big.txt"));
            assert_eq!(outcome.exit_code.get(), 1, "{outcome:?}");
            assert_eq!(outcome.output, "", "{flags}");
            assert!(proposals.is_empty(), "{proposals:?}");
        }
    }
}

#[test]
fn jq_reads_a_workspace_file_with_one_call_and_fails_like_the_others_without_the_grant() {
    let (outcome, proposals) = run("jq '.a' big.json");
    assert_eq!(outcome.output, "2", "{outcome:?}");
    assert_eq!(outcome.capability_calls, 1, "{outcome:?}");
    assert_eq!(proposals, [json!({"path": "big.json"})]);

    let workspace = Workspace {
        grants: &[],
        ..Workspace::default()
    };
    let outcome = run_in(&workspace, "jq '.a' big.json");
    assert_eq!(
        outcome.output,
        "jq: big.json: no such buffer, nor a readable workspace file: this agent has no `fs.read`"
    );
    assert_eq!(outcome.exit_code.get(), 1, "{outcome:?}");
    assert_eq!(outcome.capability_calls, 0, "{outcome:?}");
}

#[test]
fn cat_n_numbers_on_across_buffers_and_files_as_one_stream() {
    let (outcome, proposals) = run("printf a > first; cat -n first unended.txt");
    assert_eq!(outcome.output, "     1\taa\n     2\tb", "{outcome:?}");
    assert_eq!(proposals, [json!({"path": "unended.txt"})]);
    let (outcome, _) = run("printf 'x\ny\n' | cat -n");
    assert_eq!(outcome.output, "     1\tx\n     2\ty", "{outcome:?}");
}

// Every row's output and status are what GNU grep 3.12 prints and returns, but for the wording of an unreadable file.
#[rustfmt::skip]
const GREPS: &[(&str, &str, u8)] = &[
    ("grep hit one.rs two.rs", "one.rs:hit 1\none.rs:hit 2\ntwo.rs:hit b", 0),
    ("grep hit -n one.rs two.rs", "one.rs:2:hit 1\none.rs:5:hit 2\ntwo.rs:1:hit b", 0),
    ("grep -n hit one.rs gone.rs two.rs", "one.rs:2:hit 1\none.rs:5:hit 2\ngrep: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory\ntwo.rs:1:hit b", 2),
    ("grep -c hit one.rs gone.rs none.rs", "one.rs:2\ngrep: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory\nnone.rs:0", 2),
    ("grep -c hit one.rs none.rs", "one.rs:2\nnone.rs:0", 0),
    ("grep -l hit one.rs none.rs two.rs", "one.rs\ntwo.rs", 0),
    ("grep -l hit one.rs", "one.rs", 0),
    ("grep -l hit none.rs", "", 1),
    ("grep hit gone.rs", "grep: fs cat: 'gone.rs': not-found: no such file or directory", 2),
    ("grep -e hit gone.rs", "grep: fs cat: 'gone.rs': not-found: no such file or directory", 2),
    ("grep -e 'hit 2' -e 'hit b' one.rs two.rs", "one.rs:hit 2\ntwo.rs:hit b", 0),
    ("grep 'hit 2\\|b$' one.rs two.rs", "one.rs:hit 2\ntwo.rs:hit b", 0),
    ("grep -l hit gone.rs", "grep: fs cat: 'gone.rs': not-found: no such file or directory", 2),
    ("echo hit | grep -l hit", "(standard input)", 0),
    ("grep -lc hit one.rs two.rs", "one.rs\ntwo.rs", 0),
    ("grep -lv hit one.rs two.rs", "one.rs\ntwo.rs", 0),
    ("grep -lq hit one.rs", "", 0),
    ("grep -m 0 -l hit one.rs two.rs", "", 1),
    ("grep zzz one.rs two.rs", "", 1),
    ("grep zzz one.rs gone.rs", "grep: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory", 2),
    ("grep -q hit gone.rs one.rs", "grep: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory", 0),
    ("grep -q zzz gone.rs one.rs", "grep: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory", 2),
    ("grep -m 1 hit one.rs two.rs", "one.rs:hit 1\ntwo.rs:hit b", 0),
    ("grep -on hit one.rs two.rs", "one.rs:2:hit\none.rs:5:hit\ntwo.rs:1:hit", 0),
    ("grep -n -C 1 hit one.rs two.rs", "one.rs-1-x\none.rs:2:hit 1\none.rs-3-y\none.rs-4-z\none.rs:5:hit 2\n--\ntwo.rs:1:hit b\ntwo.rs-2-q", 0),
    ("grep -A 1 hit none.rs two.rs one.rs", "two.rs:hit b\ntwo.rs-q\n--\none.rs:hit 1\none.rs-y\n--\none.rs:hit 2", 0),
    ("grep -n -C 0 hit one.rs two.rs", "one.rs:2:hit 1\n--\none.rs:5:hit 2\n--\ntwo.rs:1:hit b", 0),
    ("grep -A 0 hit one.rs two.rs", "one.rs:hit 1\n--\none.rs:hit 2\n--\ntwo.rs:hit b", 0),
    ("grep -B 0 hit one.rs two.rs", "one.rs:hit 1\n--\none.rs:hit 2\n--\ntwo.rs:hit b", 0),
    ("grep -c -C 0 hit one.rs two.rs", "one.rs:2\ntwo.rs:1", 0),
    ("printf 'no\nhit c' > buf; grep -n hit buf two.rs", "buf:2:hit c\ntwo.rs:1:hit b", 0),
    ("printf 'no\nhit c' > buf; grep -c hit two.rs buf", "two.rs:1\nbuf:1", 0),
    ("echo hit | grep -c hit - two.rs", "(standard input):1\ntwo.rs:1", 0),
];

#[test]
fn grep_over_several_files_prints_what_gnu_grep_prints() {
    for (script, output, status) in GREPS {
        let (outcome, _) = run(script);
        assert_eq!(outcome.output, *output, "{script}");
        assert_eq!(outcome.exit_code.get(), *status, "{script}");
    }
}

#[rustfmt::skip]
const SEVERAL: &[(&str, &str, u8)] = &[
    ("head -n 1 one.rs gone.rs two.rs", "==> one.rs <==\nx\nhead: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory\n\n==> two.rs <==\nhit b", 1),
    ("head -1 gone.rs one.rs", "head: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory\n==> one.rs <==\nx", 1),
    ("head -c 3 two.rs none.rs", "==> two.rs <==\nhit\n==> none.rs <==\nnon", 0),
    ("head -n 0 one.rs gone.rs two.rs", "==> one.rs <==\nhead: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory\n\n==> two.rs <==", 1),
    ("tail -n 1 empty.txt unended.txt one.rs", "==> empty.txt <==\n\n==> unended.txt <==\nb\n==> one.rs <==\nhit 2", 0),
    ("echo in | tail -n 1 - two.rs", "==> standard input <==\nin\n\n==> two.rs <==\nq", 0),
    ("wc -l one.rs two.rs", "5 one.rs\n2 two.rs\n7 total", 0),
    ("wc -l one.rs gone.rs two.rs", "5 one.rs\nwc: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory\n2 two.rs\n7 total", 1),
    ("wc one.rs two.rs", "5 7 18 one.rs\n2 3 8 two.rs\n7 10 26 total", 0),
    ("wc -c -w one.rs two.rs", "7 18 one.rs\n3 8 two.rs\n10 26 total", 0),
    ("wc -l cut-off.txt two.rs", "wc: fs: cut-off.txt: read failed at byte 8\n2 two.rs\n2 total", 1),
    ("wc -l gone.rs lost.rs", "wc: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory\nwc: lost.rs: fs cat: 'lost.rs': not-found: no such file or directory\n0 total", 1),
    ("cat two.rs gone.rs none.rs", "hit b\nq\ncat: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory\nnone", 1),
    ("cat -n two.rs gone.rs none.rs", "     1\thit b\n     2\tq\ncat: gone.rs: fs cat: 'gone.rs': not-found: no such file or directory\n     3\tnone", 1),
    ("jq -c . a.json gone.json big.json", "jq: gone.json: fs cat: 'gone.json': not-found: no such file or directory\n{\"a\":1}\n{\"a\":2}", 1),
    ("jq -s -c 'map(.a)' a.json big.json", "[1,2]", 0),
    ("jq -s length a.json gone.json big.json", "jq: gone.json: fs cat: 'gone.json': not-found: no such file or directory\n2", 1),
    ("jq -s length cut-off.txt seven", "jq: fs: cut-off.txt: read failed at byte 8\n1", 1),
    ("jq -s length gone.json lost.json", "jq: gone.json: fs cat: 'gone.json': not-found: no such file or directory\njq: lost.json: fs cat: 'lost.json': not-found: no such file or directory", 1),
    ("jq . seven eight", "7\n8", 0),
    ("jq -R . seven empty.txt eight", "\"78\"", 0),
    ("jq -Rs . seven empty.txt eight", "\"78\"", 0),
    ("jq -Rs . cut-off.txt seven", "jq: fs: cut-off.txt: read failed at byte 8\n\"7\"", 1),
    ("jq .a a.json --arg x y big.json", "1\n2", 0),
    ("echo '{\"a\":3}' > buf; jq .a buf a.json", "3\n1", 0),
];

#[test]
fn a_file_read_warning_precedes_the_next_files_output_in_a_shared_stream() {
    let workspace = Workspace {
        first_run: Mutex::new(Some(RunResult::Returned(
            CapabilityCallResult::SucceededWithStderr("warning".to_owned()),
        ))),
        ..Workspace::default()
    };
    let outcome = run_in(&workspace, "{ echo x | cat empty.txt notes; } 2>&1");
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "warning\nb\na");
}

#[test]
fn several_files_are_read_in_order_past_one_that_cannot_be_read() {
    for (script, output, status) in SEVERAL {
        let (outcome, _) = run(script);
        assert_eq!(outcome.output, *output, "{script}");
        assert_eq!(outcome.exit_code.get(), *status, "{script}");
    }
}

#[test]
fn an_unreadable_file_among_several_is_named_whatever_the_reason() {
    for (command, status) in [
        ("cat", 126),
        ("cat -n", 126),
        ("head", 126),
        ("tail", 126),
        ("wc -l", 126),
        ("jq -s length", 126),
        ("grep 7", 2),
    ] {
        let name = command.split(' ').next().unwrap();
        let (outcome, _) = run(&format!("{command} denied.txt seven"));
        assert!(
            outcome.output.starts_with(&format!(
                "{name}: denied.txt: fs.read: denied: policy refused this path\n"
            )),
            "{command}: {outcome:?}"
        );
        assert_eq!(outcome.exit_code.get(), status, "{command}: {outcome:?}");
    }
    let (outcome, _) = run("printf '/wo=' | base64 -d > bad; grep -c 7 bad seven");
    assert!(
        outcome.output.starts_with("grep: bad: ") && outcome.output.ends_with("\nseven:1"),
        "{outcome:?}"
    );
    assert_eq!(outcome.exit_code.get(), 2, "{outcome:?}");
}

#[test]
fn each_of_several_files_costs_one_read_and_the_call_limit_ends_the_script() {
    for command in ["grep -c a", "cat", "cat -n", "head", "tail", "wc -l"] {
        let (outcome, proposals) = run(&format!("{command} one.rs two.rs none.rs"));
        assert_eq!(outcome.capability_calls, 3, "{command}: {outcome:?}");
        let paths = proposals
            .iter()
            .map(|proposal| proposal["path"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(paths, ["one.rs", "two.rs", "none.rs"], "{command}");

        let workspace = Workspace::default();
        let limits = Limits {
            max_capability_calls: 2,
            ..Limits::default()
        };
        let outcome = Interpreter::new(limits, shell_threads()).run(
            &format!("{command} one.rs two.rs none.rs; echo unreached"),
            &workspace,
        );
        assert_ne!(outcome.exit_code.get(), 0, "{command}: {outcome:?}");
        assert!(!outcome.output.contains("unreached"), "{outcome:?}");
        assert_eq!(workspace.proposals.lock().len(), 2, "{command}");
    }
    let (outcome, proposals) = run("jq -s length a.json big.json");
    assert_eq!(outcome.capability_calls, 2, "{outcome:?}");
    assert_eq!(proposals.len(), 2);
    let (outcome, proposals) = run("jq -n 1 a.json big.json");
    assert_eq!(outcome.output, "1", "{outcome:?}");
    assert!(proposals.is_empty(), "{proposals:?}");
}

#[test]
fn files_after_the_answer_are_not_read() {
    for script in [
        "grep filler big.txt one.rs | head -n 1",
        "cat big.txt one.rs | head -n 1",
        "cat -n big.txt one.rs | head -n 1",
        "tail -n +1 big.txt one.rs | head -n 1",
        "grep -q filler big.txt one.rs",
    ] {
        let (outcome, proposals) = run(script);
        assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
        assert_eq!(proposals, [json!({"path": "big.txt"})], "{script}");
    }
}

#[test]
fn a_capture_names_the_file_with_bad_bytes_and_keeps_the_next_one() {
    for (what, bytes) in [("an invalid byte", "/w=="), ("half a character", "ww==")] {
        for (command, kept) in [
            ("head", "==> good <==\nok"),
            ("head -c 1", "==> good <==\no"),
            ("tail", "==> good <==\nok"),
            ("cat -n", "\tok"),
        ] {
            let name = command.split(' ').next().unwrap();
            let (outcome, _) = run(&format!(
                "printf {bytes} | base64 -d > bad; echo ok > good; x=$({command} bad good); echo \"$? $x\""
            ));
            assert_eq!(
                outcome.output.matches("not valid UTF-8").count(),
                1,
                "{command} on {what}: {outcome:?}"
            );
            assert!(
                outcome.output.starts_with(&format!("{name}: bad: "))
                    && outcome.output.contains("\n1 ")
                    && outcome.output.ends_with(kept),
                "{command} on {what}: {outcome:?}"
            );
        }
    }
}

#[test]
fn several_files_print_the_same_into_a_buffer_a_capture_and_a_pipe() {
    for command in [
        "grep -n hit one.rs two.rs",
        "head -n 1 one.rs two.rs",
        "wc one.rs two.rs",
        "cat one.rs two.rs",
        "jq . seven eight",
    ] {
        let (terminal, _) = run(command);
        for script in [
            format!("{command} > out; cat out"),
            format!("x=$({command}); echo \"$x\""),
            format!("{command} | cat"),
        ] {
            assert_eq!(run(&script).0.output, terminal.output, "{script}");
        }
    }
}

const POINTER: &str = "file names aren't expanded here; `rg PATTERN DIR` searches a directory";

#[test]
fn a_star_that_is_no_file_points_to_rg_only_where_rg_is_offered() {
    for command in COMMANDS {
        let name = command.split(' ').next().unwrap();
        for (rg, pointer) in [(true, POINTER), (false, "file names aren't expanded here")] {
            for (grants, cause) in [
                (
                    &["fs.read"][..],
                    "fs cat: 'src/*.rs': not-found: no such file or directory",
                ),
                (
                    &[],
                    "src/*.rs: no such buffer, nor a readable workspace file: this agent has no `fs.read`",
                ),
            ] {
                let workspace = Workspace {
                    rg,
                    grants,
                    ..Workspace::default()
                };
                let outcome = run_in(&workspace, &format!("{command} src/*.rs"));
                assert_eq!(outcome.output, format!("{name}: {cause}; {pointer}"));
                assert_eq!(
                    outcome.exit_code.get(),
                    unread_status(name),
                    "{command}: {outcome:?}"
                );
            }
        }
    }
    let (outcome, _) = run("echo hit > 'a*'; grep hit 'a*'; grep -c hit 'a*' one.rs");
    assert_eq!(outcome.output, "hit\na*:1\none.rs:2", "{outcome:?}");
}

#[test]
fn a_recursive_grep_points_to_rg_only_where_rg_is_offered() {
    for (flags, refused) in [
        ("-r", "-r"),
        ("-R", "-R"),
        ("-rn", "-r"),
        ("-nR", "-R"),
        ("--recursive", "--recursive"),
    ] {
        let script = format!("grep {flags} hit src");
        let workspace = Workspace {
            rg: true,
            ..Workspace::default()
        };
        let outcome = run_in(&workspace, &script);
        assert_eq!(
            outcome.output,
            format!("grep: option not yet supported: {refused}; {POINTER}")
        );
        assert_eq!(outcome.exit_code.get(), 2, "{outcome:?}");
        assert_eq!(outcome.capability_calls, 0, "{outcome:?}");

        let (outcome, _) = run(&script);
        assert!(
            outcome.output.starts_with(&format!(
                "grep: option not yet supported: {refused} (supported: -v "
            )),
            "{outcome:?}"
        );
        assert!(!outcome.output.contains("rg"), "{outcome:?}");
    }
}

#[test]
fn sed_in_place_names_fs_edit_only_for_an_agent_that_can_write_files() {
    for (flags, refused) in [
        ("-i", "-i"),
        ("-i.bak", "-i"),
        ("-ni", "-i"),
        ("-E -i", "-i"),
        ("--in-place", "--in-place"),
        ("--in-place=.bak", "--in-place"),
    ] {
        for (word, grants, hint) in [
            (
                true,
                &["fs.write"][..],
                "; use fs edit FILE --old TEXT --new TEXT",
            ),
            (true, &["fs.read"], ""),
            (false, &["fs.read", "fs.write"], ""),
        ] {
            let workspace = Workspace {
                word,
                grants,
                ..Workspace::default()
            };
            let outcome = run_in(&workspace, &format!("sed {flags} 's/a/b/' big.txt"));
            assert_eq!(
                outcome.output,
                format!("sed: {refused} is not supported{hint}")
            );
            assert_eq!(outcome.exit_code.get(), 2, "{outcome:?}");
            assert_eq!(outcome.capability_calls, 0, "{outcome:?}");
        }
    }
}

#[test]
fn a_file_test_names_fs_stat_only_for_an_agent_that_can_read_files() {
    for flag in ["-d", "-e", "-f", "-r", "-w", "-x", "-s"] {
        for (command, script) in [
            ("test", format!("test {flag} big.txt")),
            ("[", format!("[ ! {flag} big.txt ]")),
            ("[[", format!("[[ {flag} big.txt ]]")),
        ] {
            for (word, grants, way_on) in [
                (true, &["fs.read"][..], "; use `fs stat PATH`"),
                (true, &["fs.write"], ": this agent can't read a workspace"),
                (false, &["fs.read"], ": this agent can't read a workspace"),
            ] {
                let workspace = Workspace {
                    word,
                    grants,
                    ..Workspace::default()
                };
                let outcome = run_in(&workspace, &script);
                assert_eq!(
                    outcome.output,
                    format!("{command}: file test {flag} is not supported{way_on}")
                );
                assert_eq!(outcome.exit_code.get(), 2, "{outcome:?}");
                assert_eq!(outcome.capability_calls, 0, "{outcome:?}");
            }
        }
    }
}

#[test]
fn cat_n_numbers_a_file_with_empty_lines_as_native_nl_ba_does() {
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("gaps.txt");
    std::fs::write(&path, "a\n\n\nb\n\n").unwrap();
    let native = std::process::Command::new("nl")
        .arg("-ba")
        .arg(&path)
        .output()
        .unwrap();
    assert!(native.status.success(), "{native:?}");
    let (outcome, _) = run("cat -n gaps.txt; printf end");
    assert_eq!(
        outcome.output,
        format!("{}end", String::from_utf8(native.stdout).unwrap())
    );
}

#[test]
fn an_append_starts_from_the_workspace_files_text_wherever_it_runs() {
    let grown = "hit b\nq\nnew";
    for (script, expected) in [
        ("echo new >> two.rs; cat two.rs", grown),
        (
            "echo a >> two.rs; echo b >> two.rs; cat two.rs",
            "hit b\nq\na\nb",
        ),
        ("f() { echo new >> two.rs; }; f; cat two.rs", grown),
        ("f() { echo new; }; f >> two.rs; cat two.rs", grown),
        (
            "for n in 1 2; do echo $n >> two.rs; done; cat two.rs",
            "hit b\nq\n1\n2",
        ),
        (
            "for n in 1 2; do echo $n; done >> two.rs; cat two.rs",
            "hit b\nq\n1\n2",
        ),
        (
            "{ echo a; echo b; } >> two.rs; cat two.rs",
            "hit b\nq\na\nb",
        ),
        ("{ echo new >&2; } 2>> two.rs; cat two.rs", grown),
        (
            "{ echo a; echo b >&2; } >> two.rs 2>&1; cat two.rs",
            "hit b\nq\na\nb",
        ),
        ("cat <<E >> two.rs\nnew\nE\ncat two.rs", grown),
        ("x=$(echo new >> two.rs; cat two.rs); echo \"$x\"", grown),
        ("{ echo new >> two.rs; } | cat; cat two.rs", grown),
        ("echo new | cat >> two.rs; cat two.rs", grown),
        ("true >> two.rs; cat two.rs", "hit b\nq"),
        ("echo c >> unended.txt; cat unended.txt", "a\nbc"),
        ("echo new >> bytes.bin; cat bytes.bin | base64", "/wpuZXcK"),
        ("echo new >> -n; grep -n . -- -n", "1:dashed\n2:new"),
    ] {
        let (outcome, proposals) = run(script);
        assert_eq!(outcome.output, expected, "{script}: {outcome:?}");
        assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
        assert_eq!(proposals.len(), 1, "{script}: {proposals:?}");
    }
}

#[test]
fn an_append_in_a_background_job_starts_from_the_workspace_files_text() {
    let (outcome, proposals) = run("echo new >> two.rs & wait; cat two.rs");
    assert!(
        outcome.output.ends_with("[1]\nhit b\nq\nnew"),
        "{outcome:?}"
    );
    assert_eq!(proposals, [json!({"path": "two.rs"})]);
}

#[test]
fn an_append_that_wrote_nothing_never_replaces_a_write_beside_it() {
    for script in [
        "{ true >> two.rs; } | { cat; echo kept > two.rs; }; cat two.rs",
        "{ echo kept > two.rs; } | { cat; true >> two.rs; }; cat two.rs",
    ] {
        assert_eq!(run(script).0.output, "kept", "{script}");
    }
}

#[test]
fn an_append_with_no_file_to_start_from_starts_empty_and_says_nothing() {
    for (path, calls) in [
        ("gone.txt", 1),
        ("/tmp/err.log", 1),
        ("denied.txt", 1),
        ("../up", 0),
    ] {
        for script in [
            format!("echo new >> {path}; cat {path}"),
            format!("{{ echo new >&2; }} 2>> {path}; cat {path}"),
        ] {
            let (outcome, _) = run(&script);
            assert_eq!(outcome.output, "new", "{script}: {outcome:?}");
            assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
            assert_eq!(outcome.capability_calls, calls, "{script}: {outcome:?}");
        }
    }
    for (word, grants) in [(false, &["fs.read"][..]), (true, &["fs.write"])] {
        let workspace = Workspace {
            word,
            grants,
            ..Workspace::default()
        };
        let outcome = run_in(&workspace, "echo new >> two.rs; cat two.rs");
        assert_eq!(outcome.output, "new", "{word} {grants:?}: {outcome:?}");
        assert_eq!(outcome.capability_calls, 0, "{word} {grants:?}");
    }
}

#[test]
fn an_append_to_a_file_that_cannot_be_read_whole_stops_the_command() {
    let long = long_name();
    let whole = format!("fs cat: '{long}': name-too-long\n");
    let long_refusal = format!(
        "{}…[truncated]{}",
        &whole[..512],
        &whole[whole.len() - 512..]
    );
    for (path, cause, status) in [
        (
            "huge.txt",
            "fs: huge.txt: 16777232 bytes is over the read limit; read it in --offset/--limit slices",
            1,
        ),
        ("src", "fs: src: is a directory", 1),
        ("cut-off.txt", "fs: cut-off.txt: read failed at byte 8", 1),
        (
            "a': not-found: b",
            "fs cat: 'a': not-found: b': is-a-directory",
            1,
        ),
        ("unanswered.txt", "fs.read: nobody answered", 5),
        ("lost.txt", "fs: the broker went away", 5),
        (
            "stopped-early.txt",
            "stopped-early.txt: `fs cat` exited with status 141",
            141,
        ),
        (&long, long_refusal.trim_end(), 1),
    ] {
        let refusal = format!(
            "`>> {path}` did not run: {cause}; a name that isn't in the workspace starts empty"
        );
        for script in [
            format!("KEPT=no f >> \"{path}\"; echo \"$?$KEPT\""),
            format!("{{ f; }} >> \"{path}\"; echo $?"),
            format!("f 2>> \"{path}\"; echo $?"),
        ] {
            let (outcome, _) = run(&format!("f() {{ echo ran > ran; }}; {script}; cat ran"));
            assert_eq!(
                outcome.output,
                format!(
                    "{refusal}\n{status}\ncat: fs cat: 'ran': not-found: no such file or directory"
                ),
                "{script}"
            );
        }
        let (outcome, _) = run(&format!("true >> \"{path}\"; cat \"{path}\""));
        assert_ne!(outcome.exit_code.get(), 0, "{path}: {outcome:?}");
    }

    let whole = format!("fs cat: '{}': not-found", "x".repeat(1100));
    let cut = dekopon_core::ProviderFailureDetail::new("provider-exit", &whole).message;
    assert!(cut.ends_with("': not-found"));
    let workspace = Workspace {
        first_run: Mutex::new(Some(RunResult::Invoked {
            capability: "fs.read".to_owned(),
            input: json!({"path": "two.rs"}),
            secret_use: None,
            result: failed(&cut),
        })),
        ..Workspace::default()
    };
    let outcome = run_in(&workspace, "echo new >> two.rs; echo $?; cat two.rs");
    assert_eq!(
        outcome.output,
        format!(
            "`>> two.rs` did not run: {cut}; a name that isn't in the workspace starts empty\n1\nhit b\nq"
        )
    );
}

#[test]
fn an_append_whose_read_never_ran_stops_the_command_and_a_retry_finds_the_file() {
    let exited = |code, stderr: &str| CapabilityCallResult::Exited {
        status: NonZeroU8::new(code).unwrap(),
        stderr: stderr.to_owned(),
    };
    let denied = CapabilityCallResult::Denied {
        reason: "its call thread could not start".to_owned(),
    };
    for (result, cause, status) in [
        (exited(75, "out of memory"), "out of memory", 75),
        (exited(126, "could not run"), "could not run", 126),
        (exited(124, "time ran out"), "time ran out", 124),
        (exited(5, "check first"), "check first", 5),
        (denied, "fs: denied: its call thread could not start", 126),
    ] {
        for append in [
            "echo new >> two.rs",
            "{ echo new; } >> two.rs",
            "{ echo new >&2; } 2>> two.rs",
        ] {
            let workspace = Workspace {
                first_run: Mutex::new(Some(RunResult::NotRun(result.clone()))),
                ..Workspace::default()
            };
            let outcome = run_in(
                &workspace,
                &format!("{append}; echo $?; {append}; cat two.rs"),
            );
            assert_eq!(
                outcome.output,
                format!(
                    "`>> two.rs` did not run: {cause}; a name that isn't in the workspace starts empty\n{status}\nhit b\nq\nnew"
                ),
                "{append}"
            );
            assert_eq!(outcome.capability_calls, 1, "{append}: {outcome:?}");
        }
    }
}

#[test]
fn a_command_whose_second_redirect_is_refused_leaves_the_first_as_it_was() {
    let refusal = "`>> src` did not run: fs: src: is a directory; a name that isn't in the workspace starts empty";
    for (script, left) in [
        ("echo a > out; echo b > out 2>> src; cat out", "a"),
        (
            "echo b >> fresh 2>> src; cat fresh",
            "cat: fs cat: 'fresh': not-found: no such file or directory",
        ),
    ] {
        let (outcome, _) = run(script);
        assert_eq!(outcome.output, format!("{refusal}\n{left}"), "{script}");
    }
}

#[test]
fn one_file_opened_for_both_streams_is_read_once() {
    let (outcome, proposals) = run("{ echo a; echo b >&2; } >> two.rs 2>> two.rs; cat two.rs");
    assert_eq!(outcome.output, "hit b\nq\na\nb", "{outcome:?}");
    assert_eq!(proposals.len(), 1, "{proposals:?}");
}

#[test]
fn two_jobs_that_append_to_one_name_never_see_each_others_line() {
    let (outcome, proposals) = run(
        "{ echo a >> two.rs; sleep 0.1; cat two.rs > first; } & { echo b >> two.rs; sleep 0.1; cat two.rs > second; } & wait; cat first; echo --; cat second",
    );
    assert!(
        outcome.output.ends_with("hit b\nq\na\n--\nhit b\nq\nb"),
        "{outcome:?}"
    );
    assert_eq!(proposals.len(), 2, "{proposals:?}");
}

#[test]
fn nl_continues_across_buffers_and_reads_a_workspace_file_for_one_call() {
    let (outcome, proposals) = run("printf first > a; echo second > b; nl a b");
    assert_eq!(outcome.output, "     1\tfirst\n     2\tsecond");
    assert_eq!(outcome.capability_calls, 0);
    assert!(proposals.is_empty());
    let (outcome, proposals) = run("nl unended.txt");
    assert_eq!(outcome.output, "     1\ta\n     2\tb");
    assert_eq!(outcome.exit_code.get(), 0);
    assert_eq!(outcome.capability_calls, 1);
    assert_eq!(proposals, [json!({"path": "unended.txt"})]);
}
