#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
use parking_lot::Mutex;

use dekopon_process::Limits;
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, CommandRun, Interpreter,
};
use serde_json::{Value, json};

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

struct Replay {
    calls: Mutex<Vec<Value>>,
}

impl Replay {
    fn parse_command(
        &self,
        word: &str,
        argv: &[String],
        stdin_piped: bool,
    ) -> Option<Result<dekopon_shell::CommandProposal, CommandRun>> {
        self.calls.lock().push(json!({
            "word": word, "argv": argv, "stdin": stdin_piped.then_some(""),
        }));
        let output = match (word, argv.first().map(String::as_str)) {
            ("gh", Some("pr")) => json!({"headSha": "0123456789012345678901234567890123456789"}),
            ("ssh", _) if argv.iter().any(|s| s == "--job") => json!({"outcome": "done"}),
            ("ssh", _) if argv.iter().any(|s| s == "--run") => {
                json!({"outcome": "unknown", "jobId": "job-7"})
            }
            ("date", _) => json!("2026-09-30"),
            _ => json!("ok"),
        };
        Some(Ok(dekopon_shell::CommandProposal {
            capability: "replay.command".to_owned(),
            input: json!({"result": output}),
            secret_use: None,
            report: None,
        }))
    }
}

impl CapabilityInvoker for Replay {
    fn granted(&self) -> Vec<String> {
        vec!["replay.command".to_owned()]
    }

    fn command_words(&self) -> Vec<String> {
        vec!["gh", "python", "ssh", "turso", "date", "fs"]
            .into_iter()
            .map(str::to_owned)
            .collect()
    }

    fn command_word_help(&self) -> std::collections::BTreeMap<String, String> {
        std::collections::BTreeMap::from([("python".to_owned(), "ok\n".to_owned())])
    }

    fn has_command_word(&self, word: &str) -> bool {
        matches!(word, "gh" | "python" | "ssh" | "turso" | "date" | "fs")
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
        mut streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        if let Some(stdin) = streams.stdin.take() {
            let mut text = String::new();
            std::io::Read::read_to_string(
                &mut std::os::unix::net::UnixStream::from(stdin),
                &mut text,
            )
            .expect("piped stdin");
            if let Some(call) = self.calls.lock().last_mut() {
                call["stdin"] = json!(text);
            }
        }
        streams.reply(&proposal.input["result"].clone())
    }
}

struct Recipe {
    name: &'static str,
    script: &'static str,
    calls: Vec<Value>,
    output: &'static str,
}

fn call(word: &str, argv: &[&str], stdin: Option<&str>) -> Value {
    json!({"word": word, "argv": argv, "stdin": stdin})
}

fn recipes_1_to_5() -> [Recipe; 6] {
    let sha = "0123456789012345678901234567890123456789";
    [
        Recipe {
            name: "R1 selector",
            script: "set -e; pr=$(gh pr view 42 -R owner/repo); gh content view path -R owner/repo --ref \"$(echo \"$pr\" | jq -r .headSha)\"",
            calls: vec![
                call("gh", &["pr", "view", "42", "-R", "owner/repo"], None),
                call(
                    "gh",
                    &["content", "view", "path", "-R", "owner/repo", "--ref", sha],
                    None,
                ),
            ],
            output: "ok",
        },
        Recipe {
            name: "R2 python stdin",
            script: "printf 'result = 2 + 2\\n' | python",
            calls: vec![call("python", &[], Some("result = 2 + 2\n"))],
            output: "ok",
        },
        Recipe {
            name: "R3 browse here-doc",
            script: "ssh --secret drn:secret:vm-runner/bob-token travel -- browse <<'BROWSE'\nopen https://www.google.com/travel/flights\nsnapshot\nBROWSE",
            calls: vec![call(
                "ssh",
                &[
                    "--secret",
                    "drn:secret:vm-runner/bob-token",
                    "travel",
                    "--",
                    "browse",
                ],
                Some("open https://www.google.com/travel/flights\nsnapshot\n"),
            )],
            output: "ok",
        },
        Recipe {
            name: "R4 SQL",
            script: "turso - <<'SQL'\nINSERT INTO agent_skill(name) VALUES ('flight-search');\nSQL",
            calls: vec![call(
                "turso",
                &["-"],
                Some("INSERT INTO agent_skill(name) VALUES ('flight-search');\n"),
            )],
            output: "ok",
        },
        Recipe {
            name: "a here-doc saved to a file",
            script: "fs put notes.md <<EOF\none\ntwo\nEOF",
            calls: vec![call("fs", &["put", "notes.md"], Some("one\ntwo\n"))],
            output: "ok",
        },
        Recipe {
            name: "R5 python help and code",
            script: "python --help; python -c 'result = 1'",
            calls: vec![call("python", &["-c", "result = 1"], None)],
            output: "ok\nok",
        },
    ]
}

fn recipes_6_to_10() -> [Recipe; 5] {
    [
        Recipe {
            name: "R6 node stdin",
            script: "printf 'console.log(1)\\n' | ssh --secret drn:secret:vm-runner/caller-token travel -- node -",
            calls: vec![call(
                "ssh",
                &[
                    "--secret",
                    "drn:secret:vm-runner/caller-token",
                    "travel",
                    "--",
                    "node",
                    "-",
                ],
                Some("console.log(1)\n"),
            )],
            output: "ok",
        },
        Recipe {
            name: "R7 browse batch",
            script: "ssh travel -- browse <<'EOF'\nopen https://example.org\nsnapshot\nclick button Next\nEOF",
            calls: vec![call(
                "ssh",
                &["travel", "--", "browse"],
                Some("open https://example.org\nsnapshot\nclick button Next\n"),
            )],
            output: "ok",
        },
        Recipe {
            name: "R8 SQL",
            script: "turso - <<'SQL'\nINSERT INTO agent_skill(name) VALUES ('weekly-release-notes');\nSQL",
            calls: vec![call(
                "turso",
                &["-"],
                Some("INSERT INTO agent_skill(name) VALUES ('weekly-release-notes');\n"),
            )],
            output: "ok",
        },
        Recipe {
            name: "R9 date bracket",
            script: "set -e; before=$(date +%F); date --days 1 +%F; after=$(date +%F); test \"$before\" = \"$after\"",
            calls: vec![
                call("date", &["+%F"], None),
                call("date", &["--days", "1", "+%F"], None),
                call("date", &["+%F"], None),
            ],
            output: "2026-09-30",
        },
        Recipe {
            name: "R10 python stdin",
            script: "python <<'EOF'\nresult = 3\nEOF",
            calls: vec![call("python", &[], Some("result = 3\n"))],
            output: "ok",
        },
    ]
}

fn recipes_11_to_16() -> [Recipe; 6] {
    [
        Recipe {
            name: "R11 browse",
            script: "ssh --secret drn:secret:vm-runner/alice-token travel -- browse <<'BROWSE'\nopen https://www.google.com/travel/flights\nsnapshot\nBROWSE",
            calls: vec![call(
                "ssh",
                &[
                    "--secret",
                    "drn:secret:vm-runner/alice-token",
                    "travel",
                    "--",
                    "browse",
                ],
                Some("open https://www.google.com/travel/flights\nsnapshot\n"),
            )],
            output: "ok",
        },
        Recipe {
            name: "R12 date bracket",
            script: "set -e; before=$(date +%F); date --days -2 +%F; after=$(date +%F); test \"$before\" = \"$after\"",
            calls: vec![
                call("date", &["+%F"], None),
                call("date", &["--days", "-2", "+%F"], None),
                call("date", &["+%F"], None),
            ],
            output: "2026-09-30",
        },
        Recipe {
            name: "R13 SQL",
            script: "turso - <<'SQL'\nINSERT INTO agent_skill(name) VALUES ('flight-search');\nSQL",
            calls: vec![call(
                "turso",
                &["-"],
                Some("INSERT INTO agent_skill(name) VALUES ('flight-search');\n"),
            )],
            output: "ok",
        },
        Recipe {
            name: "R14 job selector",
            script: "job=$(ssh --run); ssh --job \"$(echo \"$job\" | jq -r .jobId)\"",
            calls: vec![
                call("ssh", &["--run"], None),
                call("ssh", &["--job", "job-7"], None),
            ],
            output: "{\"outcome\":\"done\"}",
        },
        Recipe {
            name: "R15 same-script polling",
            script: "job=$(ssh --run); sleep 0; ssh --job \"$(echo \"$job\" | jq -r .jobId)\"",
            calls: vec![
                call("ssh", &["--run"], None),
                call("ssh", &["--job", "job-7"], None),
            ],
            output: "{\"outcome\":\"done\"}",
        },
        Recipe {
            name: "R16 same-script polling",
            script: "job=$(ssh --run); ssh --secret drn:secret:vm-runner/alice-token --job \"$(echo \"$job\" | jq -r .jobId)\"",
            calls: vec![
                call("ssh", &["--run"], None),
                call(
                    "ssh",
                    &[
                        "--secret",
                        "drn:secret:vm-runner/alice-token",
                        "--job",
                        "job-7",
                    ],
                    None,
                ),
            ],
            output: "{\"outcome\":\"done\"}",
        },
    ]
}

fn ifs_recipes() -> [Recipe; 3] {
    [
        Recipe {
            name: "custom IFS preserves empty provider arguments",
            script: "IFS=,; targets='one,,three,'; gh $targets",
            calls: vec![call("gh", &["one", "", "three"], None)],
            output: "ok",
        },
        Recipe {
            name: "read prefix IFS leaves the caller's splitting intact",
            script: "printf '%s\n' ' left,right,,tail ' | { IFS=, read -r first rest; gh \"$first\" \"$rest\"; }; v='a b'; gh $v",
            calls: vec![
                call("gh", &[" left", "right,,tail "], None),
                call("gh", &["a", "b"], None),
            ],
            output: "ok\nok",
        },
        Recipe {
            name: "quoted positional joins preserve provider argument boundaries",
            script: "f() { IFS=:; gh \"$*\" \"$@\"; }; f 'one two' '' three",
            calls: vec![call(
                "gh",
                &["one two::three", "one two", "", "three"],
                None,
            )],
            output: "ok",
        },
    ]
}

#[test]
fn deployed_recipes_run_offline_with_exact_arguments_stdin_and_order() {
    let _already_set = dekopon_shell::set_jq_worker_executable(
        env!("CARGO_BIN_EXE_dekopon-shell-jq-worker").into(),
    );
    for case in recipes_1_to_5()
        .into_iter()
        .chain(recipes_6_to_10())
        .chain(recipes_11_to_16())
        .chain(ifs_recipes())
    {
        let replay = Replay {
            calls: Mutex::default(),
        };
        let result = Interpreter::new(Limits::default(), shell_threads()).run(case.script, &replay);
        assert_eq!(result.exit_code.get(), 0, "{}: {result:?}", case.name);
        assert_eq!(result.output, case.output, "{}", case.name);
        assert_eq!(*replay.calls.lock(), case.calls, "{}", case.name);
    }
}
