use std::{
    collections::BTreeMap,
    io::{Read as _, Write as _},
    num::NonZeroU8,
    os::unix::net::UnixStream,
};

use dekopon_process::{CallBudget, Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, RunCall, RunResult, Streams,
};
use serde_json::json;

use super::{Mutex, ScriptedModel, answer, limits, run_prompt, script_call};
use crate::ShellRuntime;

struct Workspace {
    word: bool,
    grants: &'static [&'static str],
    files: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl CapabilityInvoker for Workspace {
    fn granted(&self) -> Vec<String> {
        self.grants.iter().map(ToString::to_string).collect()
    }

    fn command_words(&self) -> Vec<String> {
        self.word.then(|| "fs".to_owned()).into_iter().collect()
    }

    fn run(&self, call: RunCall, streams: Streams, tree: &TreeContext) -> RunResult {
        let argv = call
            .argv
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        let [verb, path] = argv.as_slice() else {
            panic!("unexpected fs command {argv:?}");
        };
        let capability = match verb.as_str() {
            "cat" => "fs.read",
            "put" => "fs.write",
            other => panic!("unexpected fs command {other}"),
        };
        let input = json!({ "path": path });
        let proposal = CommandProposal::new(capability, input.clone(), None);
        RunResult::Invoked {
            capability: capability.to_owned(),
            input,
            secret_use: None,
            result: self.invoke(proposal, streams, tree),
        }
    }

    fn invoke(
        &self,
        proposal: CommandProposal,
        streams: Streams,
        _tree: &TreeContext,
    ) -> CapabilityCallResult {
        let path = proposal.input["path"].as_str().unwrap().to_owned();
        if proposal.capability == "fs.write" {
            let mut bytes = Vec::new();
            UnixStream::from(streams.stdin.unwrap())
                .read_to_end(&mut bytes)
                .unwrap();
            self.files.lock().insert(path, bytes);
            return CapabilityCallResult::Succeeded;
        }
        match self.files.lock().get(&path) {
            Some(bytes) => {
                UnixStream::from(streams.stdout).write_all(bytes).unwrap();
                CapabilityCallResult::Succeeded
            }
            None => CapabilityCallResult::Exited {
                status: NonZeroU8::MIN,
                stderr: format!("fs cat: '{path}': not-found: no such file or directory\n"),
            },
        }
    }
}

fn session(word: bool, grants: &'static [&'static str], scripts: &[&str]) -> (String, Vec<String>) {
    let runtime = ShellRuntime {
        invoker: Workspace {
            word,
            grants,
            files: Mutex::default(),
        },
        limits: Limits::default(),
        calls: CallBudget::new(8),
        threads: dekopon_test_support::shell_threads(),
    };
    let model = ScriptedModel::new(
        scripts
            .iter()
            .map(|script| script_call("call", script))
            .chain([answer("done")]),
    );
    run_prompt(&model, &runtime, "go", None, limits(8, 8)).unwrap();
    let description = model.observed_tools.lock()[0][0].description.clone();
    let requests = model.observed_messages.lock();
    let results = requests
        .last()
        .unwrap()
        .iter()
        .filter(|message| message.role() == "tool")
        .map(|message| message.content().unwrap().to_owned())
        .collect();
    (description, results)
}

#[test]
fn a_redirected_file_ends_with_its_script_and_one_saved_with_fs_put_does_not() {
    let (_, results) = session(
        true,
        &["fs.read", "fs.write"],
        &[
            "echo diff > d.txt; cat d.txt",
            "cat d.txt",
            "echo diff | fs put d.txt",
            "cat d.txt",
        ],
    );
    assert_eq!(
        results,
        [
            "diff\n[exit code: 0]",
            "cat: fs cat: 'd.txt': not-found: no such file or directory\n[exit code: 1]",
            "[exit code: 0]",
            "diff\n[exit code: 0]",
        ]
    );
}

#[test]
fn a_line_appended_to_a_workspace_file_and_saved_back_keeps_the_rest_of_the_file() {
    let (_, results) = session(
        true,
        &["fs.read", "fs.write"],
        &[
            "printf 'one\\ntwo\\nthree\\n' | fs put notes.md",
            "echo '- call Ann' >> notes.md; cat notes.md",
            "cat notes.md",
            "echo '- call Ann' >> notes.md\ncat notes.md\ncat notes.md | fs put notes.md",
            "cat notes.md",
        ],
    );
    let before = "one\ntwo\nthree\n[exit code: 0]";
    let after = "one\ntwo\nthree\n- call Ann\n[exit code: 0]";
    assert_eq!(results, ["[exit code: 0]", after, before, after, after]);
}

#[test]
fn a_script_saved_in_one_message_runs_with_arguments_there_and_in_the_next() {
    let check = "#!/usr/bin/env bash\necho \"$0: $1 and $2\"\nexit 3\n";
    let save =
        format!("fs put check.sh <<'EOF'\n{check}EOF\nbash check.sh main 'a b'; echo \"exit $?\"");
    let (_, results) = session(
        true,
        &["fs.read", "fs.write"],
        &[
            &save,
            "bash check.sh next 2",
            "echo 'greet() { echo \"hi $1\"; }' | fs put lib.sh",
            "source lib.sh; greet Ann; bash check.sh a b | wc -l",
        ],
    );
    assert_eq!(
        results,
        [
            "check.sh: main and a b\nexit 3\n[exit code: 0]",
            "check.sh: next and 2\n[exit code: 3]",
            "[exit code: 0]",
            "hi Ann\n1\n[exit code: 0]",
        ]
    );
}

#[test]
fn only_an_agent_that_can_run_fs_put_is_told_to_keep_files_with_it() {
    for (word, grants, told) in [
        (true, &["fs.read", "fs.write"][..], true),
        (true, &["fs.read"], false),
        (false, &["fs.write"], false),
        (false, &[], false),
    ] {
        let (description, _) = session(word, grants, &[]);
        let (_, after) = description
            .split_once("\n- Variables and `> NAME` files last one script.")
            .unwrap();
        assert_eq!(
            after.starts_with(
                " To keep a file for later scripts: `CMD | fs put NAME`. Run a saved script with `bash NAME ARGS`; `source NAME` keeps its functions."
            ),
            told,
            "{word} {grants:?}: {after}"
        );
        assert_eq!(description.contains("fs put"), told, "{word} {grants:?}");
    }
}
