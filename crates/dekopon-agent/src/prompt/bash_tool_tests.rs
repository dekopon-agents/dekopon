use std::collections::{BTreeMap, BTreeSet};

use dekopon_model::model::ModelTool;
use dekopon_process::ExitCode;
use dekopon_shell::{CapabilityCallResult, CapabilityInvoker, CommandRun, ScriptOutcome};
use serde_json::{Value, json};

use super::{
    BAD_SCRIPT_ARGUMENTS_FEEDBACK, RecordingRuntime, SCRIPT_TOOL_DESCRIPTION, SCRIPT_TOOL_NAME,
    ScriptRuntime, ScriptedModel, SessionInputs, answer, format_script_outcome, limits,
    recording_sink, run_prompt, run_prompt_session, script_argument, script_call, script_tool,
    tool_call,
};

#[test]
fn a_bash_call_runs_its_command_and_names_the_arguments_it_ignored_on_the_span() {
    let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
    let model = ScriptedModel::new([
        tool_call(
            "call-1",
            SCRIPT_TOOL_NAME,
            json!({ "command": "echo hi", "timeout": 30, "cwd": "/" }),
        ),
        script_call("call-2", "echo again"),
        answer("done"),
    ]);
    let runtime = RecordingRuntime::new(0);
    run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("go", limits(3, 4)),
        &[],
    )
    .0
    .expect("extra arguments do not end the session");

    assert_eq!(*runtime.scripts.lock(), ["echo hi", "echo again"]);
    assert_eq!(spans.statuses("tool.call").len(), 2);
    for (id, bytes, ignored) in [("call-1", "7", Some("cwd,timeout")), ("call-2", "10", None)] {
        let span = spans
            .find(
                "tool.call",
                &[
                    ("gen_ai.tool.name", "bash"),
                    ("gen_ai.tool.call.id", id),
                    ("script.bytes", bytes),
                    ("script.max_capability_calls", "4"),
                    ("tool_call.exit_code", "0"),
                ],
            )
            .unwrap();
        let field = |key: &str| {
            span.attributes
                .iter()
                .find(|item| item.key.as_str() == key)
                .map(|item| item.value.as_str())
        };
        assert_eq!(field("tool_call.ignored_arguments").as_deref(), ignored);
        assert_eq!(field(concat!("tool_call", ".index")), None);
    }
}

#[test]
fn provider_command_words_are_offered_to_the_model() {
    let tool = script_tool(
        &["gh".to_owned(), "fly".to_owned(), "gh".to_owned()],
        &BTreeMap::new(),
        &BTreeMap::new(),
    );
    assert!(
        tool.description.contains("Command words: fly, gh."),
        "{}",
        tool.description
    );
    assert_eq!(
        tool.description.matches("run `<word> --help`").count(),
        1,
        "{}",
        tool.description
    );
    assert_no_doubled_spaces(&tool.description);
}

#[test]
fn an_alias_is_listed_with_the_command_it_runs() {
    let help = BTreeMap::from([
        ("fs".to_owned(), "Usage: fs <COMMAND>\n".to_owned()),
        (
            "ls".to_owned(),
            "`ls` runs `fs ls`.\n\nUsage: fs ls [-l] <PATH>\n".to_owned(),
        ),
    ]);
    let tool = script_tool(&["ls".to_owned(), "fs".to_owned()], &help, &BTreeMap::new());

    assert!(
        tool.description.contains("Command words: fs, ls."),
        "{}",
        tool.description
    );
    assert!(
        tool.description
            .contains("--help for `ls`:\n`ls` runs `fs ls`.\n\nUsage: fs ls"),
        "{}",
        tool.description
    );
}

#[test]
fn words_sharing_one_providers_page_get_it_once_with_every_word_named() {
    let page = "Usage: tools <COMMAND>".to_owned();
    let help = BTreeMap::from([
        ("agent".to_owned(), page.clone()),
        ("broker".to_owned(), page.clone()),
        ("gh".to_owned(), "Usage: gh <command>".to_owned()),
        ("tools".to_owned(), page),
    ]);
    let words = ["tools", "gh", "fly", "broker", "agent"].map(str::to_owned);
    let tool = script_tool(&words, &help, &BTreeMap::new());

    let (listing, pages) = tool
        .description
        .split_once("Command words: agent, broker, fly, gh, tools.")
        .expect("word listing");
    assert!(!listing.contains("Usage: gh"), "{}", tool.description);
    assert!(!pages.contains("`fly`"), "{}", tool.description);

    assert_eq!(
        tool.description.matches("Usage: tools <COMMAND>").count(),
        1,
        "{}",
        tool.description
    );
    assert!(
        tool.description
            .contains("--help for `agent`, `broker`, `tools`:\nUsage: tools"),
        "{}",
        tool.description
    );
    assert!(
        tool.description
            .contains("--help for `gh`:\nUsage: gh <command>"),
        "{}",
        tool.description
    );
}

struct StaticHelpRuntime {
    words: Vec<String>,
    help: BTreeMap<String, String>,
}

impl ScriptRuntime for StaticHelpRuntime {
    fn capability_calls_used(&self) -> u32 {
        0
    }

    fn run_script(&self, script: &str, _participant: Option<&str>) -> ScriptOutcome {
        panic!("this fixture's runtime never runs a script: {script}")
    }

    fn command_words(&self) -> Vec<String> {
        self.words.clone()
    }

    fn command_word_help(&self) -> BTreeMap<String, String> {
        self.help.clone()
    }
}

#[test]
fn run_steps_bakes_in_whatever_command_word_help_the_runtime_reports() {
    let runtime = StaticHelpRuntime {
        words: vec!["gh".to_owned()],
        help: BTreeMap::from([("gh".to_owned(), "Usage: gh <command>".to_owned())]),
    };
    let model = ScriptedModel::new([answer("done")]);

    run_prompt(&model, &runtime, "go", None, limits(1, 1)).expect("prompt succeeds");

    let tools = model.observed_tools.lock();
    let script = tools[0]
        .iter()
        .find(|tool| tool.name == SCRIPT_TOOL_NAME)
        .expect("bash tool offered");
    assert!(
        script.description.matches("Usage: gh <command>").count() == 1,
        "{}",
        script.description
    );
}

fn assert_reply_guidance(description: &str) {
    assert!(description.contains("Text alongside a call may appear as temporary progress."));
    assert!(description.contains(
        "Even after saving a note, include the complete answer and relevant sources in your final reply."
    ));
}

#[test]
fn the_progress_description_is_offered_only_by_the_session_opt_in() {
    for enabled in [false, true] {
        let model = ScriptedModel::new([answer("done")]);
        let runtime = RecordingRuntime::new(0);
        let mut inputs = SessionInputs::new("work", limits(1, 1));
        if enabled {
            inputs = inputs
                .with_progress(recording_sink().1)
                .with_progress_notes();
        }
        run_prompt_session(&model, &runtime, inputs, &[]).0.unwrap();
        let tools = model.observed_tools.lock();
        let script = tools[0]
            .iter()
            .find(|tool| tool.name == SCRIPT_TOOL_NAME)
            .unwrap();
        let mut expected =
            script_tool(&runtime.command_words(), &BTreeMap::new(), &BTreeMap::new()).description;
        if enabled {
            expected.push_str("\n\n`progress \"what the person is waiting for\" [--eta S]` updates their status line; call it once right before any step that takes more than ~10 s.");
        }
        assert!(
            script
                .description
                .contains("Background jobs report later unless you wait.")
        );
        assert_reply_guidance(&script.description);
        assert_eq!(script.description, expected);
    }
}

fn offered_script_tool(inputs: SessionInputs<'_>) -> ModelTool {
    let model = ScriptedModel::new([answer("done")]);
    run_prompt_session(&model, &RecordingRuntime::new(0), inputs, &[])
        .0
        .unwrap();
    let tools = model.observed_tools.lock();
    tools[0]
        .iter()
        .find(|tool| tool.name == SCRIPT_TOOL_NAME)
        .expect("bash tool offered")
        .clone()
}

#[test]
fn the_shell_tool_explains_how_plain_cards_can_use_step_words() {
    let plain = offered_script_tool(SessionInputs::new("work", limits(1, 1)));
    let words = RecordingRuntime::new(0).command_words();
    let unchanged = script_tool(&words, &BTreeMap::new(), &BTreeMap::new());
    assert_eq!(plain.description, unchanged.description);
    assert_eq!(plain.parameters, unchanged.parameters);

    let offered = offered_script_tool(SessionInputs::new("work", limits(1, 1)).with_step_words());
    assert!(
        offered
            .description
            .contains("Plain progress cards can show `doing`")
    );
    assert_eq!(offered.parameters["required"], json!(["command"]));
    assert_eq!(
        offered.parameters["properties"]["doing"]["type"],
        json!("string")
    );
    let example = offered
        .description
        .split('`')
        .find(|quoted| quoted.starts_with("{\"doing\""))
        .expect("the description shows a whole call");
    let mut call = script_argument(SCRIPT_TOOL_NAME, example).expect("the example is a call");
    assert_eq!(
        call.take_doing().unwrap().as_str(),
        "Reading the pull request"
    );
    assert_eq!(call.command, "gh pr view 12 -R o/r");
}

fn assert_no_doubled_spaces(description: &str) {
    assert!(
        !description.contains("  "),
        "the tool description contains a run of spaces: {description}"
    );
}

struct NoCapabilities;

impl CapabilityInvoker for NoCapabilities {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn invoke(
        &self,
        proposal: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        panic!(
            "a refused construct must never reach {}",
            proposal.capability
        );
    }
}

fn refusal_list() -> Vec<&'static str> {
    let listed = SCRIPT_TOOL_DESCRIPTION
        .split_once("fails loudly and by name: ")
        .expect("the description still names the constructs it refuses")
        .1
        .split_once(" are errors")
        .expect("the refusal list still ends at `are errors`")
        .0;
    listed
        .split(", ")
        .map(|name| name.strip_prefix("and ").unwrap_or(name))
        .collect()
}

#[test]
fn the_bash_description_stays_short() {
    let words = SCRIPT_TOOL_DESCRIPTION.split_whitespace().count();
    assert!(words <= 486, "{words} words: cut before appending");
    assert!(SCRIPT_TOOL_DESCRIPTION.contains("`[failed, script continued: gh exit 3]` names provider commands that failed without the script testing them."));
    assert!(SCRIPT_TOOL_DESCRIPTION.contains("`a & b & wait`"));
    assert!(SCRIPT_TOOL_DESCRIPTION.contains("Free slots: `jobs`"));
    assert!(SCRIPT_TOOL_DESCRIPTION.contains("Quote literal glob parts (`*`, `?`, brackets)"));
    assert!(
        SCRIPT_TOOL_DESCRIPTION
            .contains("`case`, `[[ == ]]`, `[[ != ]]`, `${x#y}`, `${x%y}`, `${x/y/z}`")
    );
    assert!(SCRIPT_TOOL_DESCRIPTION.contains("prints what each wrote. Files appear then."));
}

#[test]
fn the_builtin_list_names_every_text_command() {
    let listed = SCRIPT_TOOL_DESCRIPTION
        .split_once("- Builtins: ")
        .and_then(|(_, rest)| rest.split_once(". "))
        .map(|(list, _)| list.split(", ").flat_map(|names| names.split('/')))
        .expect("the description still lists the builtins")
        .map(|name| name.trim_matches('`'))
        .collect::<BTreeSet<_>>();
    let table = dekopon_shell::builtin_pages()
        .map(|page| page.name)
        .filter(|name| !matches!(*name, "progress" | "record"))
        .collect::<BTreeSet<_>>();
    assert_eq!(listed, table);
}

#[test]
fn a_detached_job_is_not_among_the_refused_constructs() {
    assert!(!refusal_list().iter().any(|name| name.contains('&')));
}

#[test]
fn every_construct_the_description_calls_an_error_is_refused_by_the_shell() {
    let refused = [
        ("`eval`", "eval 'echo hi'", "eval"),
        ("`trap`", "trap x INT", "trap"),
        ("`exec`", "exec echo hi", "exec"),
        ("`export`", "export X=1", "export"),
        ("backticks", "echo `echo hi`", "backtick"),
        ("subshells", "(echo hi)", "subshells"),
        ("`<(…)`", "cat <(echo hi)", "process substitution"),
        ("`{a,b}`", "echo {a,b}", "{a,b} is not expanded"),
        ("`[[ =~ ]]`", "[[ abc =~ a.c ]]", "=~"),
        (
            "`for ((…))`",
            "for ((i=0; i<3; i++)); do echo $i; done",
            "C-style",
        ),
        ("`<<<`", "cat <<<\"hi\"", "here-string"),
    ];

    assert_eq!(
        refusal_list(),
        refused.iter().map(|(name, ..)| *name).collect::<Vec<_>>()
    );

    for (name, script, expected) in refused {
        let outcome = dekopon_shell::Interpreter::new(
            dekopon_process::Limits::default(),
            dekopon_test_support::shell_threads(),
        )
        .run(script, &NoCapabilities);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{name}: {outcome:?}");
        assert!(
            outcome.output.contains(expected),
            "{name}: {}",
            outcome.output
        );
    }
}

#[test]
fn the_shell_behaves_as_the_bash_comparison_says() {
    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    for (claim, script, expected) in [
        (
            "a pipe returns its last command's status",
            "false | true; echo $?",
            "0",
        ),
        (
            "`set -o pipefail` and `PIPESTATUS` work",
            "set -o pipefail; false | true; echo $? ${PIPESTATUS[@]}",
            "1 1 0",
        ),
        (
            "a pipeline reports stderr after streamed output",
            "{ echo err >&2; echo out; } | cat",
            "out\nerr",
        ),
        (
            "`… | while read` keeps its variables",
            "echo saved | while read word; do last=$word; done; echo $last",
            "saved",
        ),
        (
            "`xargs` makes one call for each word and none for empty input",
            "echo a b | xargs echo word; printf '' | xargs echo empty",
            "word a\nword b",
        ),
        (
            "file names aren't expanded (`*.md`)",
            "echo hi > file.md; echo *.md",
            "*.md",
        ),
        (
            "`sort < f > f` keeps f's text",
            "printf 'b\\na\\n' > f; sort < f > f; cat f",
            "a\nb",
        ),
    ] {
        assert!(SCRIPT_TOOL_DESCRIPTION.contains(claim), "{claim}");
        let outcome = shell.run(script, &NoCapabilities);
        assert_eq!(
            outcome.exit_code,
            ExitCode::SUCCESS,
            "{script}: {outcome:?}"
        );
        assert_eq!(outcome.output, expected, "{script}");
    }

    assert!(
        SCRIPT_TOOL_DESCRIPTION
            .contains("a syntax error on any line stops the whole script before it starts")
    );
    let syntax = shell.run("echo started\ncat <<< x", &NoCapabilities);
    assert_eq!(syntax.exit_code, ExitCode::SYNTAX);
    assert!(!syntax.output.contains("started"), "{syntax:?}");
    assert!(SCRIPT_TOOL_DESCRIPTION.contains("there is no `timeout`"));
    let missing = shell.run("timeout 1 echo hi", &NoCapabilities);
    assert_eq!(missing.exit_code, ExitCode::NOT_FOUND);
    assert!(
        missing.output.contains("timeout: command not found"),
        "{missing:?}"
    );
}

#[test]
fn every_builtin_output_strategy_tells_the_agent_when_it_cuts_output() {
    assert!(SCRIPT_TOOL_DESCRIPTION.contains("long output is cut, and a notice says so"));
    let script = format!("echo '{}'", "line one\n".repeat(8000));
    for (name, strategy) in dekopon_core::tool_output::builtins() {
        let outcome = dekopon_shell::Interpreter::new(
            dekopon_process::Limits::default(),
            dekopon_test_support::shell_threads(),
        )
        .with_tool_output(strategy.into())
        .run(&script, &NoCapabilities);
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{name}");
        assert!(outcome.truncated, "{name}");
        assert!(
            [
                "Warning: truncated output",
                "[Showing lines ",
                "Output too large"
            ]
            .iter()
            .any(|notice| outcome.output.contains(notice)),
            "{name}"
        );
    }
}

#[test]
fn conditionals_and_errexit_are_supported_rather_than_refused() {
    let listed = refusal_list();
    assert!(
        !listed
            .iter()
            .any(|&name| name.contains("[[") && name != "`[[ =~ ]]`"),
        "{listed:?}"
    );
    assert!(
        !listed.iter().any(|name| name.contains("set -e")),
        "{listed:?}"
    );

    let conditional = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run(
        "if [[ \"a\" == \"a\" ]]; then echo yes; fi",
        &NoCapabilities,
    );
    assert_eq!(conditional.exit_code, ExitCode::SUCCESS, "{conditional:?}");
    assert_eq!(conditional.output, "yes");

    let errexit = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run("set -e\nnosuchcmd.here\necho after", &NoCapabilities);
    assert_eq!(errexit.exit_code, ExitCode::NOT_FOUND, "{errexit:?}");
    assert!(errexit.output.contains("`set -e` is on"), "{errexit:?}");
    assert!(!errexit.output.contains("after"), "{errexit:?}");
}

struct OutcomeCapabilities;

impl OutcomeCapabilities {
    fn parse_command(
        &self,
        word: &str,
        argv: &[String],
        _stdin_piped: bool,
    ) -> Option<Result<dekopon_shell::CommandProposal, CommandRun>> {
        if word != "probe" {
            return None;
        }
        let proposed = |capability: &str, input: Value| {
            Ok(dekopon_shell::CommandProposal {
                capability: capability.to_owned(),
                input,
                secret_use: None,
            })
        };
        let argv = argv.iter().map(String::as_str).collect::<Vec<_>>();
        Some(match argv.as_slice() {
            ["--help"] => Err(CommandRun::Rendered {
                stdout: "Usage: probe <get|door|broken|lost|busy|timeout|vault>\n".to_owned(),
                stderr: String::new(),
                status: 0,
            }),
            ["get", "--post-id", id] => proposed("posts.get", json!({ "postId": id })),
            ["door"] => proposed("locked.door", json!({})),
            ["broken"] => proposed("broken.thing", json!({})),
            ["lost"] => proposed("lost.call", json!({})),
            ["busy"] => proposed("busy.call", json!({})),
            ["timeout"] => proposed("slow.call", json!({})),
            ["vault"] => proposed("vault.open", json!({})),
            _ => Err(CommandRun::Failed {
                message: "probe: usage: probe <get|door|broken|lost|busy|timeout|vault>".to_owned(),
            }),
        })
    }
}

impl CapabilityInvoker for OutcomeCapabilities {
    fn granted(&self) -> Vec<String> {
        [
            "posts.get",
            "locked.door",
            "broken.thing",
            "lost.call",
            "busy.call",
            "slow.call",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect()
    }

    fn command_words(&self) -> Vec<String> {
        vec!["probe".to_owned()]
    }

    fn run(
        &self,
        call: dekopon_shell::RunCall,
        streams: dekopon_shell::Streams,
        tree: &dekopon_process::TreeContext,
    ) -> dekopon_shell::RunResult {
        dekopon_test_support::run_parsed(self, call, streams, tree, Self::parse_command)
    }

    fn describe(&self, _capability: &str) -> Option<dekopon_shell::CapabilityDescription> {
        None
    }

    fn invoke(
        &self,
        proposal: dekopon_shell::CommandProposal,
        streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        let capability = proposal.capability;
        let input = proposal.input;
        match capability.as_str() {
            "posts.get" => streams.reply(&input),
            "locked.door" => CapabilityCallResult::Denied {
                reason: "policy says no".to_owned(),
            },
            "lost.call" => CapabilityCallResult::Unanswered {
                reason: "check first".into(),
            },
            "busy.call" => CapabilityCallResult::Exited {
                status: 75u8.try_into().unwrap(),
                stderr: "busy".into(),
            },
            "slow.call" => CapabilityCallResult::Exited {
                status: 124u8.try_into().unwrap(),
                stderr: "time ran out".into(),
            },
            "broken.thing" => CapabilityCallResult::Failed {
                error: "upstream boom".to_owned(),
                detail: None,
            },
            _ => CapabilityCallResult::NotFound,
        }
    }
}

#[test]
fn progress_distinguishes_an_xargs_stop_from_a_deadline() {
    use crate::progress::StepOutcome;

    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    for (script, expected) in [
        (
            "f() { return 255; }; echo a | xargs f",
            StepOutcome::Finished,
        ),
        (
            "f() { return 255; }; x=$(echo a | xargs f)",
            StepOutcome::Finished,
        ),
        (
            "f() { return 255; }; set -o pipefail; echo a | xargs f | cat",
            StepOutcome::Finished,
        ),
        (
            "f() { return 255; }; echo a | xargs f & wait $!",
            StepOutcome::Finished,
        ),
        ("probe timeout", StepOutcome::TimedOut),
    ] {
        let outcome = shell.run(script, &OutcomeCapabilities);
        assert_eq!(outcome.exit_code.get(), 124, "{script}");
        assert_eq!(
            StepOutcome::of(outcome.exit_code, false),
            expected,
            "{script}"
        );
    }
}

#[test]
fn every_outcome_the_description_explains_is_what_the_shell_produces() {
    for (code, phrase) in [
        (ExitCode::SUCCESS, "0 success"),
        (ExitCode::FAILURE, "1 command or input redirection failed"),
        (
            ExitCode::SYNTAX,
            "2 parse, usage, refused construct or exhausted budget",
        ),
        (
            ExitCode::UNCERTAIN,
            "5 the outcome is uncertain, so running it again may do it twice",
        ),
        (
            ExitCode::TEMPORARY,
            "75 a temporary shortage, read the message before running it again",
        ),
        (
            ExitCode::TIMEOUT,
            "124 means a deadline, or that `xargs` stopped because a call exited 255",
        ),
        (
            ExitCode::DENIED,
            "126 refused or couldn't be run: the message says what. The same command gets the same answer.",
        ),
        (
            ExitCode::NOT_FOUND,
            "127 not a command here or not granted, do not guess more names",
        ),
    ] {
        assert!(SCRIPT_TOOL_DESCRIPTION.contains(phrase), "{phrase}");
        assert!(
            phrase.starts_with(&format!("{} ", code.get())),
            "{phrase} must name exit code {}",
            code.get()
        );
    }

    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    for (word, code, message) in [
        ("lost", ExitCode::UNCERTAIN, "lost.call: check first"),
        ("busy", ExitCode::TEMPORARY, "busy"),
        ("timeout", ExitCode::TIMEOUT, "time ran out"),
    ] {
        for script in [
            format!("probe {word}"),
            format!("true | probe {word}"),
            format!("x=$(probe {word})"),
        ] {
            let outcome = shell.run(&script, &OutcomeCapabilities);
            assert_eq!(outcome.exit_code, code, "{script}");
            assert_eq!(outcome.output, message, "{script}");
        }
    }

    let not_found = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run("wikipedia_page --title x", &OutcomeCapabilities);
    assert_eq!(not_found.exit_code, ExitCode::NOT_FOUND, "{not_found:?}");
    assert!(
        not_found.output.contains("command not found"),
        "{not_found:?}"
    );

    let ungranted = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run("probe vault", &OutcomeCapabilities);
    assert_eq!(ungranted.exit_code, ExitCode::NOT_FOUND, "{ungranted:?}");
    assert!(ungranted.output.contains("vault.open"), "{ungranted:?}");

    let denied = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run("probe door", &OutcomeCapabilities);
    assert_eq!(denied.exit_code, ExitCode::DENIED, "{denied:?}");

    let failed = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run("probe broken", &OutcomeCapabilities);
    assert_eq!(failed.exit_code, ExitCode::FAILURE, "{failed:?}");
    assert!(
        failed
            .output
            .contains("broken.thing: failed: upstream boom"),
        "{failed:?}"
    );

    let usage = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run("echo abc | grep '[0-9'", &OutcomeCapabilities);
    assert_eq!(usage.exit_code, ExitCode::SYNTAX, "{usage:?}");
    let declined = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run("probe bogus", &OutcomeCapabilities);
    assert_eq!(declined.exit_code, ExitCode::SYNTAX, "{declined:?}");
    assert!(declined.output.contains("probe: usage:"), "{declined:?}");

    let help = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run("probe --help", &OutcomeCapabilities);
    assert_eq!(help.exit_code, ExitCode::SUCCESS, "{help:?}");
    assert!(help.output.contains("Usage: probe"), "{help:?}");
    let proposed = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run("probe get --post-id 7", &OutcomeCapabilities);
    assert_eq!(proposed.exit_code, ExitCode::SUCCESS, "{proposed:?}");
    assert_eq!(
        serde_json::from_str::<Value>(&proposed.output)
            .expect("the proposal's input is echoed as JSON"),
        json!({"postId": "7"})
    );
    let listed = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .run("cap --list", &OutcomeCapabilities);
    assert_eq!(listed.exit_code, ExitCode::SUCCESS, "{listed:?}");
    assert_eq!(
        serde_json::from_str::<Value>(&listed.output).expect("cap --list prints a JSON array"),
        json!([
            "broken.thing",
            "busy.call",
            "locked.door",
            "lost.call",
            "posts.get",
            "slow.call"
        ])
    );
}

#[test]
fn unmapped_route_schema_describes_as_as_ignored() {
    let tool = script_tool(&[], &BTreeMap::new(), &BTreeMap::new());
    assert_eq!(
        tool.parameters["properties"]["as"]["description"],
        "One authenticated participant handle from this turn (for example p2). Omit to use the asker. Applies only in mapped channels; ignored on unmapped routes."
    );
    assert!(tool.description.contains("ignored on unmapped routes"));
}

#[test]
fn offers_exactly_one_scripting_tool() {
    let tool = script_tool(&[], &BTreeMap::new(), &BTreeMap::new());

    assert_eq!(tool.name, "bash");
    assert_eq!(tool.parameters["properties"]["command"]["type"], "string");
    assert_eq!(tool.parameters["required"], json!(["command"]));
    assert_eq!(tool.parameters["additionalProperties"], json!(false));
    let example = tool
        .description
        .split_once("for example `")
        .and_then(|(_, rest)| rest.split_once('`'))
        .map(|(example, _)| example)
        .expect("bash tool call example");
    let arguments: serde_json::Value = serde_json::from_str(example).unwrap();
    assert_eq!(
        arguments,
        json!({ "command": "gh pr view 12 -R o/r; gh pr diff 12 -R o/r | head -n 200" })
    );
    assert!(BAD_SCRIPT_ARGUMENTS_FEEDBACK.contains(example));
    assert!(!tool.description.contains("`script`"));
    assert_eq!(
        tool.description.matches("run `<word> --help`").count(),
        1,
        "{}",
        tool.description
    );
    for retired in [
        "kebab",
        "JSON object",
        "capability invocation",
        "cap --describe",
        "curl",
        "`ls`",
    ] {
        assert!(
            !tool.description.contains(retired),
            "{retired}: {}",
            tool.description
        );
    }
    assert!(!tool.description.contains("Command words:"));
    assert!(
        tool.description
            .contains("there is no separate `help` builtin")
    );
    assert_no_doubled_spaces(&tool.description);
}

#[test]
fn returns_script_output_and_exit_code_to_the_model() {
    let model = ScriptedModel::new([script_call("call-1", "echo hi"), answer("done")]);
    let runtime = RecordingRuntime::new(0);

    run_prompt(&model, &runtime, "run something", None, limits(4, 32))
        .expect("prompt session succeeds");

    let messages = model.tool_messages();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0], "ran 7 bytes\n[exit code: 0]");
}

#[test]
fn the_model_sees_the_correction_beside_a_call_but_only_the_final_reply_is_sent() {
    let correction = "The ferry leaves at noon, per the revised pier timetable.";
    let script = format!("echo '{correction}' | fs put note.txt");
    let mut save = script_call("save", &script);
    save.content = Some(correction.to_owned());
    let model = ScriptedModel::new([save, answer("Note saved.")]);
    let runtime = RecordingRuntime::new(1);

    let outcome = run_prompt(
        &model,
        &runtime,
        "Correct the time and save it.",
        None,
        limits(3, 4),
    )
    .expect("prompt succeeds");

    assert_eq!(*runtime.scripts.lock(), [script]);
    assert_eq!(outcome.disposition, super::ReplyDisposition::Send);
    assert_eq!(outcome.answer, "Note saved.");
    let requests = model.observed_messages.lock();
    assert_eq!(requests.len(), 2);
    let assistant = requests[1]
        .iter()
        .find(|message| message.role() == "assistant")
        .expect("assistant message with the script call");
    assert_eq!(assistant.content(), Some(correction));
    let tools = model.observed_tools.lock();
    let bash = tools[1]
        .iter()
        .find(|tool| tool.name == SCRIPT_TOOL_NAME)
        .expect("bash tool offered after the save");
    assert_reply_guidance(&bash.description);
}

#[test]
fn spends_one_capability_budget_across_every_script_in_the_session() {
    let model = ScriptedModel::new([
        script_call("call-1", "one"),
        script_call("call-2", "two"),
        script_call("call-3", "three"),
        answer("done"),
    ]);
    let runtime = RecordingRuntime::new(4).with_call_limit(10);

    let outcome = run_prompt(&model, &runtime, "spend it", None, limits(8, 10))
        .expect("prompt session succeeds");

    let scripts = runtime.scripts.lock();
    assert_eq!(*scripts, ["one", "two", "three"]);
    assert_eq!(outcome.capability_invocations, 10);
}

#[test]
fn formats_an_empty_script_outcome_without_a_leading_blank_line() {
    let outcome = ScriptOutcome {
        output: String::new(),
        exit_code: ExitCode::NOT_FOUND,
        truncated: false,
        capability_calls: 0,
        steps: 1,
        whole: None,
        failed_commands: Default::default(),
    };

    assert_eq!(format_script_outcome(&outcome), "[exit code: 127]");
}

#[test]
fn revising_a_steps_helper_report_keeps_each_scripts_own_failures() {
    use dekopon_process::{SubagentDetails, SubagentReport, SubagentSummary};
    use std::sync::Arc;

    struct Batch {
        calls: std::cell::Cell<u32>,
        notes: dekopon_concurrency::Mutex<super::ScriptNotes>,
    }
    impl ScriptRuntime for Batch {
        fn capability_calls_used(&self) -> u32 {
            self.calls.get()
        }

        fn run_script(&self, script: &str, _: Option<&str>) -> ScriptOutcome {
            let outcome = dekopon_shell::Interpreter::new(
                Default::default(),
                dekopon_test_support::shell_threads(),
            )
            .with_tool_output(Default::default())
            .run(script, &OutcomeCapabilities);
            self.calls.set(self.calls.get() + outcome.capability_calls);
            if self.calls.get() == 1 {
                self.notes.lock().runs.update(SubagentSummary {
                    details: SubagentDetails {
                        id: "helper".into(),
                        model: "model".into(),
                        task: "read".into(),
                        remaining: None,
                        unread: 0,
                        unavailable: None,
                    },
                    run: 1,
                    report: Some(SubagentReport::Completed("done".into())),
                    one_shot: None,
                });
            }
            outcome
        }
    }

    let runtime = Batch {
        calls: Default::default(),
        notes: dekopon_concurrency::Mutex::new("test.notes", Default::default()),
    };
    let mut batch = script_call(
        "first",
        r#"probe door 2>/dev/null; awk 'BEGIN {for (i=0;i<2000;i++) printf "%030d\n",i}'"#,
    );
    batch
        .tool_calls
        .extend(script_call("second", "probe broken 2>/dev/null; true").tool_calls);
    let model = ScriptedModel::new([batch, answer("done")]);
    let outputs = Arc::new(dekopon_concurrency::Mutex::new("test.outputs", Vec::new()));
    let transcript = Arc::clone(&outputs);
    let inputs = SessionInputs::new("try", limits(3, 2))
        .with_script_notes(Some(&runtime.notes))
        .with_observer(Some(Arc::new(move |line| {
            if let crate::memory::TurnLine::Item {
                script_output: Some(output),
                ..
            } = line
            {
                transcript.lock().push(output.to_owned());
            }
        })));
    let (result, captured) = run_prompt_session(&model, &runtime, inputs, &[]);
    result.unwrap();
    let captured = captured.unwrap();
    let exchanges = super::exchanges(&captured);
    let messages = model.tool_messages();
    let first = &exchanges[0].result;
    let receipt = first.receipt.as_ref().unwrap();
    let body = first.text.text();
    let preview = body
        .strip_suffix(concat!(
            "\n[helper done]",
            "\n[gateway: You have no capability calls left. You can't message helpers again this turn.]",
            "\n[failed, script continued: probe exit 126]",
        ))
        .unwrap();
    assert!(!preview.is_empty());
    assert_eq!(*outputs.lock(), [preview, ""]);
    assert_eq!(body.matches("[failed, script continued:").count(), 1);
    assert_eq!(messages[0], format!("{body}\n{receipt}\n[exit code: 0]"));
    assert_eq!(
        messages[1],
        "[failed, script continued: probe exit 1]\n[exit code: 0]"
    );
    assert_eq!(exchanges[1].result.text.text(), messages[1]);
}
