#![cfg(test)]
#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
use dekopon_process::{
    CallBudget, ExitCode, JobId, JobSummary, Limits, SubagentHandle, TreeContext,
};
use parking_lot::Mutex;
use std::{collections::BTreeMap, sync::mpsc, time::Duration};

use serde_json::{Value, json};

use dekopon_shell::{
    CapabilityCallResult, CapabilityDescription, CapabilityInvoker, CommandRun, Interpreter,
    JobControl, JobRead, JobRefusal, JobSeed, JobWait, ScriptOutcome,
};

const GRAMMAR_TEST: dekopon_process::ThreadName =
    dekopon_process::ThreadName::new("sh-grammar-test");

fn shell_threads() -> dekopon_process::ShellThreads {
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-script-process").into());
    dekopon_test_support::shell_threads()
}

#[path = "grammar/ifs.rs"]
mod ifs;

#[path = "grammar/assignments.rs"]
mod assignments;

#[path = "grammar/arrays.rs"]
mod arrays;

#[path = "grammar/captures.rs"]
mod captures;

#[path = "grammar/failures.rs"]
mod failures;

#[path = "grammar/live.rs"]
mod live;

#[path = "grammar/pipe_files.rs"]
mod pipe_files;

#[path = "grammar/saved_scripts.rs"]
mod saved_scripts;

#[path = "grammar/subagents.rs"]
mod subagents;

#[path = "grammar/tables.rs"]
mod tables;

const PROBE: &str = "probe";

const PROBE_HELP: &str = "Usage: probe <COMMAND>\n\nCommands:\n  upper  Uppercase text\n";

#[derive(Default)]
struct Fixture {
    calls: Mutex<Vec<(String, Value)>>,
}

impl Fixture {
    fn parse_command(
        &self,
        word: &str,
        argv: &[String],
        stdin_piped: bool,
    ) -> Option<Result<dekopon_shell::CommandProposal, CommandRun>> {
        if word != PROBE {
            return None;
        }
        let argv = argv.iter().map(String::as_str).collect::<Vec<_>>();
        Some(match argv.as_slice() {
            ["--help"] => Err(CommandRun::Rendered {
                stdout: PROBE_HELP.to_owned(),
                stderr: String::new(),
                status: 0,
            }),
            ["upper", "--text", text] => proposal("cli-probe.upper", json!({ "text": text })),
            ["upper", "-"] if stdin_piped => proposal("cli-probe.upper", json!({ "text": null })),
            ["upper", "-"] => Err(CommandRun::Failed {
                message: "probe: no input was piped for -".to_owned(),
            }),
            ["object", flags @ ..] => match object_from_flags(flags) {
                Some(object) => proposal("fixture.object", object),
                None => Err(CommandRun::Failed {
                    message: "probe: object takes --key value pairs".to_owned(),
                }),
            },
            ["list"] => proposal("fixture.list", json!({})),
            ["null"] => proposal("fixture.null", json!({})),
            ["fetch"] => proposal("http-probe.fetch", json!({})),
            ["denied"] => proposal("policy.denied", json!({})),
            ["broken"] => proposal("provider.broken", json!({})),
            ["refused"] => proposal("provider.refused", json!({})),
            ["starved"] => proposal("provider.starved", json!({})),
            ["ungranted"] => proposal("nothing.granted", json!({})),
            ["decline"] => Err(CommandRun::Failed {
                message: "probe: declined".to_owned(),
            }),
            ["errored"] => Err(CommandRun::Errored {
                message: "could not connect to broker socket".to_owned(),
            }),
            ["cancelled"] => Err(CommandRun::Denied {
                reason: "session-cancelled".to_owned(),
            }),
            _ => Err(CommandRun::Rendered {
                stdout: String::new(),
                stderr: format!(
                    "error: unrecognized subcommand '{}'\n\nUsage: probe <COMMAND>\n",
                    argv.first().copied().unwrap_or_default()
                ),
                status: 2,
            }),
        })
    }
}

impl CapabilityInvoker for Fixture {
    fn granted(&self) -> Vec<String> {
        vec![
            "cli-probe.upper".to_owned(),
            "fixture.object".to_owned(),
            "fixture.list".to_owned(),
            "fixture.null".to_owned(),
            "http-probe.fetch".to_owned(),
            "policy.denied".to_owned(),
            "provider.broken".to_owned(),
            "provider.refused".to_owned(),
            "provider.starved".to_owned(),
        ]
    }

    fn describe(&self, capability: &str) -> Option<CapabilityDescription> {
        (capability == "cli-probe.upper").then(|| CapabilityDescription {
            capability: capability.to_owned(),
            description: "Uppercases its text".to_owned(),
        })
    }

    fn command_words(&self) -> Vec<String> {
        vec![PROBE.to_owned()]
    }

    fn has_command_word(&self, word: &str) -> bool {
        word == PROBE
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
        if call.word == PROBE && argv.first().is_some_and(|arg| arg == "args") {
            self.calls
                .lock()
                .push(("fixture.argv".to_owned(), json!(&argv[1..])));
            return dekopon_shell::render_command(streams, "", String::new(), 0);
        }
        dekopon_test_support::run_parsed(self, call, streams, tree, Self::parse_command)
    }

    fn invoke(
        &self,
        proposal: dekopon_shell::CommandProposal,
        mut streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        let capability = proposal.capability;
        let mut input = proposal.input;
        let secret_use = proposal.secret_use;
        if input.get("text") == Some(&Value::Null)
            && let Some(stdin) = streams.stdin.take()
        {
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(
                &mut std::os::unix::net::UnixStream::from(stdin),
                &mut bytes,
            )
            .expect("piped stdin");
            let Ok(text) = String::from_utf8(bytes) else {
                return CapabilityCallResult::Exited {
                    status: std::num::NonZeroU8::MIN,
                    stderr: "probe: standard input is not valid UTF-8\n".to_owned(),
                };
            };
            if text.is_empty() {
                return CapabilityCallResult::Exited {
                    status: std::num::NonZeroU8::new(2).expect("nonzero"),
                    stderr: "probe: no input was piped for -\n".to_owned(),
                };
            }
            input = json!({ "text": text });
        }
        let capability = capability.as_str();
        if secret_use.is_some() {
            return dekopon_shell::secret_use_unsupported();
        }
        self.calls
            .lock()
            .push((capability.to_owned(), input.clone()));
        match capability {
            "cli-probe.upper" => match input.get("text").and_then(Value::as_str) {
                Some(text) => streams.reply(&json!({ "text": text.to_uppercase() })),
                None => CapabilityCallResult::Failed {
                    error: "input must be {\"text\": <string>}".to_owned(),
                    detail: None,
                },
            },
            "fixture.object" => streams.reply(&input),
            "fixture.list" => streams.reply(&json!(["a", "b"])),
            "fixture.null" => streams.reply(&Value::Null),
            "policy.denied" => CapabilityCallResult::Denied {
                reason: "exact policy refused this proposal".to_owned(),
            },
            "provider.broken" => CapabilityCallResult::Failed {
                error: "provider trapped".to_owned(),
                detail: None,
            },
            "provider.refused" => CapabilityCallResult::Failed {
                error: "provider-failure".to_owned(),
                detail: Some(dekopon_core::ProviderFailureDetail::new(
                    "upstream-rejected",
                    "the image route refused the request with HTTP 400 (moderation_blocked)",
                )),
            },
            "provider.starved" => CapabilityCallResult::Failed {
                error: "host-memory-budget".to_owned(),
                detail: Some(dekopon_core::ProviderFailureDetail::new(
                    "host-memory-budget",
                    "The broker ran out of memory for this call.",
                )),
            },
            "http-probe.fetch" => streams.reply(&json!({
                "status": 200,
                "bodyText": "alpha\nbeta\nalpha",
            })),
            _ => CapabilityCallResult::NotFound,
        }
    }
}

fn proposal(capability: &str, input: Value) -> Result<dekopon_shell::CommandProposal, CommandRun> {
    Ok(dekopon_shell::CommandProposal {
        capability: capability.to_owned(),
        input,
        secret_use: None,
    })
}

fn object_from_flags(flags: &[&str]) -> Option<Value> {
    let mut object = serde_json::Map::new();
    for pair in flags.chunks(2) {
        let [flag, text] = pair else {
            return None;
        };
        let key = flag.strip_prefix("--")?;
        let value = serde_json::from_str::<Value>(text)
            .unwrap_or_else(|_| Value::String((*text).to_owned()));
        object.insert(key.to_owned(), value);
    }
    Some(Value::Object(object))
}

fn run(script: &str) -> ScriptOutcome {
    Interpreter::new(Limits::default(), shell_threads()).run(script, &Fixture::default())
}

fn run_with(script: &str, limits: Limits) -> ScriptOutcome {
    Interpreter::new(limits, shell_threads()).run(script, &Fixture::default())
}

fn output(script: &str) -> String {
    run(script).output
}

fn code(script: &str) -> u8 {
    run(script).exit_code.get()
}

#[derive(Debug)]
enum Wanted {
    Output(&'static str),
    Code(u8),
    Both { output: &'static str, code: u8 },
}

type Row = (&'static str, Wanted);

const fn prints(script: &'static str, output: &'static str) -> Row {
    (script, Wanted::Output(output))
}

const fn exits(script: &'static str, code: u8) -> Row {
    (script, Wanted::Code(code))
}

const fn ends(script: &'static str, output: &'static str, code: u8) -> Row {
    (script, Wanted::Both { output, code })
}

const NUMERIC_TEST_STATUSES: &str = "0\n0\n1\n1\n0\n1\n1\n0\n1\n0\n1\n0\n0\n1\n0\n0\n1\n1";

#[rustfmt::skip]
const SIMPLE_SCRIPTS: &[(&str, &[Row])] = &[
    ("assigns_and_expands_variables", &[
        prints("name=world\necho \"hello $name\"", "hello world"),
        prints("x=1\ny=$x\necho ${y}", "1"),
        prints("echo \"[$missing]\"", "[]"),
    ]),
    ("an_append_after_a_leading_redirection_assigns", &[
        prints("out=a; >buf out+=x; echo \"$out\"", "ax"),
    ]),
    ("quoting_matches_bash", &[
        prints(r#"x=v; echo '$x $(echo no)'"#, "$x $(echo no)"),
        prints(r#"x=v; echo "$x""#, "v"),
        prints(r#"echo "a\"b""#, "a\"b"),
    ]),
    ("sequencing_and_short_circuiting_follow_exit_codes", &[
        prints("true && echo yes", "yes"),
        prints("false && echo no", ""),
        prints("false || echo fallback", "fallback"),
        prints("true || echo skipped", ""),
        prints("echo a; echo b", "a\nb"),
    ]),
    ("last_status_is_observable", &[
        prints("true; echo $?", "0"),
        prints("false; echo $?", "1"),
        prints("nosuchcmd; echo $?", "dekopon-shell: nosuchcmd: command not found\n127"),
    ]),
    ("comments_are_ignored", &[
        prints("# leading\necho hi # trailing\n# trailing only", "hi"),
    ]),
    ("if_elif_else_selects_one_branch", &[
        prints("x=2\nif [ $x -eq 1 ]; then echo one; elif [ $x -eq 2 ]; then echo two; else echo other; fi", "two"),
        prints("if false; then echo a; else echo b; fi", "b"),
    ]),
    ("for_loops_iterate_over_words_and_arrays", &[
        prints("for x in a b c; do echo $x; done", "a\nb\nc"),
        prints("for x in $(probe object --a 1 --b 2 --c 3 | jq -r '.a,.b,.c'); do echo $x; done", "1\n2\n3"),
    ]),
    ("while_and_until_loops_terminate_on_their_condition", &[
        prints("i=0\nwhile [ $i -lt 3 ]; do echo $i; i=$(( i + 1 )); done", "0\n1\n2"),
        prints("i=0\nuntil [ $i -ge 2 ]; do echo $i; i=$(( i + 1 )); done", "0\n1"),
    ]),
    ("continue_targets_the_requested_loop_from_a_while_condition_or_body", &[
        prints("for a in 1 2; do while continue 2; do :; done; echo no; done; echo end", "end"),
        prints("for a in 1 2; do while :; do echo $a; continue 2; done; echo no; done; echo end", "1\n2\nend"),
        prints("for a in 1 2; do n=0; while [ $n -lt 2 ]; do n=$((n+1)); echo $a$n; continue 1; done; done", "11\n12\n21\n22"),
    ]),
    ("functions_take_positional_parameters_and_return_status", &[
        prints("greet() { echo \"hi $1 and $2\"; }\ngreet ann bob", "hi ann and bob"),
        prints("count() { echo $#; }\ncount a b c", "3"),
        prints("all() { echo $@; }\nall a b", "a b"),
        prints("fail() { return 3; }\nfail; echo $?", "3"),
    ]),
    ("a_nested_block_buffer_overrides_inherited_discard", &[
        prints("{ { printf kept; } > buf; } > /dev/null; cat buf", "kept"),
    ]),
    ("a_function_buffer_overrides_inherited_discard", &[
        prints("f() { printf kept; }; { f > buf; } > /dev/null; cat buf", "kept"),
    ]),
    ("a_conditional_buffer_overrides_inherited_discard", &[
        prints("{ if true; then printf kept; fi > buf; } > /dev/null; cat buf", "kept"),
    ]),
    ("a_function_redirect_captures_its_body", &[
        prints("f() { printf ab; }; f > buf; cat buf", "ab"),
        prints("f() { echo hi; }; f > buf; cat buf | wc -c", "3"),
    ]),
    ("function_stderr_redirect_keeps_exact_endings", &[
        prints("f() { echo hi; }; f >&2; echo after", "hi\nafter"),
        prints("f() { printf hi; }; f >&2; echo after", "hiafter"),
    ]),
    ("discarded_cat_in_a_diagnostics_redirected_function_stays_discarded", &[
        ends("f() { cat > /dev/null; echo visible; }; printf secret | f >&2; echo after", "visible\nafter", 0),
    ]),
    ("redirected_bodies_in_a_substitution_send_stdout_to_diagnostics", &[
        prints("f() { echo diagnostic; }; x=$(f >&2; echo kept); echo $x", "diagnostic\nkept"),
        prints("x=$({ echo diagnostic; } >&2; echo kept); echo $x", "diagnostic\nkept"),
    ]),
    ("nested_stage_routes_capture_and_redirect_before_its_pipe", &[
        prints("{ v=$(printf a | cat); printf '<%s>' \"$v\"; } | cat", "<a>"),
        prints("{ base64 -d /w==; } > b | wc -c", "0"),
        prints("{ printf leaked; } > /dev/null | wc -c", "0"),
        prints("f() { base64 -d /w==; }; f > b; cat b | base64", "/w=="),
    ]),
    ("discarded_compound_cat_never_emits_stdin", &[
        prints("printf secret | { cat; } > /dev/null", ""),
    ]),
    ("bare_cat_consumes_input_under_compound_redirection", &[
        prints("echo a | { cat; } >&2", "a"),
        prints("echo a | { cat; read x; } >/dev/null; echo x=$x", "x="),
    ]),
    ("grep_terminates_a_fragmented_last_line_and_sed_preserves_it", &[
        prints("printf 'abc\\ndef' | grep -n -E '^d'", "2:def"),
        prints("printf 'abc\\ndef' | grep -m1 def | wc -c", "4"),
        prints("printf 'abc\\ndef' | sed -n '2p' | wc -c", "3"),
        prints("printf 'abc\\ndef' | sed -E 's/([a-z]+)/x/g'", "x\nx"),
        prints("printf 'abc\\ndef' | grep -c -E '^z'", "0"),
        prints("printf 'abc\\ndef' | grep -c -E '^z' | wc -c", "2"),
        exits("set -o pipefail; printf 'abc\\ndef' | grep -c z", 1),
        prints("printf 'abc\\ndef' | grep -i -v 'ABC'", "def"),
        prints("printf 'a/b\\n' | sed 's|a\\/b|x|'", "x"),
        prints("printf 'a/b\\n' | sed 's|a\\/b|x|' | wc -c", "2"),
    ]),
    ("a_redirected_grep_count_keeps_zero_bytes_when_status_is_one", &[
        prints("printf x | grep -c z > count; cat count | wc -c", "2"),
        prints("printf x | grep -c z > count; echo ${PIPESTATUS[1]}", "1"),
    ]),
    ("line_selections_honor_named_buffer_redirection", &[
        prints("printf 'a\\nb\\nc' | head -n 2 > buf; cat buf | wc -c", "4"),
        prints("printf 'a\\nb\\nc' | tail -n +2 > buf; cat buf", "b\nc"),
        prints("printf 'a\\nb\\nc' | tail -n 1 > buf; cat buf", "c"),
        prints("printf 'a\\nb' | { head -1 > buf; cat buf; }", "a"),
    ]),
    ("a_negated_pipeline_inverts_its_status", &[
        prints("if ! false; then echo neg; fi", "neg"),
        prints("if ! true; then echo no; else echo yes; fi", "yes"),
        prints("! false && echo reached", "reached"),
        exits("! true", 1),
        exits("! false", 0),
        prints("if [ ! -z x ]; then echo arg; fi", "arg"),
    ]),
    ("functions_participate_in_pipelines_in_both_directions", &[
        prints("f() { echo hi; }\nf | wc -c", "3"),
        prints("g() { cat; }\necho payload | g", "payload"),
        prints("g() { if [ -n \"$1\" ]; then cat; fi; }\necho payload | g yes", "payload"),
        prints("f() { echo one; echo two; }\nf | grep one", "one"),
        prints("f() { echo one; echo two; }\nf", "one\ntwo"),
        prints("f() { if [ $1 -gt 0 ]; then f $(($1 - 1)); else echo done; fi; }; f 12 | cat", "done"),
        prints("echo a\nq() { true; }\nq\necho b", "a\nb"),
    ]),
    ("a_piped_stream_is_consumed_once_by_the_statements_that_share_it", &[
        prints("g() { cat; cat; }\necho payload | g", "payload"),
        prints("echo payload | { cat; cat; }", "payload"),
        prints("g() { true; echo first; cat; }\necho payload | g", "first\npayload"),
        prints(r#"probe object --a 1 --b two | jq -r '.b' | cat"#, "two"),
        prints(r#"g() { cat | jq '.a'; cat | jq '.b'; }; probe object --a 1 --b 2 | g"#, "1"),
        prints("echo ignored | cat <<EOF\nbody\nEOF", "body"),
    ]),
    ("prefix_assignments_are_transient_and_applied_after_expansion", &[
        prints(r#"x=old; x=new echo "[$x]"; echo "after=[$x]""#, "[old]\nafter=[old]"),
        prints(r#"DEBUG=1 true; echo "[$DEBUG]""#, "[]"),
        prints(r#"x=kept; echo "[$x]""#, "[kept]"),
    ]),
    ("whole_number_comparisons_stay_exact_past_two_to_the_fifty_third", &[
        prints("echo $(( 9007199254740993 > 9007199254740992 )) $(( 9007199254740993 == 9007199254740992 ))", "1 0"),
    ]),
    ("whole_number_test_comparisons_stay_exact_past_two_to_the_fifty_third", &[
        prints("[ 9007199254740993 -eq 9007199254740992 ] && echo eq || echo ne", "ne"),
        prints("[[ 9007199254740993 -gt 9007199254740992 ]] && echo gt || echo le", "gt"),
        prints("[ 1.5 -lt 2 ] && echo lt; [ 2.0 -eq 2 ] && echo eq", "lt\neq"),
    ]),
    ("bracket_tests_report_status_for_less_equal_and_greater_operands", &[
        prints(
            "for n in 2 3 4; do [ $n -ne 3 ]; echo $?; [ $n -le 3 ]; echo $?; [ $n -gt 3 ]; echo $?; \
             [ $n -ge 3 ]; echo $?; [ $n -lt 3 ]; echo $?; [ $n -eq 3 ]; echo $?; done",
            NUMERIC_TEST_STATUSES,
        ),
        prints(
            "for n in 1.5 2.5 3.5; do [ $n -ne 2.5 ]; echo $?; [ $n -le 2.5 ]; echo $?; [ $n -gt 2.5 ]; echo $?; \
             [ $n -ge 2.5 ]; echo $?; [ $n -lt 2.5 ]; echo $?; [ $n -eq 2.5 ]; echo $?; done",
            NUMERIC_TEST_STATUSES,
        ),
        prints(
            "for n in a b c; do [ $n '<' b ]; echo $?; [ $n '>' b ]; echo $?; [ $n = b ]; echo $?; [ $n != b ]; echo $?; done",
            "0\n1\n1\n0\n1\n1\n0\n1\n1\n0\n1\n0",
        ),
    ]),
    ("bracket_tests_distinguish_missing_empty_and_nonempty_words", &[
        prints(r#"[ ]; echo $?; [ "" ]; echo $?; [ x ]; echo $?; [ ! x ]; echo $?"#, "1\n1\n0\n1"),
    ]),
    ("shift_consumes_positional_parameters", &[
        prints(r#"f() { shift; echo "$1"; }; f a b"#, "b"),
        prints(r#"f() { shift 2; echo "$1 $#"; }; f a b c"#, "c 1"),
        prints(r#"f() { shift 5; echo $?; }; f a"#, "1"),
        prints(r#"f() { while [ $# -gt 0 ]; do echo $1; shift; done; }; f a b c"#, "a\nb\nc"),
    ]),
    ("quoted_all_positional_splits_one_word_per_parameter", &[
        prints(r#"f() { for a in "$@"; do echo "[$a]"; done; }; f "one two" three"#, "[one two]\n[three]"),
        prints(r#"f() { count() { echo $#; }; count "$@"; }; f a b c"#, "3"),
        prints(r#"f() { count() { echo $#; }; count "$@"; }; f"#, "0"),
        prints(r#"f() { echo "[$*]"; }; f a b"#, "[a b]"),
        prints(r#"f() { count() { echo $#; }; count "$*"; }; f a b"#, "1"),
    ]),
    ("a_capture_drops_a_null_result_the_way_the_output_path_does", &[
        prints(r#"x=$(true; echo a); echo "[$x]""#, "[a]"),
        prints(r#"x=$(echo a; true); echo "[$x]""#, "[a]"),
        prints(r#"x=$(echo hi | grep zz; echo a); echo "[$x]""#, "[a]"),
        prints(r#"x=$(echo a; echo b); echo "[$x]""#, "[a\nb]"),
        prints("x=$(echo a; false); echo $?", "1"),
    ]),
    ("substitution_buffer_writes_survive_capture", &[
        prints("printf before > existing; ignored=$(printf after > existing; printf created > fresh; printf appended >> existing); cat existing; printf ':'; cat fresh", "afterappended:created"),
    ]),
    ("substitution_status_is_visible_to_later_argument_expansions", &[
        prints(r#"true; echo "$(false)" "$?""#, " 1"),
        prints(r#"f() { return 3; }; true; echo "$(f)" "$?""#, " 3"),
    ]),
    ("substitution_status_is_visible_to_later_conditional_operands", &[
        prints(r#"cmd() { false; }; true; if [[ -n "$(cmd)" || $? -eq 1 ]]; then echo selected; else echo missed; fi"#, "selected"),
    ]),
    ("a_literal_assignment_preserves_the_last_substitution_status", &[
        prints("a=$(false) b=literal; echo $?", "1"),
    ]),
    ("an_assignment_condition_uses_the_last_substitution_status", &[
        prints("if a=$(false) b=literal; then echo success; else echo failure; fi", "failure"),
    ]),
    ("a_bare_failed_substitution_exits_with_its_status", &[
        prints("$(false); echo $?", "1"),
        prints("$(true); echo $?", "0"),
    ]),
    ("a_bare_failed_substitution_condition_takes_the_failure_branch", &[
        prints("if $(false); then echo success; else echo failure; fi", "failure"),
    ]),
    ("a_bare_substitution_status_belongs_to_its_own_command", &[
        prints("x=$(false); $(true); echo $?", "0"),
    ]),
    ("an_interpolated_substitution_still_reports_its_status", &[
        prints("x=a$(false); echo $?", "1"),
        prints("x=$(false); echo $?", "1"),
        prints("x=a$(true); echo $?", "0"),
    ]),
    ("local_shadows_a_global_with_bash_dynamic_scoping", &[
        prints("x=global\ninner() { echo $x; }\nouter() { local x=shadowed; inner; }\nouter\necho $x", "shadowed\nglobal"),
    ]),
    ("recursion_works_within_the_depth_cap", &[
        prints("countdown() {\n  if [ $1 -le 0 ]; then return 0; fi\n  echo $1\n  countdown $(( $1 - 1 ))\n}\ncountdown 3", "3\n2\n1"),
        prints("down() {\n  if [ $1 -gt 0 ]; then echo $(down $(( $1 - 1 ))); else echo \"${label:-bottom}\"; fi\n}\ndown 8", "bottom"),
    ]),
    ("arithmetic_expansion_covers_the_documented_operators", &[
        prints("echo $(( 1 + 2 * 3 ))", "7"),
        prints("echo $(( (1 + 2) * 3 ))", "9"),
        prints("echo $(( 7 / 2 ))", "3"),
        prints("echo $(( 7 % 2 ))", "1"),
        prints("echo $(( 7.0 / 2 ))", "3.5"),
        prints("echo $((1.5-1)) $((1.5*3)) $((5.5%2)) $((-1.5))", "0.5 4.5 1.5 -1.5"),
        prints("echo $(( 2 < 3 ))", "1"),
        prints("echo $(( 2 >= 3 ))", "0"),
        prints("echo $(( 1 == 1 ))", "1"),
        prints("echo $(( 1 != 1 ))", "0"),
        prints("echo $(( 1 && 0 ))", "0"),
        prints("echo $(( 1 || 0 ))", "1"),
        prints("n=5; echo $(( n * 2 ))", "10"),
        prints("n=5; echo $(( $n - 1 ))", "4"),
    ]),
    ("echo_decodes_control_and_hex_escapes", &[
        prints(r"echo -e '\a\b\e\f\v\r'", "\x07\x08\x1b\x0c\x0b\r"),
        prints(r"echo -e '\x4\x41'", "\x04A"),
    ]),
    ("a_capture_honors_the_newline_a_command_suppressed", &[
        prints(r#"v=$(printf '%s' a; printf '%s' b); echo "$v""#, "ab"),
        prints(r#"v=$(echo -n a; echo -n b); echo "$v""#, "ab"),
        prints(r#"v=$(echo a; echo b); echo "$v" | wc -l"#, "2"),
        prints(r#"v=$(printf '%s' a; echo b); echo "$v""#, "ab"),
        prints(r#"v=$(echo a; printf '%s' b); echo "$v" | wc -l"#, "2"),
    ]),
    ("pipelines_deliver_structured_values", &[
        prints(r#"probe object --a 1 | jq .a"#, "1"),
        prints("echo 'a\nb\na' | sort | uniq | wc -l", "2"),
        prints("probe fetch | jq -r .bodyText | grep alpha | wc -l", "2"),
    ]),
    ("an_assignment_only_redirect_truncates_its_buffer", &[
        prints("printf old > buf; x=value > buf; cat buf", ""),
    ]),
    ("text_commands_print_what_they_select", &[
        prints("grep -i X <<EOF\nxxxxxxxx\nabc\nEOF", "xxxxxxxx"),
        prints("echo -ne '12345678\\nabcdefgh\\n' | tail -n 1", "abcdefgh"),
        prints("echo İ | sed s/i/y/i", "İ"),
        prints("echo -ne 'abc\\nabc\\nabc\\nmatch\\n' | grep -B2 match", "abc\nabc\nmatch"),
        prints("echo a | cat; echo b | cat", "a\nb"),
        prints("big=old; echo \"$(big=x other=new; echo ok)\"", "ok"),
    ]),
    ("a_strip_or_replace_can_take_its_pattern_from_its_own_source", &[
        prints("a=(xx); echo \"[${a[*]#${a[*]}}][${a[*]%${a[*]}}]\"", "[][]"),
        prints("a=(xx); echo \"[${a[*]/${a[*]}/y}][${a[*]//${a[*]}/y}]\"", "[y][y]"),
    ]),
    ("named_buffers_append_exact_bytes_and_start_over_on_replacement", &[
        prints("printf a > buf; printf b >> buf; cat buf", "ab"),
        prints("echo a > buf; printf b >> buf; cat buf | wc -c", "3"),
        prints("echo old > buf; printf x > buf; cat buf", "x"),
        prints("printf '/w==' | base64 -d > buf; cat buf | base64", "/w=="),
        prints("printf '/w==' | base64 -d > first; cat first > second; cat second | base64", "/w=="),
        prints("printf '/w==' | base64 -d | cat > buf; cat buf | base64", "/w=="),
    ]),
    ("compound_redirects_keep_terminators_and_binary_bytes_exact", &[
        prints("{ printf a; printf b; } > buf; cat buf | wc -c", "2"),
        prints("printf '/w==' | base64 -d > src; { cat src; } > buf; cat buf | base64", "/w=="),
    ]),
    ("substitution_trims_only_trailing_line_feeds_and_splits_on_default_ifs", &[
        prints("v=$(printf 'x\\n\\n'); printf '%s' \"$v\"", "x"),
        prints("count() { echo $#; }; count $(printf 'a b')", "2"),
        prints("count() { echo $#; }; count $(printf 'a\\nb')", "2"),
    ]),
    ("exit_sets_the_script_status_and_wraps_like_bash", &[
        exits("exit 0", 0),
        exits("exit 7", 7),
        exits("exit 300", 44),
        ends("echo a; exit 1; echo b", "a", 1),
    ]),
    ("help_interception_requires_help_to_be_the_only_argument", &[
        prints(r#"x="--help"; if [ "$x" = --help ]; then echo matched; else echo no; fi"#, "matched"),
        prints("echo try --help", "try --help"),
        prints(r#"printf 'one\ntwo' | xargs -I {} echo {} --help"#, "one --help\ntwo --help"),
    ]),
    ("help_interception_decides_on_the_unexpanded_word_not_the_expanded_string", &[
        prints(r#"x=--help; echo "$x""#, "--help"),
        prints(r#"pat=--help; grep "$pat""#, "grep: option not yet supported: --help (supported: -v -i -c -n -E -F -e PATTERN -o -q -l -m N -A N -B N -C N)"),
        prints(r#"printf 'a\n--help\n' | xargs echo"#, "a\n--help"),
        prints(r#"f() { "$@" --help; }; f grep -v"#, "grep: option not yet supported: --help (supported: -v -i -c -n -E -F -e PATTERN -o -q -l -m N -A N -B N -C N)"),
    ]),
    ("capability_outcomes_map_onto_their_documented_exit_codes", &[
        exits("probe upper --text a", 0),
        exits("probe broken", 1),
        exits("probe denied", 126),
        exits("probe ungranted", 127),
        exits("definitelynotacommand", 127),
    ]),
    ("a_function_shadows_a_builtin_only_when_declared_first", &[
        prints("echo hi", "hi"),
        prints("echo() { true; }\necho hi", ""),
    ]),
    ("globbing_is_dropped_and_stays_literal", &[
        ends("echo *", "*", 0),
        prints("echo a?b", "a?b"),
        prints("echo [abc]", "[abc]"),
    ]),
    ("tilde_expansion_is_dropped_and_stays_literal", &[
        prints("echo ~", "~"),
        prints("echo ~/x", "~/x"),
    ]),
    ("case_runs_the_first_matching_clause_and_only_that_one", &[
        prints("for name in ready failed other; do\ncase $name in\nready) echo go ;;\nfailed|broken) echo stop ;;\n*) echo unknown ;;\nesac\ndone", "go\nstop\nunknown"),
        prints("case broken in\n ready) echo a ;;\n failed|broken) echo b ;;\n *) echo c ;;\nesac", "b"),
    ]),
    ("case_matches_the_expanded_subject_and_reports_success_when_nothing_matches", &[
        prints("x=ready\ncase \"$x\" in ready) echo yes ;; esac", "yes"),
        ends("case nothing in ready) echo yes ;; esac", "", 0),
    ]),
    ("an_escaped_case_pattern_matches_one_literal_character_like_bash", &[
        ends("case hello in \\*) echo caught ;; esac", "", 0),
        prints("case '*' in \\*) echo star ;; esac", "star"),
        prints("case 'a*b' in a\\*b) echo mid ;; esac", "mid"),
        prints("case '?' in \\?) echo mark ;; esac", "mark"),
    ]),
    ("case_composes_with_the_control_flow_around_it", &[
        prints("for n in 1 2 3; do case $n in 2) break ;; *) echo $n ;; esac; done", "1"),
        prints("f() { case $1 in a) return 0 ;; *) return 1 ;; esac; }\nf a && echo matched", "matched"),
    ]),
    ("a_case_pattern_assembled_at_run_time_matches_a_glob", &[
        prints("p='*.json'\ncase report.json in $p) echo matched ;; esac", "matched"),
        prints("p=ready\ncase ready in $p) echo matched ;; esac", "matched"),
    ]),
    ("a_captured_object_reaches_jq_through_an_echo_pipe", &[
        prints(r#"r=$(probe object --a 1 --b 2); echo "$r" | jq '.a + .b'"#, "3"),
    ]),
    ("a_here_document_interpolates_unless_its_delimiter_is_quoted", &[
        prints("id=7\ncat <<EOF\nid=$id\nEOF", "id=7"),
        prints("id=7\ncat <<'EOF'\nid=$id\nEOF", "id=$id"),
        prints("cat <<EOF\nvalue=$(echo inner)\nEOF", "value=inner"),
    ]),
    ("a_here_document_replaces_what_a_pipe_would_have_supplied", &[
        prints("echo piped | cat <<EOF\nredirected\nEOF", "redirected"),
        prints("cat <<EOF | wc -l\na\nb\nEOF", "2"),
    ]),
    ("here_documents_on_one_line_fill_in_header_order", &[
        prints("cat <<A; cat <<B\na\nA\nb\nB", "a\nb"),
    ]),
    ("a_header_line_continues_into_a_pipe_and_an_and_list", &[
        prints("cat <<E | wc -l && echo ok\na\nb\nE", "2\nok"),
    ]),
    ("while_read_walks_every_line_and_then_stops", &[
        prints(r#"probe fetch | jq -r .bodyText | while read line; do echo "[$line]"; done"#, "[alpha]\n[beta]\n[alpha]"),
        prints("count=0\nprobe fetch | jq -r .bodyText | while read line; do count=$(( count + 1 )); done\necho $count", "3"),
    ]),
    ("read_reports_end_of_input_as_a_status_not_a_diagnostic", &[
        ends("echo one | while read line; do echo $line; done", "one", 0),
        exits("printf '' | read x", 1),
    ]),
    ("read_binds_several_names_by_splitting_on_whitespace", &[
        prints(r#"echo "alpha beta gamma delta" | { read -r first second rest; echo "1=$first 2=$second rest=$rest"; }"#, "1=alpha 2=beta rest=gamma delta"),
        prints(r#"echo "only" | { read -r a b; echo "[$a][$b]"; }"#, "[only][]"),
    ]),
    ("a_piped_read_is_its_own_one_shot_source", &[
        prints("echo hello | read x\necho $x", "hello"),
    ]),
    ("pipefail_reports_the_rightmost_stage_that_failed", &[
        exits("nosuchcmd | jq .", 0),
        exits("set -o pipefail\nnosuchcmd | jq .", 127),
        exits("set -o pipefail\necho hi | jq .", 2),
        exits("set -o pipefail\nset +o pipefail\nnosuchcmd | jq .", 0),
    ]),
    ("double_brackets_add_the_connectives_single_ones_lack", &[
        prints("[[ -n a && -n b ]] && echo both", "both"),
        prints("[[ -z a || -n b ]] && echo either", "either"),
        prints("[[ ! ( -n a && -z b ) ]] && echo grouped", "grouped"),
        prints("x=5\n[[ $x -gt 1 && $x -lt 10 ]] && echo between", "between"),
        prints("[[ -n \"$missing\" && $missing -eq 1 ]] || echo skipped", "skipped"),
        prints("if [[ -n x ]]; then echo yes; fi", "yes"),
        prints("i=0\nwhile [[ $i -lt 2 ]]; do echo $i; i=$(( i + 1 )); done", "0\n1"),
    ]),
    ("an_unquoted_expansion_inside_double_brackets_is_one_word", &[
        prints("v=\"one two\"\n[[ -n $v ]] && echo held", "held"),
    ]),
    ("a_function_shadows_nl_until_command_skips_it", &[
        prints("nl() { echo mine; }; nl notes.txt; echo hi | command nl", "mine\n     1\thi"),
    ]),
    ("a_compound_command_can_be_a_pipeline_stage", &[
        prints(r#"probe object --a 1 | while [ -n "$(cat | jq -r .a)" ]; do echo saw; break; done"#, "saw"),
        prints("probe object --a 1 | if [ $(cat | jq -r .a) -eq 1 ]; then echo yes; else echo no; fi", "yes"),
        prints("probe object --a 1 --b 2 | case $(cat | jq -r .a) in 1) echo one ;; *) echo other ;; esac", "one"),
    ]),
    ("a_piped_compound_stage_keeps_the_variables_it_assigns", &[
        prints("total=0\nprobe object --a 7 | while [ $total -eq 0 ]; do total=$(cat | jq -r .a); done\necho $total", "7"),
    ]),
    ("a_compound_stage_feeding_a_pipe_collects_everything_it_emitted", &[
        prints("{ echo a; echo b; } | wc -l", "2"),
        prints("for x in 1 2 3; do echo $x; done | wc -l", "3"),
        prints("{ echo a; echo b; } > buf\ncat buf | wc -l", "2"),
    ]),
    ("default_and_alternate_expansions_follow_bash_including_the_colon", &[
        prints("echo ${missing:-fallback}", "fallback"),
        prints("x=set\necho ${x:-fallback}", "set"),
        prints("x=\necho ${x:-fallback}", "fallback"),
        prints("x=\necho \"[${x-fallback}]\"", "[]"),
        prints("x=set\necho ${x:+present}", "present"),
        prints("echo \"[${missing:+present}]\"", "[]"),
        prints("y=inner\necho ${x:-$y}", "inner"),
    ]),
    ("length_counts_what_the_value_actually_is", &[
        prints("x=hello\necho ${#x}", "5"),
        prints("echo ${#missing}", "0"),
        prints("x=héllo\necho ${#x}", "5"),
    ]),
    ("prefix_suffix_and_replacement_operate_on_literal_text", &[
        prints("p=owner/repo\necho ${p#owner/}", "repo"),
        prints("p=owner/repo\necho ${p%/repo}", "owner"),
        prints("p=owner/repo\necho ${p#nope}", "owner/repo"),
        prints("p=owner/repo\necho ${p##owner/}", "repo"),
        prints("p=owner/repo\necho ${p%%/repo}", "owner"),
        prints("p=a-b-c\necho ${p/-/+}", "a+b-c"),
        prints("p=a-b-c\necho ${p//-/+}", "a+b+c"),
        prints("p=a-b\necho ${p//-}", "ab"),
    ]),
    ("a_redirected_stderr_leaves_the_combined_output", &[
        ends("nosuchcmd 2>/dev/null\necho done", "done", 0),
        exits("nosuchcmd 2>/dev/null", 127),
    ]),
    ("the_next_command_sees_the_groups_error_log", &[
        ends("{ echo warning >&2; cat log > snapshot; } 2>log; cat snapshot; echo ---; cat log", "warning\n---\nwarning", 0),
        ends("echo old > log; { echo warning >&2; cat < log > snapshot; } 2>>log; cat snapshot", "old\nwarning", 0),
        ends("{ echo warning >&2; echo done >> log; } 2>>log; cat log", "warning\ndone", 0),
        ends("{ echo warning >&2; echo done > log; } 2>log; cat log", "done", 0),
    ]),
    ("a_loop_at_the_end_of_a_pipeline_sees_its_error_log_between_commands", &[
        ends(r"{ printf 'x\n' | while read x; do echo bad >&2; cat log > snapshot; done; } 2>log; cat snapshot; echo ---; cat log", "bad\n---\nbad", 0),
        ends(r"{ printf 'x\n' | while read x; do echo bad >&2; echo done > log; done; } 2>log; cat log", "done", 0),
        ends(r#"echo old > log; f() { printf 'x\ny\n' | while read x; do echo "$x" >&2; cat log; echo ---; done; }; f 2>>log; cat log"#, "old\nx\n---\nold\nx\ny\n---\nold\nx\ny", 0),
        ends(r"printf 'x\n' | while read x; do echo bad >&2; cat log > snapshot; done 2>log; cat snapshot; echo ---; cat log", "bad\n---\nbad", 0),
    ]),
    ("two_to_one_leaves_a_quiet_command_s_value_and_its_type_alone", &[
        prints("echo hi 2>&1", "hi"),
        prints("probe object --a 1 2>&1 | jq -r .a", "1"),
    ]),
    ("two_to_one_carries_diagnostics_written_before_an_exit_or_return", &[
        ends(r#"f() { echo "fatal: bad" >&2; exit 1; }; f 2>&1 | grep -c fatal"#, "1", 0),
        prints(r#"g() { { echo "warn: x" >&2; return 2; } 2>&1 | grep -c warn; }; g"#, "1"),
        prints("f() { echo w >&2; return 1; }\nf > out 2>&1\ncat out", "w"),
    ]),
    ("a_text_builtin_that_selected_nothing_emits_nothing", &[
        prints("echo start; echo a | grep zzz; echo end", "start\nend"),
        prints("echo start; echo a | grep zzz | wc -l; echo end", "start\n0\nend"),
    ]),
    ("cut_selects_ranges_characters_and_undelimited_pipe_lines", &[
        prints("printf 'a,b\\nc,d' | cut -d , -f 1", "a\nc"),
        prints("printf 'a:b:c:d' | cut -d : -f 1,3", "a:c"),
        prints("printf 'a:b:c:d' | cut -d : -f 2-3", "b:c"),
        prints("printf 'a:b:c:d' | cut -d : -f 3-", "c:d"),
        prints("printf 'a:b:c:d' | cut -d : -f -2", "a:b"),
        prints("printf abcdef | cut -c 1-3", "abc"),
        prints("printf plain | cut -d : -f 2", "plain"),
    ]),
    ("uniq_selects_duplicate_and_unique_pipe_lines", &[
        prints("printf 'a\\na\\nb' | uniq -c", "2 a\n1 b"),
        prints("printf 'a\\na\\nb' | uniq -d", "a"),
        prints("printf 'a\\na\\nb' | uniq -u", "b"),
    ]),
    ("uniq_collapses_only_adjacent_duplicates", &[
        prints("printf 'a\\nb\\na\\na' | uniq", "a\nb\na"),
        prints("printf 'a\\nb\\na\\na' | uniq -d", "a"),
        prints("printf 'a\\nb\\na\\na' | uniq -u", "a\nb"),
    ]),
    ("a_builtin_writes_its_lines_and_xargs_reads_text_not_json", &[
        prints("printf 'b\\na\\n' | sort | { read first; echo $first; }", "a"),
        prints(r#"echo '["a","b"]' | xargs echo"#, "[a,b]"),
    ]),
    ("a_provider_that_writes_nothing_leaves_its_stage_empty", &[
        prints("probe null | wc -c", "0"),
        prints("probe null | wc -l", "0"),
    ]),
    ("exit_in_a_non_final_stage_ends_only_that_stage", &[
        prints("{ echo first; exit 7; } | cat; echo ${PIPESTATUS[@]}", "first\n7 0"),
    ]),
    ("non_final_return_and_break_do_not_escape_to_the_parent", &[
        prints("f() { return 7; }; f | cat; echo after ${PIPESTATUS[@]}", "after 7 0"),
        prints("for n in 1 2; do { break; } | cat; echo $n; done", "dekopon-shell: break: only meaningful in a for, while or until loop\n1\ndekopon-shell: break: only meaningful in a for, while or until loop\n2"),
    ]),
    ("redirected_xargs_routes_each_item_to_the_resolved_sink", &[
        prints("printf 'a\\n' | xargs echo > /dev/null; echo after", "after"),
        prints("printf 'a\\nb\\n' | xargs echo > buf; cat buf", "a\nb"),
        prints("printf 'a\\nb\\n' | xargs echo 1>&2 | cat; echo after", "a\nb\nafter"),
    ]),
    ("xargs_function_outputs_obey_its_redirect", &[
        prints("f() { echo leaked; }; printf 'a\\n' | xargs f > /dev/null; echo after", "after"),
        prints("f() { echo kept; }; printf 'a\\n' | xargs f > buf; cat buf", "kept"),
    ]),
    ("xargs_streaming_builtin_outputs_obey_its_redirect", &[
        prints("printf '1\\n' | xargs -I '{}' jq -n '{}' > /dev/null; echo after", "after"),
        prints("printf '1\\n2\\n' | xargs -I '{}' jq -n '{}' > buf; cat buf", "1\n2"),
    ]),
    ("unquoted_defaults_split_whitespace_and_quoted_defaults_preserve_it", &[
        prints(r#"f() { echo $#; for word in "$@"; do echo "<$word>"; done; }; f ${x:-  a  b  }"#, "2\n<a>\n<b>"),
        prints(r#"printf '<%s>' "${x:-  a  b  }""#, "<  a  b  >"),
    ]),
    ("assigning_ifs_configures_field_splitting", &[
        prints(r#"IFS=,; v=' a,b  c '; f() { echo $#; for word in "$@"; do echo "<$word>"; done; }; f $v"#, "2\n< a>\n<b  c >"),
    ]),
    ("assignments_and_case_keep_expansion_whitespace", &[
        prints(r#"v='  a  b  '; copy=pre${v}post; printf '<%s>' "$copy"; case $v in '  a  b  ') echo subject;; esac; case '  a  b  ' in $v) echo pattern;; esac"#, "<pre  a  b  post>subject\npattern"),
    ]),
    ("split_boundaries_survive_adjacent_word_parts", &[
        prints(r#"v=' a '; f() { echo $#; for word in "$@"; do echo "<$word>"; done; }; f pre${v}post; f ${v}${v}; f ${v}""; f ""${v}"#, "3\n<pre>\n<a>\n<post>\n2\n<a>\n<a>\n2\n<a>\n<>\n2\n<>\n<a>"),
    ]),
    ("selected_modifier_words_preserve_their_quote_protection_and_assign_once", &[
        prints(r#"f() { echo $#; for word in "$@"; do echo "<$word>"; done; }; f ${x:-" a b "}; f ${x:-a\ b}; f ${x:=' a b '}; f ${x:+" c d "}; echo "[$x]"; f ${missing:-${also_missing:-" n o "}}; produce() { echo evaluated >&2; printf ' e f '; }; f ${y:=$(produce)}; echo "[$y]""#, "1\n< a b >\n1\n<a b>\n2\n<a>\n<b>\n1\n< c d >\n[ a b ]\n1\n< n o >\nevaluated\n2\n<e>\n<f>\n[ e f ]"),
    ]),
    ("quoted_modifier_words_preserve_substitution_newlines", &[
        prints(r#"echo "${x:-pre$(printf 'a\nb')post}""#, "prea\nbpost"),
    ]),
    ("literal_local_assignments_keep_values_while_expanded_command_names_split", &[
        prints(r#"v='a  b'; f() { local x=$v; echo "<$x>"; }; f; g() { cmd=local; $cmd x=$v; echo "<$x>"; }; g"#, "<a  b>\n<a>"),
    ]),
    ("here_document_selected_words_preserve_substitution_newlines", &[
        prints("cat <<EOF\n${missing:-pre$(printf 'a\\nb')post}\nEOF", "prea\nbpost"),
    ]),
    ("replacement_text_preserves_nested_default_substitution_newlines", &[
        prints(r#"v=z; x=${v/z/${missing:-pre$(printf 'a\nb')post}}; printf '<%s>' "$x""#, "<prea\nbpost>"),
    ]),
    ("indexed_array_iteration_preserves_spaces_and_empty_entries", &[
        prints(r#"a=("first result" old); a+=(""); a[1]=new; for v in "${a[@]}"; do echo "[$v]"; done"#, "[first result]\n[new]\n[]"),
    ]),
];

#[test]
fn simple_scripts_end_as_their_rows_say() {
    let mut failures = Vec::new();
    for (group, rows) in SIMPLE_SCRIPTS {
        for (script, wanted) in *rows {
            let came = match std::panic::catch_unwind(|| run(script)) {
                Ok(outcome) => {
                    let ended = outcome.exit_code.get();
                    let met = match wanted {
                        Wanted::Output(output) => *output == outcome.output,
                        Wanted::Code(code) => *code == ended,
                        Wanted::Both { output, code } => {
                            *output == outcome.output && *code == ended
                        }
                    };
                    if met {
                        continue;
                    }
                    format!("output {:?}, code {ended}", outcome.output)
                }
                Err(panic) => {
                    let message = panic
                        .downcast_ref::<String>()
                        .map(String::as_str)
                        .or_else(|| panic.downcast_ref::<&str>().copied());
                    format!("a panic: {}", message.unwrap_or("no message"))
                }
            };
            failures.push(format!(
                "{group}\n  script: {script:?}\n  wanted: {wanted:?}\n  came: {came}"
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} rows failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn converted_builtin_argv_keeps_clusters_values_and_refusals_local() {
    for (script, expected) in [
        ("printf 'aa\\nbb\\n' | grep -inv bb", "1:aa"),
        ("printf 'aa\\nbb\\n' | grep -i -n -v bb", "1:aa"),
        ("printf 'aa\\nbb\\n' | grep -i -i -n -v bb", "1:aa"),
        ("printf 'a\\nb\\n' | wc -lwc", "2 2 4"),
        ("printf '2\\n1\\n1\\n' | sort -rnu", "2\n1"),
        ("printf '2\\n1\\n1\\n' | sort -r -n -u", "2\n1"),
        ("printf 'a:b\\n' | cut -d: -f1", "a"),
        ("printf 'a:b\\n' | cut -c1-1", "a"),
        ("printf 'a\\nb\\nc\\n' | head -n2", "a\nb"),
        ("printf 'a\\nb\\nc\\n' | head --lines=2", "a\nb"),
        ("printf 'a\\nb\\nc\\n' | head --lines 2", "a\nb"),
        ("printf 'a\\nb\\nc\\n' | head -2", "a\nb"),
        ("printf 'a\\nb\\nc\\n' | head -n1 -n2", "a\nb"),
        ("printf 'a\\nb\\nc\\n' | tail -2", "b\nc"),
        ("printf '{\"a\":1}' | jq -rc .a", "1"),
        ("printf '{\"a\":1}' | jq -r -c .a", "1"),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
    for script in [
        "head -n 3 -5",
        "tail +5",
        "head -n +5",
        "cut -f 1 -c 1",
        "uniq -d -u",
        "xargs -n +1 echo",
        "grep -w a",
        "grep -E -F a",
        "tail -c 1 -n 1",
        "cat -n -b",
        "head -n",
        "jq --argjson s 1 .",
    ] {
        assert_eq!(code(script), 2, "{script}");
    }
    let wc = run("printf a | wc -l /tmp/x");
    assert_eq!(wc.exit_code.get(), 1, "{wc:?}");
    assert!(
        wc.output.contains(
            "wc: /tmp/x: no such buffer, nor a readable workspace file: this agent has no `fs.read`"
        ),
        "{wc:?}"
    );
    assert_eq!(output("printf 'a\\nb\\n' | grep -- -"), "");
    assert_eq!(output("echo -x | grep -- -x"), "-x");
    let result = run("grep --bogus; echo after");
    assert_eq!(
        result.output,
        "grep: option not yet supported: --bogus (supported: -v -i -c -n -E -F -e PATTERN -o -q -l -m N -A N -B N -C N)\nafter"
    );
    assert_eq!(result.exit_code.get(), 0);
    let result = run("printf 'unread\\n' | { grep --bogus; cat; }");
    assert_eq!(
        result.output,
        "unread\ngrep: option not yet supported: --bogus (supported: -v -i -c -n -E -F -e PATTERN -o -q -l -m N -A N -B N -C N)"
    );
    let result = run("head -n 3 --help; echo after");
    assert!(result.output.contains("--help"), "{result:?}");
    assert!(result.output.ends_with("after"), "{result:?}");
    assert_eq!(code("head -n 3 --help"), 2);
}

#[test]
fn head_twenty_and_tail_long_line_options_select_the_requested_counts() {
    let lines = (1..=25).map(|n| format!("line {n}")).collect::<Vec<_>>();
    let input = format!("printf '{}\\n'", lines.join("\\n"));
    let first_twenty = lines[..20].join("\n");
    for flag in ["-20", "-n 20", "--lines 20", "--lines=20"] {
        let script = format!("{input} | head {flag}");
        let result = run(&script);
        assert_eq!(result.exit_code.get(), 0, "{script}: {result:?}");
        assert_eq!(result.output, first_twenty, "{script}");
    }
    let last_two = lines[23..].join("\n");
    for flag in ["-2", "-n 2", "--lines 2", "--lines=2"] {
        let script = format!("{input} | tail {flag}");
        let result = run(&script);
        assert_eq!(result.exit_code.get(), 0, "{script}: {result:?}");
        assert_eq!(result.output, last_two, "{script}");
    }
}

#[test]
fn an_append_reads_the_variable_after_its_word_is_expanded() {
    for (script, expected) in [
        ("unset x; x+=${x:=a}; echo \"$x\"", "aa"),
        (
            "f() { echo \"$x\"; }; x=; x+=${x:=a} f; echo \"$x\"",
            "aa\na",
        ),
        (
            "f() { echo \"$x\"; }; unset x; x+=${x:=a} f; echo \"$x\"",
            "a\na",
        ),
        (
            "g() { echo \"<$x>\"; }; f() { local x; x+=${x:=a} g; }; f",
            "<aa>",
        ),
        (
            "g() { echo \"<$x>\"; }; f() { local x; x+=p${x:=a}q g; }; f",
            "<apaq>",
        ),
        (
            "g() { echo \"<$x>\"; }; f() { local x=1; unset x; x+=${x:=a} g; }; f",
            "<aa>",
        ),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn a_previous_output_is_visible_as_prev_and_absent_otherwise() {
    let script = r#"if [ -z "$PREV" ]; then echo none; exit 1; fi; [ "$PREV" != "green" ]"#;
    let interpreter = Interpreter::new(Limits::default(), shell_threads());
    let fixture = Fixture::default();

    let baseline = interpreter.run(script, &fixture);
    assert_eq!(
        (baseline.output.as_str(), baseline.exit_code),
        ("none", ExitCode::FAILURE)
    );
    assert_eq!(
        interpreter
            .run_probe(script, dekopon_shell::ProbeRun::Tick("green"), &fixture)
            .exit_code,
        ExitCode::FAILURE
    );
    assert_eq!(
        interpreter
            .run_probe(script, dekopon_shell::ProbeRun::Tick("red"), &fixture)
            .exit_code,
        ExitCode::SUCCESS
    );
}

#[test]
fn break_and_continue_respect_nesting_levels() {
    assert_eq!(
        output("for x in 1 2 3; do if [ $x -eq 2 ]; then continue; fi; echo $x; done"),
        "1\n3"
    );
    assert_eq!(
        output("for x in 1 2 3; do if [ $x -eq 2 ]; then break; fi; echo $x; done"),
        "1"
    );
    assert_eq!(
        output(
            "for a in 1 2; do for b in 1 2; do echo $a$b; if [ $b -eq 1 ]; then break 2; fi; done; echo inner-done; done\necho after"
        ),
        "11\nafter"
    );
    assert_eq!(
        output(
            "for a in 1 2; do for b in 1 2; do echo $a$b; continue 2; done; echo unreachable; done"
        ),
        "11\n21"
    );
    let continued = output("for i in 1; do nosuchcmd || continue; done; echo $?");
    assert_eq!(continued.lines().last(), Some("0"), "{continued}");
    let read_loop = run(
        "set -e\nprintf 'a\\n' | while true; do read -r l || break; echo \"$l\"; done\necho done",
    );
    assert_eq!(
        (read_loop.exit_code, read_loop.output.as_str()),
        (ExitCode::SUCCESS, "a\ndone")
    );
    assert_eq!(code("nosuchcmd\ncase x in x) ;; esac"), 0);
    assert_eq!(code("false; case x in x) exit $?;; esac"), 1);
    assert_eq!(output("while break 2; do :; done; echo after"), "after");
    assert_eq!(
        output("for a in 1; do for b in 1; do break 3; done; done; echo after"),
        "after"
    );
    let outside = run("echo a; break; echo b");
    assert_eq!(outside.exit_code, ExitCode::SUCCESS);
    assert!(outside.output.ends_with("\nb"), "{outside:?}");
    let outside = run("set -e\ncontinue\necho after");
    assert_eq!(outside.exit_code, ExitCode::SUCCESS);
    assert!(outside.output.ends_with("\nafter"), "{outside:?}");
}

#[test]
fn binary_base64_passes_through_cat_but_not_text_boundaries() {
    assert_eq!(output("printf /w== | base64 -d | cat"), "�");
    assert_eq!(output("printf /w== | base64 -d"), "�");
    assert_eq!(output("printf 'aGVs\nbG8=' | base64 -d"), "hello");
    assert_eq!(output("base64 hi"), "aGk=");
    assert_eq!(output("printf 'eHjDqQ==' | base64 -d"), "xxé");
    assert_eq!(output("printf '/2HDqQ==' | base64 -d"), "�aé");
    assert_eq!(output("printf '/2HDqQ==' | base64 --decode | cat"), "�aé");
    assert_eq!(output("printf '/2HDqQ==' | base64 -d | head -1"), "�aé");
    assert_eq!(code("base64 -d !!!!"), 1);
    assert_eq!(code("base64 -w 0 hi"), 2);
    let resumed = run("v=$(base64 -d /w==); echo after");
    assert_eq!(resumed.exit_code, ExitCode::SUCCESS, "{resumed:?}");
    assert_eq!(
        resumed.output,
        "standard input is not valid UTF-8 text\nafter"
    );
    let captured = run("v=$(printf /w== | base64 -d); echo $? reached");
    assert_eq!(captured.exit_code, ExitCode::SUCCESS, "{captured:?}");
    assert_eq!(
        captured.output,
        "standard input is not valid UTF-8 text\n1 reached"
    );
    let provider = run("printf /w== | base64 -d | probe upper -");
    assert_ne!(provider.exit_code, ExitCode::SUCCESS, "{provider:?}");
    assert!(provider.output.contains("not valid UTF-8"), "{provider:?}");
    assert_eq!(output("printf /w== | base64 -d | base64"), "/w==");
}

#[test]
fn a_pattern_replacement_matches_bash() {
    for (script, expected) in [
        ("s=xxxx; t=${s//x/ab}; echo \"$t\"", "abababab"),
        ("s=a-b-c; t=${s/-/+}; echo \"$t\"", "a+b-c"),
        ("s=abcabc; t=${s//abc}; echo \"[$t]\"", "[]"),
        ("s=abcabc; t=${s//bc/}; echo \"$t\"", "aa"),
        ("s=a-b; echo \"${s//-/$s}$s\"", "aa-bba-b"),
    ] {
        let outcome = run(script);
        assert_eq!(
            outcome.exit_code,
            ExitCode::SUCCESS,
            "{script}: {outcome:?}"
        );
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn a_quoted_case_pattern_matches_what_its_replacements_leave() {
    let pattern = "${s//x/}".repeat(9);
    let outcome = run(&format!(
        "s=xxxxxxxxxxxxxxxx; case \"\" in \"{pattern}\") echo done;; esac"
    ));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "done");
}

#[test]
fn unset_references_in_a_local_word_are_empty() {
    let references = "$u".repeat(48);
    let outcome = run(&format!(
        "f() {{ local y={references}; echo \"[$y]\"; }}; f"
    ));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "[]");
}

#[test]
fn a_discarded_function_prints_nothing() {
    let outcome = run(
        "f() { i=0; while [ $i -lt 200 ]; do printf abcdefgh; i=$((i+1)); done; }; f > /dev/null; echo done",
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "done");
    assert_eq!(
        output("f() { echo hidden; }; v=$(f > /dev/null; echo visible); echo $v"),
        "visible"
    );
    assert_eq!(
        output("f() { v=$(printf keep); }; f > /dev/null; echo \"$v\""),
        "keep"
    );
    assert_eq!(
        output(
            "f() { v=$(printf keep); echo hidden; }; got=$(f > /dev/null; echo \"$v\"); echo \"$got\""
        ),
        "keep"
    );
    assert_eq!(
        output(
            "f() { printf hi | base64; printf 'line\\n' | head -1; }; got=$(f > /dev/null; echo visible); echo \"$got\""
        ),
        "visible"
    );
}

#[test]
fn an_endless_slurp_ends_on_the_step_budget() {
    for flags in ["-s", "-Rs"] {
        let outcome = run_with(
            &format!(
                "while true; do printf '12345678901234567890123456789012\\n'; done | jq {flags} ."
            ),
            Limits {
                max_steps: 10_000,
                ..Limits::default()
            },
        );
        assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
        assert!(
            outcome.output.contains("step budget exhausted"),
            "{outcome:?}"
        );
    }
}

#[test]
fn a_huge_pattern_or_position_list_is_refused_with_the_limit() {
    let positions = (1..=200_000)
        .map(|position| position.to_string())
        .collect::<Vec<_>>()
        .join(",");
    for (script, refusal) in [
        (
            format!("echo a | grep -F '{}'", "\n".repeat(1024 * 1024)),
            "grep: 1048577 patterns, one per line; the limit is 65536, so split them between several greps",
        ),
        (
            format!("echo a | cut -c {positions}"),
            "cut: 200000 positions in the list; the limit is 65536, so write neighbours as a range like 1-9",
        ),
    ] {
        let outcome = run(&script);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
        assert_eq!(outcome.output, refusal);
    }
}

#[test]
fn sort_help_shows_where_the_numeric_key_stops() {
    let example = r"printf '1e3\n5\n' | sort -rn";
    let help = output("sort --help");
    assert!(help.contains(example));
    assert!(help.contains("leading decimal"));
    assert_eq!(output(example), "5\n1e3");
}

#[test]
fn cut_uniq_wc_and_sort_preserve_fragmented_and_unterminated_lines() {
    assert_eq!(
        output("printf 'a:2\\na:2\\nb:3' | cut -d : -f 2 | uniq -c"),
        "2 2\n1 3"
    );
    assert_eq!(output("printf '10\\n2\\n1' | sort -n -r -u"), "10\n2\n1");
    assert_eq!(output("printf 'α β\\nγ' | wc -w"), "3");
    assert_eq!(output("printf 'α β\\nγ' | wc"), "1 3 8");
    assert_eq!(output("printf 'a\\nb' | wc -l"), "1");
    assert_eq!(output("printf /w== | base64 -d | wc -c"), "1");
}

#[test]
fn base64_round_trips_a_megabyte_with_the_default_budget() {
    let input = "x".repeat(1024 * 1024);
    let result = run(&format!("echo -n '{input}' | base64 | base64 -d | wc -c"));
    assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
    assert_eq!(result.output, input.len().to_string());
}

#[test]
fn wc_counts_a_long_stream() {
    let counted = run(&format!(
        "echo -n '{}' | wc -c",
        "x".repeat(2 * 1024 * 1024 + 2048)
    ));
    assert_eq!(counted.exit_code, ExitCode::SUCCESS, "{counted:?}");
    assert_eq!(counted.output, (2 * 1024 * 1024 + 2048).to_string());
}

#[test]
fn grep_quiet_context_and_head_bytes_change_pipeline_effects() {
    assert_eq!(
        output("printf 'unread\\n' | { grep -m 0 -c hit; cat; }"),
        "unread"
    );
    assert_eq!(
        output("printf 'a\\nb\\n' | grep -qc b; echo ${PIPESTATUS[@]}"),
        "0 0"
    );
    assert_eq!(
        output("printf 'a\\n' | grep -q -c z; echo ${PIPESTATUS[@]}"),
        "0 1"
    );
    assert_eq!(
        output("printf 'a\\nb\\nc\\nd\\ne\\nf\\ng' | grep -n -B1 -A1 -E '^(b|f)$'"),
        "1-a\n2:b\n3-c\n--\n5-e\n6:f\n7-g"
    );
    assert_eq!(
        output("printf 'a\\nb\\nc\\nd' | grep -nC1 -E '^(b|c)$'"),
        "1-a\n2:b\n3:c\n4-d"
    );
    assert_eq!(
        output("printf 'a\\nP\\nb\\nc' | grep -inA2 p"),
        "2:P\n3-b\n4-c"
    );
    assert_eq!(
        output("printf 'a\\nP\\nb\\nc' | grep -C1 -A2 P"),
        "a\nP\nb\nc"
    );
    assert_eq!(
        output("printf 'a\\nP\\nb\\nc' | grep -A2 -C1 P"),
        "a\nP\nb\nc"
    );
    assert_eq!(output("printf 'aé' | head -c 2 | base64"), "YcM=");
    assert_eq!(
        output("printf 'aé' | head -c 2 > buf; cat buf | base64"),
        "YcM="
    );
    assert_eq!(
        output("printf 'aé' > buf; cat buf | head --bytes=2 | base64"),
        "YcM="
    );
    assert_eq!(output("printf abc | head -c 0 | base64"), "");
    assert_eq!(output("printf abc | head -c 3 | base64"), "YWJj");
    for script in [
        "head -c +5",
        "head -n 1 -c 2",
        "grep -A +5 x",
        "grep -B 184467440737095516160 x",
    ] {
        assert_eq!(code(script), 2, "{script}");
    }
    assert_eq!(code("set -o pipefail; printf a | grep -q z"), 1);
}

fn check_grep(input: &str, command: &str, status: ExitCode, stdout: &str, stderr: &str) {
    for script in [
        format!("printf '{input}' | {command}"),
        format!("printf '{input}' > f; {command} f"),
    ] {
        let limits = Limits::default();
        let tree = TreeContext::new(limits, CallBudget::new(0), shell_threads());
        let outcome = Interpreter::new(limits, shell_threads()).run_child(
            &script,
            None,
            &Fixture::default(),
            &tree,
        );
        assert_eq!(outcome.exit_code, status, "{script}");
        assert_eq!(outcome.output, stdout.as_bytes(), "{script}");
        assert_eq!(outcome.stderr, stderr, "{script}");
    }
}

const FAIL_LOG: &str = r"open\ntry\nFAIL\nretry\ncause\n";

#[test]
fn grep_uses_common_context_only_for_omitted_sides() {
    let after = "2-try\n3:FAIL\n4-retry\n5-cause\n";
    let before = "1-open\n2-try\n3:FAIL\n4-retry\n";
    for (flags, expected) in [
        ("-A2 -C1", after),
        ("-C1 -A2", after),
        ("-B2 -C1", before),
        ("-C1 -B2", before),
        ("--before-context=2 --context=1", before),
        ("-A2 -B0 -C1", "3:FAIL\n4-retry\n5-cause\n"),
        ("-C1", "2-try\n3:FAIL\n4-retry\n"),
    ] {
        let command = format!("grep -n {flags} FAIL");
        check_grep(FAIL_LOG, &command, ExitCode::SUCCESS, expected, "");
    }
}

#[test]
fn grep_rejects_a_bad_side_count_even_before_common_context() {
    check_grep(
        FAIL_LOG,
        "grep -A bad -C1 FAIL",
        ExitCode::SYNTAX,
        "",
        "grep: count must be nonnegative decimal digits\n",
    );
}

#[test]
fn grep_marks_gaps_even_with_explicit_zero_context() {
    let grouped = "FAIL1\n--\nFAIL2\nFAIL3\n";
    for (command, expected) in [
        ("grep -C0 FAIL", grouped),
        ("grep -A0 FAIL", grouped),
        ("grep -B0 FAIL", grouped),
        ("grep FAIL", "FAIL1\nFAIL2\nFAIL3\n"),
        ("grep -c -C0 FAIL", "3\n"),
    ] {
        check_grep(
            r"FAIL1\nok\nFAIL2\nFAIL3",
            command,
            ExitCode::SUCCESS,
            expected,
            "",
        );
    }
}

#[test]
fn a_mebibyte_through_two_pipes_is_counted_whole() {
    let script = format!("printf '{}' | cat | wc -c", "x".repeat(1024 * 1024));
    assert_eq!(output(&script), "1048576");
}

#[test]
fn a_loop_of_reads_from_floods_keeps_each_first_line() {
    let flood = "x".repeat(128 * 1024);
    let script =
        format!("for i in 1 2 3 4 5 6 7 8 9 10; do printf 'a\\n{flood}' | read x; done; echo $x");
    assert_eq!(output(&script), "a");
}

#[test]
fn large_here_docs_charge_a_step_for_each_text_chunk() {
    for command in ["grep x", "sed s/x/y/"] {
        let limits = Limits {
            max_steps: 30,
            ..Limits::default()
        };
        let small = run_with(&format!("{command} <<EOF\nx\nEOF"), limits);
        assert_eq!(small.exit_code, ExitCode::SUCCESS, "{small:?}");
        let huge = format!("{command} <<EOF\n{}\nEOF", "x".repeat(256 * 1024));
        let result = run_with(&huge, limits);
        assert_ne!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
        assert!(result.output.contains("steps"), "{result:?}");
    }
}

#[test]
fn a_global_sed_replacement_emits_in_bounded_fragments() {
    let replacement = "y".repeat(8 * 1024);
    let script = format!("printf xxxxx | sed 's/x/{replacement}/g' | wc -c");
    let result = run(&script);
    assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
    assert_eq!(result.output, "40960");
}

#[test]
fn grep_and_sed_refuse_invalid_utf8_in_a_stream() {
    for command in ["grep x", "sed s/x/y/"] {
        let script = format!("printf /w== | base64 -d | {command}");
        let result = run(&script);
        assert_ne!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
        assert!(result.output.contains("not valid UTF-8"), "{result:?}");
    }
}

#[test]
fn head_closes_a_loop_producer_and_preserves_its_status_under_pipefail() {
    assert_eq!(output("while true; do echo y; done | head -1"), "y");
    assert_eq!(
        code("set -o pipefail; while true; do echo y; done | head -1"),
        0
    );
    assert_eq!(output("while true; do echo y; done | head -n 0"), "");
    assert_eq!(output("printf 'a\\nb\\n' | { head -n 0; cat; }"), "");
}

#[test]
fn head_and_tail_select_fragmented_and_unterminated_lines() {
    let crossing = "x".repeat(6000);
    let script = format!("printf 'a\\n{crossing}\\nb\\nc' | tail -n 3");
    assert_eq!(output(&script), format!("{crossing}\nb\nc"));
    let script = format!("printf '{crossing}\\nb\\nc' | head -1");
    assert_eq!(output(&script), crossing);
    assert_eq!(output("printf 'a\\nb\\nc' | head -3"), "a\nb\nc");
    assert_eq!(output("printf 'a\\nb\\nc' | tail -n 2"), "b\nc");
    assert_eq!(output("printf 'a\\nb\\nc' | tail -n +2"), "b\nc");
    assert_eq!(output("printf 'a\\nb\\nc' | tail -n +0"), "a\nb\nc");
    assert_eq!(output("printf 'a\\nb\\nc' | head"), "a\nb\nc");
    assert_eq!(output("printf 'a\\nb\\nc' | tail"), "a\nb\nc");
    assert_eq!(output("printf 'a\\nb\\nc' | tail -n +1"), "a\nb\nc");
    assert_eq!(output("printf 'a\\nb\\nc' | tail -n 0"), "");
    assert_eq!(output("printf 'a\\nb\\nc' | tail -2"), "b\nc");
    assert_eq!(code("echo a | head -x"), 2);
    assert_eq!(code("echo a | tail -f"), 2);
    assert_eq!(code("echo a | tail -+2"), 2);
    assert_eq!(code("echo a | head file"), 1);
}

#[test]
fn a_multibyte_character_split_across_pipe_chunks_stays_valid_text() {
    let crossing = "x".repeat(4095);
    let script = format!("printf '{crossing}é' | tail -n +1");
    assert_eq!(output(&script), format!("{crossing}é"));
    let captured = format!("v=$(printf '{crossing}é' | tail -n +1); echo ${{#v}}");
    assert_eq!(output(&captured), "4096");
}

#[test]
fn a_discarded_line_stream_ends_its_writer() {
    let outcome = run("while true; do echo x; done | head -100 > /dev/null; echo done");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "done");
}

#[test]
fn diagnostics_inside_a_substitution_still_reach_the_output() {
    let outcome = run(r#"v=$(nosuchcmd); echo "v=[$v] status=$?""#);
    assert!(
        outcome.output.contains("nosuchcmd: command not found"),
        "{}",
        outcome.output
    );
    assert!(
        outcome.output.contains("v=[] status=127"),
        "{}",
        outcome.output
    );

    let outcome = run(r#"v=$(probe denied); echo "[$v]""#);
    assert!(
        outcome
            .output
            .contains("exact policy refused this proposal"),
        "{}",
        outcome.output
    );
}

#[test]
fn arithmetic_expands_dollar_names_before_writes_as_in_bash() {
    ifs::compare(
        r#"x=1; probe args $(((x=9) + $x)) $x
           x=4; ((n = ++x + $x)); probe args $n $x
           x=1; probe args $((x++ + $x)) $x
           x=1; probe args $(((x=9) + x)) $x
           x=1; y=x; probe args $(((x=9) + $y))
           a=(7 8 9); x=1; probe args $((a[$x])) "${a[x++ + $x]}""#,
    );
}

#[test]
fn arithmetic_expands_subscripts_before_writes_as_in_bash() {
    ifs::compare(
        r#"a=(10 20 30 40); x=1; probe args $((x++ + a[$x])) $((a[x]))
           x=1; probe args $(((x=2) + a[$x] + a[x]))
           x=1; probe args $((x++ + a[${x}] + a[$(echo "$x")]))
           x=1; probe args $((a[$((x++))] + $x + a[$x]))
           i=0; probe args $((a[$i] + i++ + a[$i]))
           x=1; ((x++ && (a[$x]=7))); probe args "${a[@]}"
           x=1; ((x++ && (a[$x]+=3))); probe args "${a[@]}"
           x=1; ((n=x++ + a[$x]++)); probe args $n "${a[@]}"
           x=1; ((x++ && (++a[$x]))); probe args "${a[@]}"
           declare -A m=([1]=5 [2]=6); k=1; probe args $((k++ + m[$k]))"#,
    );
}

#[test]
fn arithmetic_uses_one_positional_digit_as_in_bash() {
    ifs::compare(
        r#"f() { probe args $(($11)) $(($1 + 1)) $(($123)); }
           f 2
           f 2 3 4 5 6 7 8 9 10 11 12"#,
    );
}

#[test]
fn arithmetic_checks_unset_dollar_names_before_assignment() {
    assert_eq!(output("echo $(((x=9) + $x))"), "9");
    let result = run("set -u; echo $(((x=9) + $x)); echo after");
    assert_eq!(result.exit_code, ExitCode::FAILURE);
    assert_eq!(
        result.output,
        "dekopon-shell: x: unbound variable, and `set -u` is on"
    );
}

#[test]
fn leading_zero_integers_match_bash_in_arithmetic_and_decimal_tests() {
    for script in [
        "echo $((0644))",
        "n=010; echo $((n+1))",
        r#"i=010; a[8]=a; a[10]=b; echo "${a[i]}""#,
        "((010 > 8))",
        "[[ 010 -eq 10 ]]",
        "printf '%d' 010",
        r#"n=010; ((n++)); echo "$n""#,
        "a=(010); echo $((a[0]))",
        "n=-010; x=n; echo $((x)) $((-010))",
        "printf '%d %d' -010 +010",
        r#"a[010]=010; ((a[010]++)); echo "${a[8]}""#,
        "n=0400000000000000001; echo $((n)) $((0400000000000000001)); printf %d $n",
        "[[ 9007199254740992 -lt 0400000000000000001 ]]",
        "[ 010 -eq 10 ]",
        "test 010 -eq 10",
        "[ 08 -eq 8 ]",
        "[[ -010 -eq -8 ]]",
        "echo $((0)) $((00)) $((missing+010))",
        r#"declare -A m; m[010]=08; m[8]=x; echo "${m[010]}" "${m[8]}""#,
        "[[ 010 == 8 ]]",
    ] {
        ifs::compare(&format!(r#"result=$({script}); probe args "$?" "$result""#));
    }
}

#[test]
fn arithmetic_refusals_show_repairs_that_preserve_the_value() {
    fn example(script: &str, assignment: &str) -> String {
        let error = run(script);
        assert_eq!(error.exit_code, ExitCode::SYNTAX, "{error:?}");
        error
            .output
            .split('`')
            .find(|part| part.starts_with(assignment))
            .unwrap_or_else(|| panic!("missing {assignment} example in {error:?}"))
            .to_owned()
    }

    let pick = example("a=(x y z); i=$((RANDOM % ${#a[@]}))", "n=${#a");
    let draw = output(&format!("a=(x y z); {pick}; echo $n ${{a[i]}}"));
    assert!(matches!(draw.as_str(), "3 x" | "3 y" | "3 z"), "{draw}");
    assert_eq!(
        output(&format!(
            "a=(x y z); for RANDOM in 3 4 5; do {pick}; echo ${{a[i]}}; done"
        )),
        "x\ny\nz"
    );

    let table = example("declare -A m=([a]=1 [b]=2); (( ${#m[@]} > 1 ))", "n=${#m");
    let args = example("(( $# > 1 ))", "n=$#");
    let status = example("false; (( $? == 0 ))", "status=$?");
    let substitution = example("(( $(echo 2) > 1 ))", "n=$(");
    for (script, expected) in [
        (
            format!("declare -A m=([a]=1 [b]=2); {table}; echo $n $?"),
            "2 0",
        ),
        (format!("f() {{ {args}; echo $n $?; }}; f x y z"), "3 0"),
        (format!("false; {status}; echo $status $?"), "1 1"),
        (format!("{substitution}; echo $n $?"), "2 0"),
    ] {
        assert_eq!(output(&script), expected, "{script}");
    }
}

#[test]
fn invalid_octal_integers_name_the_operand_and_explain_decimal_input() {
    let literal = "dekopon-shell: syntax error: line 1";
    let variable = "dekopon-shell: arithmetic: n";
    for (script, prefix, operand) in [
        ("echo $((08))", literal, "08"),
        ("((09))", literal, "09"),
        ("n=08; echo $((n+1))", variable, "08"),
        ("n=-09; x=n; ((x++))", variable, "-09"),
        ("a[08]=x", "dekopon-shell: a[08]", "08"),
        (
            "i=09; a=(x); echo ${a[i]}",
            "dekopon-shell: arithmetic: i",
            "09",
        ),
        ("[[ 08 -eq 8 ]]", "[[", "08"),
        ("[[ 9.0 -eq 09 ]]", "[[", "09"),
        ("printf %d 08", "printf", "08"),
        ("printf %d +09", "printf", "+09"),
    ] {
        let outcome = run(script);
        assert_ne!(
            outcome.exit_code,
            ExitCode::SUCCESS,
            "{script}: {outcome:?}"
        );
        assert_eq!(
            outcome.output,
            format!(
                "{prefix}: invalid octal integer {operand} — remove leading zeros for decimal input"
            ),
            "{script}"
        );
    }
}

#[test]
fn octal_integers_mix_with_floats_without_changing_decimal_fractions() {
    assert_eq!(output("n=09.5; echo $((08.5+n+010))"), "26");
    assert_eq!(code("[[ 010 -eq 8.0 ]]"), 0);
    assert_eq!(output("printf '%d %f' 08.5 010"), "8 10.000000");
}

#[test]
fn arithmetic_reads_empty_as_zero_and_refuses_text_that_is_not_a_number() {
    assert_eq!(output(r#"x=""; echo $(( (x + 7) / 2 ))"#), "3");
    assert_eq!(output("n=null; echo $(( n + 1 ))"), "1");
    assert_eq!(output("a=b; b=4; echo $(( a * 2 ))"), "8");
    assert_eq!(code("n=010+1; echo $((n))"), 1);
    let outcome = run("size=12K; echo $(( size * 2 ))");
    assert_eq!(outcome.exit_code, ExitCode::FAILURE, "{outcome:?}");
    assert!(outcome.output.contains("12K"), "{outcome:?}");
    assert!(
        !outcome.output.lines().any(|line| line == "0"),
        "{outcome:?}"
    );
    let outcome = run("a=a; echo $(( a + 1 ))");
    assert_eq!(outcome.exit_code, ExitCode::FAILURE, "{outcome:?}");
}

#[test]
fn division_by_zero_is_recoverable_not_fatal() {
    let outcome = run("echo $(( 1 / 0 ))\necho after");
    assert!(
        outcome.output.contains("division by zero"),
        "{}",
        outcome.output
    );
    assert!(outcome.output.contains("after"), "{}", outcome.output);
}

#[test]
fn redirection_writes_and_cat_reads_named_buffers() {
    assert_eq!(output("echo hi > buf\ncat buf"), "hi");
    assert_eq!(output("echo a > buf\necho b >> buf\ncat buf | wc -l"), "2");
    assert_eq!(output("echo hi > buf"), "");
    let outcome = run("cat /etc/passwd");
    assert!(
        outcome.output.contains("cat: /etc/passwd: no such buffer, nor a readable workspace file: this agent has no `fs.read`"),
        "{}",
        outcome.output
    );
}

#[test]
fn text_operands_read_exact_named_buffers_without_host_paths() {
    assert_eq!(
        output("printf 'a\\nb\\n' > /tmp/epic.txt; wc -l /tmp/epic.txt"),
        "2"
    );
    for (script, expected) in [
        ("printf 'a\\nb\\n' > buf; grep b buf", "b"),
        ("printf 'b\\na\\n' > buf; sort buf", "a\nb"),
        ("printf 'a\\na\\n' > buf; uniq buf", "a"),
        ("printf 'a,b\\n' > buf; cut -d, -f 2 buf", "b"),
        ("printf 'a\\nb\\n' > buf; head -1 buf", "a"),
        ("printf 'a\\nb\\n' > buf; tail -1 buf", "b"),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
    assert_eq!(output("printf 'a\\nb\\n' | wc -l -"), "2");
    let null = run("wc -l /dev/null");
    assert_eq!(null.output, "0", "{null:?}");
    assert_eq!(null.exit_code.get(), 0, "{null:?}");
    assert_eq!(output("printf 'a\\nb\\n' > buf; head -5 buf"), "a\nb");
    assert_eq!(code("printf a > buf; tail +5 buf"), 2);
    let missing = run("wc -l /tmp/epic.txt");
    assert_eq!(missing.exit_code.get(), 1, "{missing:?}");
    assert!(
        missing.output.contains("wc: /tmp/epic.txt: no such buffer, nor a readable workspace file: this agent has no `fs.read`"),
        "{missing:?}"
    );
    for command in ["sort", "uniq", "cut -f 1"] {
        let outcome = run(&format!("echo a | {command} first second"));
        assert_eq!(outcome.exit_code.get(), 2, "{command}: {outcome:?}");
        assert!(
            outcome.output.contains("unexpected argument \"second\""),
            "{command}: {outcome:?}"
        );
        assert!(
            !outcome.output.contains("input arrives through a pipe"),
            "{outcome:?}"
        );
    }
    assert_eq!(
        output("printf '/w==' | base64 -d > buf; head -c 1 buf | base64"),
        "/w=="
    );
    assert_eq!(output("printf '/w==' | base64 -d > buf; wc -c buf"), "1");
    assert_eq!(
        output("printf '/w==' | base64 -d > buf; cat buf | base64"),
        "/w=="
    );
    assert_eq!(output("echo '{\"a\":2}' > doc; jq .a doc"), "2");
    let invalid = run("jq -n --arg 1bad value '$s'");
    assert_eq!(invalid.exit_code.get(), 2, "{invalid:?}");
    assert!(invalid.output.contains("1bad"), "{invalid:?}");
}

#[test]
fn a_named_buffer_copies_to_another_and_onto_itself() {
    let outcome = run("printf 12345678 > src; cat src > dst; cat dst");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "12345678");
    let self_append = run("printf 12345678 > src; cat src >> src; cat src");
    assert_eq!(self_append.exit_code, ExitCode::SUCCESS, "{self_append:?}");
    assert_eq!(self_append.output, "1234567812345678");
}

#[test]
fn a_nonfinal_named_cat_routes_diagnostics_to_its_stage_capture() {
    let outcome = run("printf 'producer\\n' > buf; cat buf >&2 | probe errored");
    assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    let producer = outcome.output.find("producer").expect("cat stderr");
    let consumer = outcome
        .output
        .find("could not connect")
        .expect("consumer stderr");
    assert!(producer < consumer, "{outcome:?}");
}

#[test]
fn a_large_binary_buffer_to_stderr_is_rendered_only_up_to_the_capture_bound() {
    use base64::Engine;

    let encoded = base64::engine::general_purpose::STANDARD.encode(vec![0xff; 64 * 1024]);
    let script = format!("printf '{encoded}' | base64 -d > buf; cat buf >&2 | cat");
    let outcome = run_with(
        &script,
        Limits {
            max_output_bytes: 512,
            max_output_lines: 4,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert!(
        outcome.output.contains("redirected diagnostics truncated"),
        "{outcome:?}"
    );
    assert!(outcome.output.len() < 1024, "{outcome:?}");
}

#[test]
fn pipeline_diagnostics_follow_stage_order_even_if_the_consumer_fails_first() {
    let outcome = run("probe decline | probe errored");
    let producer = outcome
        .output
        .find("probe: declined")
        .expect("producer diagnostic");
    let consumer = outcome
        .output
        .find("could not connect")
        .expect("consumer diagnostic");
    assert!(producer < consumer, "{outcome:?}");
}

#[test]
fn a_binary_named_buffer_refuses_text_capture_and_provider_stdin() {
    let capture = run("printf '/w==' | base64 -d > buf; v=$(cat buf)");
    assert_ne!(capture.exit_code, ExitCode::SUCCESS, "{capture:?}");
    assert!(capture.output.contains("not valid UTF-8"), "{capture:?}");
    let provider = run("printf '/w==' | base64 -d > buf; cat buf | probe upper -");
    assert_ne!(provider.exit_code, ExitCode::SUCCESS, "{provider:?}");
    assert!(provider.output.contains("not valid UTF-8"), "{provider:?}");
}

#[test]
fn xargs_uses_gnu_exit_codes_and_stops_only_on_255_or_a_missing_command() {
    for (script, exit, output) in [
        ("echo 0 0 | xargs f", 0, "0\n0"),
        ("echo 3 0 | xargs f", 123, "3\n0"),
        ("echo 126 0 | xargs f", 123, "126\n0"),
        ("echo 127 0 | xargs f", 123, "127\n0"),
        ("echo 3 255 0 | xargs f", 124, "3\n255"),
        (
            "echo a b | xargs missing",
            127,
            "dekopon-shell: missing: command not found",
        ),
        ("printf '' | xargs f", 0, ""),
        (
            "printf '/w==' | base64 -d | xargs f",
            1,
            "xargs: standard input is not valid UTF-8 text",
        ),
        ("echo 7 0 | xargs quit; echo no", 7, "7"),
    ] {
        let outcome = run(&format!(
            r#"f() {{ echo "$1"; return "$1"; }}; quit() {{ echo "$1"; exit "$1"; }}; {script}"#
        ));
        assert_eq!(outcome.exit_code.get(), exit, "{script}: {outcome:?}");
        assert_eq!(outcome.output, output, "{script}");
    }
}

#[test]
fn xargs_refuses_unsupported_flags_before_the_first_call() {
    for flags in ["-n 2", "-P 2", "-r", "-0"] {
        let outcome = run(&format!("echo a b | xargs {flags} probe upper --text"));
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{flags}: {outcome:?}");
        assert_eq!(outcome.capability_calls, 0, "{flags}");
    }
}

#[test]
fn xargs_never_invokes_its_command_for_empty_input() {
    for script in [
        "printf '' | xargs probe upper --text",
        "printf '1\\n' | jq empty | xargs probe upper --text",
    ] {
        let fixture = Fixture::default();
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(script, &fixture);
        assert_eq!(
            outcome.exit_code,
            ExitCode::SUCCESS,
            "{script}: {outcome:?}"
        );
        assert_eq!(outcome.capability_calls, 0, "{script}: {outcome:?}");
        assert!(fixture.calls.lock().is_empty(), "{script}");
    }
}

#[test]
fn xargs_skips_blank_input_lines() {
    for script in [
        "printf 'a\\n\\nb\\n' | xargs -I{} probe upper --text {}",
        "printf 'a\\n \\t\\nb\\n' | xargs -I{} probe upper --text {}",
    ] {
        let fixture = Fixture::default();
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(script, &fixture);
        assert_eq!(
            outcome.exit_code,
            ExitCode::SUCCESS,
            "{script}: {outcome:?}"
        );
        assert_eq!(outcome.capability_calls, 2, "{script}: {outcome:?}");
        assert_eq!(
            *fixture.calls.lock(),
            vec![
                ("cli-probe.upper".to_owned(), json!({"text": "a"})),
                ("cli-probe.upper".to_owned(), json!({"text": "b"})),
            ],
            "{script}"
        );
    }
}

#[test]
fn xargs_makes_one_call_for_each_word() {
    for (input, expected) in [
        ("1 2", "<1>\n<2>"),
        (" a\t b \n\n \t\nc", "<a>\n<b>\n<c>"),
        (r#"a"b c"d 'e  f'"#, "<ab cd>\n<e  f>"),
        (r#""it's" 'say "hi"'"#, "<it's>\n<say \"hi\">"),
        (r#""" b"#, "<>\n<b>"),
        (r"a\ b \'c '\'", "<a b>\n<'c>\n<\\>"),
        ("a\\\nb c", "<a\nb>\n<c>"),
        ("\u{e9}\r\n\r\n", "<\u{e9}\r>"),
    ] {
        let script = format!("xargs printf '<%s>\\n' <<'EOF'\n{input}\nEOF");
        assert_eq!(output(&script), expected, "{script}");
    }
    assert_eq!(output("echo 1 2 | xargs -n 1 echo"), "1\n2");
    assert_eq!(output(r"printf 'a b\\' | xargs echo"), "a\nb");
    assert_eq!(
        output("xargs -I {} echo '<{}>' <<'EOF'\n it's  \\ \"a\nEOF"),
        "< it's  \\ \"a>"
    );
}

#[test]
fn xargs_names_an_unclosed_quote_and_stops() {
    for (input, before, named) in [
        ("it's", "", "unmatched single quote (')"),
        ("a \"b\nc\" d", "a\n", "unmatched double quote (\")"),
    ] {
        let outcome = run(&format!("xargs echo <<'EOF'\n{input}\nEOF"));
        assert_eq!(outcome.exit_code, ExitCode::FAILURE, "{outcome:?}");
        assert_eq!(
            outcome.output,
            format!(
                "{before}xargs: {named}: quotes and backslashes are special in the input; \
                 `xargs -I {{}} COMMAND {{}}` passes each line as it is"
            )
        );
    }
}

#[test]
fn xargs_pays_a_step_for_each_call_whether_or_not_the_input_ends_its_last_line() {
    let steps = |input: &str| {
        let outcome = run_with(&format!("printf '{input}' | xargs echo"), Limits::default());
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
        outcome.steps
    };
    for input in ["a", "a b", "a b c", "a\\n\"b c\" d"] {
        assert_eq!(steps(input), steps(&format!("{input}\\n")), "{input}");
    }

    let outcome = run_with(
        "printf 'a b' | xargs echo",
        Limits {
            max_steps: steps("a b") - 1,
            ..Limits::default()
        },
    );
    assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert!(
        !outcome.output.lines().any(|line| line == "b"),
        "{outcome:?}"
    );
}

#[test]
fn xargs_maps_a_command_over_a_list() {
    let fixture = Fixture::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        r#"probe object --a a --b b | jq -r '.a + "\n" + .b' | xargs probe upper --text"#,
        &fixture,
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
    assert_eq!(outcome.capability_calls, 3);
    assert_eq!(
        *fixture.calls.lock(),
        vec![
            ("fixture.object".to_owned(), json!({"a": "a", "b": "b"})),
            ("cli-probe.upper".to_owned(), json!({"text": "a"})),
            ("cli-probe.upper".to_owned(), json!({"text": "b"})),
        ]
    );
    assert_eq!(outcome.output, "{\"text\":\"A\"}\n{\"text\":\"B\"}");
}

#[test]
fn a_capability_shaped_word_is_an_ordinary_unknown_command() {
    let fixture = Fixture::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "wikipedia_page --title x; echo $?\ncli-probe.upper --text hi; echo $?",
        &fixture,
    );
    assert_eq!(
        outcome.output,
        "dekopon-shell: wikipedia_page: command not found\n127\n\
         dekopon-shell: cli-probe.upper: command not found\n127"
    );
    assert!(
        fixture.calls.lock().is_empty(),
        "a capability-shaped word invoked a capability"
    );
    assert_eq!(outcome.capability_calls, 0);
}

#[test]
fn a_typed_provider_failure_renders_its_code_and_message_after_the_classification() {
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run("probe refused", &Fixture::default());

    assert_eq!(
        outcome.output,
        "provider.refused: failed: provider-failure: upstream-rejected: the image route refused \
         the request with HTTP 400 (moderation_blocked)"
    );
    assert_eq!(outcome.exit_code, ExitCode::FAILURE);
}

#[test]
fn a_failure_detail_with_the_classifications_own_code_prints_the_code_once() {
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run("probe starved", &Fixture::default());

    assert_eq!(
        outcome.output,
        "provider.starved: failed: host-memory-budget: The broker ran out of memory for this call."
    );
    assert_eq!(outcome.exit_code, ExitCode::FAILURE);
}

#[test]
fn a_failure_without_a_provider_detail_renders_the_classification_alone() {
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run("probe broken", &Fixture::default());

    assert_eq!(outcome.output, "provider.broken: failed: provider trapped");
    assert_eq!(outcome.exit_code, ExitCode::FAILURE);
}

#[test]
fn cap_lists_and_describes_capabilities() {
    assert!(output("cap --list").contains("cli-probe.upper"));
    let described = output("cap --describe cli-probe.upper");
    assert!(described.contains("Uppercases its text"), "{described}");
    assert!(!described.contains("inputSchema"), "{described}");
}

#[test]
fn eval_is_rejected_as_a_sandbox_escape() {
    let outcome = run("eval 'echo hi'");
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(outcome.output.contains("eval"), "{}", outcome.output);
    assert!(
        outcome.output.contains("not supported"),
        "{}",
        outcome.output
    );
    assert!(!outcome.output.contains("hi"), "{}", outcome.output);
}

#[test]
fn ambient_authority_commands_are_rejected_by_name() {
    for (script, expected) in [
        ("exec echo hi", "exec"),
        ("trap x INT", "trap"),
        ("export X=1", "export"),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
        assert!(
            outcome.output.contains(expected),
            "{script}: {}",
            outcome.output
        );
    }
}

#[test]
fn subshells_here_strings_and_process_substitution_are_rejected() {
    for (script, expected) in [
        ("(echo hi)", "subshells"),
        ("cat <<<\"$x\"", "here-string"),
        ("diff <(echo a) b", "process substitution"),
        ("cat < a < b", "only one input"),
        ("cat <<E < b", "only one input"),
        ("cat < a <<E\nbody\nE", "only one input"),
        ("{ cat; } < a < b", "only one input"),
        ("cat <> f", "read-write redirection"),
        ("case $x in a) echo a;& b) echo b;; esac", "falls through"),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
        assert!(
            outcome.output.contains(expected),
            "{script}: {}",
            outcome.output
        );
    }
}

#[test]
fn case_patterns_match_bash_globs_and_preserve_quotes() {
    for (script, expected) in [
        (
            "case report.json in *.json) echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        ("case abc in a?c) echo yes ;; *) echo no ;; esac", "yes"),
        ("case abbc in a?c) echo yes ;; *) echo no ;; esac", "no"),
        ("case b in [ab]) echo yes ;; *) echo no ;; esac", "yes"),
        ("case bcd in [!a]*) echo yes ;; *) echo no ;; esac", "yes"),
        ("case abc in [!a]*) echo yes ;; *) echo no ;; esac", "no"),
        ("case bcd in [^a]*) echo yes ;; *) echo no ;; esac", "yes"),
        ("case bx in [a-c]x) echo yes ;; *) echo no ;; esac", "yes"),
        ("case dx in [a-c]x) echo yes ;; *) echo no ;; esac", "no"),
        (
            "case '*.json' in '*'.json|*.csv) echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            "case report.json in '*'.json|*.csv) echo yes ;; *) echo no ;; esac",
            "no",
        ),
        (
            r#"p='*.json'; case '*.json' in "$p"|*.csv) echo yes ;; *) echo no ;; esac"#,
            "yes",
        ),
        (
            r#"p='*.json'; case report.json in "$p"|*.csv) echo yes ;; *) echo no ;; esac"#,
            "no",
        ),
        (
            "p='*.json'; case report.json in $p) echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (r"case '*' in \*|?) echo yes ;; *) echo no ;; esac", "yes"),
        (r"case hello in \*|?) echo yes ;; *) echo no ;; esac", "no"),
        ("case a/b in *|?) echo yes ;; esac", "yes"),
        ("case .hidden in *|?) echo yes ;; esac", "yes"),
        ("case '[' in [) echo yes ;; *) echo no ;; esac", "yes"),
        (
            "case report.json in *.txt|*.json) echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        ("case '' in *|?) echo yes ;; esac", "yes"),
        ("case '' in ?) echo yes ;; *) echo no ;; esac", "no"),
        ("case 'a\nc' in a?c) echo yes ;; *) echo no ;; esac", "yes"),
        ("case é in ?) echo yes ;; *) echo no ;; esac", "yes"),
        ("case ']' in []a]) echo yes ;; *) echo no ;; esac", "yes"),
        ("case b in [a'-'c]) echo yes ;; *) echo no ;; esac", "no"),
        (
            "unset p; case '*.json' in ${p:-'*'}.json|*.csv) echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            "unset p; case report.json in ${p:-'*'}.json|*.csv) echo yes ;; *) echo no ;; esac",
            "no",
        ),
        (
            "p=set; case report.json in ${p:+'*'}.json|*.csv) echo yes ;; *) echo no ;; esac",
            "no",
        ),
        (
            "unset p; case report.json in ${p:='*'}.json) echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            "unset p; case report.json in ${p='*'}.json) echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            r#"unset p; case report.json in "${p:='*'}".json|*.csv) echo yes ;; *) echo no ;; esac"#,
            "no",
        ),
        (
            r#"unset p; case report.json in "${p='*'}".json|*.csv) echo yes ;; *) echo no ;; esac"#,
            "no",
        ),
        (
            "case report.json in $(printf '*.json')) echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            r#"case report.json in "$(printf '*.json')"|*.csv) echo yes ;; *) echo no ;; esac"#,
            "no",
        ),
        (
            r"p='\*'; case '*' in $p) echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            r"p='\*'; case other in $p) echo yes ;; *) echo no ;; esac",
            "no",
        ),
        (
            r"case '\abc' in \\*|?) echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            "case A in a?) echo yes ;; [a]) echo yes ;; *) echo no ;; esac",
            "no",
        ),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn a_case_pattern_with_many_stars_finishes_with_the_expected_non_match() {
    let pattern = format!("{}b", "*a".repeat(64));
    let script = format!(
        "case '{}' in {pattern}) echo yes ;; *) echo no ;; esac",
        "a".repeat(8192)
    );
    assert_eq!(output(&script), "no");
}

#[test]
fn unsupported_patterns_stop_the_script_as_soon_as_they_are_known() {
    for (patterns, diagnostic) in [
        (
            ["[[:alpha:]]", "[a[:b]"],
            "POSIX bracket classes are not supported. Use a range like `[a-z]` or quote the pattern for literal text",
        ),
        (
            ["[[.a.]]", "[[.a]"],
            "POSIX collating symbols are not supported. List the characters in brackets or quote the pattern for literal text",
        ),
        (
            ["[[=a=]]", "[[=a]"],
            "POSIX equivalence classes are not supported. List the characters in brackets or quote the pattern for literal text",
        ),
    ] {
        for pattern in patterns {
            for command in [
                "case a in PAT) echo yes ;; *) echo no ;; esac",
                "if [[ a == PAT ]]; then echo yes; else echo no; fi",
                "if [[ a != PAT ]]; then echo yes; else echo no; fi",
                "r=${x##PAT}; echo after",
                "r=${x%PAT}; echo after",
                r#"echo "${a[@]//PAT/y}"; echo after"#,
            ] {
                let script = format!("echo before; {}", command.replace("PAT", pattern));
                let outcome = run(&script);
                assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
                assert_eq!(
                    outcome.output,
                    format!("dekopon-shell: syntax error: line 1: {diagnostic}"),
                    "{script}"
                );

                let script = format!(
                    "x=a; a=(a b); p='{pattern}'; {}",
                    command.replace("PAT", "$p")
                );
                let outcome = run(&script);
                assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
                assert_eq!(
                    outcome.output,
                    format!("dekopon-shell: {diagnostic}"),
                    "{script}"
                );
            }
        }
    }
}

#[test]
fn case_backslashes_preserve_mixed_quote_boundaries() {
    for (script, expected) in [
        (
            r"p='\'; case '\a' in $p'a') echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            r"p='\'; case a in $p'a') echo yes ;; *) echo no ;; esac",
            "no",
        ),
        (
            r"p='\'; case '\abc' in $p'*') echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            r"p='\'; case abc in $p'*') echo yes ;; *) echo no ;; esac",
            "no",
        ),
        (
            r"p='\'; case '\?' in $p'?') echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            r"p='\'; case '\[' in $p'[') echo yes ;; *) echo no ;; esac",
            "yes",
        ),
        (
            r"p='\'; case '\\' in $p'\') echo yes ;; *) echo no ;; esac",
            "yes",
        ),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn shell_pattern_matching_checks_the_deadline_inside_stars_and_brackets() {
    for (subject, pattern) in [
        ("a".repeat(8192), format!("{}b", "*a".repeat(4096))),
        ("b".repeat(8192), format!("*[{}]", "a".repeat(65536))),
    ] {
        for script in [
            format!("case '{subject}' in {pattern}) : ;; esac"),
            format!("[[ '{subject}' == {pattern} ]]"),
            format!("s={subject}; echo ${{s%%{pattern}}}"),
            format!("s={subject}; echo ${{s//{pattern}/x}}"),
        ] {
            let outcome = run_with(
                &script,
                Limits {
                    timeout: Duration::from_millis(100),
                    ..Limits::default()
                },
            );
            assert_eq!(outcome.exit_code, ExitCode::TIMEOUT);
        }
    }
}

#[test]
fn case_quoted_positionals_select_the_first_expanded_field() {
    for (script, expected) in [
        (
            r#"f() { IFS=:; case 'a b' in "$@") echo yes ;; *) echo no ;; esac; }; f a b"#,
            "no",
        ),
        (
            r#"f() { IFS=:; case a in "$@") echo yes ;; *) echo no ;; esac; }; f a b"#,
            "yes",
        ),
        (
            r#"f() { IFS=:; case xa in x"$@"y) echo yes ;; *) echo no ;; esac; }; f a b"#,
            "yes",
        ),
        (
            r#"f() { IFS=:; case 'xa by' in x"$@"y) echo yes ;; *) echo no ;; esac; }; f a b"#,
            "no",
        ),
        (
            r#"f() { IFS=:; case a in ${p:-"$@"}) echo yes ;; *) echo no ;; esac; }; f a b"#,
            "yes",
        ),
        (
            r#"f() { IFS=:; case a in "${p:-$@}") echo yes ;; *) echo no ;; esac; }; f a b"#,
            "yes",
        ),
        (
            r#"f() { IFS=:; case 'a b' in $@) echo yes ;; *) echo no ;; esac; }; f a b"#,
            "yes",
        ),
        (
            r#"f() { IFS=:; case a:b in "$*") echo yes ;; *) echo no ;; esac; }; f a b"#,
            "yes",
        ),
        (
            r#"f() { case a in "$@"${p:=x}) echo "$p" ;; esac; }; f a b"#,
            "x",
        ),
        (r#"f() { case '' in "$@") echo yes ;; esac; }; f"#, "yes"),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn case_quoted_positionals_join_with_spaces_when_ifs_is_empty() {
    let scripts = [
        r#"f() { IFS=''; case 'a b' in "$@") echo yes ;; *) echo no ;; esac; }; f a b"#,
        r#"f() { IFS=''; case 'xa by' in x"$@"y) echo yes ;; *) echo no ;; esac; }; f a b"#,
        r#"f() { IFS=''; case 'xa by' in x${p:-"$@"}y) echo yes ;; *) echo no ;; esac; }; f a b"#,
        r#"f() { IFS=''; case 'xa by' in x"${p:-$@}"y) echo yes ;; *) echo no ;; esac; }; f a b"#,
    ];
    assert_eq!(scripts.map(output), ["yes"; 4]);
}

#[test]
fn case_charges_the_step_budget_like_every_other_construct() {
    let outcome = run_with(
        "while true; do case x in a) : ;; b) : ;; *) : ;; esac; done",
        Limits {
            max_steps: 200,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(outcome.output.contains("step budget"), "{}", outcome.output);
}

#[test]
fn a_here_document_becomes_the_commands_input_as_one_string() {
    assert_eq!(output("cat <<EOF\nalpha\nbeta\nEOF"), "alpha\nbeta");

    assert_eq!(
        output("jq -r .name <<EOF\n{\"name\": \"dekopon\"}\nEOF"),
        "dekopon"
    );
    let unparsed = run("jq -r .name <<EOF\nnot json\nEOF");
    assert_eq!(unparsed.exit_code, ExitCode::SYNTAX);
    assert!(
        unparsed.output.contains("invalid JSON input"),
        "{}",
        unparsed.output
    );
}

#[test]
fn a_here_document_keeps_the_newline_that_was_typed() {
    for (script, expected) in [
        (
            "cat <<EOF | while read -r l; do echo \"$l\"; done\na\nb\nEOF",
            "a\nb",
        ),
        (
            "cat <<EOF > f\nk: v\nEOF\necho 'k2: v2' >> f; grep -c k f",
            "2",
        ),
        ("cat <<EOF\na\nEOF\necho b", "a\nb"),
        ("cat <<-EOF\n\ta\n\tEOF\necho b", "a\nb"),
        ("cat <<'EOF'\n$a\nEOF\necho b", "$a\nb"),
        ("a=1; cat <<EOF\n$a\nEOF\necho b", "1\nb"),
        ("cat <<EOF\nEOF\necho b", "b"),
        ("cat <<EOF | wc -c\n\nEOF", "1"),
        ("f() { cat; echo end; }\nf <<EOF\na\nEOF", "a\nend"),
        ("sort <<EOF\nb\na\nEOF\necho c", "a\nb\nc"),
        ("awk '{ print NR, $0 }' <<EOF\na\nb\nEOF", "1 a\n2 b"),
        ("x=$(cat <<EOF\na\nb\nEOF\n); echo \"[$x]\"", "[a\nb]"),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn a_here_document_joins_a_continued_line_before_it_looks_for_the_delimiter() {
    for (script, expected) in [
        ("cat <<true | wc -l\nflag=\\\ntrue\necho more\ntrue", "2"),
        ("cat <<EOF\na\\\nEOF\nb\nEOF\necho c", "aEOF\nb\nc"),
        ("cat <<EOF\na\nE\\\nOF\necho c", "a\nc"),
        ("cat <<EOF\na\\\\\nEOF\necho c", "a\\\nc"),
        ("cat <<EOF\na\\\\\\\nEOF\nEOF\necho c", "a\\EOF\nc"),
        ("v=7; cat <<EOF\n$\\\n{v}\nEOF", "7"),
        (
            "cat <<-EOF\n\ta\\\n\tb\n\t\\\n\tc\n\tx\\\n\tEOF\n\tE\\\nOF\necho d",
            "a\tb\nc\nx\tEOF\nd",
        ),
        ("cat <<'EOF'\na\\\nEOF\necho c", "a\\\nc"),
        ("cat <<-'EOF'\n\ta\\\n\tEOF\necho c", "a\\\nc"),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn wc_counts_newlines_and_prints_its_counts_as_columns() {
    for (script, expected) in [
        ("printf '' | wc", "0 0 0"),
        ("printf 'a b\\n' | wc | awk '{print $1}'", "1"),
        (
            "printf 'a b\\nc' > f; wc f; wc -l f; wc -lw f",
            "1 3 5\n1\n1 3",
        ),
        (
            "printf a > f; printf 'b\\n' > g; wc -l f g",
            "0 f\n1 g\n1 total",
        ),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn commands_that_print_whole_lines_end_the_last_one() {
    for (command, lines) in [
        ("sort", "a\nb"),
        ("uniq", "b\na"),
        ("uniq -c", "1 b\n1 a"),
        ("cut -c1", "b\na"),
        ("cut -d: -f1", "b\na"),
        ("base64", "Ygph"),
    ] {
        assert_eq!(
            output(&format!(
                "printf 'b\\na' | {command}; echo end; printf 'b\\na' | {command} | wc -l"
            )),
            format!("{lines}\nend\n{}", lines.lines().count()),
            "{command}"
        );
        assert_eq!(
            output(&format!("printf '' | {command} | wc -c")),
            "0",
            "{command}"
        );
    }
    assert_eq!(output("printf abc | base64 | base64 -d | wc -c"), "3");
}

#[test]
fn a_header_inside_a_compound_command_reads_its_body_after_the_line() {
    for script in [
        "f() { cat <<E; }\nbody\nE\nf",
        "case x in x) cat <<E;; esac\nbody\nE",
        "if true; then cat <<E; fi\nbody\nE",
    ] {
        assert_eq!(output(script), "body", "{script}");
    }
}

#[test]
fn the_clock_is_not_a_command_this_shell_has() {
    let outcome = run("date");
    assert_eq!(outcome.exit_code, ExitCode::NOT_FOUND);
    assert!(
        outcome.output.contains("command not found"),
        "{}",
        outcome.output
    );
}

#[test]
fn read_refuses_what_it_does_not_implement() {
    for (script, expected) in [
        ("echo a | read -d ,", "option \"-d\" is not supported"),
        ("echo a | read 1bad", "is not a valid variable name"),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
        assert!(
            outcome.output.contains(expected),
            "{script}: {}",
            outcome.output
        );
    }
}

#[test]
fn errexit_ends_the_script_at_the_first_untested_failure() {
    let outcome = run("set -e\necho before\nnosuchcmd\necho after");
    assert_eq!(outcome.exit_code.get(), 127);
    assert!(outcome.output.contains("before"), "{outcome:?}");
    assert!(!outcome.output.contains("after"), "{outcome:?}");
    assert!(outcome.output.contains("`set -e` is on"), "{outcome:?}");

    assert!(output("nosuchcmd\necho after").contains("after"));
    assert!(
        output("set -e\nset +e\nnosuchcmd\necho after").contains("after"),
        "`set +e` must restore the default"
    );
}

#[test]
fn errexit_leaves_a_tested_status_alone() {
    for script in [
        "set -e\nif nosuchcmd; then echo yes; else echo handled; fi\necho after",
        "set -e\nnosuchcmd || echo handled\necho after",
        "set -e\nif true && nosuchcmd; then echo handled; else echo handled; fi\necho after",
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{script}");
        assert!(
            outcome.output.contains("handled"),
            "{script}: {}",
            outcome.output
        );
        assert!(
            outcome.output.contains("after"),
            "{script}: {}",
            outcome.output
        );
    }
    assert_eq!(code("set -e\n! nosuchcmd\necho after"), 0);
    assert_eq!(
        code("set -e\nwhile nosuchcmd; do echo body; done\necho after"),
        0
    );
    for script in [
        "set -e\nnosuchcmd && echo x\necho after",
        "set -e\nfalse || false && echo x\necho after",
        "set -e\n! true\necho after",
        "set -e\n{ ! true; }\necho after",
        "set -e\n{ false && echo x; }\necho after",
        "set -e\ni=0\nwhile [ $i -lt 1 ]; do i=1; false && x; done\necho after",
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{script}");
        assert!(
            outcome.output.contains("after"),
            "{script}: {}",
            outcome.output
        );
    }
    for (script, status) in [
        ("set -e\n[[ \"$(false && :)\" == x ]]\necho after", 1),
        ("set -e\n{ :; } >$(false && :)\necho after", 2),
        ("set -e\nf() { false && :; }\n{ f; }\necho after", 1),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code.get(), status, "{script}: {outcome:?}");
        assert!(!outcome.output.contains("after"), "{script}: {outcome:?}");
    }
    let outcome = run("set -e\ntrue && nosuchcmd\necho after");
    assert_eq!(outcome.exit_code.get(), 127);
    assert!(!outcome.output.contains("after"), "{outcome:?}");
}

#[test]
fn errexit_does_not_reach_inside_a_command_substitution() {
    let outcome = run("set -e\nx=$(false; echo inner)\necho \"[$x]\"");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "[inner]");
    for (script, status) in [
        ("set -e\nx=$(nosuchcmd)\necho after", 127),
        ("set -e\nv=$(probe denied)\necho after", 126),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code.get(), status, "{script}: {outcome:?}");
        assert!(!outcome.output.contains("after"), "{script}: {outcome:?}");
        assert!(
            !outcome.output.contains("inside $( )"),
            "{script}: {outcome:?}"
        );
    }
    let outcome = run("x=$(set -e; false; echo inner)\necho \"[$x] $?\"");
    assert!(outcome.output.ends_with("[] 1"), "{outcome:?}");
}

#[test]
fn errexit_ends_a_compound_or_function_pipeline_stage() {
    let outcome = run("set -eo pipefail\n{ false; echo hi; } | cat\necho after");
    assert_eq!(outcome.exit_code.get(), 1, "{outcome:?}");
    assert!(!outcome.output.contains("hi"), "{outcome:?}");
    assert!(!outcome.output.contains("after"), "{outcome:?}");

    let outcome = run("set -e\nf() { false; echo hi; }\nf | cat\necho after");
    assert!(outcome.output.contains("after"), "{outcome:?}");
    assert!(!outcome.output.contains("hi"), "{outcome:?}");

    assert_eq!(
        output("set -e\nif { false; echo hi; } | cat; then echo yes; fi"),
        "hi\nyes"
    );
    assert_eq!(
        output("set -e\n! { false; echo hi; } | cat\necho after"),
        "hi\nafter"
    );
}

#[test]
fn a_substitution_assertion_keeps_prior_output_and_uses_the_enclosing_stderr() {
    let outcome =
        run(r#"{ x=$(echo before; a=(x); a[-3]=y; echo no); } 2>err; echo "$? $x"; cat err"#);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(
        outcome.output,
        "1 before\ndekopon-shell: a[-3]: bad array subscript"
    );
}

#[test]
fn a_spent_call_budget_in_a_substitution_ends_the_script() {
    let outcome = run_with(
        "x=$(probe upper --text one; probe upper --text two); echo no",
        Limits {
            max_capability_calls: 1,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert_eq!(outcome.capability_calls, 1);
    assert_eq!(
        outcome.output,
        "dekopon-shell: the turn's capability-call budget of 1 is spent"
    );
}

#[test]
fn nounset_refuses_a_name_nothing_ever_set() {
    let outcome = run("set -u\necho \"[$missing]\"\necho after");
    assert_eq!(outcome.exit_code, ExitCode::FAILURE);
    assert!(
        outcome.output.contains("missing: unbound variable"),
        "{outcome:?}"
    );
    assert!(!outcome.output.contains("after"), "{outcome:?}");

    assert_eq!(output("set -u\necho ${missing:-fallback}"), "fallback");
    assert_eq!(output("set -u\necho \"[${missing+set}]\""), "[]");
    assert_eq!(output("set -u\nx=\necho \"[$x]\""), "[]");
}

#[test]
fn pipestatus_reports_every_stage() {
    assert!(output("nosuchcmd | jq .\necho ${PIPESTATUS[@]}").ends_with("127 0"));
    assert_eq!(output("echo hi\necho ${PIPESTATUS[0]}"), "hi\n0");
    assert_eq!(
        output("echo 1 | jq . | wc -l\necho ${#PIPESTATUS[@]}"),
        "1\n3"
    );
    assert_eq!(
        output("echo 1 | jq . | wc -l\necho ${#PIPESTATUS[*]}"),
        "1\n3"
    );
}

#[test]
fn set_refuses_every_option_it_does_not_enforce() {
    for (script, expected) in [
        ("set", "listing or setting positional parameters"),
        ("set -x", "option -x is not supported"),
        ("set -o", "-o needs an option name"),
        ("set -o noclobber", "-o noclobber is not supported"),
        ("set --", "sets positional parameters"),
        ("set nope", "is not an option"),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
        assert!(
            outcome.output.contains(expected),
            "{script}: {}",
            outcome.output
        );
    }
    assert_eq!(code("set -o errexit\nnosuchcmd"), 127);
    assert_eq!(code("set -o nounset\necho $missing"), 1);
}

#[test]
fn double_brackets_run_the_same_tests_single_ones_do() {
    for (double, single) in [
        ("[[ -n x ]]", "[ -n x ]"),
        ("[[ -z \"\" ]]", "[ -z \"\" ]"),
        ("[[ a = a ]]", "[ a = a ]"),
        ("[[ a != b ]]", "[ a != b ]"),
        ("[[ 2 -lt 10 ]]", "[ 2 -lt 10 ]"),
        ("[[ ! -n \"\" ]]", "[ ! -n \"\" ]"),
    ] {
        assert_eq!(code(double), code(single), "{double} vs {single}");
        assert_eq!(code(double), 0, "{double}");
    }
    assert_eq!(code("[[ -n \"\" ]]"), 1);
}

#[test]
fn double_bracket_patterns_match_only_the_unquoted_parts_as_globs() {
    for script in [
        r#"f='[id].tsx'; if [[ "$f" == "$f" ]]; then echo yes; else echo no; fi"#,
        r#"f='[id].tsx'; [[ i.tsx != "$f" && i.tsx == $f && "$f" != $f ]] && echo yes"#,
        r#"text='x[id]y'; word='[id]'; [[ "$text" == *"$word"* && xiy != *"$word"* ]] && echo yes"#,
        r#"b=feature/topic; [[ $b == feature/* && $b != bug/* ]] && echo yes"#,
        r#"p='*.json'; [[ report.json == $p && report.json != "$p" && report.json = *.json ]] && echo yes"#,
        r#"[[ 'a*b' == a\*b && abc != a\*b && '*' == '*' ]] && echo yes"#,
        r#"[[ 'a🙂' == [a-c]? && x == [!a-c] && '!' == "!" ]] && echo yes"#,
        r#"[[ '[[:alpha:]]' == "[[:alpha:]]" && x != '[[:alpha:]]' ]] && echo yes"#,
        r#"[[ "xabcx" == *"$(printf abc)"* ]] && echo yes"#,
        r#"[[ '[[:alpha:]]' == "${p:-[[:alpha:]]}" ]] && echo yes"#,
        r#"[[ report.rs == ${p:-*.rs} && report.rs != ${p:-'*'.rs} ]] && echo yes"#,
        r#"[ i != '[id]' ] && echo i | grep -q '[id]' && echo yes"#,
    ] {
        assert_eq!(output(script), "yes", "{script}");
    }

    let outcome = run("[[ abc =~ a.c ]]");
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(outcome.output.contains("regex matching"), "{outcome:?}");
}

#[test]
fn a_pattern_without_the_e_flag_gives_the_answer_of_gnu_grep_and_sed() {
    for (script, expected, status) in [
        (r"printf 'foo\nbar\n' | grep 'foo\|bar'", "foo\nbar", 0),
        ("echo abc | grep 'a.c'", "abc", 0),
        (r"printf 'abc\nx\n' | grep -v 'a.c'", "x", 0),
        ("echo abc | sed 's/a.c/X/'", "X", 0),
        (r"echo ab | sed 's/a\|b/X/'", "Xb", 0),
        (
            "echo 'fn main() {' > main.rs; grep 'fn main()' main.rs",
            "fn main() {",
            0,
        ),
        ("echo abc | grep 'a.d'", "", 1),
        ("echo ab | grep -oE 'a|ab'", "a", 0),
        ("echo ab | sed -E 's/a|ab/X/'", "Xb", 0),
        ("echo 'a;b' | grep -e 'a;' -e x", "a;b", 0),
    ] {
        let outcome = run(script);
        assert_eq!(
            (outcome.output.as_str(), outcome.exit_code.get()),
            (expected, status),
            "{script}"
        );
    }
}

#[test]
fn sed_e_matches_a_no_break_space_by_the_character_and_refuses_its_bytes() {
    for (script, expected, status) in [
        ("printf 'a\\u00a0b' | sed -E 's/\u{a0}/ /'", "a b", 0),
        (
            r"printf 'a\u00a0b' | sed -E 's/\xc2\xa0/ /'",
            r"sed: `\x` with a code past ASCII (194) is not supported; write the character itself",
            2,
        ),
    ] {
        let outcome = run(script);
        assert_eq!(
            (outcome.output.as_str(), outcome.exit_code.get()),
            (expected, status),
            "{script}"
        );
    }
}

#[test]
fn a_malformed_double_bracket_condition_names_what_is_wrong() {
    assert!(run("[[ -n x ").output.contains("expected `]]`"));
    assert!(run("[[ ]]").output.contains("expected a condition"));
    assert!(
        run("[[ a b c d ]]")
            .output
            .contains("at most three operands")
    );
    assert!(run("[[ ( -n x ]]").output.contains("expected `)`"));
}

#[test]
fn a_brace_group_runs_in_the_current_scope_and_is_one_branch() {
    let outcome = run("nosuchcmd || { echo handled; exit 3; }\necho unreachable");
    assert_eq!(outcome.exit_code.get(), 3);
    assert!(outcome.output.contains("handled"), "{outcome:?}");
    assert!(!outcome.output.contains("unreachable"), "{outcome:?}");

    assert_eq!(output("{ x=inside; }\necho $x"), "inside");
    assert_eq!(output("{ true; false; } && echo yes || echo no"), "no");
}

#[test]
fn an_empty_or_unterminated_group_is_a_parse_error_naming_itself() {
    assert!(run("{ }").output.contains("empty `{ }` group"));
    assert!(run("{ echo hi").output.contains("expected `}`"));
}

#[test]
fn a_compound_stage_carries_its_own_redirections() {
    let outcome = run("{ nosuchone; nosuchtwo; } 2> log\necho ---\ncat log | wc -l");
    let (before, after) = outcome.output.split_once("---").expect("the marker");
    assert!(!before.contains("command not found"), "{before:?}");
    assert_eq!(after.trim(), "2");
}

#[test]
fn assign_expansion_binds_the_name_it_substituted_for() {
    assert_eq!(output("echo ${x:=first}\necho $x"), "first\nfirst");
    assert_eq!(output("x=kept\necho ${x:=other}\necho $x"), "kept\nkept");
    let outcome = run("a=(x)\necho ${a[1]:=y}");
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(outcome.output.contains("cannot assign through an index"));
}

#[test]
fn a_required_expansion_ends_the_script_rather_than_carrying_on_empty() {
    let outcome = run("echo ${token:?no credential in scope}\necho after");
    assert_eq!(outcome.exit_code, ExitCode::FAILURE);
    assert!(
        outcome.output.contains("token: no credential in scope"),
        "{outcome:?}"
    );
    assert!(!outcome.output.contains("after"), "{outcome:?}");

    assert_eq!(output("token=ok\necho ${token:?missing}"), "ok");
    assert!(
        run("echo ${token:?}")
            .output
            .contains("token: parameter is not set")
    );
}

#[test]
fn comparisons_and_edits_join_quoted_pattern_fields_with_spaces() {
    for script in [
        r#"a=(a b c); b=(a b c); [[ "${a[@]}" == "${b[@]}" ]]; probe args $?; [[ a = "${b[@]}" ]]; probe args $?; [[ "${a[@]}" != "${b[@]}" ]]; probe args $?"#,
        r#"a=(a b); x='a b a b'; probe args "${x#"${a[@]}"}" "${x##"${a[@]}"*}" "${x%"${a[@]}"}" "${x%%*"${a[@]}"}" "${x/"${a[@]}"/X}" "${x//"${a[@]}"/X}""#,
        r#"f() { IFS=:; [[ "$@" == "$@" ]]; probe args $?; x='pre a b'; probe args "${x%"$@"}" "${x/*"$@"/X}"; }; f a b"#,
        r#"a=('a*' '' '[b]'); x=('xa*  [b]y' 'xa  by'); [[ "${x[0]}" == *"${a[@]}"? ]]; probe args $?; probe args "${x[@]//x"${a[@]}"?/Y}""#,
        r#"a=(a b); x='0 1'; [[ "$x" == "${!a[@]}" ]]; probe args $?; probe args "${x/"${!a[@]}"/X}""#,
    ] {
        ifs::compare(script);
    }
}

#[test]
fn global_substitution_reads_a_leading_slash_as_pattern_text() {
    for script in [
        r#"b=feature/x/y; probe args "${b////-}" "${b///-}" "${b///}" "${b///x/Z}""#,
        r#"a=(feature/x/y a//b / ''); probe args "${a[@]////-}" "${a[@]///?/X}" "${a[@]//\//-}" "${a[@]//"/"/-}""#,
    ] {
        ifs::compare(script);
    }
}

#[test]
fn pattern_edits_choose_bash_match_lengths_for_text_and_lists() {
    for script in [
        r#"f=a/b/c.tar.gz; probe args "${f#*/}" "${f##*/}" "${f%/*}" "${f%.*}" "${f%%.*}""#,
        r#"f='éa1b2a3b4'; probe args "${f/a*b/X}" "${f//a*b/X}" "${f/[0-9]/X}" "${f//[0-9]/X}" "${f//?/X}""#,
        r#"f='[id].tsx'; p='[id]'; probe args "${f#"$p"}" "${f%"$p"*}" "${f/"$p".*/x}" "${f//\[id\]/X}""#,
        r#"f='[[:alpha:]]'; probe args "${f#'[[:alpha:]]'}" "${f/"$f"/X}""#,
        r#"a=(a/b/c.tar.gz 'd e/f.txt' '' plain); probe args "${a[@]#*/}" "${a[@]##*/}" "${a[@]%.*}" "${a[@]%%.*}""#,
        r#"a=(a1b2 'a b' '' '🙂🙂'); IFS=,; probe args "${a[@]/?/X}" "${a[@]//?/X}" "${a[*]//[a-z]/Y}""#,
        r#"p='[id]'; a=('a[id][id]' 'id' ''); probe args "${a[@]/"$p"/X}" "${a[@]//"$p"/X}" "${a[@]//$p/Y}""#,
        r#"a=(abc ''); p=''; probe args "${a[@]#*}" "${a[@]##*}" "${a[@]%*}" "${a[@]%%*}" "${a[@]//*/X}" "${a[@]//"$p"/X}""#,
    ] {
        ifs::compare(script);
    }
}

#[path = "../../dekopon-provider-sdk-testkit/src/odd_texts.rs"]
mod odd_texts;

#[test]
fn pattern_characters_in_values_match_bash_quoted_and_unquoted() {
    ifs::compare(r#"f='src/[id]/x'; p='src/[id]/'; probe args "${f#$p}" "${f#"$p"}""#);
    ifs::compare(
        r#"f='[id].tsx'; g='[id].tsx'; [[ "$f" == "$g" ]]; probe args $?; [[ "$f" != "$g" ]]; probe args $?"#,
    );
    for (_, value) in odd_texts::odd_texts().filter(|(_, s)| s.contains(['*', '?', '['])) {
        let quoted = value.replace('\'', "'\\''");
        ifs::compare(&format!(
            r#"v='{quoted}'
w="x$v"; probe args "${{w%"$v"}}"
w="${{v}}x"; probe args "${{w#"$v"}}"
w="xyz$v"; probe args "${{w%$v}}"
w="a${{v}}b"; probe args "${{w/"$v"/Y}}" "${{w/$v/Y}}"
w="${{v}}-${{v}}"; probe args "${{w//"$v"/Y}}"
a=("x$v" "y$v"); probe args "${{a[@]%"$v"}}"
[[ "$v" == "$v" ]]; probe args $?; [[ abc == "$v" ]]; probe args $?
[[ "$v" == $v ]]; probe args $?; [[ abc == $v ]]; probe args $?"#
        ));
    }
}

#[test]
fn saved_scripts_and_jobs_use_the_same_patterns() {
    let invoker = WithJobs::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        r#"echo 'f=$1; [[ $f == *"$2" ]] && echo "${f%"$2"}"' > f.sh
bash f.sh 'a[id]' '[id]'
f='a/b/[id]'; { [[ $f == */"[id]" ]] && echo "${f##*/}"; } &"#,
        &invoker,
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "a\n[1]");
    assert_eq!(invoker.jobs.output(), "[id]");
}

#[test]
fn bash_help_shows_how_to_quote_patterns_and_trim_an_extension() {
    let help = output("bash --help");
    assert!(help.contains("quote literal parts"));
    let example = help
        .split("are globs. `")
        .nth(1)
        .unwrap()
        .split('`')
        .next()
        .unwrap();
    assert_eq!(output(example), "a.tar");
}

#[test]
fn shell_help_compares_saved_output_with_a_backslash_literally() {
    let comparison = r#"[[ $actual == "$saved" ]]"#;
    for command in ["bash --help", "sh --help"] {
        let help = output(command);
        assert!(help.contains(comparison), "{command}");
        assert!(help.contains("backslash"), "{command}");
    }
    let setup = r#"actual='{"text":"a\"b"}'; saved=$actual"#;
    assert_eq!(code(&format!("{setup}; {comparison}")), 0);
    assert_eq!(code(&format!("{setup}; [[ $actual == $saved ]]")), 1);
}

#[test]
fn nested_parameter_expansions_have_a_ceiling_rather_than_a_stack_overflow() {
    let deep = format!("echo {}x{}", "${a:-".repeat(200), "}".repeat(200));
    let outcome = run(&deep);
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(outcome.output.contains("nested deeper"), "{outcome:?}");
}

const MISSING_DIAGNOSTIC: &str =
    "cat: missing: no such buffer, nor a readable workspace file: this agent has no `fs.read`";

#[test]
fn a_function_can_copy_its_error_log_before_returning() {
    let result = run(
        "f() { cat missing || cat log > snapshot; cat snapshot; echo aside 2>other >&2; }; \
         f 2>log; echo ---; cat log; echo ---; cat other",
    );
    assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
    assert_eq!(
        result.output,
        format!("{MISSING_DIAGNOSTIC}\n---\n{MISSING_DIAGNOSTIC}\n---\naside")
    );
}

#[test]
fn a_groups_error_log_spends_one_budget_and_reports_truncation_once() {
    let fill = format!("printf %s {} >&2", "0".repeat(128));
    for (write, limits, prefix) in [
        (
            "echo one >&2; echo two >&2",
            Limits {
                max_output_lines: 2,
                ..Limits::default()
            },
            "one:two",
        ),
        (
            &fill,
            Limits {
                max_output_bytes: 128,
                ..Limits::default()
            },
            "zeros",
        ),
    ] {
        let result = run_with(
            &format!(
                r"{{ {write}; echo extra >&2; cat log > snapshot; echo again >&2; }} 2>log;
                  cat snapshot log | sed 's/^00*$/zeros/' | tr '\n' ':'"
            ),
            limits,
        );
        assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
        assert_eq!(
            result.output,
            format!("{prefix}:... redirected diagnostics truncated ...:").repeat(2)
        );
    }
}

#[test]
fn stderr_redirects_into_a_named_buffer_that_cat_reads_back() {
    let outcome = run("nosuchcmd 2> log\necho ---\ncat log");
    assert!(!outcome.output.starts_with("dekopon-shell:"), "{outcome:?}");
    let (before, after) = outcome.output.split_once("---").expect("the marker");
    assert!(!before.contains("command not found"), "{before:?}");
    assert!(after.contains("command not found"), "{after:?}");
}

#[test]
fn a_value_sent_to_stderr_escapes_a_command_substitution() {
    let outcome = run(r#"x=$(echo oops >&2; echo kept)
echo "[$x]""#);
    assert!(outcome.output.contains("oops"), "{outcome:?}");
    assert!(outcome.output.contains("[kept]"), "{outcome:?}");
}

#[test]
fn two_to_one_merges_diagnostics_into_the_value_a_substitution_captures() {
    let outcome = run(r#"x=$(nosuchcmd 2>&1)
echo "[$x]""#);
    assert!(outcome.output.contains("command not found]"), "{outcome:?}");
}

#[test]
fn both_streams_can_land_in_one_buffer() {
    let outcome = run("nosuchcmd > out 2>&1\ncat out");
    assert!(outcome.output.contains("command not found"), "{outcome:?}");

    let outcome = run("echo hi &> all\ncat all");
    assert_eq!(outcome.output, "hi");
}

#[test]
fn dev_null_discards_on_write_and_reads_empty() {
    assert_eq!(output("echo hi > /dev/null\necho after"), "after");
    assert_eq!(output("cat /dev/null"), "");
    assert!(output("cat nosuchbuffer").contains("cat: nosuchbuffer: no such buffer, nor a readable workspace file: this agent has no `fs.read`"));
}

#[test]
fn dev_stderr_and_dev_stdout_are_the_script_s_streams() {
    assert_eq!(output("echo oops > /dev/stderr; echo after"), "oops\nafter");
    assert_eq!(output("echo kept > /dev/stdout"), "kept");
    let outcome = run("x=$(echo oops > /dev/stderr; echo kept)\necho \"[$x]\"");
    assert!(outcome.output.ends_with("[kept]"), "{outcome:?}");
    assert!(outcome.output.contains("oops"), "{outcome:?}");
}

#[test]
fn a_redirection_covers_the_whole_body_of_the_function_it_is_written_on() {
    let outcome = run(
        "noisy() { nosuchone; nosuchtwo; echo value; }\nnoisy 2> log\necho ---\ncat log | wc -l",
    );
    let (before, after) = outcome.output.split_once("---").expect("the marker");
    assert!(!before.contains("command not found"), "{before:?}");
    assert_eq!(after.trim(), "2", "both diagnostics were collected");
}

#[test]
fn a_fatal_diagnostic_is_never_swallowed_by_a_redirection() {
    let outcome = run_with(
        "loop() { loop; }\nloop 2>/dev/null",
        Limits {
            max_recursion_depth: 4,
            ..Limits::default()
        },
    );
    assert!(outcome.output.contains("nested deeper"), "{outcome:?}");
}

#[test]
fn file_input_is_resolved_before_output_and_overrides_a_pipe() {
    for (script, expected) in [
        ("sort < f > f; cat f", "a\nb"),
        ("{ sort; } > f < f; cat f", "a\nb"),
        ("echo ignored | cat < f", "b\na"),
        ("echo ignored | cat < /dev/null", ""),
        (
            "name='two words'; echo yes > \"$name\"; cat < \"$name\"",
            "yes",
        ),
        ("cat() { echo shadow; }; echo \"$(< f)\"", "b\na"),
    ] {
        assert_eq!(
            output(&format!("printf 'b\\na\\n' > f; {script}")),
            expected,
            "{script}"
        );
    }
}

#[test]
fn a_provider_only_receives_stdin_after_the_redirect_succeeds() {
    let fixture = Fixture::default();
    let shell = Interpreter::new(Limits::default(), shell_threads());
    let outcome = shell.run("probe upper --text unused < nope", &fixture);
    assert_eq!(outcome.exit_code, ExitCode::FAILURE);
    assert!(
        outcome.output.starts_with("`< nope` did not run"),
        "{outcome:?}"
    );
    assert!(
        outcome.output.contains("this agent has no `fs.read`"),
        "{outcome:?}"
    );
    assert!(fixture.calls.lock().is_empty());

    let outcome = shell.run("printf 'one\\ntwo' > f; probe upper - < f", &fixture);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(
        *fixture.calls.lock(),
        [("cli-probe.upper".to_owned(), json!({"text": "one\ntwo"}))]
    );
}

#[test]
fn an_empty_redirect_name_prevents_provider_dispatch() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for command in [
        "out=\"\"\nprobe upper --text plum > \"$out\"",
        r#"probe upper --text plum > "$unset""#,
        r#"probe upper --text plum > """#,
        r#"probe upper --text plum >> """#,
        r#"probe upper --text plum 2> """#,
        r#"probe upper --text plum 2>> """#,
        r#"probe upper --text plum < """#,
        r#"{ probe upper --text plum; } > """#,
    ] {
        let fixture = Fixture::default();
        let outcome = shell.run(&format!("{command} && echo sent"), &fixture);
        assert!(fixture.calls.lock().is_empty(), "{command}: {outcome:?}");
        assert_eq!(outcome.exit_code, ExitCode::FAILURE, "{command}");
        assert!(
            outcome.output.contains("empty redirection name"),
            "{command}: {outcome:?}"
        );
        assert!(
            !outcome.output.lines().any(|line| line == "sent"),
            "{command}"
        );
    }
}

#[test]
fn an_empty_redirect_name_can_be_retried_with_a_quoted_space() {
    let outcome = run(r#"echo lost > "" || echo first > " "; echo second >> " "; cat < " ""#);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert!(outcome.output.ends_with("first\nsecond"), "{outcome:?}");
}

#[test]
fn a_file_redirect_requires_one_name_after_expansion() {
    for name in ["", "one two"] {
        let outcome = run(&format!("name='{name}'; cat < $name"));
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
        assert!(
            outcome.output.contains("exactly one file or buffer name"),
            "{outcome:?}"
        );
    }
}

#[test]
fn a_redirection_target_still_has_to_be_one_word() {
    let outcome = run("x='one two'\necho hi > $x");
    assert_ne!(outcome.exit_code, ExitCode::SUCCESS);
    assert!(
        outcome.output.contains("exactly one buffer name"),
        "{outcome:?}"
    );
}

#[test]
fn shell_shapes_this_interpreter_cannot_honor_are_rejected_by_their_own_name() {
    for (script, expected) in [
        ("echo `echo hi`", "backtick command substitution"),
        ("x=`date`", "backtick command substitution"),
        ("echo hi 3>/dev/null", "only descriptors 1"),
        ("cat 0< buf", "input duplication"),
        ("set -x\necho after", "option -x is not supported"),
        (
            "set -o noclobber\necho after",
            "-o noclobber is not supported",
        ),
        ("echo ((i++))", "a command of its own"),
        ("for ((i=0; i<3; i++)); do echo $i; done", "C-style"),
        ("(echo hi)", "subshells"),
        ("echo $((2 ** 3))", "`**` is not supported"),
        ("i=0; echo $(($i++))", "beside a name without `$`"),
        ("echo $((i + 1 = 2))", "beside a name without `$`"),
        ("echo $((i = 1, 2))", "the comma operator"),
        ("(( i <<= 2 ))", "bitwise"),
        ("echo $(( 1 > 0 ? 5 : 6 ))", "ternary"),
        ("echo $(( 1 & 2 ))", "bitwise"),
        ("echo $(( 1 ) x)", "between the closing parentheses"),
    ] {
        let outcome = run(script);
        assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{script}");
        assert!(
            outcome.output.contains(expected),
            "{script}: {}",
            outcome.output
        );
        assert!(!outcome.output.contains("after"), "{script}: ran anyway");
    }
}

#[test]
fn a_non_ascii_character_in_arithmetic_is_named_as_itself() {
    let outcome = run("echo $(( 1 é 2 ))");
    assert!(outcome.output.contains("'é'"), "{}", outcome.output);
}

#[test]
fn the_step_budget_stops_an_unbounded_loop() {
    let outcome = run_with(
        "while true; do x=1; done",
        Limits {
            max_steps: 500,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(
        outcome.output.contains("step budget exhausted"),
        "{}",
        outcome.output
    );
    assert!(outcome.steps <= 501);
}

#[test]
fn the_recursion_cap_stops_runaway_shell_functions() {
    let outcome = run_with(
        "recurse() { recurse; }\nrecurse",
        Limits {
            max_recursion_depth: 16,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(
        outcome.output.contains("nested deeper"),
        "{}",
        outcome.output
    );
}

#[test]
fn recursion_through_substitutions_and_blocks_is_refused_before_it_overflows_a_2_mib_stack() {
    for script in [
        "f() { echo $(echo $(echo $(echo $(echo $(echo $(echo $(echo $(f)))))))); }; f".to_owned(),
        format!(
            "f() {{ {}f{}; }}; f",
            "if true; then ".repeat(30),
            "; fi".repeat(30)
        ),
        format!("f() {{ [[ {}-n $(f) ]]; }}; f", "! ".repeat(58)),
        format!(
            "f() {{ echo {}$(f){}; }}; f",
            "${a:-".repeat(31),
            "}".repeat(31)
        ),
        "f() {\nxargs f <<EOF\na\nEOF\n}\nf".to_owned(),
    ] {
        let [permit] = shell_threads().reserve().unwrap();
        let outcome = std::thread::scope(|scope| {
            permit
                .spawn(scope, GRAMMAR_TEST, || run(&script))
                .expect("a 2 MiB thread")
                .join()
                .expect("the script returns an outcome")
        });
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
        assert!(
            outcome.output.contains("nested deeper than 32 levels"),
            "{script}: {}",
            outcome.output
        );
    }
}

#[test]
fn the_capability_call_cap_is_independent_of_the_step_budget() {
    let outcome = run_with(
        "for i in 1 2 3 4 5; do probe upper --text $i; done",
        Limits {
            max_capability_calls: 2,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert_eq!(outcome.capability_calls, 2);
    assert!(
        outcome
            .output
            .contains("turn's capability-call budget of 2 is spent"),
        "{}",
        outcome.output
    );
}

fn on_a_two_mib_stack(script: &str) -> ScriptOutcome {
    let [permit] = shell_threads().reserve().unwrap();
    std::thread::scope(|scope| {
        permit
            .spawn(scope, GRAMMAR_TEST, || run(script))
            .expect("spawn the interpreter thread")
            .join()
            .expect("join the interpreter thread")
    })
}

fn arithmetic_calls_deep(expression: &str, calls: u32) -> String {
    format!(
        "f() {{ if [ $1 -gt 0 ]; then f $(( $1 - 1 )); else echo $(( {expression} )); fi; }}\nf {calls}"
    )
}

fn arithmetic_thirty_calls_deep(expression: &str) -> String {
    arithmetic_calls_deep(expression, 30)
}

#[test]
fn alternating_expansions_share_parse_depth_on_a_two_mib_stack() {
    let mut body = "echo hi".to_owned();
    for _ in 0..63 {
        body = format!("echo {}$({}){}", "${a:-".repeat(31), body, "}".repeat(31));
    }
    assert_eq!(on_a_two_mib_stack(&body).exit_code, ExitCode::SYNTAX);

    let mut body = "echo hi".to_owned();
    for level in 0..63 {
        body = format!(
            "echo $(cat <<E{level}\n{}$({body}){}\nE{level}\n)",
            "${a:-".repeat(31),
            "}".repeat(31)
        );
    }
    assert_eq!(on_a_two_mib_stack(&body).exit_code, ExitCode::SYNTAX);
}

#[test]
fn deeply_nested_input_is_a_syntax_error_rather_than_a_dead_process() {
    for script in [
        format!("echo $(( {}1{} ))", "(".repeat(4_000), ")".repeat(4_000)),
        format!("echo {}echo hi{}", "$(".repeat(2_000), ")".repeat(2_000)),
        format!(
            "{}echo x{}",
            "if true; then ".repeat(2_000),
            "; fi".repeat(2_000)
        ),
        format!(
            "echo ${{name[{}echo 1{}]}}",
            "$(".repeat(1_000),
            ")".repeat(1_000)
        ),
        arithmetic_thirty_calls_deep(&format!("{}1", "!".repeat(4_094))),
        arithmetic_thirty_calls_deep(&format!("{}1", "- ".repeat(4_094))),
        arithmetic_thirty_calls_deep(&format!("{}1", "! - ".repeat(2_047))),
        arithmetic_thirty_calls_deep(&format!("{}1", "1+".repeat(2_047))),
        arithmetic_thirty_calls_deep(&format!("{}1", "1+".repeat(65))),
    ] {
        let outcome = on_a_two_mib_stack(&script);
        assert_eq!(
            outcome.exit_code,
            ExitCode::SYNTAX,
            "{}",
            &script[..script.len().min(60)]
        );
        assert!(
            outcome.output.contains("syntax error"),
            "{}",
            outcome.output
        );
    }
    assert_eq!(output("echo $(( ((((1 + 1)))) ))"), "2");
    assert_eq!(output("echo $(echo $(echo $(echo deep)))"), "deep");
    let at_the_ceiling = arithmetic_calls_deep(&format!("{}1", "1+".repeat(64)), 12);
    assert_eq!(on_a_two_mib_stack(&at_the_ceiling).output, "65");
}

#[test]
fn a_condition_chain_past_the_ceiling_is_refused() {
    for (script, construct) in [
        (format!("{}true", "if ".repeat(2_000)), "an `if` statement"),
        (
            format!("{}true", "if true; then :; elif ".repeat(2_000)),
            "an `if` statement",
        ),
        (format!("{}true", "while ".repeat(2_000)), "a `while` loop"),
        (format!("{}true", "until ".repeat(2_000)), "an `until` loop"),
        (
            format!("echo $({}true)", "while ".repeat(2_000)),
            "a `while` loop",
        ),
    ] {
        let outcome = on_a_two_mib_stack(&script);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{}", &script[..40]);
        assert!(
            outcome
                .output
                .contains(&format!("{construct} nested more than 64 levels deep")),
            "{}",
            outcome.output
        );
    }
    let nested = format!(
        "f() {{ {}echo deep{}; }}; f",
        "while true; do if true; then ".repeat(5),
        "; break; fi; done".repeat(5)
    );
    assert_eq!(on_a_two_mib_stack(&nested).output, "deep");
}

#[test]
fn thirty_two_nested_if_and_while_bodies_still_run() {
    for script in [
        format!(
            "{}echo ok{}",
            "if true; then ".repeat(32),
            "; fi".repeat(32)
        ),
        format!(
            "{}echo ok{}",
            "while true; do ".repeat(32),
            "; break; done".repeat(32)
        ),
    ] {
        assert_eq!(on_a_two_mib_stack(&script).output, "ok");
    }
}

#[test]
fn the_deadline_bounds_slow_capability_calls_not_only_long_scripts() {
    struct Slow;

    impl Slow {
        fn parse_command(
            &self,
            word: &str,
            _argv: &[String],
            _stdin_piped: bool,
        ) -> Option<Result<dekopon_shell::CommandProposal, CommandRun>> {
            (word == "slow").then(|| proposal("slow.call", json!({})))
        }
    }

    impl CapabilityInvoker for Slow {
        fn granted(&self) -> Vec<String> {
            vec!["slow.call".to_owned()]
        }

        fn has_command_word(&self, word: &str) -> bool {
            word == "slow"
        }

        fn run(
            &self,
            call: dekopon_shell::RunCall,
            streams: dekopon_shell::Streams,
            tree: &dekopon_process::TreeContext,
        ) -> dekopon_shell::RunResult {
            dekopon_test_support::run_parsed(self, call, streams, tree, Self::parse_command)
        }

        fn invoke(
            &self,
            proposal: dekopon_shell::CommandProposal,
            streams: dekopon_shell::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            let input = proposal.input;
            std::thread::sleep(Duration::from_millis(20));
            streams.reply(&input)
        }
    }

    let script = "slow call\n".repeat(32);
    let outcome = Interpreter::new(
        Limits {
            timeout: Duration::from_millis(60),
            ..Limits::default()
        },
        shell_threads(),
    )
    .run(&script, &Slow);
    assert_eq!(outcome.exit_code, ExitCode::TIMEOUT, "{}", outcome.output);
    assert!(
        outcome.capability_calls < 32,
        "{}",
        outcome.capability_calls
    );
    assert!(outcome.steps < 128, "{}", outcome.steps);
}

#[test]
fn the_wall_clock_deadline_reports_exit_code_124() {
    let outcome = run_with(
        "sleep 30",
        Limits {
            timeout: Duration::from_millis(20),
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::TIMEOUT);
    assert!(outcome.output.contains("deadline"), "{}", outcome.output);
}

#[test]
fn output_ceilings_truncate_keeping_head_and_tail() {
    let outcome = run_with(
        "i=0\nwhile [ $i -lt 60 ]; do echo line-$i; i=$(( i + 1 )); done",
        Limits {
            max_output_bytes: 64,
            ..Limits::default()
        },
    );
    assert!(outcome.truncated);
    assert_eq!(
        outcome.output,
        "line-0\nline-1\nline-2\nline-3\n...\nline-57\nline-58\nline-59"
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
}

#[test]
fn a_single_oversized_line_cannot_bypass_the_byte_ceiling() {
    let outcome = run_with(
        "echo start\nx=$(echo aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa)\necho \"$x$x$x$x\"",
        Limits {
            max_output_bytes: 64,
            ..Limits::default()
        },
    );
    assert!(outcome.truncated);
    assert!(outcome.output.len() < 400, "{}", outcome.output);
}

#[test]
fn a_provider_command_help_page_is_stdout_exit_0_and_capturable() {
    let fixture = Fixture::default();
    let outcome =
        Interpreter::new(Limits::default(), shell_threads()).run("probe --help", &fixture);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(
        outcome.output,
        "Usage: probe <COMMAND>\n\nCommands:\n  upper  Uppercase text"
    );
    assert_eq!(outcome.capability_calls, 0);
    assert!(fixture.calls.lock().is_empty(), "help invoked a capability");

    let captured = run("h=$(probe --help); echo \"[$?]\"; echo \"$h\"");
    assert_eq!(
        captured.output,
        "[0]\nUsage: probe <COMMAND>\n\nCommands:\n  upper  Uppercase text"
    );
    assert_eq!(captured.capability_calls, 0);
}

#[test]
fn a_provider_command_usage_error_is_a_diagnostic_with_exit_2() {
    let outcome = run("x=$(probe bogus); echo \"[$x] $?\"");
    assert_eq!(
        outcome.output,
        "error: unrecognized subcommand 'bogus'\n\nUsage: probe <COMMAND>\n[] 2"
    );
    assert_eq!(outcome.capability_calls, 0);
    assert_eq!(
        output("probe bogus 2> log; echo \"status $?\"; cat log"),
        "status 2\nerror: unrecognized subcommand 'bogus'\n\nUsage: probe <COMMAND>"
    );
}

#[test]
fn a_provider_command_reads_piped_text_verbatim_and_values_as_json() {
    let fixture = Fixture::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "echo hello | probe upper -\nprobe object --a 1 | probe upper -\nprobe upper --text flag",
        &fixture,
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
    assert_eq!(
        *fixture.calls.lock(),
        vec![
            ("cli-probe.upper".to_owned(), json!({"text": "hello\n"})),
            ("fixture.object".to_owned(), json!({"a": 1})),
            ("cli-probe.upper".to_owned(), json!({"text": "{\"a\":1}\n"})),
            ("cli-probe.upper".to_owned(), json!({"text": "flag"})),
        ]
    );
    assert_eq!(outcome.capability_calls, 4);
    assert_eq!(
        output("probe upper -; echo $?"),
        "probe: no input was piped for -\n2"
    );
}

#[test]
fn a_provider_command_proposal_still_needs_the_grant() {
    let fixture = Fixture::default();
    let outcome =
        Interpreter::new(Limits::default(), shell_threads()).run("probe ungranted", &fixture);
    assert_eq!(outcome.exit_code, ExitCode::NOT_FOUND);
    assert_eq!(
        outcome.output,
        "dekopon-shell: probe: requires capability nothing.granted, which is not granted in this \
         session"
    );
    assert!(fixture.calls.lock().is_empty(), "an ungranted proposal ran");
    assert_eq!(outcome.capability_calls, 0);
}

#[test]
fn a_provider_command_decline_is_a_usage_error() {
    let outcome = run("probe decline");
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert_eq!(outcome.output, "probe: declined");
    assert_eq!(outcome.capability_calls, 0);
}

#[test]
fn a_command_run_that_errored_or_was_refused_is_not_a_usage_error() {
    let errored = run("probe errored; echo $?");
    assert_eq!(
        errored.output,
        "probe: failed: could not connect to broker socket\n1"
    );
    assert_eq!(errored.capability_calls, 0);

    let refused = run("probe cancelled; echo $?");
    assert_eq!(refused.output, "probe: denied: session-cancelled\n126");
    assert_eq!(refused.capability_calls, 0);
}

#[test]
fn a_rendered_page_charges_no_capability_call() {
    let outcome = run_with(
        "probe --help > page\nprobe --help > page\nprobe upper --text once\necho $?",
        Limits {
            max_capability_calls: 1,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
    assert_eq!(outcome.output, "{\"text\":\"ONCE\"}\n0");
    assert_eq!(outcome.capability_calls, 1);
}

#[test]
fn rendered_output_obeys_the_output_ceiling() {
    let outcome = run_with(
        "probe --help",
        Limits {
            max_output_bytes: 16,
            ..Limits::default()
        },
    );
    assert!(outcome.truncated, "{}", outcome.output);
    assert!(outcome.output.len() <= 16, "{}", outcome.output);
}

#[test]
fn the_process_environment_never_leaks_into_a_script() {
    assert!(
        std::env::var_os("PATH").is_some(),
        "this test is only meaningful when PATH is set in the host process"
    );
    let outcome = run(r#"echo "[$PATH]"; echo "[$HOME]"; echo "[$OPENAI_API_KEY]""#);
    assert_eq!(outcome.output, "[]\n[]\n[]");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);

    assert_eq!(run(r#"PATH=mine; echo "[$PATH]""#).output, "[mine]");
}

#[test]
fn a_normal_multi_step_script_fits_comfortably_in_the_defaults() {
    let script = "\
summarize() {
  local total=0
  for item in $@; do
    total=$(( total + item ))
  done
  echo $total
}

results=''
for group in 1 2 3; do
  inner=0
  while [ $inner -lt 3 ]; do
    r=$(probe object --group $group --inner $inner)
    echo \"$r\" | jq -r '\"\\(.group)-\\(.inner)\"'
    inner=$(( inner + 1 ))
  done
done
summarize 1 2 3 4
cap --list | jq length";
    let outcome = run(script);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
    assert!(!outcome.truncated, "{}", outcome.output);
    assert_eq!(outcome.capability_calls, 9);
    assert!(outcome.output.contains("1-0"), "{}", outcome.output);
    assert!(outcome.output.contains("3-2"), "{}", outcome.output);
    assert!(outcome.output.contains("10"), "{}", outcome.output);
    assert!(
        outcome.output.trim_end().ends_with('9'),
        "{}",
        outcome.output
    );
}

#[test]
fn a_syntax_error_reports_exit_code_two_without_running_anything() {
    let outcome = run("echo before\nif true; then echo hi");
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(
        outcome.output.contains("syntax error"),
        "{}",
        outcome.output
    );
    assert!(!outcome.output.contains("before"), "{}", outcome.output);
}

#[test]
fn echo_writes_its_newline_into_the_pipe() {
    assert_eq!(output("echo hi | wc -c"), "3");
    let fixture = Fixture::default();
    Interpreter::new(Limits::default(), shell_threads()).run("echo hi | probe upper -", &fixture);
    assert_eq!(
        *fixture.calls.lock(),
        vec![("cli-probe.upper".to_owned(), json!({"text": "hi\n"}))]
    );
}

#[test]
fn cat_redirected_to_diagnostics_consumes_its_pipe_without_leaking_into_a_capture() {
    let redirected = run("printf 'payload\\n' | cat >&2");
    assert_eq!(redirected.exit_code, ExitCode::SUCCESS, "{redirected:?}");
    assert_eq!(redirected.output, "payload");
    let captured = run("v=$(printf 'error\\n' | cat >&2); printf 'stdout:%s' \"$v\"");
    assert_eq!(captured.exit_code, ExitCode::SUCCESS, "{captured:?}");
    assert_eq!(captured.output, "error\nstdout:");
    let binary = run("printf '/w==' | base64 -d | cat >&2");
    assert_eq!(binary.exit_code, ExitCode::SUCCESS, "{binary:?}");
    assert!(binary.output.contains('�'), "{binary:?}");
}

#[test]
fn text_commands_count_and_transform_pipe_bytes_not_json_array_elements() {
    assert_eq!(output("printf '[\"a\",\"b\"]' | wc -l"), "0");
    assert_eq!(output("printf 'a b\\nc d' | wc"), "1 4 7");
    assert_eq!(output("printf 'a b\\nc d' | wc -l -w"), "1 4");
    assert_eq!(output("printf 'foo\\nbop' | sed s/o/0/g"), "f00\nb0p");
    assert_eq!(output("printf 'alpha\\nbravo' | grep b"), "bravo");
}

#[test]
fn cut_refuses_missing_and_conflicting_field_selections() {
    let missing = run("printf 'a:b' | cut -f");
    assert_eq!(missing.exit_code.get(), 2, "{missing:?}");
    assert!(missing.output.contains("--fields"), "{missing:?}");
    for (script, cause) in [
        ("printf 'a:b' | cut", "cut: -f or -c is required"),
        (
            "printf 'a:b' | cut -f 1 -c 1",
            "cut: -f and -c are mutually exclusive",
        ),
    ] {
        let result = run(script);
        assert_eq!(result.exit_code.get(), 2, "{script}: {result:?}");
        assert!(result.output.contains(cause), "{script}: {result:?}");
    }
}

#[test]
fn uniq_refuses_conflicting_and_unsupported_options() {
    for (script, cause) in [
        (
            "printf 'a\\na' | uniq -d -u",
            "uniq: -d and -u are mutually exclusive",
        ),
        (
            "printf 'a\\na' | uniq -i",
            "uniq: option not yet supported: -i",
        ),
    ] {
        let result = run(script);
        assert_eq!(result.exit_code.get(), 2, "{script}: {result:?}");
        assert!(result.output.contains(cause), "{script}: {result:?}");
    }
}

#[test]
fn wc_refuses_unsupported_options() {
    let result = run("printf a | wc -m");
    assert_eq!(result.exit_code.get(), 2, "{result:?}");
    assert!(
        result.output.contains("wc: option not yet supported: -m"),
        "{result:?}"
    );
}

#[test]
fn cat_copies_bytes_into_a_command_substitution_capture() {
    let captured = run("v=$(printf x | cat); printf '%s' \"$v\"");
    assert_eq!(captured.exit_code, ExitCode::SUCCESS, "{captured:?}");
    assert_eq!(captured.output, "x");
    assert_eq!(
        output("v=$(printf 'a\\nb\\n' | cat | cat); printf '%s' \"$v\""),
        "a\nb"
    );
    let invalid = run("v=$(printf '/w==' | base64 -d | cat)");
    assert_ne!(invalid.exit_code, ExitCode::SUCCESS, "{invalid:?}");
    assert!(invalid.output.contains("not valid UTF-8"), "{invalid:?}");
}

#[test]
fn a_flooding_producer_ends_when_the_last_stage_stops_reading() {
    let flood = "x".repeat(256 * 1024);
    let script = format!("printf 'first\\n{flood}' | read line\necho $line ${{PIPESTATUS[@]}}");
    let outcome = run(&script);
    assert_eq!(outcome.output, "first 0 0");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
}

#[test]
fn cat_passes_an_unending_stream_through_until_its_reader_closes() {
    let outcome = run("while true; do echo y; done | cat | read line\necho $line ${PIPESTATUS[@]}");
    assert_eq!(outcome.output, "y 0 0 0");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
}

#[test]
fn a_provider_list_crosses_the_pipe_as_one_json_document() {
    let fixture = Fixture::default();
    Interpreter::new(Limits::default(), shell_threads())
        .run("probe list | probe upper -", &fixture);
    assert_eq!(
        fixture.calls.lock().last(),
        Some(&(
            "cli-probe.upper".to_owned(),
            json!({"text": "[\"a\",\"b\"]\n"})
        ))
    );
}

#[test]
fn a_final_cat_streams_its_input_to_the_output_as_it_arrives() {
    let line = "x".repeat(1023);
    let script = format!("i=0; while [ $i -lt 1024 ]; do echo {line}; i=$((i+1)); done | cat");
    assert_eq!(run(&script).exit_code, ExitCode::SUCCESS);
    let limits = Limits {
        timeout: Duration::from_secs(2),
        ..Limits::default()
    };
    let slow = run_with("{ echo first; sleep 60; } | cat", limits);
    assert!(slow.output.starts_with("first\n"), "{}", slow.output);
    assert_eq!(output("printf a | cat > buf\necho ---\ncat buf"), "---\na");
}

#[derive(Default)]
struct Workspace {
    files: Mutex<BTreeMap<String, String>>,
}

impl Workspace {
    fn seeded() -> Self {
        Self {
            files: Mutex::new(BTreeMap::from([("out".to_owned(), "old".to_owned())])),
        }
    }

    fn run(&self, script: &str) -> (String, String) {
        let output = Interpreter::new(Limits::default(), shell_threads())
            .run(script, self)
            .output;
        (output, self.files.lock()["out"].clone())
    }
}

impl CapabilityInvoker for Workspace {
    fn granted(&self) -> Vec<String> {
        vec!["fs.put".to_owned()]
    }

    fn command_words(&self) -> Vec<String> {
        vec!["put".to_owned(), "save".to_owned()]
    }

    fn run(
        &self,
        call: dekopon_shell::RunCall,
        streams: dekopon_shell::Streams,
        _tree: &TreeContext,
    ) -> dekopon_shell::RunResult {
        let mut bytes = String::new();
        if let Some(stdin) = streams.stdin {
            std::io::Read::read_to_string(
                &mut std::os::unix::net::UnixStream::from(stdin),
                &mut bytes,
            )
            .unwrap();
        }
        self.files.lock().insert(workspace_path(&call), bytes);
        dekopon_shell::RunResult::Invoked {
            capability: "fs.put".to_owned(),
            input: json!({}),
            secret_use: None,
            result: CapabilityCallResult::Succeeded,
        }
    }

    fn invoke(
        &self,
        _proposal: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &TreeContext,
    ) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

fn workspace_path(call: &dekopon_shell::RunCall) -> String {
    call.argv
        .first()
        .map_or_else(|| "out".to_owned(), ToString::to_string)
}

#[test]
fn a_failed_producer_lands_what_it_wrote_with_or_without_pipefail() {
    for (script, expected) in [
        (
            "{ echo first; exit 7; } | put; echo ${PIPESTATUS[@]}",
            "7 0",
        ),
        (
            "set -o pipefail; { echo first; exit 7; } | put; echo $?",
            "7",
        ),
    ] {
        assert_eq!(
            Workspace::seeded().run(script),
            (expected.to_owned(), "first\n".to_owned()),
            "{script}"
        );
    }
}

#[test]
fn a_producer_ended_by_a_limit_lands_what_it_wrote() {
    let (output, written) = Workspace::seeded()
        .run("recurse() { recurse; }; { echo first; recurse; } | put; echo after");
    assert_eq!(written, "first\n");
    assert!(output.contains("recursion"), "{output}");
    assert!(!output.contains("after"), "{output}");
}

#[test]
fn a_succeeding_producer_commits_the_final_stage_write() {
    for word in ["put", "save", "unlisted-save"] {
        let workspace = Workspace::seeded();
        assert_eq!(
            workspace.run(&format!(
                "word={word}; echo first | \"$word\"; echo ${{PIPESTATUS[@]}}"
            )),
            ("0 0".to_owned(), "first\n".to_owned()),
            "{word}"
        );
    }
}

#[test]
fn a_final_function_or_xargs_runs_all_its_writes() {
    for script in [
        "f() { put a; put b; }; { echo first; exit 7; } | f",
        "{ echo a; echo b; exit 7; } | xargs put",
    ] {
        let workspace = Workspace::seeded();
        let (output, _) = workspace.run(script);
        assert_eq!(output, "", "{script}");
        let files = workspace.files.lock();
        assert_eq!(files["a"], "", "{script}");
        assert_eq!(files["b"], "", "{script}");
    }
}

#[test]
fn a_write_outside_the_final_stage_of_a_pipeline_commits_as_it_ends() {
    for (script, file) in [
        ("{ echo first; exit 7; } | put | cat", "first\n"),
        ("put", ""),
    ] {
        assert_eq!(Workspace::seeded().run(script).1, file, "{script}");
    }
}

#[test]
fn non_final_assignments_are_isolated_and_the_last_stage_keeps_its_scope() {
    for (script, expected) in [
        ("x=outer; { x=inner; echo ok; } | cat; echo $x", "ok\nouter"),
        ("x=o; f() { x=i; echo ok; }; f|cat; echo $x", "ok\no"),
        ("x=outer; echo inner | { read x; }; echo $x", "inner"),
        ("echo o > b; { echo i > b; cat b; }|cat; cat b", "i\ni"),
    ] {
        assert_eq!(output(script), expected);
    }
}

struct OrderedFixture {
    fixture: Fixture,
    released: Mutex<mpsc::Receiver<()>>,
    release: mpsc::SyncSender<()>,
}

impl OrderedFixture {
    fn parse_command(
        &self,
        word: &str,
        argv: &[String],
        stdin_piped: bool,
    ) -> Option<Result<dekopon_shell::CommandProposal, CommandRun>> {
        if argv == ["upper", "--text", "held"] || argv == ["line", "second"] {
            self.released
                .lock()
                .recv_timeout(Duration::from_secs(2))
                .expect("consumer observed first output before producer supplied second line");
        }
        if argv == ["line", "second"] {
            return Some(Err(CommandRun::Rendered {
                stdout: "second\n".to_owned(),
                stderr: String::new(),
                status: 0,
            }));
        }
        if argv == ["upper", "--text", "release"] {
            self.release.send(()).expect("producer still waiting");
        }
        self.fixture.parse_command(word, argv, stdin_piped)
    }
}

impl CapabilityInvoker for OrderedFixture {
    fn granted(&self) -> Vec<String> {
        self.fixture.granted()
    }

    fn has_command_word(&self, word: &str) -> bool {
        self.fixture.has_command_word(word)
    }

    fn run(
        &self,
        call: dekopon_shell::RunCall,
        streams: dekopon_shell::Streams,
        tree: &dekopon_process::TreeContext,
    ) -> dekopon_shell::RunResult {
        dekopon_test_support::run_parsed(self, call, streams, tree, Self::parse_command)
    }

    fn invoke(
        &self,
        proposal: dekopon_shell::CommandProposal,
        streams: dekopon_shell::Streams,
        tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        self.fixture.invoke(proposal, streams, tree)
    }
}

fn ordered_fixture() -> OrderedFixture {
    let (release, released) = mpsc::sync_channel(1);
    OrderedFixture {
        fixture: Fixture::default(),
        released: Mutex::new(released),
        release,
    }
}

#[test]
fn a_compound_emits_its_first_line_before_its_second_statement() {
    let fixture = ordered_fixture();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "{ echo first; probe upper --text held; } | { read first; probe upper --text release; cat; }",
        &fixture,
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
    assert_eq!(
        outcome.output,
        "{\"text\":\"RELEASE\"}\n{\"text\":\"HELD\"}"
    );
}

#[test]
fn xargs_emits_one_item_before_requesting_the_next() {
    let fixture = ordered_fixture();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "{ echo first; probe line second; } | xargs probe upper --text | { read first; probe upper --text release; cat; }",
        &fixture,
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
    assert_eq!(
        outcome.output,
        "{\"text\":\"RELEASE\"}\n{\"text\":\"SECOND\"}"
    );
}

struct StdinFixture {
    fixture: Fixture,
    received: Mutex<Vec<bool>>,
}

impl StdinFixture {
    fn parse_command(
        &self,
        word: &str,
        argv: &[String],
        stdin_piped: bool,
    ) -> Option<Result<dekopon_shell::CommandProposal, CommandRun>> {
        self.received.lock().push(stdin_piped);
        self.fixture.parse_command(word, argv, stdin_piped)
    }
}

impl CapabilityInvoker for StdinFixture {
    fn granted(&self) -> Vec<String> {
        self.fixture.granted()
    }

    fn has_command_word(&self, word: &str) -> bool {
        self.fixture.has_command_word(word)
    }

    fn run(
        &self,
        call: dekopon_shell::RunCall,
        streams: dekopon_shell::Streams,
        tree: &dekopon_process::TreeContext,
    ) -> dekopon_shell::RunResult {
        dekopon_test_support::run_parsed(self, call, streams, tree, Self::parse_command)
    }

    fn invoke(
        &self,
        proposal: dekopon_shell::CommandProposal,
        streams: dekopon_shell::Streams,
        tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        self.fixture.invoke(proposal, streams, tree)
    }
}

#[test]
fn a_compound_read_does_not_pass_its_stream_to_a_provider() {
    let fixture = StdinFixture {
        fixture: Fixture::default(),
        received: Mutex::default(),
    };
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "printf 'a\\nb\\n' | while read n; do probe object --a 1; done",
        &fixture,
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
    assert_eq!(*fixture.received.lock(), vec![false, false]);
}

#[test]
fn sibling_non_final_loops_share_the_tree_step_budget() {
    let limits = Limits {
        max_steps: 150,
        ..Limits::default()
    };
    let outcome = run_with(
        "{ while true; do :; done; } | { while true; do :; done; } | cat",
        limits,
    );
    assert_eq!(outcome.steps, limits.max_steps);
    assert_ne!(outcome.exit_code, ExitCode::SUCCESS);
}

#[test]
fn a_substitution_after_the_consumer_closed_does_not_end_the_script() {
    let flood = "x".repeat(256 * 1024);
    let script = format!(
        "{{ printf 'first\\n{flood}'; case $(echo x) in x) true;; esac; }} | read first\necho $first ${{PIPESTATUS[@]}}\necho after"
    );
    let outcome = run(&script);
    assert_eq!(outcome.output, "first 0 0\nafter");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
}

#[derive(Default)]
struct StubJobs {
    seeds: Mutex<Vec<String>>,
    run_at_wait: Option<Mutex<BTreeMap<JobId, JobSeed>>>,
    outputs: Mutex<Vec<dekopon_shell::JobOutput>>,
    waited: Mutex<Vec<JobId>>,
    evicted: Mutex<Vec<JobId>>,
    killed: Mutex<Vec<JobId>>,
    killed_subagents: Mutex<Vec<SubagentHandle>>,
}

impl StubJobs {
    fn finished(&self, id: JobId) -> Result<std::sync::Arc<dekopon_shell::JobResult>, JobRefusal> {
        if self.evicted.lock().contains(&id) {
            return Err(JobRefusal::NotYours(id));
        }
        let output = self
            .outputs
            .lock()
            .get(id.get() as usize - 1)
            .cloned()
            .ok_or(JobRefusal::NotYours(id))?;
        Ok(std::sync::Arc::new(dekopon_shell::JobResult {
            failed_commands: Default::default(),
            subagents: Vec::new(),
            outcome: dekopon_process::JobOutcome::Succeeded,
            exit: ExitCode::SUCCESS,
            output,
            assets: Vec::new(),
            asset_errors: Vec::new(),
        }))
    }

    fn inline(&self, output: String) {
        let receipt = dekopon_core::spool::Receipt {
            bytes: output.len() as u64,
            lines: output.lines().count() as u64,
            copy: dekopon_core::spool::CopyStatus::NotKept {
                reason: "inline".into(),
            },
        };
        self.outputs
            .lock()
            .push(dekopon_shell::JobOutput::inline(output, receipt, None));
    }

    fn output(&self) -> String {
        self.outputs.lock()[0].fit(|_| true).unwrap().0
    }

    fn run(&self, seed: JobSeed) {
        self.outputs.lock().push(run_job(seed, &Fixture::default()));
    }
}

fn run_job(seed: JobSeed, invoker: &dyn CapabilityInvoker) -> dekopon_shell::JobOutput {
    let tree = seed.tree().clone();
    Interpreter::new(Limits::default(), shell_threads())
        .start_seed(seed, &tree)
        .expect("the job takes its copy")
        .run(invoker, &tree)
        .output
        .settle_job(|_| dekopon_shell::Kept::Spooled {
            id: "sample".into(),
        })
}

impl JobControl for StubJobs {
    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal> {
        let mut seeds = self.seeds.lock();
        seeds.push(seed.text().to_string());
        let id = JobId::new(seeds.len() as u64);
        drop(seeds);
        if let Some(pending) = &self.run_at_wait {
            pending.lock().insert(id, seed);
        } else {
            self.run(seed);
        }
        Ok(id)
    }

    fn list(&self) -> Vec<JobSummary> {
        let waited = self.waited.lock();
        self.seeds
            .lock()
            .iter()
            .enumerate()
            .map(|(index, text)| {
                let id = JobId::new(index as u64 + 1);
                let state = if waited.contains(&id) {
                    dekopon_process::JobState::Finished {
                        outcome: dekopon_process::JobOutcome::Succeeded,
                        exit: ExitCode::SUCCESS,
                        after: Duration::from_secs(1),
                    }
                } else {
                    dekopon_process::JobState::Running {
                        elapsed: Duration::from_secs(12),
                    }
                };
                JobSummary {
                    subagents: Vec::new(),
                    id,
                    state,
                    text: text.clone().into(),
                }
            })
            .collect()
    }

    fn wait(
        &self,
        ids: &[JobId],
        _keep_waiting: &dyn Fn() -> bool,
    ) -> Vec<Result<JobWait, JobRefusal>> {
        self.waited.lock().extend_from_slice(ids);
        if let Some(pending) = &self.run_at_wait {
            for seed in std::mem::take(&mut *pending.lock()).into_values() {
                self.run(seed);
            }
        }
        ids.iter()
            .map(|&id| self.finished(id).map(JobWait::Exited))
            .collect()
    }

    fn result(&self, id: JobId) -> Result<JobRead, JobRefusal> {
        if let Some(pending) = &self.run_at_wait
            && let Some(seed) = pending.lock().get(&id)
        {
            return Ok(JobRead::Running(Box::new(seed.progress().snapshot())));
        }
        self.finished(id).map(JobRead::Finished)
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal> {
        self.killed.lock().push(id);
        Ok(())
    }

    fn kill_subagent(&self, id: SubagentHandle) -> Result<(), JobRefusal> {
        self.killed_subagents.lock().push(id);
        Ok(())
    }
}

#[test]
fn an_invalid_subagent_id_stops_nothing_in_a_mixed_kill() {
    let invoker = WithJobs::default();
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for id in ["%s7", "3.1", "parent", "s0", "s07", "s+7", "s3.1"] {
        let outcome = shell.run(&format!("kill 1 s7 {id}"), &invoker);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{id}: {outcome:?}");
        for hint in [
            "`jobs`",
            "`kill s7` stops one subagent and its work",
            "`kill 4` or `kill %4` stops the whole job and its descendants",
        ] {
            assert!(outcome.output.contains(hint), "{id}: {outcome:?}");
        }
        assert!(invoker.jobs.killed.lock().is_empty());
        assert!(invoker.jobs.killed_subagents.lock().is_empty());
    }
    let outcome = shell.run("kill %4 s7", &invoker);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(*invoker.jobs.killed.lock(), [JobId::new(4)]);
    assert_eq!(*invoker.jobs.killed_subagents.lock(), [SubagentHandle(7)]);
}

#[test]
fn job_only_commands_ask_for_a_job_number() {
    for script in ["wait s7", "jobs --result s7"] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
        assert_eq!(outcome.output, "expected a job id: %N or N");
    }
}

#[test]
fn killing_several_jobs_stops_each_before_the_job_that_started_it() {
    let invoker = WithJobs::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run("kill 1 3 2", &invoker);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(*invoker.jobs.killed.lock(), [3, 2, 1].map(JobId::new));
}

#[derive(Default)]
struct WithJobs {
    fixture: Fixture,
    jobs: StubJobs,
}

impl CapabilityInvoker for WithJobs {
    fn granted(&self) -> Vec<String> {
        self.fixture.granted()
    }

    fn job_control(&self) -> Option<&dyn JobControl> {
        Some(&self.jobs)
    }

    fn invoke(
        &self,
        proposal: dekopon_shell::CommandProposal,
        streams: dekopon_shell::Streams,
        tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        self.fixture.invoke(proposal, streams, tree)
    }
}

#[test]
fn a_script_without_job_control_collects_numbered_results_and_files_locally() {
    let outcome = run(
        "x=outer; { x=inner; echo $x > file; echo a; } & echo b & echo $!; wait; cat file; echo $x; jobs --result 2 | cat",
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(
        outcome
            .output
            .matches("no background slots here, so this job runs in the foreground")
            .count(),
        2
    );
    assert!(
        outcome.output.contains("[2]\n2\na\nb\ninner\nouter\n"),
        "{outcome:?}"
    );
    let result: Value = serde_json::from_str(outcome.output.lines().last().unwrap()).unwrap();
    assert_eq!(result["output"], "b");
    assert_eq!(result["id"], 2);
}

#[test]
fn local_foreground_deadline_prints_pending_and_partial_output_once() {
    let outcome = run_with(
        "echo done & wait; echo earlier & { echo partial; sleep 5; } & wait",
        Limits {
            timeout: Duration::from_secs(1),
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::TIMEOUT);
    assert_eq!(outcome.output.matches("done").count(), 1);
    assert!(
        outcome
            .output
            .ends_with("[3]\nearlier\npartial\ndekopon-shell: script exceeded its 1000ms deadline"),
        "{outcome:?}"
    );
}

#[test]
fn local_foreground_call_limit_returns_completed_calls_in_start_order() {
    let outcome = run_with(
        "probe upper --text one & probe upper --text two & probe upper --text three & wait",
        Limits {
            max_capability_calls: 2,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.capability_calls, 2);
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(
        outcome.output.ends_with("[3]\n{\"text\":\"ONE\"}\n{\"text\":\"TWO\"}\ndekopon-shell: the turn's capability-call budget of 2 is spent"),
        "{outcome:?}"
    );
}

#[test]
fn a_plain_command_limit_prints_finished_jobs_once_before_the_error() {
    let deadline = "dekopon-shell: script exceeded its 1000ms deadline";
    let spent = "dekopon-shell: the turn's capability-call budget of 2 is spent";
    let calls = "probe upper --text one & probe upper --text two & probe upper --text three; wait";
    let nested = format!("{{ {calls}; }} & wait");
    let both = format!("{{\"text\":\"ONE\"}}\n{{\"text\":\"TWO\"}}\n{spent}");
    for (script, exit, expected) in [
        (
            "echo a & sleep 5; wait",
            ExitCode::TIMEOUT,
            format!("a\n{deadline}"),
        ),
        (
            "{ probe upper --text one & sleep 5; wait; } & wait",
            ExitCode::TIMEOUT,
            format!("{{\"text\":\"ONE\"}}\n{deadline}"),
        ),
        (calls, ExitCode::SYNTAX, both.clone()),
        (nested.as_str(), ExitCode::SYNTAX, both),
    ] {
        let outcome = run_with(
            script,
            Limits {
                max_capability_calls: 2,
                timeout: Duration::from_secs(1),
                ..Limits::default()
            },
        );
        assert_eq!(outcome.exit_code, exit, "{script}: {outcome:?}");
        let output = outcome
            .output
            .lines()
            .filter(|line| {
                !matches!(
                    *line,
                    "[1]"
                        | "[2]"
                        | "[3]"
                        | "no background slots here, so this job runs in the foreground"
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(output, expected, "{script}: {outcome:?}");
    }
}

#[test]
fn a_producer_limit_sends_finished_jobs_through_the_pipe_once() {
    let calls = "probe upper --text one & probe upper --text two & probe upper --text three";
    for (end, filter, prefix) in [
        ("; wait", "cat", ""),
        (" & wait", "{ sed -E 's/^/got:/'; wait 1 2; }", "got:"),
    ] {
        let script = format!("{{ {calls}{end}; }} | {filter}");
        let outcome = run_with(
            &script,
            Limits {
                max_capability_calls: 2,
                ..Limits::default()
            },
        );
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}: {outcome:?}");
        let lines: Vec<_> = outcome
            .output
            .lines()
            .filter(|line| line.contains("text") || line.starts_with("dekopon-shell:"))
            .collect();
        assert_eq!(
            lines,
            [
                format!("{prefix}{{\"text\":\"ONE\"}}"),
                format!("{prefix}{{\"text\":\"TWO\"}}"),
                "dekopon-shell: the turn's capability-call budget of 2 is spent".to_owned(),
            ],
            "{script}: {outcome:?}"
        );
    }
}

#[test]
fn a_fatal_error_still_shows_what_finished_jobs_printed() {
    let jobs = format!(
        "{{ {{ for i in 1 2 3 4 5 6; do echo {}; done; }} & }} >log; echo visible &",
        "x".repeat(800)
    );
    let limits = Limits {
        max_capability_calls: 0,
        ..Limits::default()
    };
    let outcome = run_with(&format!("{jobs} probe upper --text stop"), limits);
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(
        outcome.output.ends_with(
            "[2]\nvisible\ndekopon-shell: the turn's capability-call budget of 0 is spent"
        ),
        "{outcome:?}"
    );
}

#[test]
fn foreground_work_uses_the_scripts_remaining_steps() {
    let limits = Limits {
        max_steps: 2,
        ..Limits::default()
    };
    let steps = run_with("true; echo never &", limits);
    assert!(steps.output.contains("step budget exhausted"), "{steps:?}");
}

#[test]
fn a_started_job_reports_its_id_on_stderr_and_in_last_job() {
    let invoker = WithJobs::default();
    let outcome =
        Interpreter::new(Limits::default(), shell_threads()).run("echo a & echo $!", &invoker);
    assert_eq!(outcome.output, "[1]\n1");
    assert_eq!(*invoker.jobs.seeds.lock(), ["echo a"]);
    assert_eq!(invoker.jobs.output(), "a");

    let invoker = WithJobs::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run("echo \"[$!]\"; x=$(true &); echo \"x=$x\"", &invoker);
    assert_eq!(outcome.output, "[]\n[1]\nx=");
}

#[test]
fn wait_prints_once_in_requested_order_and_leaves_results_readable() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (waits, expected) in [
        ("wait", "a\nb"),
        ("wait 1; wait 2", "a\nb"),
        ("wait %2 1 2; wait 1; wait", "b\na"),
    ] {
        let script = format!("echo a & echo b & {waits}; jobs --result 1");
        let outcome = shell.run(&script, &WithJobs::default());
        let (output, json) = outcome.output.rsplit_once('\n').unwrap();
        assert_eq!(output, format!("[1]\n[2]\n{expected}"), "{script}");
        let result: Value = serde_json::from_str(json).unwrap();
        assert_eq!(result["output"], "a");
        assert_eq!(result["truncated"], false);
    }
}

#[test]
fn wait_writes_to_the_destination_at_job_start() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        (r#"out=log; echo a > "$out" & wait; cat log"#, "[1]\na"),
        ("printf a & echo b & wait", "[1]\n[2]\nab"),
        (r#"x=$(echo a & wait); echo "got $x""#, "[1]\ngot a"),
        (
            r#"x=$(echo a & echo b & wait); echo "got $x""#,
            "[1]\n[2]\ngot a\nb",
        ),
        (
            r#"x=$(echo a & y=$(wait); echo "inner=$y"); echo "$x""#,
            "[1]\na\ninner=",
        ),
        (
            r#"x=$(echo a &); y=$(wait); echo "inner=$y""#,
            "[1]\ninner=",
        ),
        (r#"echo a & x=$(wait); echo "got $x!""#, "[1]\na\ngot !"),
        (
            "{ echo a & } > out; wait > other; echo after; cat out; cat other",
            "[1]\nafter\na",
        ),
        ("{ echo a & wait; } | sed 's/a/b/'", "b\n[1]"),
    ] {
        let outcome = shell.run(script, &WithJobs::default());
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn wait_writes_stdout_to_a_merged_log_before_the_next_command() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for redirect in [">log 2>&1", "&>log"] {
        for (body, read, expected) in [
            ("echo hi & wait; grep hi log >found", "cat found", "hi"),
            (
                "echo before; echo a & wait; echo after",
                "cat log",
                "before\n[1]\na\nafter",
            ),
            (
                "echo one & wait 1 2>/dev/null; echo two & wait; echo end >&2",
                "cat log",
                "[1]\none\n[2]\ntwo\nend",
            ),
        ] {
            let script = format!("{{ {body}; }} {redirect}; {read}");
            let outcome = shell.run(&script, &WithJobs::default());
            assert_eq!(outcome.output, expected, "{script}");
        }
    }
}

#[test]
fn wait_keeps_an_unterminated_line_separate_from_the_job_number() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for redirect in [">log 2>&1", "&>log"] {
        let script = format!("{{ printf done & wait; }} {redirect}; grep '^done$' log");
        let outcome = shell.run(&script, &WithJobs::default());
        assert_eq!(outcome.output, "done", "{script}");
    }
}

#[test]
fn wait_preserves_requested_order_across_streams_in_a_merged_log() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for redirect in [">log 2>&1", "&>log"] {
        let script =
            format!("{{ echo one & {{ echo two & }} >&2; wait 2 1; }} {redirect}; cat log");
        let outcome = shell.run(&script, &WithJobs::default());
        assert_eq!(outcome.output, "[1]\n[2]\ntwo\none", "{script}");
    }
}

#[test]
fn wait_keeps_the_original_stderr_destination() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        ("{ echo hi & } >&2; wait 2>/dev/null", "[1]\nhi"),
        (
            "{ { echo hi & } >&2; } 2>/dev/null; wait; echo done",
            "done",
        ),
        (
            "{ { echo hi & } >&2; } 2>log; wait 2>/dev/null; echo done; cat log",
            "done\n[1]\nhi",
        ),
        (
            "{ { echo hi & } >&2; wait 2>/dev/null; } 2>log; cat log",
            "[1]\nhi",
        ),
        (
            "{ echo hi & wait 2>/dev/null; } >&2 | cat; wait 1",
            "[1]\nhi",
        ),
        ("{ echo hi & } >&2 | cat; wait 2>/dev/null", "[1]\nhi"),
        (
            "f() { echo hi & }; f >&2; wait 2>log; echo done; cat log",
            "[1]\nhi\ndone",
        ),
    ] {
        assert_eq!(
            shell.run(script, &WithJobs::default()).output,
            expected,
            "{script}"
        );
    }
}

#[test]
fn wait_publishes_only_the_named_jobs_writes_and_the_later_start_wins() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        ("echo a > /tmp/x & wait; cat /tmp/x", "[1]\na"),
        (
            "echo old > x; echo a >> x & echo b > y & wait 2; cat x y; wait 1; cat x",
            "[1]\n[2]\nold\nb\nold\na",
        ),
        (
            "echo old > x; echo a > x & echo old > x & wait 2; wait 1; cat x",
            "[1]\n[2]\nold",
        ),
        ("echo a > x & echo b > x & wait 2 1; cat x", "[1]\n[2]\nb"),
        ("echo a > x & wait; echo b > x; wait 1; cat x", "[1]\nb"),
        (
            "echo a > x & true > x & wait; cat x; echo status=$?",
            "[1]\n[2]\nstatus=0",
        ),
        ("echo a > x & { wait; echo ok; } | cat; cat x", "[1]\nok\na"),
    ] {
        let outcome = shell.run(script, &WithJobs::default());
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn a_pipeline_wait_publishes_inherited_files_before_returning_and_at_join() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        (
            "echo old > x; echo new > x & { wait; cat x; } | cat; cat x",
            "[1]\nnew\nnew",
        ),
        (
            "echo new > x & { { wait; cat x; } | cat; } | cat; cat x",
            "[1]\nnew\nnew",
        ),
        (
            "echo old > x & echo new > x & wait 2; { wait 1; cat x; } | cat; cat x",
            "[1]\n[2]\nnew\nnew",
        ),
    ] {
        let outcome = shell.run(script, &WithJobs::default());
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn a_pipeline_returns_pending_and_waited_files() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        ("{ echo a > x & } | cat; wait 1; cat x", "[1]\na"),
        ("{ echo a > x & } | cat; wait; cat x", "[1]\na"),
        (
            "{ echo a > x & wait; cat x; } | cat; wait 1; cat x",
            "a\n[1]\na",
        ),
    ] {
        let outcome = shell.run(script, &WithJobs::default());
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn a_last_stage_wait_collects_the_producers_files_at_join() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, count) in [
        (
            r#"{ echo first > x & wait; echo $!; } | { read n; wait "$n"; }; cat x"#,
            2,
        ),
        (
            r#"{ echo first > x & echo $!; } | { read n; wait "$n"; }; wait; cat x"#,
            1,
        ),
    ] {
        let invoker = WithJobs::default();
        let outcome = shell.run(script, &invoker);
        assert_eq!(outcome.output, "[1]\nfirst", "{script}");
        assert_eq!(*invoker.jobs.waited.lock(), vec![JobId::new(1); count]);
    }
}

#[test]
fn a_jobs_error_lines_reach_the_pipe_its_stderr_points_to() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    let failing = "{ echo out; echo error >&2; }";
    for (script, expected) in [
        (
            format!("{{ {failing} > f 2>&1 & echo ready; }} 2>&1 | sed 's/^/pipe: /'; wait; cat f"),
            "pipe: ready\npipe: [1]\nout\nerror",
        ),
        (
            format!(
                "{{ {{ {failing} > f & }} | sed 's/^/in: /'; }} 2>&1 | sed 's/^/out: /'; cat f"
            ),
            "out: [1]\nout: error\nout",
        ),
        (
            format!(
                "{{ {{ {failing} > f & wait 2>/dev/null; }} | sed 's/^/in: /'; }} 2>&1 | sed 's/^/out: /'"
            ),
            "out: [1]\nout: error",
        ),
        (
            "{ echo a > $none 2>&1 & echo ready; } 2>&1 | sed 's/^/pipe: /'; wait".to_owned(),
            "pipe: ready\npipe: [1]\ndekopon-shell: a redirection target must expand to exactly one buffer name",
        ),
    ] {
        for invoker in [WithJobs::default(), late_jobs()] {
            let outcome = shell.run(&script, &invoker);
            let output = outcome.output.trim_start_matches("[1]\n");
            assert_eq!(output, expected, "{script}: {outcome:?}");
        }
    }
}

fn check_pipeline_jobs(script: &str, expected: &str) {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for invoker in [WithJobs::default(), late_jobs()] {
        let outcome = shell.run(script, &invoker);
        assert_eq!(
            without_job_lines(&outcome),
            expected,
            "{script}: {outcome:?}"
        );
    }
}

#[test]
fn parallel_reads_sort_only_stdout_unless_stderr_joins_the_pipe() {
    for (redirect, expected) in [
        ("", "pipe: out a\npipe: out b\nerr b\nerr a"),
        ("2>/dev/null", "pipe: out a\npipe: out b"),
        (
            "2>&1",
            "pipe: [1]\npipe: [2]\npipe: err a\npipe: err b\npipe: out a\npipe: out b",
        ),
    ] {
        let script = format!(
            r#"for u in b a; do {{ echo "out $u"; echo "err $u" >&2; }} & done {redirect} | sort | sed 's/^/pipe: /'; wait"#
        );
        check_pipeline_jobs(&script, expected);
    }
    check_pipeline_jobs(
        "echo a > a; echo b > b; for f in a missing b; do cat $f & done | wc -l",
        "2\ncat: missing: no such buffer, nor a readable workspace file: this agent has no `fs.read`",
    );
}

#[test]
fn a_pipeline_job_keeps_the_stages_destinations_through_either_wait() {
    let both = "echo out; echo err >&2;";
    for (body, stage, after, expected) in [
        ("echo err >&2;", "", "", "err"),
        (both, "", "", "pipe: out\nerr"),
        (
            both,
            "2>log",
            "; echo file; cat log",
            "pipe: out\nfile\nerr",
        ),
        (both, "> f", "; echo file; cat f", "err\nfile\nout"),
        (
            "echo out; echo err >&2; echo last;",
            "> f 2>&1",
            "; cat f",
            "out\nerr\nlast",
        ),
        (both, "2>&1 > f", "; cat f", "pipe: [1]\npipe: err\nout"),
        (
            "echo inner & wait; echo err >&2;",
            "",
            "",
            "pipe: inner\nerr",
        ),
    ] {
        for wait in ["", "wait 2>/dev/null;"] {
            let script =
                format!("{{ {{ {body} }} & {wait} }} {stage} | sed 's/^/pipe: /'; wait 1{after}");
            check_pipeline_jobs(&script, expected);
        }
    }
}

#[test]
fn a_job_can_copy_stdout_before_redirecting_it_to_a_file() {
    let job = "{ echo out; echo err >&2; echo last; }";
    for (redirect, after, expected) in [
        ("2>&1 > f", "; cat f", "pipe: err\nout\nlast"),
        ("> f 2>&1", "; cat f", "out\nerr\nlast"),
        ("2>&1", "", "pipe: out\npipe: err\npipe: last"),
    ] {
        let script = format!("{{ {job} {redirect} & wait; }} | sed 's/^/pipe: /'; wait 1{after}");
        check_pipeline_with_and_without_slots(&script, expected);
    }
    check_pipeline_jobs(
        &format!("{{ {job} & }} 2>&1 | sed 's/^/pipe: /'"),
        "pipe: [1]\npipe: out\npipe: err\npipe: last",
    );
}

fn check_pipeline_with_and_without_slots(script: &str, expected: &str) {
    check_pipeline_jobs(script, expected);
    let outcome = run(script);
    assert_eq!(
        without_job_lines(&outcome),
        expected,
        "no slots: {script}: {outcome:?}"
    );
}

#[test]
fn a_pipeline_job_waits_for_child_streams_separately() {
    check_pipeline_with_and_without_slots("{ { cat missing & wait; } & } 2>/dev/null | wc -l", "0");
    check_pipeline_with_and_without_slots(
        "echo A > a; f() { for v in a missing; do cat $v & done; wait; }; for u in 1 2; do f & done 2>/dev/null | wc -l",
        "2",
    );
    check_pipeline_with_and_without_slots(
        "{ { { echo out; echo err >&2; } & wait 2>/dev/null; wait; } & wait; } | sed 's/^/pipe: /'",
        "pipe: out\nerr",
    );
}

#[test]
fn a_pipeline_job_merges_function_and_inner_pipe_writes_in_order() {
    let body = "echo first; echo err >&2; echo last;";
    for (job, read) in [
        ("f 2>&1".to_owned(), ""),
        ("f >log 2>&1".to_owned(), "; cat log"),
        (r#"echo "$(f 2>&1)""#.to_owned(), ""),
        (
            r#"echo "$({ echo first; echo "l$(echo err >&2; echo ast)"; } 2>&1)""#.to_owned(),
            "",
        ),
        (format!("{{ {body} }} 2>&1 | cat"), ""),
        (format!("for n in 1; do {body} done 2>&1 | cat"), ""),
    ] {
        check_pipeline_with_and_without_slots(
            &format!("f() {{ {body} }}; {{ {job} & wait; }} 2>/dev/null | cat{read}"),
            "first\nerr\nlast",
        );
    }
}

#[test]
fn a_background_append_keeps_the_previous_commands_diagnostic() {
    check_pipeline_with_and_without_slots(
        "f() { cat missing; echo done >> log & wait; }; f 2>log; cat log",
        &format!("{MISSING_DIAGNOSTIC}\ndone"),
    );
    check_pipeline_with_and_without_slots(
        "echo old > log; { echo warning >&2; echo done >> log & wait; } 2>>log; cat log",
        "old\nwarning\ndone",
    );
}

#[test]
fn a_background_copy_sees_the_previous_commands_diagnostic() {
    check_pipeline_with_and_without_slots(
        "{ echo warning >&2; cat log > snapshot & wait; } 2>log; cat snapshot",
        "warning",
    );
}

#[test]
fn a_pipeline_job_flushes_the_stages_error_file_at_wait() {
    for (redirect, prefix) in [("2>log", ""), ("2>>log", "old\n")] {
        check_pipeline_with_and_without_slots(
            &format!(
                "echo old >log; {{ echo before >&2; {{ echo out; echo err >&2; }} & wait; cat log; echo end >&2; }} {redirect} | cat; echo after; cat log"
            ),
            &format!("out\n{prefix}before\nerr\nafter\n{prefix}before\nerr\nend"),
        );
    }
}

#[test]
fn discarded_diagnostics_can_fill_the_job_window_without_cutting_the_pipe() {
    let shell =
        Interpreter::new(Limits::default(), shell_threads()).with_tool_output(Default::default());
    let script = r#"{ { echo first; awk 'BEGIN { for (i=0;i<50;i++) printf "%01000d",i }' >&2; echo last; } & } 2>/dev/null | cat; jobs --result 1 | jq .truncated"#;
    for invoker in [WithJobs::default(), late_jobs()] {
        let outcome = shell.run(script, &invoker);
        assert_eq!(outcome.output, "first\nlast\ntrue");
    }
}

fn late_jobs() -> WithJobs {
    let mut invoker = WithJobs::default();
    invoker.jobs.run_at_wait = Some(Mutex::default());
    invoker
}

fn without_job_lines(outcome: &ScriptOutcome) -> String {
    let lines = outcome.output.lines();
    lines
        .filter(|line| !line.starts_with('[') && !line.starts_with("no background slots"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn a_stage_waits_for_the_jobs_that_write_into_its_pipe() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        ("for n in 3 1 2; do echo $n & done | sort", "1\n2\n3"),
        ("{ echo a & echo b & echo c; } | cat", "c\na\nb"),
        (
            "n=0; while [ $n -lt 2 ]; do n=$((n+1)); echo $n & done | cat",
            "1\n2",
        ),
        ("if true; then echo a & fi | cat", "a"),
        ("f() { echo a & return 3; }; f | cat", "a"),
        ("{ echo a & exit 3; } | cat", "a"),
        ("echo b | { cat; echo a & } | sort", "a\nb"),
        ("{ { echo a & } | cat; echo b & } | cat", "a\nb"),
        ("{ true | { echo a & }; } | cat", "a"),
        ("{ echo a | cat & } | cat", "a"),
        ("{ { echo b & echo a & } | sort & } | cat", "a\nb"),
        ("x=$({ echo b & echo a & } | sort); echo $x", "a b"),
        ("x=$({ echo a & } | cat | cat); echo $x", "a"),
        (
            "{ awk 'BEGIN { for (i = 0; i < 9000; i++) print \"a long line of output\" }' & } | wc -l",
            "9000",
        ),
    ] {
        for invoker in [WithJobs::default(), late_jobs()] {
            let outcome = shell.run(script, &invoker);
            assert_eq!(
                without_job_lines(&outcome),
                expected,
                "{script}: {outcome:?}"
            );
        }
        let outcome = run(script);
        assert_eq!(without_job_lines(&outcome), expected, "no slots: {script}");
    }
}

#[test]
fn a_stage_prints_its_jobs_in_one_order_and_a_later_wait_prints_nothing_again() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..25 {
                    let invoker = late_jobs();
                    let script = "{ echo a & echo b & echo c; } | cat; wait; echo end";
                    let outcome = shell.run(script, &invoker);
                    assert_eq!(outcome.output, "c\na\nb\n[1]\n[2]\nend");
                    assert_eq!(*invoker.jobs.waited.lock(), [1, 2].map(JobId::new));
                }
            });
        }
    });
}

#[test]
fn a_stage_waits_only_for_jobs_whose_output_is_the_pipe() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (stage, waits) in [
        ("{ echo a > f & }", false),
        ("{ { echo a; } > f & }", false),
        ("{ echo a &> f & }", false),
        ("{ echo a >&2 & }", false),
        ("{ echo a > /dev/stderr & }", false),
        ("{ echo a > /dev/null & }", false),
        ("{ echo a | cat > f & }", false),
        ("{ echo a & } > f", false),
        ("{ echo a & } >&2", false),
        ("{ x=$(echo a &); }", false),
        ("{ echo a > /dev/stdout & }", true),
        ("{ echo a 2> f & }", true),
        ("{ { echo a > f; } & }", true),
        ("{ true && echo a > f & }", true),
        ("{ echo a > f & } 2>&1", true),
        ("{ echo a 2> /dev/stdout > f & }", true),
        ("{ echo a > f 2>&1 & }", false),
        ("{ echo a 2> /dev/stdout > f & } 2>&1", true),
        ("{ echo a > f 2>&1 & } 2>&1", false),
        ("{ echo a &> f & } 2>&1", false),
        ("{ echo a > f 2> /dev/null & } 2>&1", false),
        ("{ for n in a; do echo $n; done > f 2>&1 & } 2>&1", false),
        ("{ { true && echo a; } > f 2>&1 & } 2>&1", false),
        ("{ true && echo a > f 2>&1 & } 2>&1", true),
        ("{ echo a 2> /dev/stdout > f 2>&1 & }", false),
        ("{ echo a > /dev/stderr 2> f & }", false),
        ("{ echo a > /dev/stderr 2> f & } 2>&1", true),
        ("{ echo a > \"/dev/stdout\" & }", true),
        ("{ echo a | cat > f 2>&1 & } 2>&1", true),
        ("{ echo a 2>&1 | cat > f 2>&1 & } 2>&1", false),
        ("{ echo a > g & } 2> /dev/stdout > f", true),
        ("{ echo a > g 2>&1 & } 2> /dev/stdout > f", false),
        ("{ { echo a > f 2>&1 & } | cat; } 2>&1", false),
        ("{ { echo a > f 2>&1 & } >&2 | cat; } 2>&1", false),
        ("{ { echo a & } >&2 | cat; } 2>&1", true),
    ] {
        let invoker = late_jobs();
        let outcome = shell.run(&format!("{stage} | cat"), &invoker);
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{stage}: {outcome:?}");
        let waited = invoker.jobs.waited.lock().len();
        assert_eq!(waited, usize::from(waits), "{stage}: {outcome:?}");
    }
}

#[test]
fn a_job_that_fails_in_a_stage_leaves_the_pipelines_status_to_the_stage() {
    for (script, expected) in [
        ("{ false & } | cat; echo $?; wait 1; echo $?", "0\n1"),
        (
            "set -o pipefail; { false & } | cat; echo $?; wait $!; echo $?",
            "0\n0",
        ),
        ("{ echo a & exit 3; } | cat; echo $?", "a\n0"),
        (
            "set -o pipefail; { echo a & exit 3; } | cat; echo $?",
            "a\n3",
        ),
        ("{ false & wait $!; echo $?; } | cat", "1"),
    ] {
        let outcome = run(script);
        assert_eq!(
            without_job_lines(&outcome),
            expected,
            "{script}: {outcome:?}"
        );
    }
}

#[test]
fn a_stage_says_which_jobs_output_is_gone() {
    let invoker = WithJobs::default();
    let shell = Interpreter::new(Limits::default(), shell_threads());
    invoker.jobs.evicted.lock().push(JobId::new(1));
    let outcome = shell.run("{ echo a & echo b & } | cat", &invoker);
    assert_eq!(
        outcome.output,
        "b\n[1]\n[2]\nno job 1 of yours in this chat. `jobs` lists them."
    );
}

#[test]
fn a_last_stage_wait_never_replays_output_already_sent_down_the_pipe() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        r#"{ echo first & wait; echo $!; } | { read line; read n; wait "$n"; echo "$line"; }"#,
        &WithJobs::default(),
    );
    assert_eq!(outcome.output, "first\n[1]");
}

#[test]
fn a_pipeline_returns_pending_wait_state_without_replaying_output() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for (script, expected) in [
        ("{ echo a & wait; } | cat; wait 1", "a\n[1]"),
        ("{ echo a & wait > other; } | cat", "a\n[1]"),
        ("{ echo a & { wait; } > other; } | cat", "a\n[1]"),
    ] {
        let outcome = shell.run(script, &WithJobs::default());
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn reading_a_running_job_leaves_it_pending_for_bare_wait() {
    let mut invoker = WithJobs::default();
    invoker.jobs.run_at_wait = Some(Mutex::default());
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run(r#"echo done & jobs --result "$!"; wait; wait"#, &invoker);
    let lines = outcome.output.lines().collect::<Vec<_>>();
    let ["[1]", snapshot, "done"] = lines.as_slice() else {
        panic!("{outcome:?}");
    };
    let result: Value = serde_json::from_str(snapshot).unwrap();
    assert_eq!(result["outcome"], "running");
    assert_eq!(result["output"], "");
    assert_eq!(*invoker.jobs.waited.lock(), [JobId::new(1)]);
}

#[test]
fn inspecting_a_result_does_not_remove_the_job_from_bare_wait() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for read in ["jobs --result 1 > j", "jobs --result 1 | cat > j"] {
        let script = format!("echo a > x & {read}; wait; cat x");
        let outcome = shell.run(&script, &WithJobs::default());
        assert_eq!(outcome.output, "[1]\na", "{script}");
    }
}

#[test]
fn a_refused_pipeline_wait_cannot_collect_a_future_jobs_files() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    for pipeline in [
        "true | { wait 1; echo later > x & }",
        "{ wait 1; echo later > x & } | cat",
    ] {
        let mut invoker = WithJobs::default();
        invoker.jobs.run_at_wait = Some(Mutex::default());
        let script = format!("{pipeline}; wait 1; cat x");
        let outcome = shell.run(&script, &invoker);
        assert_eq!(
            outcome.output, "no job 1 of yours in this chat. `jobs` lists them.\n[1]\nlater",
            "{script}"
        );
    }
}

#[test]
fn waiting_for_an_unknown_number_does_not_silence_a_future_job() {
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run("wait 1; echo later & wait", &WithJobs::default());
    assert_eq!(
        outcome.output,
        "no job 1 of yours in this chat. `jobs` lists them.\n[1]\nlater"
    );
}

#[test]
fn wait_preserves_line_endings_and_the_scripts_remaining_room() {
    let shell =
        Interpreter::new(Limits::default(), shell_threads()).with_tool_output(Default::default());
    for (script, expected) in [
        ("printf a & echo b & wait", "[1]\n[2]\nab"),
        ("echo & true & wait; echo end", "[1]\n[2]\n\nend"),
    ] {
        assert_eq!(shell.run(script, &WithJobs::default()).output, expected);
    }
    let outcome = shell.run(
        r#"echo longoutputthatwillnotfit & wait; awk 'BEGIN { for(i=0;i<39;i++) printf "%01000d", i; printf "%0986d", 0 }'"#,
        &WithJobs::default(),
    );
    assert!(outcome.whole.is_none());
    assert!(outcome.output.ends_with(&format!("{:0986}", 0)));
}

#[test]
fn waiting_for_more_jobs_than_a_script_previews_loses_none_of_their_results() {
    let shell =
        Interpreter::new(Limits::default(), shell_threads()).with_tool_output(Default::default());
    let batch = "i=0; while [ $i -lt 256 ]; do i=$((i+1)); echo said $i & wait; done";
    let said = (1..=256)
        .map(|job| format!("[{job}]\nsaid {job}\n"))
        .collect::<String>();
    // With the 257 lines of job numbers, this is all the output a script may show.
    let fills = format!("echo -n {} & wait", "x".repeat(38_566));
    let cut = "[257]\nWarning: truncated output";
    for (then, shown, last) in [
        ("echo last & wait", "[257]\nlast", "last"),
        (&fills, cut, "[see jobs --result 257]"),
        (
            &format!("{fills}; echo last & wait"),
            cut,
            "[see jobs --result 258]",
        ),
    ] {
        let output = shell
            .run(&format!("{batch}; {then}"), &WithJobs::default())
            .output;
        assert!(output.contains(&format!("{said}{shown}")), "{output}");
        assert!(output.ends_with(last), "{output}");
    }
}

#[test]
fn job_help_explains_collection_and_cost() {
    let kill = run("kill --help").output;
    assert!(kill.contains("`kill s7` stops one subagent"));
    assert!(kill.contains("`kill 4` stops the whole job"));
    let wait = run("wait --help").output;
    assert!(wait.contains("print what each wrote"));
    assert!(wait.contains("With numbers, the exit status is the last one's. With none it is 0, as in bash: `wait $!` gives one job's."));
    assert!(wait.contains("Files a job wrote with `> NAME` can be read after its wait."));
    assert!(wait.contains("With a free slot and a workspace you can write to"));
    assert!(wait.contains("`{ sleep 2; echo done; } | fs put report.md & wait` keeps the file"));
    let jobs = run("jobs --help").output;
    assert!(jobs.contains("`gh pr view 12 -R o/r & gh pr diff 12 -R o/r & wait`"));
    assert!(jobs.contains("takes about as long as the slowest, with slots free"));
    assert!(jobs.contains("so `a; b` is as good"));
    assert!(jobs.contains("With no free slot, this job runs in the foreground."));
    assert!(jobs.contains("the script tries for a slot again at the next `&`"));
    assert!(jobs.contains("`wait` prints what it wrote"));
    assert!(jobs.contains("jobs share this turn's capability calls"));
    assert!(jobs.contains("--result N  one job as JSON: id,"));
    assert!(jobs.contains("ends with the script and sends no notice"));
    assert!(jobs.contains("sleep 5 & jobs --result \"$!\"; wait"));
    assert!(jobs.contains("While a job is running"));
    assert!(jobs.contains("output so far"));
}

#[test]
fn a_pipeline_snapshot_waits_for_the_job_started_before_it() {
    let invoker = WithJobs::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run("sleep 1 & { wait; echo $?; } | cat", &invoker);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(*invoker.jobs.waited.lock(), [JobId::new(1)]);
}

#[test]
fn collecting_in_a_pipeline_does_not_make_the_next_batch_wait_again() {
    let invoker = WithJobs::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "echo one & { wait; jobs --result 1; } | jq -r '.output | ascii_upcase'; echo two & wait",
        &invoker,
    );
    assert_eq!(outcome.output, "[1]\nONE\none\n[2]\ntwo");
    assert_eq!(*invoker.jobs.waited.lock(), [JobId::new(1), JobId::new(2)]);
}

#[test]
fn child_jobs_inherit_the_route_without_cutting_child_stdout() {
    use dekopon_core::{spool::CopyStatus, tool_output::Strategy};
    let invoker = WithJobs::default();
    let limits = Limits::default();
    let mut tree = TreeContext::new(limits, CallBudget::new(4), shell_threads());
    tree.tool_output = Some(std::sync::Arc::new(Strategy {
        spool: false,
        ..Default::default()
    }));
    let outcome = Interpreter::new(limits, shell_threads()).run_child(
        r#"awk 'BEGIN { for(i=0;i<300;i++) printf "%01000d",i }' & wait; awk 'BEGIN { for(i=0;i<50;i++) printf "%01000d",i }'"#,
        None, &invoker, &tree);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(outcome.dropped_bytes, 0);
    let preview = invoker.jobs.output();
    assert!(preview.starts_with("Warning: truncated output (original token count: 75000)"));
    assert_eq!(outcome.stderr, "[1]\n");
    let prefix = format!("{preview}\n[see jobs --result 1]\n");
    assert!(outcome.output.starts_with(prefix.as_bytes()));
    assert_eq!(outcome.output.len(), 50000 + prefix.len());
    assert_eq!(
        invoker.jobs.outputs.lock()[0].receipt.copy,
        CopyStatus::NotKept {
            reason: "this route's strategy keeps no copy".into()
        }
    );
}

#[test]
fn repeated_job_results_cannot_extend_the_script_budget() {
    let invoker = WithJobs::default();
    invoker.jobs.inline("x".repeat(40_000));
    let shell =
        Interpreter::new(Limits::default(), shell_threads()).with_tool_output(Default::default());
    let outcome = shell.run("jobs --result 1; jobs --result 1", &invoker);
    assert!(outcome.truncated);
    assert!(outcome.whole.is_some());
}

#[test]
fn a_wait_after_oversized_result_metadata_keeps_the_spool_contiguous() {
    use std::io::{Read as _, Seek as _};

    let invoker = WithJobs::default();
    invoker.jobs.inline("work".into());
    let strategy = dekopon_core::tool_output::Strategy {
        budget: [(dekopon_core::tool_output::Unit::Bytes, 64)].into(),
        ..Default::default()
    };
    let shell = Interpreter::new(Limits::default(), shell_threads())
        .with_tool_output(std::sync::Arc::new(strategy));
    let metadata = shell.run("jobs --result 1", &invoker).output;
    for suffix in ["", "more"] {
        let script = format!("jobs --result 1; wait 1; printf '{suffix}'");
        let whole = shell.run(&script, &invoker).whole.unwrap();
        let (mut file, _) = whole.copy().expect("spooled result");
        file.rewind().unwrap();
        let mut copy = String::new();
        file.read_to_string(&mut copy).unwrap();
        assert_eq!(copy, format!("{metadata}\n{suffix}"));
    }
}

#[test]
fn a_large_job_result_stays_json_at_the_terminal_and_complete_in_a_pipe() {
    let invoker = WithJobs::default();
    let shell = Interpreter::new(
        Limits {
            max_output_bytes: 256,
            ..Limits::default()
        },
        shell_threads(),
    );
    invoker.jobs.inline("\"".repeat(200));
    let outcome = shell.run("jobs --result 1", &invoker);
    let result: Value = serde_json::from_str(&outcome.output).unwrap();
    assert_eq!(result["truncated"], true);
    let window = result["output"].as_str().unwrap();
    assert!(window.starts_with('"') && window.ends_with('"'));
    assert_eq!(
        shell
            .run("jobs --result 1 | jq -r '.output | length'", &invoker)
            .output,
        "200"
    );
}

#[test]
fn a_job_result_fits_escaped_unicode_and_keeps_its_metadata_at_tiny_thresholds() {
    let invoker = WithJobs::default();
    let text = "🌱\n\"".repeat(5000);
    invoker.jobs.inline(text.clone());
    for threshold in [1, 1024] {
        let strategy = dekopon_core::tool_output::Strategy {
            budget: [(dekopon_core::tool_output::Unit::Bytes, threshold as u64)].into(),
            ..Default::default()
        };
        let shell = Interpreter::new(Limits::default(), shell_threads())
            .with_tool_output(std::sync::Arc::new(strategy));
        let outcome = shell.run("jobs --result 1", &invoker);
        assert!(outcome.whole.is_none());
        let value: Value = serde_json::from_str(&outcome.output).unwrap();
        assert_eq!(value["truncated"], true);
        assert_eq!(value["bytes"], text.len());
        assert_eq!(value["kept"]["nowhere"], "inline");
        if threshold == 1 {
            assert_eq!(value["output"], "");
        } else {
            assert!(outcome.output.len() < threshold);
            assert!(value["output"].as_str().unwrap().contains("🌱"));
            let piped = shell.run("jobs --result 1 | jq -r .output", &invoker);
            assert_eq!(piped.exit_code, ExitCode::SUCCESS);
            assert_eq!(piped.output, value["output"]);
        }
    }
}

#[test]
fn local_jobs_are_private_to_one_script_and_the_room_line_stays_on_stderr() {
    let shell = Interpreter::new(Limits::default(), shell_threads());
    let invoker = Fixture::default();
    let first = shell.run(
        "true & jobs -p | cat; jobs 2> room; echo end; cat room",
        &invoker,
    );
    assert!(
        first.output.contains("[1]\n1\n[1] succeeded exit 0"),
        "{first:?}"
    );
    assert!(
        first.output.contains("end\n0 of 0 slots free."),
        "{first:?}"
    );
    assert!(first.output.ends_with("32 capability calls left."));
    let next = shell.run("jobs --result 1; wait 1; kill 1", &invoker);
    assert_eq!(
        next.output
            .matches("no job 1 of yours in this chat. `jobs` lists them.")
            .count(),
        3
    );
}

#[test]
fn jobs_rejects_operands_and_accepts_listing_options() {
    let invoker = WithJobs::default();
    let interpreter = Interpreter::new(Limits::default(), shell_threads());
    assert_eq!(
        interpreter.run("jobs 1", &invoker).exit_code,
        ExitCode::SYNTAX
    );
    assert_eq!(
        interpreter.run("jobs -l; jobs -p", &invoker).exit_code,
        ExitCode::SUCCESS
    );
    let listing = interpreter.run("echo hi & jobs; wait; jobs; jobs -p", &invoker);
    assert!(
        listing.output.contains("[1] running 12s echo hi\n"),
        "{listing:?}"
    );
    assert!(
        listing
            .output
            .contains("[1] succeeded exit 0 after 1s echo hi"),
        "{listing:?}"
    );
    assert!(listing.output.ends_with("\n1"), "{listing:?}");
}

#[test]
fn a_job_seed_carries_the_functions_and_globals_set_before_it() {
    let invoker = WithJobs::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run("g=1; f() { echo $g; }; f &", &invoker);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(*invoker.jobs.seeds.lock(), ["f"]);
    assert_eq!(invoker.jobs.output(), "1");
}

#[test]
fn substitution_and_parameter_words_match_bash() {
    let cases = [
        (r#"echo "$(case ready in ready) echo yes;; esac)""#, "yes"),
        ("echo \"$(echo hi # a)\n)\"", "hi"),
        ("echo \"$(cat <<EOF\na)\nEOF\n)\"", "a)"),
        (r#"echo ${x:-'}'}"#, "}"),
        (r#"echo ${x:-"("}"#, "("),
        (r#"x=a/b; echo ${x/'/'/-}"#, "a-b"),
        (r#"echo "[${x:-  a  b  }]""#, "[  a  b  ]"),
        (r##"echo "[${x:-#fff}]""##, "[#fff]"),
        (r#"echo "[${x:-a #b}]""#, "[a #b]"),
        ("echo \"[${x:-a\tb}]\"", "[a\tb]"),
        ("echo \"[${x:-a\nb}]\"", "[a\nb]"),
        (r#"x=v; echo "[${x:+  a  b  }]""#, "[  a  b  ]"),
        (r#"echo "[${x:=  a  b  }]" "[$x]""#, "[  a  b  ] [  a  b  ]"),
        (r#"echo "[${x:-'a'}]""#, "['a']"),
        (r#"echo "[${x:-"a"}]""#, "[a]"),
        (r#"echo "[${x:-'}'}]""#, "['}']"),
        (r#"y=v; echo "[${x:-'$y'}]""#, "['v']"),
        (r#"echo "[${x:-'a\'}]""#, r"['a\']"),
        (r#"x=v; echo "[${x:+'a'}]""#, "['a']"),
        (r#"echo "[${x:='a'}]" "[$x]""#, "['a'] ['a']"),
        (r#"echo "[${x:-${x:-'a'}}]""#, "['a']"),
        (r#"echo "[${x:-a\"b}]""#, r#"[a"b]"#),
        (r#"echo "[${x:-a\b}]""#, r"[a\b]"),
        (r#"echo "[${x:-\'a\'}]""#, r"[\'a\']"),
        (r#"echo "[${x:-a\}b}]""#, "[a}b]"),
        (r#"x=ab; echo "[${x#'a'}]""#, "[b]"),
        ("cat <<EOF\n[${x:-'a'}] [${x:-a\\b}]\nEOF\n", r"['a'] [a\b]"),
    ];
    let actual = cases
        .iter()
        .map(|(script, _)| run(script).output)
        .collect::<Vec<_>>();
    let expected = cases
        .iter()
        .map(|(_, expected)| *expected)
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);

    let refusals = [
        "echo $(cat <<EOF)\nhi\nEOF\n",
        "x=$(cat <<EOF)\nprobe upper --text hi\nEOF\n",
        "echo \"$(cat <<EOF)\"\nhi\nEOF\n",
    ];
    let actual = refusals.map(|script| {
        let outcome = run(script);
        (outcome.exit_code, outcome.output)
    });
    let expected = refusals.map(|_| {
        (ExitCode::SYNTAX, "dekopon-shell: syntax error: line 1: unterminated here-document: the script ended before a line containing exactly \"EOF\"".to_owned())
    });
    assert_eq!(actual, expected);
}

#[test]
fn unquoted_strings_and_substitutions_split_every_default_ifs_character() {
    for expansion in ["$v", "${v}", "$(printf 'a b\\tc\\nd')"] {
        let script = format!(
            "v='a b\tc\nd'; f() {{ echo $#; for word in \"$@\"; do echo \"<$word>\"; done; }}; f {expansion}; f \"{expansion}\""
        );
        assert_eq!(
            output(&script),
            "4\n<a>\n<b>\n<c>\n<d>\n1\n<a b\tc\nd>",
            "{expansion}"
        );
    }
}

#[test]
fn field_splitting_obeys_the_step_budget() {
    let script = format!("v='{}'; : $v", "a ".repeat(100));
    let outcome = run_with(
        &script,
        Limits {
            max_steps: 20,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(
        outcome.output.contains("step budget exhausted"),
        "{outcome:?}"
    );
}

#[test]
fn unquoted_all_positionals_split_each_parameter_independently() {
    for expansion in ["$@", "${@}"] {
        let script = format!(
            r#"f() {{ echo $#; for word in "$@"; do echo "<$word>"; done; }}; g() {{ f {expansion}; f "{expansion}"; }}; g 'a b' c"#
        );
        assert_eq!(
            output(&script),
            "3\n<a>\n<b>\n<c>\n2\n<a b>\n<c>",
            "{expansion}"
        );
    }
}

#[test]
fn separator_only_expansions_do_not_spend_steps_per_byte() {
    let script = format!("v='{}'; : $v", " ".repeat(131_072));
    let outcome = run(&script);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
}

#[test]
fn conditional_chains_build_evaluate_and_drop_on_a_two_mib_stack() {
    let [permit] = shell_threads().reserve().unwrap();
    std::thread::scope(|scope| {
        permit
            .spawn(scope, GRAMMAR_TEST, || {
                for (terms, separator, expected) in [
                    (vec!["-n a"; 10_000], " && ", 0),
                    (vec!["-z a"; 10_000], " || ", 1),
                    (vec!["-z a || -n a && -n a"; 10_000], " || ", 0),
                    (vec!["-n a && -z a"; 10_000], " || ", 1),
                ] {
                    let script = format!("[[ {} ]]", terms.join(separator));
                    let outcome = run(&script);
                    assert_eq!(outcome.exit_code.get(), expected, "{}", outcome.output);
                }
                for script in [
                    format!("[[ {} && ]]", vec!["-n a"; 10_000].join(" && ")),
                    format!("[[ {} || ]]", vec!["-n a"; 10_000].join(" || ")),
                ] {
                    assert_eq!(run(&script).exit_code, ExitCode::SYNTAX);
                }
            })
            .expect("spawn conditional thread")
            .join()
            .expect("join conditional thread");
    });
}

#[test]
fn conditional_chains_preserve_precedence_short_circuiting_and_steps() {
    for (script, expected, steps) in [
        ("[[ -n a || -z a && -z a ]]", 0, 5),
        ("[[ -z a && -n a || -n a ]]", 0, 7),
        ("[[ -z a && -n a && -n a ]]", 1, 6),
        ("[[ -n a || -n a || -n a ]]", 0, 6),
        ("[[ -n a || 1 -eq invalid ]]", 0, 5),
        ("[[ -z a && 1 -eq invalid ]]", 1, 5),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code.get(), expected, "{script}");
        assert_eq!(outcome.steps, steps, "{script}");
    }
}

#[test]
fn repeated_blank_expansions_exhaust_the_step_budget() {
    let script = format!("v=' '; : {}", "$v ".repeat(64));
    let outcome = run_with(
        &script,
        Limits {
            max_steps: 32,
            ..Limits::default()
        },
    );
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(
        outcome.output.contains("step budget exhausted"),
        "{outcome:?}"
    );
}

#[test]
fn unquoted_selected_words_preserve_substitution_newlines_in_assignments() {
    for script in [
        r#"x=${missing:-pre$(printf 'a\nb')post}; printf '<%s>' "$x""#,
        r#"f() { local x=${missing:-pre$(printf 'a\nb')post}; printf '<%s>' "$x"; }; f"#,
        r#": ${x:=pre$(printf 'a\nb')post}; printf '<%s>' "$x""#,
        r#"x=${missing:-${also_missing:-pre$(printf 'a\nb')post}}; printf '<%s>' "$x""#,
        r#"set=1; x=${set:+pre$(printf 'a\nb')post}; printf '<%s>' "$x""#,
    ] {
        assert_eq!(output(script), "<prea\nbpost>", "{script}");
    }
}

#[test]
fn unquoted_selected_words_preserve_substitution_newlines_in_conditionals() {
    for script in [
        r#"expected=$(printf 'prea\nbpost'); case ${missing:-pre$(printf 'a\nb')post} in "$expected") echo matched;; *) echo failed;; esac"#,
        r#"expected=$(printf 'prea\nbpost'); case $expected in ${missing:-pre$(printf 'a\nb')post}) echo matched;; *) echo failed;; esac"#,
        r#"expected=$(printf 'prea\nbpost'); if [[ ${missing:-pre$(printf 'a\nb')post} == "$expected" ]]; then echo matched; else echo failed; fi"#,
        r#"expected=$(printf 'prea\nbpost'); if [[ "$expected" == ${missing:-pre$(printf 'a\nb')post} ]]; then echo matched; else echo failed; fi"#,
    ] {
        assert_eq!(output(script), "matched", "{script}");
    }
}

#[test]
fn prefix_and_suffix_patterns_preserve_nested_default_substitution_newlines() {
    for (script, expected) in [
        (
            r#"v=$(printf 'prea\nbpost'); x=${v#${missing:-pre$(printf 'a\nb')}}; printf '<%s>' "$x""#,
            "<post>",
        ),
        (
            r#"v=$(printf 'prea\nbpost'); x=${v%${missing:-$(printf 'a\nb')post}}; printf '<%s>' "$x""#,
            "<pre>",
        ),
    ] {
        assert_eq!(output(script), expected, "{script}");
    }
}

#[test]
fn array_refusals_name_the_form_and_stop_the_script() {
    for (script, code, expected) in [
        (
            "a[0]=(x); echo after",
            ExitCode::SYNTAX,
            "dekopon-shell: syntax error: line 1: cannot assign list to array member: `name[index]=( ... )` puts a list in one element; assign the list to the array, as in `name=( ... )`, or one word to the element",
        ),
        (
            "x=(a) echo hi; echo after",
            ExitCode::SYNTAX,
            "dekopon-shell: syntax error: line 1: array assignments `name=( ... )` and `name[index]=value` cannot come before a command; assign the array on its own line first",
        ),
        (
            "a=(x | y); echo after",
            ExitCode::SYNTAX,
            "dekopon-shell: syntax error: line 1: expected `)` to close the array list `a=( ... )`, found |; a list holds only words and `[subscript]=value` items",
        ),
        (
            "a[1.5]=x; echo after",
            ExitCode::SYNTAX,
            "dekopon-shell: a[1.5]: an array subscript must be a whole number",
        ),
        (
            "a=(x); a[-3]=y || echo handled; echo next",
            ExitCode::FAILURE,
            "dekopon-shell: a[-3]: bad array subscript",
        ),
        (
            "a[]=y || echo handled; echo next",
            ExitCode::FAILURE,
            "dekopon-shell: a[]: bad array subscript",
        ),
        (
            "a[1<<2]=x || echo handled; echo after",
            ExitCode::SYNTAX,
            "dekopon-shell: a[1<<2]: bitwise operators are not supported; this arithmetic is numeric only, so use `jq` for bit manipulation",
        ),
    ] {
        let outcome = run(script);
        assert_eq!(
            (outcome.exit_code, outcome.output.as_str()),
            (code, expected),
            "{script}"
        );
    }
}

#[test]
fn an_unset_array_starts_over() {
    let element = "x".repeat(32);
    let twice = |between: &str| {
        run(&format!(
            "build() {{ i=0; while [ $i -lt 600 ]; do a+=({element}); i=$((i+1)); done; }}; build; {between}; build; echo \"${{#a[@]}}\""
        ))
    };
    let outcome = twice("unset a");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "600");
    assert_eq!(twice(":").output, "1200");
}

#[test]
fn background_jobs_edit_their_own_array_snapshots() {
    let invoker = WithJobs::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        r#"a=("first result" old)
edit() { a[1]+=child; a+=(""); printf '[%s]\n' "${a[@]}"; }
edit &
a+=(parent)
printf '[%s]\n' "${a[@]}""#,
        &invoker,
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "[1]\n[first result]\n[old]\n[parent]");
    assert_eq!(invoker.jobs.output(), "[first result]\n[oldchild]\n[]");
}

#[test]
fn command_runs_the_target_with_its_own_input_help_and_status() {
    for (script, expected, status, calls) in [
        ("echo() { printf mine; }; command echo hi", "hi", 0, 0),
        ("command command false", "", 1, 0),
        ("command -- echo ok", "ok", 0, 0),
        ("command", "", 0, 0),
        (
            "command nosuch",
            "dekopon-shell: nosuch: command not found",
            127,
            0,
        ),
        ("command echo --help", "echo: -n -e -E", 0, 0),
        ("command echo '--help'", "--help", 0, 0),
        (
            "probe() { :; }; command probe --help",
            PROBE_HELP.trim_end(),
            0,
            0,
        ),
        (
            "printf hi | command probe upper -",
            r#"{"text":"HI"}"#,
            0,
            1,
        ),
        (
            "if command -v probe >/dev/null 2>&1; then echo yes; else echo no; fi",
            "yes",
            0,
            0,
        ),
        ("command -v probe && type -t probe", "probe\nfile", 0, 0),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.output, expected, "{script}");
        assert_eq!(outcome.exit_code.get(), status, "{script}");
        assert_eq!(outcome.capability_calls, calls, "{script}");
    }
}

#[test]
fn numbering_a_log_fits_the_default_pipeline_budget() {
    let log = "x\n".repeat(30_000);
    let excerpt = (40..=60)
        .map(|n| format!("{n:>6}\tx"))
        .collect::<Vec<_>>()
        .join("\n");
    for (pipeline, expected) in [
        ("cat -n f | wc -l", "30000"),
        ("nl f | wc -l", "30000"),
        ("nl f | sed -n '40,60p'", excerpt.as_str()),
    ] {
        let result = run(&format!("printf '{log}' > f; {pipeline}"));
        assert_eq!(
            result.exit_code,
            ExitCode::SUCCESS,
            "{pipeline}: {result:?}"
        );
        assert_eq!(result.output, expected, "{pipeline}");
    }
}

#[test]
fn nl_and_tr_transform_piped_characters() {
    for (script, expected) in [
        (r"printf 'a\n\nb\n' | nl", "     1\ta\n       \n     2\tb"),
        (
            r"printf 'a\n\nb\n' | nl -ba -w2 -s': '",
            " 1: a\n 2: \n 3: b",
        ),
        (
            r"printf 'a\n\nb\n' | nl -v10 -i5 -nrz -w4",
            "0010\ta\n     \n0015\tb",
        ),
        (
            r"printf 'a\n \nb' | nl -b t -n ln -w 2 -s '>' -i -1 | sed -n '2,3p'",
            "0 > \n-1>b",
        ),
        (
            r"printf 'a\n\n' | nl -bn -w1 -s'::' | tr ' ' _",
            "___a\n___",
        ),
        (r"printf 'a\nb' | nl -nrn -w3 -s '' -v -1", " -1a\n  0b"),
        ("printf hello | tr a-z A-Z", "HELLO"),
        ("printf '+/8=' | tr '+/' '-_'", "-_8="),
        ("printf ab | tr ab '-d'", "-d"),
        ("printf ab | tr ab '--'", "--"),
        ("printf hello | tr -d l", "heo"),
        (r"printf 'a   b' | tr -s ' ' '\n'", "a\nb"),
        (r"printf 'x12\n3a' | tr -cd '0-9\n'", "12\n3"),
        ("printf abcd | tr abc x", "xxxd"),
        ("printf abcd | tr -t abc x", "xbcd"),
        ("printf ab | tr -t aba xy", "xy"),
        ("printf ab | tr aba xyz", "zy"),
        ("printf 'aBz1' | tr '[:lower:]' '[:upper:]'", "ABZ1"),
        ("printf café | tr é e", "cafe"),
        (r"printf 'a,b' | tr ',' '\n'", "a\nb"),
        (r"printf 'a\t\r\\' | tr '\141\t\r\\' 1234", "1234"),
        ("printf 'aaxxaa' | tr -ds x a", "a"),
        ("printf aaabb | tr -s a", "abb"),
        ("printf aaabb | tr -Cs a", "aaab"),
        ("printf abca | tr -C a x", "axxa"),
        (r"printf abc | tr -ct '\000-\141' x", "axc"),
        (r"printf 'a \t b' | tr -d '[:space:]'", "ab"),
        ("printf abc | tr a b | wc -c", "3"),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.output, expected, "{script}");
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{script}");
        assert_eq!(outcome.capability_calls, 0, "{script}");
    }
}

#[test]
fn tr_names_the_invalid_set_or_extra_operand() {
    for (script, expected) in [
        ("tr z-a x", "tr: backwards range z-a in SET1, use a-z"),
        ("tr a z-a", "tr: backwards range z-a in SET2, use a-z"),
        ("tr", "tr: missing SET1, try `tr a b`"),
        (
            "tr a",
            "tr: missing SET2, try `tr a b`, `tr -d a` or `tr -s a`",
        ),
        ("tr a ''", "tr: empty SET2, use `tr -d SET1` to delete"),
        (
            "tr a b notes.txt",
            "tr: extra operand notes.txt: tr reads its input from a pipe, as in `cat notes.txt | tr a b`",
        ),
        (
            "tr a b -s",
            "tr: extra operand -s: tr reads its input from a pipe, as in `cat notes.txt | tr a b`",
        ),
        (
            "tr '[=c=]' x",
            "tr: unsupported [=c=] in SET1, list the characters explicitly",
        ),
        (
            r"tr a '[\n*2]'",
            r"tr: unsupported [\n*2] in SET2, list the characters explicitly",
        ),
        (
            "tr a '[x*2]'",
            "tr: unsupported [x*2] in SET2, list the characters explicitly",
        ),
        (
            "tr '[:bogus:]' a",
            "tr: unknown class [:bogus:] in SET1, try [:alpha:]",
        ),
        (
            "tr a '[:upper:]'",
            "tr: in SET2 use literal characters or align [:lower:] and [:upper:] with SET1",
        ),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
        assert_eq!(outcome.output, expected, "{script}");
        assert_eq!(outcome.capability_calls, 0);
    }
}

#[test]
fn unsupported_numbering_translation_and_lookup_flags_fail_before_any_call() {
    for (script, cause) in [
        ("nl -b pabc", "pabc"),
        ("nl -l 2", "-l"),
        ("nl -h a", "-h"),
        ("nl -f a", "-f"),
        ("nl -d xx", "-d"),
        ("nl -w0", "-w"),
        ("nl -n bad", "bad"),
        ("tr -x a b", "-x"),
        ("type -a probe", "-a"),
        ("command -V probe", "-V"),
        ("command -p probe", "-p"),
    ] {
        let outcome = run(script);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}: {outcome:?}");
        assert!(outcome.output.contains(cause), "{script}: {outcome:?}");
        assert_eq!(outcome.capability_calls, 0);
    }
}
