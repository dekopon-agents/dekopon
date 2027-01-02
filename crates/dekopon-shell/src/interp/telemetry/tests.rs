use parking_lot::Mutex;
use std::{collections::BTreeMap, fmt, sync::Arc};

use tracing::{
    Subscriber,
    field::{Field, Visit},
    span,
};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt},
    registry::LookupSpan,
};

use crate::{
    CapabilityCallResult, CapabilityInvoker, CommandRun, ScriptOutcome, in_place::Interpreter,
};
use dekopon_process::Limits;
use serde_json::json;

struct Fixture;

fn proposal(capability: &str) -> Result<crate::CommandProposal, CommandRun> {
    Ok(crate::CommandProposal {
        capability: capability.into(),
        input: json!({}),
        secret_use: None,
    })
}

impl Fixture {
    fn parse_command(
        &self,
        word: &str,
        argv: &[String],
        _stdin_piped: bool,
    ) -> Option<Result<crate::CommandProposal, CommandRun>> {
        let args = argv.iter().map(String::as_str).collect::<Vec<_>>();
        if word == "fs" {
            return Some(proposal("fs.read"));
        }
        if word != "probe" {
            return None;
        }
        Some(match args.as_slice() {
            ["upper", "--text", text] => Ok(crate::CommandProposal {
                capability: "cli-probe.upper".into(),
                input: json!({"text": text}),
                secret_use: None,
            }),
            ["upper", "-"] => Ok(crate::CommandProposal {
                capability: "cli-probe.upper".into(),
                input: json!({"text": null}),
                secret_use: None,
            }),
            ["broken"] => proposal("provider.broken"),
            ["denied"] => proposal("policy.denied"),
            ["ungranted"] => proposal("nothing.granted"),
            _ => Err(CommandRun::Failed {
                message: "unknown probe command".into(),
            }),
        })
    }
}

impl CapabilityInvoker for Fixture {
    fn granted(&self) -> Vec<String> {
        vec![
            "cli-probe.upper".into(),
            "provider.broken".into(),
            "policy.denied".into(),
            "fs.read".into(),
        ]
    }

    fn command_words(&self) -> Vec<String> {
        vec!["probe".into(), "save".into(), "fs".into()]
    }

    fn run(
        &self,
        call: crate::RunCall,
        streams: crate::Streams,
        tree: &dekopon_process::TreeContext,
    ) -> crate::RunResult {
        if call.word == "save" {
            let result = if call.argv.is_empty() {
                CapabilityCallResult::Failed {
                    error: "publish failed".to_owned(),
                    detail: None,
                }
            } else {
                CapabilityCallResult::SucceededWithStderr("x".repeat(16_777_216))
            };
            return crate::RunResult::Invoked {
                capability: "fs.put".into(),
                input: json!({}),
                secret_use: None,
                result,
            };
        }
        crate::test_invoker::run_parsed(self, call, streams, tree, Self::parse_command)
    }

    fn invoke(
        &self,
        proposal: crate::CommandProposal,
        mut streams: crate::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        let capability = proposal.capability;
        let input = proposal.input;
        match capability.as_str() {
            "cli-probe.upper" => {
                let mut text = input["text"].as_str().unwrap_or_default().to_owned();
                if let Some(stdin) = streams.stdin.take() {
                    std::io::Read::read_to_string(
                        &mut std::os::unix::net::UnixStream::from(stdin),
                        &mut text,
                    )
                    .expect("piped stdin");
                }
                streams.reply(&json!({ "text": text.to_uppercase() }))
            }
            "fs.read" => {
                std::io::Write::write_all(
                    &mut std::os::unix::net::UnixStream::from(streams.stdout),
                    b"one\ntwo\n",
                )
                .expect("the reader is open");
                CapabilityCallResult::Succeeded
            }
            "provider.broken" => CapabilityCallResult::Failed {
                error: "provider trapped".into(),
                detail: None,
            },
            "policy.denied" => CapabilityCallResult::Denied {
                reason: "refused".into(),
            },
            _ => CapabilityCallResult::NotFound,
        }
    }
}

use super::SCRIPT_SPAN;
use crate::builtins::ControlWord;

#[derive(Clone, Debug)]
struct Captured {
    span: Option<String>,
    parents: Vec<String>,
    fields: BTreeMap<String, String>,
    repeated: Vec<String>,
}

impl Captured {
    fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }
}

#[derive(Default)]
struct Fields(BTreeMap<String, String>, Vec<String>);

impl Fields {
    fn insert(&mut self, field: &Field, value: String) {
        if self.0.insert(field.name().to_owned(), value).is_some() {
            self.1.push(field.name().to_owned());
        }
    }
}

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(field, format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, value.to_owned());
    }
}

struct CaptureLayer {
    spans: Arc<Mutex<Vec<Captured>>>,
}

impl<S> Layer<S> for CaptureLayer
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn on_new_span(
        &self,
        attributes: &span::Attributes<'_>,
        id: &span::Id,
        context: Context<'_, S>,
    ) {
        let mut fields = Fields::default();
        attributes.record(&mut fields);
        if let Some(span) = context.span(id) {
            span.extensions_mut().insert(fields);
        }
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, context: Context<'_, S>) {
        if let Some(span) = context.span(id) {
            let mut extensions = span.extensions_mut();
            if let Some(fields) = extensions.get_mut::<Fields>() {
                values.record(fields);
            }
        }
    }

    fn on_close(&self, id: span::Id, context: Context<'_, S>) {
        let Some(span) = context.span(&id) else {
            return;
        };
        let (fields, repeated) = span
            .extensions()
            .get::<Fields>()
            .map(|fields| (fields.0.clone(), fields.1.clone()))
            .unwrap_or_default();
        self.spans.lock().push(Captured {
            span: Some(span.name().to_owned()),
            parents: span
                .scope()
                .skip(1)
                .map(|parent| parent.name().to_owned())
                .collect(),
            fields,
            repeated,
        });
    }
}

struct Telemetry {
    outcome: ScriptOutcome,
    spans: Vec<Captured>,
}

impl Telemetry {
    fn commands(&self) -> Vec<(&str, &str)> {
        self.spans
            .iter()
            .filter(|span| span.span.as_deref() == Some("shell.command"))
            .map(|span| {
                (
                    span.field("shell.command.kind").unwrap_or("<missing>"),
                    span.field("shell.command.name").unwrap_or("<missing>"),
                )
            })
            .collect()
    }

    fn command_spans(&self, name: &str) -> Vec<&Captured> {
        self.spans
            .iter()
            .filter(|span| {
                span.span.as_deref() == Some("shell.command")
                    && span.field("shell.command.name") == Some(name)
            })
            .collect()
    }

    fn assert_script_totals(&self, expected: [usize; 3]) {
        let mut commands = 0;
        let mut providers = 0;
        let mut failed = 0;
        for span in &self.spans {
            if span.span.as_deref() != Some(super::COMMAND_SPAN) {
                continue;
            }
            let kind = span.field("shell.command.kind").expect("command kind");
            if kind == "compound" {
                continue;
            }
            commands += 1;
            providers += usize::from(kind == "provider-command");
            let status = span.field("shell.command.exit_code").expect("exit code");
            failed += usize::from(status != "0" && span.field("error.type").is_some());
        }
        assert_eq!([commands, providers, failed], expected);

        let script = self
            .spans
            .iter()
            .find(|span| span.span.as_deref() == Some(SCRIPT_SPAN))
            .expect("the script span");
        let totals = [
            "shell.script.commands",
            "shell.script.capability_commands",
            "shell.script.failed_commands",
        ]
        .map(|field| {
            script
                .field(field)
                .expect(field)
                .parse::<usize>()
                .expect(field)
        });
        assert_eq!(totals, expected);
    }
}

fn capture(script: &str) -> Telemetry {
    capture_with(script, Limits::default(), false)
}

fn capture_with(script: &str, limits: Limits, enclose: bool) -> Telemetry {
    let spans = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(CaptureLayer {
        spans: Arc::clone(&spans),
    });

    let outcome = tracing::subscriber::with_default(subscriber, || {
        let enclosing = enclose.then(|| tracing::info_span!("caller.enclosing"));
        let _entered = enclosing.as_ref().map(tracing::Span::enter);
        Interpreter::new(limits, crate::test_threads()).run(script, &Fixture)
    });

    let spans = spans.lock().clone();
    Telemetry { outcome, spans }
}

fn assert_recorded(span: &Captured, field: &str, recorded: &str, total: usize) {
    assert_eq!(span.field(field), Some(recorded), "{field}");
    let bytes = format!("{field}.bytes");
    assert_eq!(
        span.field(&bytes),
        Some(total.to_string().as_str()),
        "{bytes}"
    );
}

#[test]
fn pipeline_stage_spans_share_an_id_count_bytes_and_inherit_the_script_span() {
    let telemetry = capture("echo hello | head -1");
    let producer = telemetry.command_spans("echo")[0];
    let consumer = telemetry.command_spans("head")[0];
    assert_eq!(telemetry.outcome.exit_code.get(), 0);
    assert_eq!(producer.field("shell.command.stage_index"), Some("0"));
    assert_eq!(consumer.field("shell.command.stage_index"), Some("1"));
    assert_eq!(
        producer.field("shell.command.pipeline_id"),
        consumer.field("shell.command.pipeline_id")
    );
    assert!(producer.field("shell.command.pipeline_id").is_some());
    assert_eq!(producer.field("shell.command.stdout.bytes"), Some("6"));
    assert_eq!(consumer.field("shell.command.input.bytes"), Some("6"));
    assert_eq!(consumer.field("shell.command.stdin"), None);
    assert_eq!(consumer.field("shell.command.stdout.bytes"), Some("6"));
    for span in [producer, consumer] {
        assert_eq!(span.field("shell.command.close_reason"), Some("end"));
        assert!(span.parents.iter().any(|parent| parent == SCRIPT_SPAN));
    }
}

#[test]
fn script_totals_include_every_pipeline_stage() {
    let telemetry = capture("probe upper --text blue | cat | cat");
    assert_eq!(telemetry.outcome.exit_code.get(), 0);
    telemetry.assert_script_totals([3, 1, 0]);
}

#[test]
fn script_totals_include_a_failed_producer_in_a_successful_pipeline() {
    let telemetry = capture("probe broken | cat");
    assert_eq!(telemetry.outcome.exit_code.get(), 0);
    let probe = telemetry.command_spans("probe")[0];
    assert_eq!(probe.field("shell.command.exit_code"), Some("1"));
    telemetry.assert_script_totals([2, 1, 1]);
}

#[test]
fn script_totals_count_nested_commands_once_and_skip_the_compound_boundary() {
    let telemetry = capture("{ probe upper --text blue | cat; } | cat");
    assert_eq!(telemetry.outcome.exit_code.get(), 0);
    let compound = telemetry.command_spans("{ ...; }")[0];
    assert_eq!(compound.field("shell.command.kind"), Some("compound"));
    telemetry.assert_script_totals([3, 1, 0]);
}

#[test]
fn a_file_operand_records_the_fs_command_inside_the_command_that_named_it() {
    let telemetry = capture("head -n 1 notes.md");
    assert_eq!(telemetry.outcome.output, "one", "{:?}", telemetry.outcome);
    assert_eq!(
        telemetry.commands(),
        [("provider-command", "fs"), ("builtin", "head")]
    );
    let read = telemetry.command_spans("fs")[0];
    assert_eq!(
        read.field("shell.command.arguments"),
        Some(r#"["cat","notes.md","--lines","1:1"]"#)
    );
    assert_eq!(read.field("shell.command.exit_code"), Some("0"));
    assert_eq!(read.field("outcome"), Some("succeeded"));
    let script = telemetry
        .spans
        .iter()
        .find(|span| span.span.as_deref() == Some(SCRIPT_SPAN))
        .expect("the script span");
    assert_eq!(script.field("shell.script.capability_commands"), Some("1"));
}

#[test]
fn a_command_span_records_each_stage_field_once() {
    let telemetry = capture("echo hello | head -1; echo done");
    for name in ["echo", "head"] {
        for span in telemetry.command_spans(name) {
            assert!(span.repeated.is_empty(), "{name}: {:?}", span.repeated);
        }
    }
}

#[test]
fn compound_stage_records_its_outer_pipeline_boundary_not_its_inner_pipeline() {
    for script in ["echo payload | { cat; }", "echo payload | { cat | cat; }"] {
        let telemetry = capture(script);
        assert_eq!(telemetry.outcome.exit_code.get(), 0, "{script}");
        let outer = telemetry.command_spans("echo")[0];
        let compound = telemetry.command_spans("{ ...; }")[0];
        assert_eq!(compound.field("shell.command.kind"), Some("compound"));
        assert_eq!(compound.field("shell.command.stage_index"), Some("1"));
        assert_eq!(
            compound.field("shell.command.pipeline_id"),
            outer.field("shell.command.pipeline_id")
        );
        assert_eq!(
            compound.field("shell.command.input.bytes"),
            Some("8"),
            "{script}"
        );
        assert_eq!(
            compound.field("shell.command.stdout.bytes"),
            Some("8"),
            "{script}"
        );
        assert!(compound.parents.iter().any(|parent| parent == SCRIPT_SPAN));
        let cat = telemetry.command_spans("cat")[0];
        assert_ne!(
            cat.field("shell.command.pipeline_id"),
            compound.field("shell.command.pipeline_id")
        );
    }
}

#[test]
fn a_fatal_producer_suppresses_the_last_stages_pending_output() {
    let telemetry = capture_with(
        "while true; do :; done | echo visible",
        Limits {
            max_steps: 30,
            ..Limits::default()
        },
        false,
    );
    assert_ne!(telemetry.outcome.exit_code.get(), 0);
    assert!(
        !telemetry.outcome.output.contains("visible"),
        "{}",
        telemetry.outcome.output
    );
}

#[test]
fn a_fatal_producer_still_emits_its_diagnostics_before_the_consumers() {
    let telemetry = capture_with(
        "{ echo producer >&2; sleep 0.05; recurse() { recurse; }; recurse; } | echo consumer >&2",
        Limits {
            max_recursion_depth: 8,
            ..Limits::default()
        },
        false,
    );
    assert_ne!(telemetry.outcome.exit_code.get(), 0);
    let producer = telemetry
        .outcome
        .output
        .find("producer")
        .expect("producer diagnostic");
    let consumer = telemetry
        .outcome
        .output
        .find("consumer")
        .expect("consumer diagnostic");
    assert!(producer < consumer, "{}", telemetry.outcome.output);
    assert!(
        telemetry.outcome.output.contains("nested deeper"),
        "{}",
        telemetry.outcome.output
    );
}

#[test]
fn a_provider_and_a_stream_copy_count_their_stdin_without_recording_it() {
    let telemetry = capture("echo payload | probe upper -");
    let provider = telemetry.command_spans("probe")[0];
    assert_eq!(provider.field("shell.command.stdin"), None);
    assert_eq!(provider.field("shell.command.input.bytes"), Some("8"));
    let streamed = capture("echo payload | cat");
    let cat = streamed.command_spans("cat")[0];
    assert_eq!(cat.field("shell.command.stdin"), None);
    assert_eq!(cat.field("shell.command.input.bytes"), Some("8"));
}

#[test]
fn early_consumer_close_records_reader_gone_on_the_producer() {
    let telemetry = capture("while true; do echo y; done | head -n 0");
    let producer = telemetry
        .command_spans("echo")
        .into_iter()
        .find(|span| span.field("shell.command.close_reason") == Some("reader_gone"))
        .expect("a producer write observes the closed reader");
    assert_eq!(producer.field("shell.command.stage_index"), Some("0"));
}

#[test]
fn awk_records_builtin_resolution_and_stops_when_its_reader_closes() {
    let telemetry = capture("awk 'BEGIN{while(1)print \"y\"}' | head -1");
    assert_eq!(telemetry.outcome.output, "y");
    let spans = telemetry.command_spans("awk");
    assert_eq!(spans.len(), 1);
    assert_eq!(
        spans[0].field("shell.command.close_reason"),
        Some("reader_gone")
    );
    assert_eq!(spans[0].field("shell.command.kind"), Some("builtin"));
}

#[test]
fn every_command_produces_exactly_one_span() {
    let telemetry =
        capture("greet() { echo hi; }\ngreet\ntrue\nprobe upper --text two\nnosuchcommand\n:");

    assert_eq!(
        telemetry.commands(),
        vec![
            ("builtin", "echo"),
            ("function", "greet"),
            ("builtin", "true"),
            ("provider-command", "probe"),
            ("not-found", "nosuchcommand"),
            ("control", ":"),
        ]
    );

    let spans = telemetry
        .spans
        .iter()
        .filter(|span| span.span.as_deref() == Some("shell.command"))
        .count();
    assert_eq!(spans, 6);
}

#[test]
fn a_span_carries_the_outcome_exit_code_and_argument_count() {
    let telemetry = capture("echo one two three");
    let span = telemetry
        .spans
        .iter()
        .find(|span| span.span.as_deref() == Some("shell.command"))
        .expect("a command span");

    assert_eq!(span.field("shell.command.name"), Some("echo"));
    assert_eq!(span.field("shell.command.kind"), Some("builtin"));
    assert_eq!(span.field("shell.command.argument_count"), Some("3"));
    assert_eq!(
        span.field("shell.command.arguments"),
        Some(r#"["one","two","three"]"#)
    );
    assert_eq!(span.field("shell.command.exit_code"), Some("0"));
    assert_eq!(span.field("outcome"), Some("succeeded"));
}

#[test]
fn a_denied_capability_is_not_flattened_into_a_generic_failure() {
    for (script, outcome, exit_code) in [
        ("probe upper --text hi", "succeeded", "0"),
        ("probe broken", "exited_nonzero", "1"),
        ("probe denied", "refused_by_policy", "126"),
        ("probe ungranted", "exited_nonzero", "127"),
        ("nosuchcommand", "exited_nonzero", "127"),
    ] {
        let telemetry = capture(script);
        let completed = telemetry
            .spans
            .iter()
            .find(|span| span.span.as_deref() == Some("shell.command"))
            .unwrap_or_else(|| panic!("{script}: a completed span"));
        assert_eq!(completed.field("outcome"), Some(outcome), "{script}");
        assert_eq!(
            completed.field("shell.command.exit_code"),
            Some(exit_code),
            "{script}"
        );
    }
}

#[test]
fn a_refused_word_reports_the_reason_it_aborted_the_script() {
    let telemetry = capture("eval 'echo hi'");
    let completed = telemetry
        .spans
        .iter()
        .find(|span| span.span.as_deref() == Some("shell.command"))
        .expect("a shell.command span");

    assert_eq!(completed.field("shell.command.kind"), Some("rejected"));
    assert_eq!(completed.field("shell.command.name"), Some("eval"));
    assert_eq!(completed.field("outcome"), Some("exited_nonzero"));
    assert_eq!(completed.field("error.type"), Some("rejected"));
    assert_eq!(telemetry.outcome.exit_code.get(), 2);
}

#[test]
fn an_exhausted_budget_is_reported_as_a_limit_rather_than_a_failure() {
    let telemetry = capture_with(
        "while true; do probe upper --text x; done",
        Limits {
            max_capability_calls: 2,
            ..Limits::default()
        },
        false,
    );
    let completed = telemetry
        .spans
        .iter()
        .rfind(|span| span.span.as_deref() == Some("shell.command"))
        .expect("a shell.command span");
    assert_eq!(completed.field("outcome"), Some("over_limit"));
    assert_eq!(completed.field("error.type"), Some("limit-exceeded"));
}

#[test]
fn a_command_span_records_its_arguments_but_not_a_provider_s_streams() {
    let telemetry = capture("probe upper --text hello\necho piped | probe upper -");
    let probes = telemetry.command_spans("probe");
    let [flag, piped] = probes.as_slice() else {
        panic!("two probe spans: {probes:?}");
    };

    let arguments = r#"["upper","--text","hello"]"#;
    assert_recorded(flag, "shell.command.arguments", arguments, arguments.len());
    assert_eq!(flag.field("shell.command.stdin"), None);
    assert_eq!(flag.field("shell.command.stdin.bytes"), None);

    let arguments = r#"["upper","-"]"#;
    assert_recorded(piped, "shell.command.arguments", arguments, arguments.len());
    assert_eq!(piped.field("shell.command.stdin"), None);
    assert_eq!(
        telemetry.outcome.output,
        "{\"text\":\"HELLO\"}\n{\"text\":\"PIPED\\n\"}"
    );
}

#[test]
fn an_oversized_attribute_keeps_a_4096_byte_head_a_marker_and_its_full_length() {
    const CAP: usize = 4096;
    const MARKER: &str = "…[truncated]";

    let payload = "x".repeat(CAP + 904);
    let telemetry = capture(&format!(
        "probe upper --text {payload}\necho {payload} | probe upper -"
    ));
    let probes = telemetry.command_spans("probe");
    let [flag, piped] = probes.as_slice() else {
        panic!("two probe spans: {probes:?}");
    };

    let arguments = format!(r#"["upper","--text","{payload}"]"#);
    let head = format!("{}{MARKER}", &arguments[..CAP]);
    assert_recorded(flag, "shell.command.arguments", &head, arguments.len());
    assert_eq!(piped.field("shell.command.stdin"), None);

    let exact = "x".repeat(CAP - r#"["upper","--text",""]"#.len());
    let telemetry = capture(&format!("probe upper --text {exact}"));
    let probes = telemetry.command_spans("probe");
    let [span] = probes.as_slice() else {
        panic!("one probe span: {probes:?}");
    };
    let arguments = format!(r#"["upper","--text","{exact}"]"#);
    assert_eq!(arguments.len(), CAP);
    assert_recorded(span, "shell.command.arguments", &arguments, CAP);
}

#[test]
fn a_model_authored_command_word_is_recorded_verbatim() {
    let telemetry = capture("model_helper() { echo hi; }\nmodel_helper\nmodel_typo");

    assert_eq!(
        telemetry.commands(),
        vec![
            ("builtin", "echo"),
            ("function", "model_helper"),
            ("not-found", "model_typo"),
        ]
    );
}

#[test]
fn a_capability_shaped_word_is_recorded_as_not_found_with_its_arguments() {
    let telemetry = capture("cli-probe.upper --text hi\nwikipedia_page --title x");

    assert_eq!(
        telemetry.commands(),
        vec![
            ("not-found", "cli-probe.upper"),
            ("not-found", "wikipedia_page"),
        ]
    );
    let spans = telemetry.command_spans("wikipedia_page");
    let [span] = spans.as_slice() else {
        panic!("one wikipedia_page span: {spans:?}");
    };
    let arguments = r#"["--title","x"]"#;
    assert_recorded(span, "shell.command.arguments", arguments, arguments.len());
    assert_eq!(span.field("shell.command.exit_code"), Some("127"));
}

#[test]
fn xargs_records_every_command_it_actually_drove() {
    let telemetry = capture("printf 'a\\nb\\nc' | xargs probe upper --text");

    let probes = telemetry.command_spans("probe");
    assert_eq!(probes.len(), 3, "one per element");
    let nested = probes
        .iter()
        .filter(|span| span.parents.iter().any(|parent| parent == "shell.command"))
        .map(|span| span.field("shell.command.arguments").unwrap_or("<missing>"))
        .collect::<Vec<_>>();
    assert_eq!(
        nested,
        vec![
            r#"["upper","--text","a"]"#,
            r#"["upper","--text","b"]"#,
            r#"["upper","--text","c"]"#,
        ]
    );
}

#[test]
fn command_spans_nest_under_the_callers_active_span() {
    let telemetry = capture_with("echo hi", Limits::default(), true);

    let span = telemetry
        .spans
        .iter()
        .find(|span| span.span.as_deref() == Some("shell.command"))
        .expect("a command span");
    assert_eq!(
        span.parents,
        vec![SCRIPT_SPAN.to_owned(), "caller.enclosing".to_owned()]
    );
}

#[test]
fn one_script_span_carries_the_totals_for_the_whole_run() {
    let telemetry = capture("greet() { echo hi; }\ngreet\nnosuchcommand\nprobe upper --text two");

    let script = telemetry
        .spans
        .iter()
        .find(|span| span.span.as_deref() == Some(SCRIPT_SPAN))
        .expect("one script span");
    assert_eq!(script.field("shell.script.commands"), Some("4"));
    assert_eq!(script.field("shell.script.capability_commands"), Some("1"));
    assert_eq!(script.field("shell.script.failed_commands"), Some("1"));

    let scripts = telemetry
        .spans
        .iter()
        .filter(|span| span.span.as_deref() == Some(SCRIPT_SPAN))
        .count();
    assert_eq!(scripts, 1, "one span per run, not one per statement");
}

#[test]
fn false_builtin_tests_take_the_false_branch_without_reporting_failures() {
    let telemetry = capture(
        "choose() { if test 4 -lt 2; then echo small; else echo large; fi; }
         [ red = blue ] || choose",
    );
    assert_eq!(telemetry.outcome.output, "large");
    assert_eq!(telemetry.outcome.exit_code.get(), 0);
    for name in ["[", "test"] {
        let spans = telemetry.command_spans(name);
        assert_eq!(spans.len(), 1);
        let span = spans[0];
        assert_eq!(span.field("shell.command.kind"), Some("builtin"));
        assert_eq!(span.field("shell.command.exit_code"), Some("1"));
        assert_eq!(span.field("outcome"), Some("exited_nonzero"));
        assert_eq!(span.field("otel.status_code"), None);
        assert_eq!(span.field("shell.command.error"), None);
        assert_eq!(span.field("error.type"), None);
    }
    telemetry.assert_script_totals([4, 0, 0]);
}

#[test]
fn a_false_pipeline_test_leaves_only_the_provider_failure() {
    let telemetry = capture("test 2 -gt 3 | cat; probe broken; true");
    assert_eq!(telemetry.outcome.exit_code.get(), 0);
    let test = telemetry.command_spans("test")[0];
    assert_eq!(test.field("shell.command.exit_code"), Some("1"));
    let probe = telemetry.command_spans("probe")[0];
    assert_eq!(probe.field("shell.command.exit_code"), Some("1"));
    assert_eq!(probe.field("error.type"), Some("failed"));
    telemetry.assert_script_totals([4, 1, 1]);
}

#[test]
fn false_variable_tests_leave_usage_and_evaluation_errors_visible() {
    let telemetry = capture("items=(one); [ missing; test -v 'items[1/0]'; [ -v absent ]");
    assert_eq!(telemetry.outcome.exit_code.get(), 1);
    let brackets = telemetry.command_spans("[");
    assert_eq!(brackets[0].field("shell.command.exit_code"), Some("2"));
    assert_eq!(brackets[0].field("error.type"), Some("usage-error"));
    assert_eq!(
        telemetry.command_spans("test")[0].field("error.type"),
        Some("failed")
    );
    assert_eq!(brackets[1].field("error.type"), None);
    telemetry.assert_script_totals([3, 0, 2]);
}

#[test]
fn a_function_named_test_still_reports_its_own_nonzero_exit() {
    let telemetry = capture("test() { [ 1 -eq 2 ]; }; test");
    assert_eq!(telemetry.outcome.exit_code.get(), 1);
    let function = telemetry.command_spans("test")[0];
    assert_eq!(function.field("shell.command.kind"), Some("function"));
    assert_eq!(function.field("error.type"), Some("failed"));
    telemetry.assert_script_totals([2, 0, 1]);
}

#[test]
fn a_loop_heavy_script_still_spans_every_command_it_ran() {
    let commands = 300;
    let telemetry = capture(&format!(
        "i=0\nwhile [ $i -lt {commands} ]; do echo x; i=$(( i + 1 )); done"
    ));

    let script = telemetry
        .spans
        .iter()
        .find(|span| span.span.as_deref() == Some(SCRIPT_SPAN))
        .expect("one script span");
    let total = script
        .field("shell.script.commands")
        .and_then(|value| value.parse::<usize>().ok())
        .expect("a command total");
    assert!(
        total > commands,
        "the loop must run more commands than any plausible cap for this to prove anything: {total}"
    );

    let spans = telemetry
        .spans
        .iter()
        .filter(|span| span.span.as_deref() == Some("shell.command"))
        .count();
    assert_eq!(spans, total, "one span per command word, all the way down");

    assert_eq!(script.field("shell.script.failed_commands"), Some("0"));
}

#[test]
fn control_words_and_their_dispatcher_agree() {
    for word in ControlWord::ALL {
        let word = word.name();
        let outcome = capture(word).outcome;
        assert!(
            !outcome.output.contains("command not found"),
            "{word}: {}",
            outcome.output
        );
    }

    assert!(
        capture("definitelynotacontrolword")
            .outcome
            .output
            .contains("command not found")
    );
}

#[test]
fn merged_diagnostics_count_the_newline_beyond_the_prefix() {
    let outcome = Interpreter::new(Limits::default(), crate::test_threads())
        .with_tool_output(Arc::default())
        .run(": | save large 2>&1", &Fixture);
    let (_, receipt) = outcome.whole.unwrap().settle(crate::Kept::Spooled {
        id: "output".into(),
    });
    assert_eq!(receipt.bytes, 16_777_217);
    assert_eq!(receipt.lines, 1);
    assert_eq!(receipt.spool(), Some(("output", 16_777_216)));
}

#[test]
fn a_failed_last_command_of_a_pipe_finishes_its_span_and_respects_stderr() {
    for (script, expected) in [
        (": | save 2>/dev/null", ""),
        (
            ": | save 2>err; echo after; cat err",
            "after\nfs.put: failed: publish failed",
        ),
        (": | save 2>&1", "fs.put: failed: publish failed"),
    ] {
        let telemetry = capture(script);
        assert_eq!(telemetry.outcome.output, expected, "{script}");
        let save = telemetry
            .spans
            .iter()
            .find(|span| span.field("shell.command.name") == Some("save"))
            .unwrap();
        assert_eq!(save.field("shell.command.exit_code"), Some("1"));
        assert_eq!(save.field("outcome"), Some("exited_nonzero"));
        assert_eq!(save.field("error.type"), Some("failed"));
        let script_span = telemetry
            .spans
            .iter()
            .find(|span| span.span.as_deref() == Some("shell.script"))
            .unwrap();
        assert_eq!(script_span.field("shell.script.failed_commands"), Some("1"));
    }
}

#[test]
fn a_fatal_producer_leaves_the_last_command_its_own_exit_code() {
    let telemetry = capture_with(
        "{ recurse() { recurse; }; recurse; } | save",
        Limits {
            max_recursion_depth: 8,
            ..Limits::default()
        },
        false,
    );
    assert_eq!(
        telemetry.outcome.exit_code,
        dekopon_process::ExitCode::SYNTAX
    );
    let save = telemetry
        .spans
        .iter()
        .find(|span| span.field("shell.command.name") == Some("save"))
        .unwrap();
    assert_eq!(save.field("shell.command.exit_code"), Some("1"));
    assert_eq!(save.field("outcome"), Some("exited_nonzero"));
    assert_eq!(save.field("error.type"), Some("failed"));
    let calls = telemetry.command_spans("recurse").len();
    assert!(calls > 0);
    telemetry.assert_script_totals([calls + 1, 1, calls + 1]);
}

#[test]
fn commands_and_scripts_report_their_own_exit_and_only_faults_turn_red() {
    let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
    for (script, word) in [
        ("true", "succeeded"),
        ("probe broken", "exited_nonzero"),
        ("probe denied", "refused_by_policy"),
        ("exit 5", "outcome_unknown"),
        ("exit 75", "over_limit"),
        ("exit 124", "timed_out"),
        ("exit 130", "cancelled"),
        ("exit 141", "cancelled"),
    ] {
        spans.clear();
        let result =
            Interpreter::new(Limits::default(), crate::test_threads()).run(script, &Fixture);
        assert_eq!(
            result.span_outcome().label(),
            word,
            "{script}: {}",
            result.output
        );
        spans.assert_outcome("shell.command", word);
        spans.assert_outcome("shell.script", word);
    }
}

#[test]
fn a_dead_worker_closes_the_replayed_script_and_command_as_faults() {
    use super::relay::{Fields, Kind, Replay, TraceEvent};
    let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
    let commands =
        dekopon_concurrency::Mutex::new("shell.commands", crate::CommandSummary::default());
    let mut replay = Replay::new(&commands);
    for (id, parent, kind) in [(1, None, Kind::Script), (2, Some(1), Kind::Command)] {
        replay.apply(TraceEvent::Open {
            id,
            parent,
            kind,
            fields: Fields::default(),
        });
    }
    replay.close_all(&super::FatalError::Process(
        crate::script_process::ProcessError::StackOverflow,
    ));
    for name in ["shell.script", "shell.command"] {
        spans.assert_outcome(name, "failed");
        assert!(
            spans
                .find(name, &[("error.type", "process-failed")])
                .is_some()
        );
    }
    assert!(
        spans
            .find(
                "shell.command",
                &[("shell.command.close_reason", "process-failed")]
            )
            .is_some()
    );
}
