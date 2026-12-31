#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    clippy::unwrap_used,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
use std::{
    collections::BTreeMap,
    io::{Read as _, Write as _},
    os::unix::net::UnixStream,
    sync::Arc,
    time::{Duration, Instant},
};

use dekopon_process::{CallBudget, CancelSignal, ExitCode, JobId, JobSummary, Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityDescription, CapabilityInvoker, CommandProposal, Interpreter,
    JobControl, JobRefusal, JobSeed, JobWait, ProbeRun, RunCall, RunResult, ScriptOutcome,
    StartedSeed, Streams,
};
use dekopon_test_support::ExportedSpans;
use parking_lot::Mutex;
use tracing::{field::Visit, span};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt as _},
    registry::LookupSpan,
};

fn shell_threads() -> dekopon_process::ShellThreads {
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-script-process").into());
    dekopon_test_support::shell_threads()
}

#[derive(Default)]
struct Provider {
    cancelled: Vec<CancelSignal>,
    notes: Mutex<Vec<(String, Option<Duration>)>>,
    attempts: Mutex<Vec<String>>,
    dropped: Mutex<Vec<u64>>,
    waiting: Option<WaitingJob>,
    start_during_call: Option<&'static str>,
    endless: Option<EndlessJob>,
}

#[derive(Default)]
struct WaitingJob(Mutex<Option<StartedSeed>>);

impl JobControl for WaitingJob {
    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal> {
        let tree = seed.tree().clone();
        *self.0.lock() = Some(interpreter(*tree.limits()).start_seed(seed, &tree)?);
        Ok(JobId::new(1))
    }

    fn list(&self) -> Vec<JobSummary> {
        Vec::new()
    }

    fn wait(&self, ids: &[JobId], _: &dyn Fn() -> bool) -> Vec<Result<JobWait, JobRefusal>> {
        ids.iter().map(|_| Ok(JobWait::Interrupted)).collect()
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal> {
        Err(JobRefusal::NotYours(id))
    }
}

struct EndlessJob;

impl JobControl for EndlessJob {
    fn start(&self, _: JobSeed) -> Result<JobId, JobRefusal> {
        Ok(JobId::new(1))
    }

    fn list(&self) -> Vec<JobSummary> {
        Vec::new()
    }

    fn wait(
        &self,
        ids: &[JobId],
        keep_waiting: &dyn Fn() -> bool,
    ) -> Vec<Result<JobWait, JobRefusal>> {
        while keep_waiting() {
            std::thread::sleep(Duration::from_millis(5));
        }
        ids.iter().map(|_| Ok(JobWait::Interrupted)).collect()
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal> {
        Err(JobRefusal::NotYours(id))
    }
}

impl CapabilityInvoker for Provider {
    fn job_control(&self) -> Option<&dyn JobControl> {
        match &self.waiting {
            Some(jobs) => Some(jobs),
            None => self.endless.as_ref().map(|jobs| jobs as &dyn JobControl),
        }
    }

    fn cancel_signals(&self) -> Vec<CancelSignal> {
        self.cancelled.clone()
    }

    fn granted(&self) -> Vec<String> {
        ["probe.upper", "fs.read"].map(str::to_owned).into()
    }

    fn command_words(&self) -> Vec<String> {
        [
            "gh",
            "git",
            "rg",
            "upper",
            "hold",
            "late",
            "huge",
            "fs",
            "nested-call",
            "nested-steps",
            "own-script",
            "wait-note",
        ]
        .map(str::to_owned)
        .into()
    }

    fn describe(&self, capability: &str) -> Option<CapabilityDescription> {
        Some(CapabilityDescription {
            capability: capability.to_owned(),
            description: "Prints in capitals.".to_owned(),
        })
    }

    fn note(&self, text: &str, eta: Option<Duration>) {
        self.notes.lock().push((text.to_owned(), eta));
    }

    fn run(&self, call: RunCall, streams: Streams, tree: &TreeContext) -> RunResult {
        self.attempts.lock().push(call.word.clone());
        let _effect = tracing::info_span!("provider.effect", word = call.word).entered();
        if let Some(script) = self.start_during_call {
            assert_eq!(tree.calls().used(), 1);
            let started =
                interpreter(*tree.limits()).run_with_tree(&format!("{script} &"), self, tree);
            assert_eq!(started.output, "[1]");
        }
        let result = match call.word.as_str() {
            "gh" | "git" | "rg" => match call.argv.first().map(ToString::to_string).as_deref() {
                Some("denied") => CapabilityCallResult::Denied {
                    reason: "policy".into(),
                },
                Some("failed") => CapabilityCallResult::Failed {
                    error: "trap".into(),
                    detail: None,
                },
                Some("pipe") => {
                    return dekopon_shell::render_command(
                        streams,
                        "first\nsecond\n",
                        "closed".into(),
                        141,
                    );
                }
                Some("nomatch") => {
                    return dekopon_shell::render_command(streams, "", String::new(), 1);
                }
                Some("ok") => CapabilityCallResult::SucceededWithStderr("warning".into()),
                arg => CapabilityCallResult::Exited {
                    status: match arg {
                        Some("X") | None => 3.try_into().unwrap(),
                        Some(code) => code.parse().unwrap(),
                    },
                    stderr: "error\n".into(),
                },
            },
            "usage" => return dekopon_shell::render_command(streams, "", "usage error".into(), 2),
            "upper" => {
                let mut text = call
                    .argv
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(" ");
                if let Some(stdin) = streams.stdin {
                    UnixStream::from(stdin).read_to_string(&mut text).unwrap();
                }
                let mut stdout = UnixStream::from(streams.stdout);
                let _reader_may_be_gone = stdout.write_all(text.to_uppercase().as_bytes());
                CapabilityCallResult::Succeeded
            }
            "hold" => {
                while tree.check_active().is_ok() {
                    std::thread::sleep(Duration::from_millis(5));
                }
                CapabilityCallResult::Unanswered {
                    reason: "stopped while running; it may have completed".to_owned(),
                }
            }
            "late" => {
                while tree.check_active().is_ok() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                let more = call.argv[0].to_string().parse().unwrap();
                std::thread::sleep(Duration::from_millis(more));
                CapabilityCallResult::Succeeded
            }
            "nested-call" => {
                tree.calls().charge().unwrap();
                CapabilityCallResult::Succeeded
            }
            "nested-steps" => {
                let taken = (0..3_000)
                    .take_while(|_| tree.charge_step().is_ok())
                    .count();
                let mut stdout = UnixStream::from(streams.stdout);
                writeln!(stdout, "{taken} taken").unwrap();
                CapabilityCallResult::Succeeded
            }
            "wait-note" => {
                let expected = call.argv[0].to_string();
                within(|| self.notes.lock().iter().any(|(note, _)| note == &expected));
                CapabilityCallResult::Succeeded
            }
            "own-script" => {
                let script = call.argv[0].to_string();
                let child = Interpreter::new(*tree.limits(), tree.shell_threads().clone())
                    .run_child(&script, None, self, tree);
                self.dropped.lock().push(child.dropped_bytes);
                let mut stdout = UnixStream::from(streams.stdout);
                let _reader_may_be_gone = stdout.write_all(&child.output);
                CapabilityCallResult::Succeeded
            }
            "fs" => {
                let path = call.argv.last().unwrap().to_string();
                if path == "busy.md" {
                    return RunResult::NotRun(CapabilityCallResult::Exited {
                        status: std::num::NonZeroU8::new(75).unwrap(),
                        stderr: "out of memory".to_owned(),
                    });
                }
                if path == "lost.md" {
                    return RunResult::Uncertain(CapabilityCallResult::Unanswered {
                        reason: "it may have completed".to_owned(),
                    });
                }
                if path == "held.md" {
                    while tree.check_active().is_ok() {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    return RunResult::Uncertain(CapabilityCallResult::Denied {
                        reason: "it may have completed".to_owned(),
                    });
                }
                assert_eq!(path, "notes.md");
                let mut stdout = UnixStream::from(streams.stdout);
                stdout.write_all(b"old\n").unwrap();
                CapabilityCallResult::Succeeded
            }
            "huge" => CapabilityCallResult::SucceededWithStderr("e".repeat(3 << 20)),
            _ => return dekopon_shell::render_run(call, None, streams),
        };
        RunResult::Invoked {
            capability: "probe.upper".to_owned(),
            input: serde_json::Value::Null,
            secret_use: None,
            result,
        }
    }

    fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

fn interpreter(limits: Limits) -> Interpreter {
    Interpreter::new(limits, shell_threads())
}

fn check(script: &str) -> ScriptOutcome {
    check_with(script, Limits::default(), &Provider::default())
}

fn check_with(script: &str, limits: Limits, provider: &Provider) -> ScriptOutcome {
    interpreter(limits).run_probe(script, ProbeRun::Tick("before"), provider)
}

#[derive(Default)]
struct Seen(BTreeMap<String, String>);

impl Visit for Seen {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }
}

type Closed = (Vec<String>, BTreeMap<String, String>);

#[derive(Clone, Default)]
struct Spans(Arc<Mutex<Vec<Closed>>>);

impl<S: tracing::Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Spans {
    fn on_new_span(
        &self,
        attributes: &span::Attributes<'_>,
        id: &span::Id,
        context: Context<'_, S>,
    ) {
        let mut seen = Seen::default();
        attributes.record(&mut seen);
        context.span(id).unwrap().extensions_mut().insert(seen);
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, context: Context<'_, S>) {
        let span = context.span(id).unwrap();
        values.record(span.extensions_mut().get_mut::<Seen>().unwrap());
    }

    fn on_close(&self, id: span::Id, context: Context<'_, S>) {
        let span = context.span(&id).unwrap();
        let path = span.scope().from_root().map(|at| {
            let seen = at.extensions();
            let named = seen.get::<Seen>().unwrap().0.get("shell.command.name");
            format!("{}:{}", at.name(), named.cloned().unwrap_or_default())
        });
        let path = path.collect();
        let fields = span.extensions().get::<Seen>().unwrap().0.clone();
        self.0.lock().push((path, fields));
    }
}

fn traced(run: impl FnOnce() -> ScriptOutcome) -> (ScriptOutcome, Vec<Closed>) {
    let spans = Spans::default();
    let subscriber = tracing_subscriber::registry().with(
        spans
            .clone()
            .with_filter(tracing_subscriber::filter::LevelFilter::INFO),
    );
    let outcome = tracing::subscriber::with_default(subscriber, || {
        tracing::info_span!("check").in_scope(run)
    });
    let mut spans = std::mem::take(&mut *spans.0.lock());
    let mut pipelines = BTreeMap::new();
    for (_, fields) in &mut spans {
        if let Some(pipeline) = fields.get_mut("shell.command.pipeline_id") {
            let next = pipelines.len();
            *pipeline = pipelines
                .entry(pipeline.clone())
                .or_insert(next)
                .to_string();
        }
    }
    spans.sort();
    (outcome, spans)
}

#[test]
fn a_script_its_commands_and_a_providers_own_script_are_one_trace() {
    let script = "f() { upper called; }; echo hello | upper | head -1; f; nosuch; \
                  { echo a; false; } | cat; own-script 'upper nested | cat'";
    let limits = Limits::default();
    let provider = Provider::default();
    let tree = TreeContext::new(limits, CallBudget::new(32), shell_threads());
    let (outcome, spans) = traced(|| interpreter(limits).run_with_tree(script, &provider, &tree));
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    let spans: Vec<_> = spans
        .iter()
        .map(|(path, fields)| {
            let exit = fields
                .get("shell.command.exit_code")
                .map_or("", String::as_str);
            format!("{} {exit}", path.join(" > "))
        })
        .collect();
    assert_eq!(
        spans,
        [
            "check: ",
            "check: > shell.script: ",
            "check: > shell.script: > shell.command:cat 0",
            "check: > shell.script: > shell.command:echo 0",
            "check: > shell.script: > shell.command:f 0",
            "check: > shell.script: > shell.command:f > shell.command:upper 0",
            "check: > shell.script: > shell.command:f > shell.command:upper > provider.effect: ",
            "check: > shell.script: > shell.command:head 0",
            "check: > shell.script: > shell.command:nosuch 127",
            "check: > shell.script: > shell.command:nosuch > provider.effect: ",
            "check: > shell.script: > shell.command:own-script 0",
            "check: > shell.script: > shell.command:own-script > provider.effect: ",
            "check: > shell.script: > shell.command:own-script > provider.effect: > shell.script: ",
            "check: > shell.script: > shell.command:own-script > provider.effect: > shell.script: > shell.command:cat 0",
            "check: > shell.script: > shell.command:own-script > provider.effect: > shell.script: > shell.command:upper 0",
            "check: > shell.script: > shell.command:own-script > provider.effect: > shell.script: > shell.command:upper > provider.effect: ",
            "check: > shell.script: > shell.command:upper 0",
            "check: > shell.script: > shell.command:upper > provider.effect: ",
            "check: > shell.script: > shell.command:{ ...; } 1",
            "check: > shell.script: > shell.command:{ ...; } > shell.command:echo 0",
            "check: > shell.script: > shell.command:{ ...; } > shell.command:false 1",
        ]
    );
}

fn assert_command_times(spans: &ExportedSpans, outcome: &str, commands: &[(&str, Option<&str>)]) {
    let script = spans.find("shell.script", &[]).unwrap();
    let command = |name: &str| {
        spans
            .find(
                "shell.command",
                &[("shell.command.name", name), ("outcome", outcome)],
            )
            .unwrap_or_else(|| panic!("missing {outcome} command {name}"))
    };
    for &(name, parent) in commands {
        let child = command(name);
        let enclosing = parent.map(command);
        let enclosing = enclosing.as_ref().unwrap_or(&script);
        assert_eq!(
            child.parent_span_id,
            enclosing.span_context.span_id(),
            "{name}"
        );
        assert!(enclosing.start_time <= child.start_time, "{name}");
        assert!(
            child.end_time <= enclosing.end_time,
            "{name} outlasted {}",
            parent.unwrap_or("shell.script")
        );
    }
}

#[test]
fn a_search_without_matches_is_an_ordinary_nonzero_exit() {
    let (spans, _guard) = ExportedSpans::install();
    assert_eq!(check("rg nomatch notes.md").exit_code, ExitCode::FAILURE);
    spans.assert_outcome("shell.command", "exited_nonzero");
    spans.assert_outcome("shell.script", "exited_nonzero");
    assert_command_times(&spans, "exited_nonzero", &[("rg", None)]);
}

#[test]
fn a_script_span_lasts_for_its_sleep_command() {
    let (spans, _guard) = ExportedSpans::install();
    assert_eq!(check("sleep 2").exit_code, ExitCode::SUCCESS);
    let script = spans.find("shell.script", &[]).unwrap();
    let duration = script.end_time.duration_since(script.start_time).unwrap();
    assert!(duration >= Duration::from_secs(2), "{duration:?}");
    assert_command_times(&spans, "succeeded", &[("sleep", None)]);
}

#[test]
fn a_function_span_lasts_through_its_child() {
    let (spans, _guard) = ExportedSpans::install();
    assert_eq!(check("f() { sleep 1; }; f").exit_code, ExitCode::SUCCESS);
    assert_command_times(&spans, "succeeded", &[("sleep", Some("f")), ("f", None)]);
}

#[test]
fn a_loop_span_lasts_through_its_child() {
    let (spans, _guard) = ExportedSpans::install();
    assert_eq!(
        check("for x in 1; do sleep 1; done | cat").exit_code,
        ExitCode::SUCCESS
    );
    assert_command_times(
        &spans,
        "succeeded",
        &[
            ("sleep", Some("{ ...; }")),
            ("{ ...; }", None),
            ("cat", None),
        ],
    );
}

#[test]
fn a_deadline_closes_command_spans_before_their_parents() {
    let (spans, _guard) = ExportedSpans::install();
    let limits = Limits {
        timeout: Duration::from_millis(700),
        ..Limits::default()
    };
    let outcome = check_with(
        "echo ready; f() { jq -n 'def f: f; f'; }; f",
        limits,
        &Provider::default(),
    );
    assert_eq!(outcome.exit_code, ExitCode::TIMEOUT, "{outcome:?}");
    spans.assert_outcome("shell.script", "timed_out");
    spans.assert_outcome("shell.command", "timed_out");
    assert_command_times(&spans, "succeeded", &[("echo", None)]);
    assert_command_times(&spans, "timed_out", &[("jq", Some("f")), ("f", None)]);
}

#[test]
fn a_check_past_its_time_limit_leaves_nothing_running_and_closes_its_spans() {
    let limits = Limits {
        timeout: Duration::from_millis(700),
        max_steps: u64::MAX,
        ..Limits::default()
    };
    let endless = "jq -n 'def f: f; f'";
    for (script, open) in [
        ("echo said; while true; do :; done", None),
        (endless, Some("shell.command:jq")),
        ("echo said; hold | cat", Some("shell.command:hold")),
    ] {
        let started = Instant::now();
        let (outcome, spans) = traced(|| check_with(script, limits, &Provider::default()));
        assert!(started.elapsed() < Duration::from_secs(5), "{script}");
        assert_eq!(
            outcome.exit_code,
            ExitCode::TIMEOUT,
            "{script}: {outcome:?}"
        );
        assert!(
            outcome
                .output
                .ends_with("dekopon-shell: script exceeded its 700ms deadline"),
            "{outcome:?}"
        );
        assert_eq!(outcome.output.starts_with("said\n"), script != endless);
        for name in open.into_iter().chain(["shell.script:"]) {
            let (_, fields) = spans
                .iter()
                .find(|(path, _)| path.last().is_some_and(|last| last == name))
                .unwrap_or_else(|| panic!("{script}: no {name} in {spans:?}"));
            assert_eq!(fields["outcome"], "timed_out", "{script}: {name}");
        }
    }
    let listed = std::process::Command::new("ps")
        .args(["-axo", "pid=,ppid=,command="])
        .output()
        .unwrap();
    let listed = String::from_utf8(listed.stdout).unwrap();
    let program = env!("CARGO_BIN_EXE_dekopon-script-process");
    let test = std::env::current_exe().unwrap();
    let programs = [program, test.to_str().unwrap()];
    let living: Vec<_> = listed
        .lines()
        .filter(|line| programs.iter().any(|program| line.contains(program)))
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    let orphans: Vec<_> = listed
        .lines()
        .filter(|line| line.contains(program))
        .filter(|line| {
            let parent = line.split_whitespace().nth(1);
            !living.contains(&parent.unwrap())
        })
        .collect();
    assert!(orphans.is_empty(), "{orphans:?}");
}

#[test]
fn a_stop_ends_the_check_and_names_the_command_it_cut_off() {
    for script in ["echo said; hold", "echo said; x=$(hold); echo no"] {
        let (stop, signal) = CancelSignal::pair();
        let provider = Provider {
            cancelled: vec![signal],
            ..Provider::default()
        };
        let outcome = std::thread::scope(|scope| {
            let check = scope.spawn(|| check_with(script, Limits::default(), &provider));
            within(|| !provider.attempts.lock().is_empty());
            stop.cancel();
            check.join().unwrap()
        });
        assert_eq!(outcome.exit_code, ExitCode::CANCELLED);
        assert_eq!(
            outcome.output,
            "said\nprobe.upper: stopped while running; it may have completed\ndekopon-shell: script cancelled"
        );
    }
}

#[test]
fn a_file_read_cut_off_while_running_is_traced_as_stopped_and_not_as_denied() {
    let traced_read = |path: &str, timeout: Duration, provider: &Provider| {
        let limits = Limits {
            timeout,
            ..Limits::default()
        };
        let (_, spans) = traced(|| check_with(&format!("grep x {path}"), limits, provider));
        let (_, fields) = spans
            .iter()
            .find(|(path, _)| path.last().is_some_and(|last| last == "shell.command:fs"))
            .unwrap_or_else(|| panic!("no fs in {spans:?}"));
        (
            fields["outcome"].clone(),
            fields["shell.command.exit_code"].clone(),
        )
    };
    let whole = Limits::default().timeout;
    let read = |outcome: &str| (outcome.to_owned(), "126".to_owned());

    for operand in ["held.md", "< held.md"] {
        assert_eq!(
            traced_read(operand, Duration::from_millis(700), &Provider::default()),
            read("timed_out")
        );
    }
    assert_eq!(
        traced_read("lost.md", whole, &Provider::default()),
        ("outcome_unknown".to_owned(), "5".to_owned())
    );

    let (stop, signal) = CancelSignal::pair();
    let provider = Provider {
        cancelled: vec![signal],
        ..Provider::default()
    };
    let stopped = std::thread::scope(|scope| {
        let check = scope.spawn(|| traced_read("held.md", whole, &provider));
        while provider.attempts.lock().is_empty() {
            std::thread::sleep(Duration::from_millis(5));
        }
        stop.cancel();
        check.join().unwrap()
    });
    assert_eq!(stopped, read("cancelled"));
}

#[test]
fn text_over_the_message_limit_still_goes_through_a_pipe() {
    let outcome = check(
        "awk 'BEGIN { s = \"aaaaaaaa\"; for (i = 0; i < 18; i++) s = s s; print s }' | upper | wc -c",
    );
    assert_eq!(outcome.output, "2097153", "{outcome:?}");
}

#[test]
fn an_answer_over_the_message_limit_says_the_command_ran() {
    let outcome = check("huge");
    assert_eq!(outcome.exit_code, ExitCode::UNCERTAIN);
    assert_eq!(
        outcome.output,
        format!(
            "probe.upper: it ran, but its answer is over the {}-byte limit for one message; do not run it again to see it",
            dekopon_broker_protocol::DEFAULT_MAX_FRAME_BYTES
        )
    );
    assert_eq!(outcome.capability_calls, 1);
}

#[test]
fn the_gateway_counts_the_calls_a_check_makes_across_its_turn() {
    let limits = Limits::default();
    let shell = interpreter(limits);
    let tree = TreeContext::new(limits, CallBudget::new(3), shell_threads());
    let provider = Provider::default();
    let calls = |script: &str| {
        let outcome = shell.run_probe(script, ProbeRun::Initial(&tree), &provider);
        (
            outcome.capability_calls,
            outcome.exit_code,
            tree.calls().used(),
        )
    };
    assert_eq!(calls("upper a; nosuch"), (1, ExitCode::NOT_FOUND, 1));
    assert_eq!(calls("upper b; upper c; upper d"), (2, ExitCode::SYNTAX, 3));
}

#[test]
fn a_check_still_reads_prev_capabilities_and_sends_notes() {
    let provider = Provider::default();
    let outcome = check_with(
        "echo $PREV; cap --describe probe.upper | grep -c capitals; progress working --eta 5",
        Limits::default(),
        &provider,
    );
    assert_eq!(outcome.output, "before\n1");
    assert_eq!(
        *provider.notes.lock(),
        [("working".to_owned(), Some(Duration::from_secs(5)))]
    );
}

#[test]
fn a_check_with_a_syntax_error_says_so() {
    let outcome = check("if");
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX);
    assert!(
        outcome.output.starts_with("dekopon-shell: syntax error: "),
        "{outcome:?}"
    );
}

#[test]
fn a_background_job_in_a_check_runs_in_the_foreground_and_is_traced() {
    let (outcome, _) = traced(|| check("echo a & wait; jobs -p"));
    assert_eq!(
        outcome.output,
        "no background slots here, so this job runs in the foreground\n[1]\na\n1"
    );
}

#[test]
fn a_foreground_job_in_a_check_keeps_diagnostics_out_of_the_count() {
    for wait in ["", "wait;"] {
        let script = format!(
            "{{ {{ echo first; echo error >&2; echo last; }} & {wait} }} | wc -l; wait 1; jobs --result 1 | jq -r .output"
        );
        let outcome = check(&script);
        assert_eq!(
            outcome.output,
            "2\nno background slots here, so this job runs in the foreground\n[1]\nerror\nfirst\nerror\nlast",
            "{script}"
        );
    }
}

#[test]
fn a_command_the_gateway_cannot_start_stops_the_check_before_a_later_stage_answers() {
    let limits = Limits::default();
    let shell = interpreter(limits);

    for refused in ["upper x | wc -c", "wc -c report.txt | cat"] {
        let threads = shell_threads();
        let full = TreeContext::new(limits, CallBudget::new(9), threads.clone());
        let held = threads
            .reserve_many(threads.maximum() as usize)
            .expect("nothing else uses these threads");
        let outcome = shell.run_probe(
            &format!("echo said; {refused}"),
            ProbeRun::Initial(&full),
            &Provider::default(),
        );
        drop(held);
        assert_eq!(outcome.exit_code, ExitCode::TEMPORARY, "{outcome:?}");
        assert!(
            outcome.output.starts_with("said\ndekopon-shell: all "),
            "{outcome:?}"
        );
        assert_eq!(full.calls().used(), 0);

        let spent = TreeContext::new(limits, CallBudget::new(2), shell_threads());
        let outcome = shell.run_probe(
            &format!("nested-call; {refused}"),
            ProbeRun::Initial(&spent),
            &Provider::default(),
        );
        assert_eq!(
            (outcome.output.as_str(), outcome.exit_code),
            (
                "dekopon-shell: the turn's capability-call budget of 2 is spent",
                ExitCode::SYNTAX
            ),
            "{refused}"
        );
    }
}

#[test]
fn a_later_call_refusal_preserves_filtered_answers() {
    let limits = Limits::default();
    let shell = interpreter(limits);
    let lines = "for i in 3 1 2; do upper $i; echo; done";
    let partial = "for i in 3 1 2; do upper $i; done";
    for (producer, filter, expected) in [
        (lines, "sort", "1\n3\n"),
        (lines, "tail -n 20", "3\n1\n"),
        (lines, "jq -s -c .", "[3,1]\n"),
        (partial, "sed 's/^/got:/'", "got:31"),
        (partial, "{ read -r line; echo got:$line; }", "got:31\n"),
    ] {
        let script = format!("{producer} | {filter}");
        let provider = Provider::default();
        let tree = TreeContext::new(limits, CallBudget::new(2), shell_threads());
        let outcome = shell.run_with_tree(&script, &provider, &tree);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
        assert_eq!(provider.attempts.lock().len(), 2, "{script}");
        assert_eq!(tree.calls().used(), 2, "{script}");
        assert_eq!(
            outcome.output,
            format!("{expected}dekopon-shell: the turn's capability-call budget of 2 is spent"),
            "{script}"
        );
    }
}

#[test]
fn a_pipeline_stage_collecting_a_finished_job_at_its_limit_keeps_the_failure() {
    let limits = Limits {
        max_capability_calls: 1,
        ..Limits::default()
    };
    let outcome = interpreter(limits).run(
        "{ { gh X 2>/dev/null | jq .; echo done; } & upper more; } | cat",
        &Provider::default(),
    );
    assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{outcome:?}");
    assert_eq!(
        outcome.failed_commands.line().as_deref(),
        Some("[failed, script continued: job 1: gh exit 3]"),
        "{outcome:?}"
    );
}

#[test]
fn a_refused_file_read_preserves_finished_job_output_through_the_pipeline() {
    let limits = Limits {
        max_capability_calls: 1,
        ..Limits::default()
    };
    for (producer, expected) in [
        ("upper first > out; { echo done & cat notes.md; }", "done\n"),
        ("{ upper first & cat notes.md; }", "FIRST"),
    ] {
        let provider = Provider::default();
        let script = format!("{producer} | cat | sed 's/^/got:/'");
        let outcome = check_with(&script, limits, &provider);
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{script}");
        assert_eq!(
            outcome.output,
            format!(
                "got:{expected}no background slots here, so this job runs in the foreground\n[1]\ndekopon-shell: the turn's capability-call budget of 1 is spent"
            ),
            "{script}"
        );
        assert_eq!(provider.attempts.lock().len(), 1, "{script}");
    }
}

#[test]
fn a_check_shares_its_turns_steps_with_everything_else_in_the_turn() {
    let limits = Limits {
        max_steps: 5_000,
        ..Limits::default()
    };
    let shell = interpreter(limits);
    let tree = || TreeContext::new(limits, CallBudget::new(9), shell_threads());
    let check = |script: &str, tree: &TreeContext| {
        let outcome = shell.run_probe(script, ProbeRun::Initial(tree), &Provider::default());
        (outcome.output, outcome.exit_code)
    };
    // `loops(150)` takes 1,812 steps and is lent 2,048, and `nested-steps` takes 3,000 of the
    // turn's.
    let loops = |count: u32| format!("i=0; while [ $i -lt {count} ]; do i=$((i+1)); done");
    let turn = tree();
    let (output, exit) = check(&format!("nested-steps; {}", loops(300)), &turn);
    assert_eq!(exit, ExitCode::SYNTAX, "{output}");
    assert_eq!(turn.steps(), limits.max_steps);
    let turn = tree();
    assert_eq!(
        check(&format!("{}; nested-steps", loops(150)), &turn),
        ("3000 taken".to_owned(), ExitCode::SUCCESS)
    );
}

#[test]
fn a_check_that_is_killed_has_spent_its_steps() {
    let limits = Limits {
        timeout: Duration::from_millis(700),
        max_steps: u64::MAX,
        ..Limits::default()
    };
    let tree = TreeContext::new(limits, CallBudget::new(1), shell_threads());
    let outcome = interpreter(limits).run_probe(
        "x=some; while true; do :; done",
        ProbeRun::Initial(&tree),
        &Provider::default(),
    );
    assert_eq!(outcome.exit_code, ExitCode::TIMEOUT);
    assert!(tree.steps() > 1_000, "{}", tree.steps());
}

#[test]
fn two_checks_in_one_trace_never_share_a_pipeline_number() {
    let seen = Spans::default();
    let subscriber = tracing_subscriber::registry().with(
        seen.clone()
            .with_filter(tracing_subscriber::filter::LevelFilter::INFO),
    );
    tracing::subscriber::with_default(subscriber, || {
        check("echo a | cat");
        check("echo b | cat");
    });
    let mut stages = BTreeMap::new();
    for (_, fields) in seen.0.lock().iter() {
        if let Some(pipeline) = fields.get("shell.command.pipeline_id") {
            *stages.entry(pipeline.clone()).or_insert(0) += 1;
        }
    }
    assert_eq!(stages.into_values().collect::<Vec<_>>(), [2, 2]);
}

#[test]
fn a_check_ends_when_its_gateway_dies() {
    const GATEWAY: &str = "TEST_IS_THE_GATEWAY";
    if std::env::var_os(GATEWAY).is_some() {
        let provider = Provider::default();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let script = "jq -n '1, (def f: f; f)' | while read -r one; do progress $one; done";
                check_with(script, Limits::default(), &provider)
            });
            within(|| !provider.notes.lock().is_empty());
            std::io::stderr().write_all(b"jq is running\n").unwrap();
        });
        return;
    }
    let mut gateway = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "a_check_ends_when_its_gateway_dies"])
        .env(GATEWAY, "1")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut said = [0; b"jq is running\n".len()];
    let mut stderr = gateway.stderr.take().unwrap();
    stderr.read_exact(&mut said).unwrap();
    assert_eq!(&said, b"jq is running\n");
    let process = processes(0, gateway.id())[0];
    within(|| processes(1, process) == [process]);
    gateway.kill().unwrap();
    gateway.wait().unwrap();
    within(|| processes(1, process).is_empty());
}

fn processes(column: usize, wanted: u32) -> Vec<u32> {
    let listed = std::process::Command::new("ps")
        .args(["-axo", "ppid=,pgid=,pid=,stat=,comm="])
        .output()
        .unwrap();
    String::from_utf8(listed.stdout)
        .unwrap()
        .lines()
        .filter(|line| !line.contains('Z') && !line.ends_with("ps"))
        .map(|line| {
            line.split_whitespace()
                .take(3)
                .map(|number| number.parse::<u32>().unwrap())
                .collect::<Vec<_>>()
        })
        .filter(|row| row[column] == wanted)
        .map(|row| row[2])
        .collect()
}

fn within(wanted: impl Fn() -> bool) {
    let started = Instant::now();
    while !wanted() {
        assert!(started.elapsed() < Duration::from_secs(20));
        std::thread::sleep(Duration::from_millis(20));
    }
}

// Alone in its own program, so every process it finds belongs to its script.
fn alone(name: &str, test: impl FnOnce()) {
    const ALONE: &str = "TEST_RUNS_ALONE";
    if std::env::var_os(ALONE).is_some() {
        return test();
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name])
        .env(ALONE, "1")
        .output()
        .unwrap();
    dekopon_test_support::assert_child_test_passed(&output);
}

fn stopped(script: &str, meanwhile: impl FnOnce(u32)) -> (ScriptOutcome, Duration) {
    let (stop, signal) = CancelSignal::pair();
    let provider = Provider {
        cancelled: vec![signal],
        endless: Some(EndlessJob),
        ..Provider::default()
    };
    let limits = Limits {
        max_steps: u64::MAX,
        ..Limits::default()
    };
    let shell = interpreter(limits);
    let ended = std::thread::scope(|scope| {
        let running = scope.spawn(|| shell.run(script, &provider));
        within(|| !processes(0, std::process::id()).is_empty());
        std::thread::sleep(Duration::from_millis(300));
        meanwhile(processes(0, std::process::id())[0]);
        let asked = Instant::now();
        stop.cancel();
        (running.join().unwrap(), asked.elapsed())
    });
    assert_eq!(processes(0, std::process::id()), [] as [u32; 0], "{script}");
    ended
}

#[test]
fn a_stop_leaves_no_process_behind() {
    alone("a_stop_leaves_no_process_behind", || {
        for script in [
            "echo said; while true; do :; done",
            "echo 'echo said; while true; do :; done' > loop.sh; bash loop.sh",
            "echo said; own-script 'while true; do :; done'",
            "echo said; own-script \"own-script 'jq -n \\\"def f: f; f\\\"'\"",
        ] {
            let (outcome, _) = stopped(script, |_| {});
            assert_eq!(outcome.exit_code, ExitCode::CANCELLED, "{script}");
            assert!(outcome.output.starts_with("said\n"), "{outcome:?}");
            assert!(
                outcome
                    .output
                    .ends_with("\ndekopon-shell: script cancelled"),
                "{outcome:?}"
            );
        }
    });
}

#[test]
fn a_process_that_ignores_a_stop_is_killed_and_the_gateway_says_the_script_ended() {
    let name = "a_process_that_ignores_a_stop_is_killed_and_the_gateway_says_the_script_ended";
    alone(name, || {
        let (outcome, took) = stopped("echo said; hold", |process| {
            let process = rustix::process::Pid::from_raw(process.try_into().unwrap()).unwrap();
            rustix::process::kill_process(process, rustix::process::Signal::STOP).unwrap();
        });
        assert_eq!(
            outcome.output,
            "said\nprobe.upper: stopped while running; it may have completed\ndekopon-shell: script cancelled"
        );
        assert_eq!(outcome.exit_code, ExitCode::CANCELLED);
        assert!(took >= Duration::from_secs(1), "{took:?}");
    });
}

#[test]
fn a_script_cut_off_while_a_stage_waits_names_the_job() {
    let said = "job 1 (fetch \"$u\"): still running when this script ended; see `jobs --result 1`";
    alone("a_script_cut_off_while_a_stage_waits_names_the_job", || {
        for script in [
            r#"{ fetch "$u" & } | cat; echo never"#,
            r#"{ fetch "$u" & wait; } | cat; echo never"#,
        ] {
            let (outcome, _) = stopped(script, |_| {});
            assert_eq!(
                outcome.output,
                format!("[1]\n{said}\ndekopon-shell: script cancelled"),
                "{script}"
            );
            assert_eq!(outcome.exit_code, ExitCode::CANCELLED, "{script}");
        }
        let (killed, _) = stopped(r#"{ fetch "$u" & } | cat"#, |process| {
            let process = rustix::process::Pid::from_raw(process.try_into().unwrap()).unwrap();
            rustix::process::kill_process(process, rustix::process::Signal::STOP).unwrap();
        });
        assert_eq!(
            killed.output,
            format!("{said}\ndekopon-shell: script cancelled")
        );
        let limits = Limits {
            timeout: Duration::from_secs(1),
            ..Limits::default()
        };
        let provider = Provider {
            endless: Some(EndlessJob),
            ..Provider::default()
        };
        let late = check_with(r#"{ fetch "$u" & } | cat; echo never"#, limits, &provider);
        assert_eq!(
            late.output,
            format!("[1]\n{said}\ndekopon-shell: script exceeded its 1000ms deadline")
        );
        assert_eq!(late.exit_code, ExitCode::TIMEOUT);
    });
}

fn job_of(script: &str) -> (Provider, StartedSeed, TreeContext) {
    started_job(&format!("{script} &"))
}

fn started_job(script: &str) -> (Provider, StartedSeed, TreeContext) {
    let provider = Provider {
        waiting: Some(WaitingJob::default()),
        ..Provider::default()
    };
    let limits = Limits {
        max_steps: u64::MAX,
        ..Limits::default()
    };
    let outcome = interpreter(limits).run(script, &provider);
    assert_eq!(outcome.output, "[1]");
    let tree = TreeContext::new(limits, CallBudget::new(9), shell_threads());
    let waiting = provider.waiting.as_ref().unwrap();
    let job = waiting.0.lock().take().unwrap();
    (provider, job, tree)
}

fn check_last_call(script: &'static str, expected: &str) {
    for (first, exit, used) in [
        ("upper first", ExitCode::SUCCESS, 1),
        ("cat lost.md", ExitCode::UNCERTAIN, 1),
        ("usage", ExitCode::SYNTAX, 0),
        ("cat busy.md", ExitCode::TEMPORARY, 0),
    ] {
        let limits = Limits::default();
        let tree = TreeContext::new(limits, CallBudget::new(1), shell_threads());
        let holder = Provider {
            waiting: Some(WaitingJob::default()),
            start_during_call: Some(script),
            ..Provider::default()
        };
        let outcome = interpreter(limits).run_with_tree(first, &holder, &tree);
        assert_eq!(outcome.exit_code, exit, "{first}: {outcome:?}");
        assert_eq!(tree.calls().used(), used, "{first}");

        let job = holder.waiting.unwrap().0.into_inner().unwrap();
        let provider = Provider::default();
        let outcome = job.run(&provider, &tree);
        let output = outcome.output.render();
        if used == 0 {
            assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{first}: {output}");
            assert_eq!(output, expected);
            assert_eq!(provider.attempts.lock().len(), 1);
        } else {
            assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{first}: {output}");
            assert_eq!(
                output,
                "dekopon-shell: the turn's capability-call budget of 1 is spent"
            );
            assert!(provider.attempts.lock().is_empty());
        }
        assert_eq!(tree.calls().used(), 1, "{first}");
    }
}

#[test]
fn a_jobs_command_can_use_the_last_call_returned_after_it_started() {
    check_last_call("upper second", "SECOND");
}

#[test]
fn a_jobs_file_operand_can_use_the_last_call_returned_after_it_started() {
    check_last_call("cat notes.md", "old");
}

#[test]
fn a_job_and_its_providers_script_are_one_process_killed_if_it_ignores_a_stop() {
    let name = "a_job_and_its_providers_script_are_one_process_killed_if_it_ignores_a_stop";
    alone(name, || {
        let (provider, job, tree) = job_of("{ echo said; own-script 'hold'; }");
        let (stop, signal) = CancelSignal::pair();
        let tree = tree.with_cancel(vec![signal]);
        let (outcome, took) = std::thread::scope(|scope| {
            let running = scope.spawn(|| job.run(&provider, &tree));
            within(|| provider.attempts.lock().len() == 2);
            let [process] = processes(0, std::process::id())[..] else {
                panic!("one process for the job and the script in it");
            };
            let process = rustix::process::Pid::from_raw(process.try_into().unwrap()).unwrap();
            rustix::process::kill_process(process, rustix::process::Signal::STOP).unwrap();
            let asked = Instant::now();
            stop.cancel();
            (running.join().unwrap(), asked.elapsed())
        });
        assert_eq!(processes(0, std::process::id()), [] as [u32; 0]);
        assert_eq!(outcome.exit_code, ExitCode::CANCELLED);
        assert_eq!(
            outcome.output.render(),
            "said\nprobe.upper: completed\ndekopon-shell: script cancelled"
        );
        assert!(took >= Duration::from_secs(1), "{took:?}");
    });
}

#[test]
fn a_job_reports_an_unanswered_command_and_its_status() {
    let (provider, job, tree) = job_of("cat lost.md");
    let outcome = job.run(&provider, &tree);
    assert_eq!(outcome.exit_code.get(), 5);
    assert_eq!(outcome.output.render(), "cat: fs: it may have completed");
}

#[test]
fn an_append_in_a_jobs_own_process_starts_from_the_workspace_files_text() {
    let (provider, job, tree) = job_of("{ echo new >> notes.md; cat notes.md; }");
    let outcome = job.run(&provider, &tree);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(outcome.output.render(), "old\nnew");
}

#[test]
fn a_table_reaches_a_jobs_own_process_with_its_keys_in_order() {
    let (provider, job, tree) = job_of(
        r#"declare -A m=([z]="it's" ["a b"]='' [c]=3); { m[d]=4; echo "${!m[*]}:${m[z]}"; }"#,
    );
    let outcome = job.run(&provider, &tree);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(outcome.output.render(), "z a b c d:it's");
}

#[test]
fn a_job_runs_with_functions_of_the_script_and_of_every_file_it_sourced() {
    let files = r#"echo 'other() { echo wrong; }; lib() { echo "lib $1"; }' > lib.sh; echo 'more() { lib more; }' > more.sh; "#;
    for (script, expected) in [
        (
            "source lib.sh; . more.sh; own() { more; lib own; }; own",
            "lib more\nlib own",
        ),
        ("source lib.sh; echo typed", "typed"),
    ] {
        let (provider, job, tree) = job_of(&format!("{files}{script}"));
        let outcome = job.run(&provider, &tree);
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{script}");
        assert_eq!(outcome.output.render(), expected, "{script}");
    }
}

#[test]
fn a_job_started_in_a_saved_file_or_its_function_is_the_files_own_statement() {
    for script in [
        r#"echo 'f() { echo no; }; { f; } & wait' > no.sh; echo 'said() { echo "$0 $1"; }; said "$1" &' > job.sh; bash job.sh hi"#,
        r#"echo 'start() { echo "job.sh $1" & }' > lib.sh; echo unused; source lib.sh; start hi"#,
    ] {
        let provider = Provider {
            waiting: Some(WaitingJob::default()),
            ..Provider::default()
        };
        let limits = Limits::default();
        let outcome = interpreter(limits).run(script, &provider);
        assert_eq!(outcome.output.trim_start_matches("unused\n"), "[1]");
        let job = provider.waiting.as_ref().unwrap().0.lock().take().unwrap();
        let tree = TreeContext::new(limits, CallBudget::new(9), shell_threads());
        let outcome = job.run(&provider, &tree);
        assert_eq!(outcome.output.render(), "job.sh hi", "{script}");
    }
}

const BUSY_APPEND: &str =
    "`>> busy.md` did not run: out of memory; a name that isn't in the workspace starts empty";

#[test]
fn a_refused_append_stops_the_stage_even_when_a_later_redirect_copies_stdout() {
    for stage in [
        "upper sent 2>>busy.md | cat",
        "upper sent 2>>busy.md |& cat",
        "upper sent 2>>busy.md 2>&1 | cat",
        "{ upper sent; } 2>>busy.md |& cat",
        "upper sent 2>>busy.md >>notes.md | cat",
        "upper sent 2>>busy.md >$(upper later) | cat",
    ] {
        let provider = Provider::default();
        let script = format!(r#"{stage}; echo "${{PIPESTATUS[*]}}""#);
        let outcome = interpreter(Limits::default()).run(&script, &provider);
        assert_eq!(outcome.output, format!("{BUSY_APPEND}\n75 0"), "{stage}");
        assert_eq!(*provider.attempts.lock(), ["fs"], "{stage}");
    }
}

#[test]
fn a_job_opens_an_overridden_append_only_when_it_runs() {
    let (provider, job, tree) = started_job("{ upper sent 2>>notes.md >/dev/null 2>&1 & } | cat");
    assert!(provider.attempts.lock().is_empty());
    let outcome = job.run(&provider, &tree);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(outcome.output.render(), "");
    assert_eq!(*provider.attempts.lock(), ["fs", "upper"]);
}

#[test]
fn a_later_redirect_keeps_the_appended_file_and_expands_each_name_once() {
    for (script, expected, attempts) in [
        (
            "echo new 2>>notes.md >$(upper log) 2>&1; cat LOG; cat notes.md",
            "new\nold",
            &["fs", "upper"][..],
        ),
        (
            "echo new >>notes.md 2>&1; cat notes.md",
            "old\nnew",
            &["fs"],
        ),
        (
            "echo new >>notes.md 2>$(echo inner >>notes.md; echo err); cat notes.md",
            "old\ninner\nnew",
            &["fs"],
        ),
        (
            "echo new >>notes.md 2>/dev/stdout; cat notes.md",
            "old\nnew",
            &["fs"],
        ),
        ("echo new >busy.md >>busy.md; cat busy.md", "new", &[]),
        (
            "echo new >>notes.md >notes.md; cat notes.md",
            "new",
            &["fs"],
        ),
    ] {
        let provider = Provider::default();
        let outcome = interpreter(Limits::default()).run(script, &provider);
        assert_eq!(outcome.output, expected, "{script}");
        assert_eq!(*provider.attempts.lock(), attempts, "{script}");
    }
}

#[test]
fn a_refused_redirect_keeps_the_filename_helpers_log() {
    let empty = "dekopon-shell: empty redirection name, supply a nonempty file or buffer name";
    for command in [
        "upper sent",
        "{ upper sent; }",
        "echo competing >log | upper sent",
    ] {
        for (redirects, diagnostic, status, attempts) in [
            (r#">"$(pick)""#, empty, 1, &[][..]),
            (r#">"$(pick)" 2>/dev/null"#, empty, 1, &[]),
            (
                r#">out 2>>"$(pick; echo busy.md)""#,
                BUSY_APPEND,
                75,
                &["fs"],
            ),
            (
                r#">"$(pick; echo log)" >log 2>>busy.md"#,
                BUSY_APPEND,
                75,
                &["fs"],
            ),
            (
                r#">>log 2>>"$(pick; echo busy.md)""#,
                BUSY_APPEND,
                75,
                &["fs"],
            ),
        ] {
            let provider = Provider::default();
            let script = format!(
                "echo previous >out; echo start >log; pick() {{ echo missing >>log; }}; \
                 {command} {redirects}; echo $?; cat log; cat out"
            );
            let outcome = interpreter(Limits::default()).run(&script, &provider);
            assert_eq!(
                outcome.output,
                format!("{diagnostic}\n{status}\nstart\nmissing\nprevious"),
                "{script}"
            );
            assert_eq!(*provider.attempts.lock(), attempts, "{script}");
        }
    }
}

#[test]
fn a_refused_redirect_restores_the_buffer_and_its_pipeline_write_priority() {
    for (producer, expected) in [("", "old"), ("echo winner >log | ", "winner")] {
        let provider = Provider::default();
        let script = format!(
            r#"echo old >log; {producer}upper sent 2>log >>"$(echo inner >>log; echo busy.md)"; echo $?; cat log"#
        );
        let outcome = interpreter(Limits::default()).run(&script, &provider);
        assert_eq!(
            outcome.output,
            format!("{BUSY_APPEND}\n75\n{expected}"),
            "{script}"
        );
        assert_eq!(*provider.attempts.lock(), ["fs"], "{script}");
    }
}

#[test]
fn an_append_in_a_scripts_own_process_stops_when_its_read_never_ran() {
    let outcome = interpreter(Limits::default()).run(
        "echo new >> busy.md; echo $?; cat busy.md",
        &Provider::default(),
    );
    assert_eq!(
        outcome.output,
        format!("{BUSY_APPEND}\n75\ncat: out of memory")
    );
    assert_eq!(outcome.capability_calls, 0, "{outcome:?}");
}

#[test]
fn the_model_sees_both_streams_in_order_but_a_providers_pipe_reads_only_child_stdout() {
    let script = "echo first; echo warning >&2; echo last";
    let shell = interpreter(Limits::default());
    let model = shell.run(script, &Provider::default());
    assert_eq!(model.output, "first\nwarning\nlast");

    let (provider, job, tree) = job_of(&format!("own-script '{script}' | cat"));
    let outcome = job.run(&provider, &tree);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(outcome.output.render(), "first\nlast");
}

#[test]
fn a_providers_own_script_gives_back_what_it_printed_and_counts_what_it_dropped() {
    let provider = Provider::default();
    let limits = Limits {
        max_steps: u64::MAX,
        ..Limits::default()
    };
    let script = r#"own-script 'awk "BEGIN { for (i = 0; i < 9216; i++) printf \"%01023d\n\", i }"' | wc -c"#;
    let outcome = interpreter(limits).run(script, &provider);
    assert_eq!(outcome.output, (8 << 20).to_string(), "{outcome:?}");
    assert_eq!(*provider.dropped.lock(), [1 << 20]);
}

#[test]
fn a_providers_own_script_that_ends_never_takes_its_callers_process_with_it() {
    let script = "i=0; while [ $i -lt 500 ]; do own-script 'echo a'; i=$((i+1)); done | wc -l";
    let limits = Limits {
        max_capability_calls: 500,
        ..Limits::default()
    };
    let outcome = interpreter(limits).run(script, &Provider::default());
    assert_eq!(outcome.output, "500", "{outcome:?}");
}

#[test]
fn a_script_that_ends_as_it_is_killed_says_so_once() {
    let limits = Limits {
        timeout: Duration::from_millis(700),
        ..Limits::default()
    };
    // The process is killed a second after the time limit.
    let outcomes = std::thread::scope(|scope| {
        let runs = [980, 990, 993, 996, 998, 1000, 1001, 1002, 1003, 1005].map(|more| {
            scope.spawn(move || check_with(&format!("late {more}"), limits, &Provider::default()))
        });
        runs.map(|run| run.join().unwrap())
    });
    for outcome in outcomes {
        assert_eq!(
            outcome.output,
            "probe.upper: completed\ndekopon-shell: script exceeded its 700ms deadline"
        );
        assert_eq!(outcome.exit_code, ExitCode::TIMEOUT);
    }
}

#[test]
fn xargs_continues_after_provider_failures_and_preserves_their_diagnostics() {
    for (script, output) in [
        ("echo 127 ok | xargs gh", "error\nwarning"),
        (
            "echo denied ok | xargs gh",
            "probe.upper: denied: policy\nwarning",
        ),
        ("echo busy.md notes.md | xargs fs", "old\nout of memory"),
    ] {
        let provider = Provider::default();
        let outcome = check_with(script, Limits::default(), &provider);
        assert_eq!(outcome.exit_code.get(), 123, "{script}: {outcome:?}");
        assert_eq!(outcome.output, output, "{script}");
        assert_eq!(provider.attempts.lock().len(), 2, "{script}");
    }
}

#[test]
fn xargs_stopping_on_255_is_a_failure_in_the_command_group_and_script() {
    let (outcome, spans) = traced(|| check("echo 255 ok | { xargs gh; }"));
    assert_eq!(outcome.exit_code, ExitCode::XargsStopped);
    assert_eq!(outcome.output, "error");
    assert_eq!(outcome.capability_calls, 1);
    for name in [
        "shell.command:xargs",
        "shell.command:{ ...; }",
        "shell.script:",
    ] {
        let (_, fields) = spans
            .iter()
            .find(|(path, _)| path.last().is_some_and(|last| last == name))
            .unwrap_or_else(|| panic!("no {name} in {spans:?}"));
        assert_eq!(fields["outcome"], "exited_nonzero", "{name}");
    }
}

#[test]
fn only_noisy_provider_failures_neither_tested_nor_returned_are_named() {
    let gh = Some("[failed, script continued: gh exit 3]");
    for (script, exit, output, line) in [
        ("gh X | jq .", 0, "error", gh),
        ("gh X; echo done", 0, "error\ndone", gh),
        ("gh X 2>/dev/null | head", 0, "", gh),
        ("gh X 2>err; cat err", 0, "error", gh),
        ("gh X; s=$?; echo $s", 0, "error\n3", gh),
        (r#"x=$(gh X); echo "$x""#, 0, "error\n", gh),
        (r#"echo "<$(gh X 2>&1)>""#, 0, "<error>", gh),
        ("true && gh X; echo done", 0, "error\ndone", gh),
        ("f() { gh X; echo; }; f || true", 0, "error\n", gh),
        ("gh X | jq . || true", 0, "error", gh),
        ("gh X || true", 0, "error", None),
        ("gh X && echo ok", 3, "error", None),
        ("gh X && echo ok; true", 0, "error", None),
        ("if gh X; then :; fi", 0, "error", None),
        ("while ! gh X; do break; done", 0, "error", None),
        ("while gh X; do break; done", 0, "error", None),
        ("until gh X; do break; done", 0, "error", None),
        ("! gh X", 0, "error", None),
        ("x=$(gh X) || echo none", 0, "error\nnone", None),
        ("f() { gh X; }; f || true", 0, "error", None),
        ("gh X", 3, "error", None),
        ("gh X; exit", 3, "error", None),
        ("gh X; exit 3", 3, "error", gh),
        ("f() { gh X; return; }; f || true", 0, "error", None),
        ("gh X; true && exit", 0, "error", gh),
        ("i=0; while ((i++ < 1)); do gh X; done", 3, "error", None),
        (
            "set -e; gh X; echo",
            3,
            "error\ndekopon-shell: command failed with status 3 and `set -e` is on",
            None,
        ),
        ("set -o pipefail; gh X | jq .", 3, "error", None),
        ("rg nomatch notes.md; echo", 0, "", None),
        ("gh pipe | head -n 1", 0, "first\nclosed", None),
        ("gh ok; true", 0, "warning", None),
        ("gone 2>/dev/null; grep 2>/dev/null; true", 0, "", None),
        (
            "gh denied; true",
            0,
            "probe.upper: denied: policy",
            Some("[failed, script continued: gh exit 126]"),
        ),
        (
            "gh failed; true",
            0,
            "probe.upper: failed: trap",
            Some("[failed, script continued: gh exit 1]"),
        ),
        ("gh X; gh X", 3, "error\nerror", gh),
        ("gh X; gh X || true", 0, "error\nerror", gh),
        ("x=$(gh X; git X) || true", 0, "error\nerror", gh),
        ("if gh X | cat; then :; fi", 0, "error", gh),
        ("! gh X | cat", 1, "error", gh),
        ("gh X; false", 1, "error", gh),
        ("gh X | git X || true", 0, "error\nerror", gh),
        (
            "set -o pipefail; gh X | git X | true || true",
            0,
            "error\nerror",
            gh,
        ),
        (
            r#"gh X | cat; echo "$? ${PIPESTATUS[*]}""#,
            0,
            "error\n0 3 0",
            gh,
        ),
        ("echo 'gh X; true' >file; bash file || true", 0, "error", gh),
        ("echo 'gh X' >file; source file || true", 0, "error", None),
        ("echo X | xargs gh || true", 0, "error", None),
        ("echo X | xargs gh; true", 0, "error", gh),
        (
            "echo X 4 ok | xargs gh || true",
            0,
            "error\nerror\nwarning",
            gh,
        ),
        ("own-script 'gh X; true'", 0, "", None),
    ] {
        let outcome = interpreter(Limits::default()).run(script, &Provider::default());
        assert_eq!(
            outcome.exit_code.get(),
            exit,
            "{script}: {}",
            outcome.output
        );
        assert_eq!(outcome.output, output, "{script}");
        assert_eq!(outcome.failed_commands.line().as_deref(), line, "{script}");
    }
}

#[test]
fn a_providers_checked_commands_count_without_warning_the_caller() {
    let outcome = interpreter(Limits::default()).run(
        "own-script 'gh X || true; rg nomatch || true'",
        &Provider::default(),
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(outcome.output, "");
    assert_eq!(outcome.failed_commands.line(), None);
    let commands = outcome.failed_commands.commands;
    assert_eq!(commands.failed, 1);
    assert_eq!(commands.exited_nonzero, 1);
    assert_eq!(commands.first.len(), 1);
    assert_eq!(commands.first[0].command, "gh X");
    assert_eq!(commands.first[0].reason, "exit 3: error");
}

#[test]
fn nested_failures_are_sampled_when_commands_end_even_while_the_child_still_runs() {
    let (spans, _guard) = ExportedSpans::install();
    let outcome = interpreter(Limits::default()).run(
        r#"gh 2 || true;
           own-script 'own-script "gh X || true; progress child; wait-note root";
                       gh 130 || true; gh pipe >/dev/null || true' |
             { wait-note child; git 4 || true; progress root; };
           gh 5 || true"#,
        &Provider::default(),
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    let commands = outcome.failed_commands.commands;
    assert_eq!(commands.failed, 4, "{commands:?}");
    assert_eq!(commands.exited_nonzero, 0);
    assert_eq!(commands.first.len(), 3);
    let expected = [("gh", "2", 2), ("gh", "X", 3), ("git", "4", 4)];
    for (failure, (word, arg, status)) in commands.first.iter().zip(expected) {
        let arguments = serde_json::json!([arg]).to_string();
        let reason = format!("exit {status}: error");
        let span = spans
            .find(
                "shell.command",
                &[
                    ("shell.command.name", word),
                    ("shell.command.arguments", &arguments),
                    ("shell.command.error", &reason),
                ],
            )
            .unwrap();
        assert_eq!(failure.command, format!("{word} {arg}"));
        assert_eq!(failure.reason, reason);
        assert_eq!(
            failure.span_id,
            Some(span.span_context.span_id().to_bytes())
        );
    }
}

#[test]
fn a_check_reads_only_the_previous_scripts_output() {
    let first = check("gh X 2>/dev/null; echo ready");
    assert_eq!(first.output, "ready");
    assert_eq!(
        first.failed_commands.line().as_deref(),
        Some("[failed, script continued: gh exit 3]")
    );
    let next = interpreter(Limits::default()).run_probe(
        "echo \"$PREV\"",
        ProbeRun::Tick(&first.output),
        &Provider::default(),
    );
    assert_eq!(next.output, "ready");
    assert_eq!(next.exit_code, ExitCode::SUCCESS);
}

#[test]
fn failures_count_repeats_and_list_eight_distinct_exits_in_completion_order() {
    for (script, expected) in [
        (
            "gh X; gh X; gh X; gh X; git 1; true",
            "gh exit 3 ×4, git exit 1",
        ),
        (
            "for s in 1 2 3 4 5 6 7 8 9 10 1; do gh $s; done; true",
            "gh exit 1 ×2, gh exit 2, gh exit 3, gh exit 4, gh exit 5, gh exit 6, gh exit 7, gh exit 8, and 2 more",
        ),
        (
            "{ gh X; echo go; } | { read x; git 1; }; true",
            "gh exit 3, git exit 1",
        ),
        (
            r#"{ awk 'BEGIN { for (i=0;i<100;i++) printf "%01023d\n",i }'; gh X; } | { true | git 1; cat >/dev/null; }"#,
            "git exit 1, gh exit 3",
        ),
    ] {
        let outcome = interpreter(Limits::default()).run(script, &Provider::default());
        assert_eq!(
            outcome.failed_commands.line(),
            Some(format!("[failed, script continued: {expected}]")),
            "{script}: {}",
            outcome.output
        );
    }
}

#[test]
fn a_helpers_eight_entries_count_repeats_across_scripts_and_jobs_before_truncation() {
    let mut counts = dekopon_shell::CommandCounts::default();
    for script in [
        "gh 9",
        "{ for s in 1 2 3 4 5 6 7 8 9 10 1; do gh $s; done; true; } & wait 1; jobs --result 1",
        "{ gh X | jq . & wait; } & wait",
    ] {
        let mut result = interpreter(Limits::default()).run(script, &Provider::default());
        counts.collect(&mut result.failed_commands);
    }
    assert_eq!(
        counts.summary().as_deref(),
        Some(
            "gh exit 9 ×2, gh exit 1 ×2, gh exit 2, gh exit 3, gh exit 4, gh exit 5, gh exit 6, gh exit 7, and 2 more"
        )
    );
}

#[test]
fn a_started_job_reports_its_own_failures_without_importing_foreground_jobs() {
    let (_, job, tree) = job_of("{ git 4 & wait; gh 3; true; }");
    let mut outcome = job.run(&Provider::default(), &tree);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    assert_eq!(tree.calls().used(), 2);
    let mut counts = dekopon_shell::CommandCounts::default();
    counts.collect(&mut outcome.failed_commands);
    assert_eq!(counts.summary().as_deref(), Some("gh exit 3"));
}

#[test]
fn wait_names_only_the_job_exits_the_script_did_not_test_or_return() {
    for (script, exit, failures) in [
        ("gh X & wait $!", 3, None),
        ("gh X & wait $! || echo failed", 0, None),
        ("gh X & wait 1 1", 3, None),
        ("gh X & wait 1; wait 1 || true", 0, None),
        ("gh X & git 4 & wait 1 2", 4, Some("job 1 exit 3")),
        ("gh X & git 4 & wait", 0, Some("job 1 exit 3, job 2 exit 4")),
        ("false & wait && echo done", 0, Some("job 1 exit 1")),
        (
            "gh X & git 4 & wait; echo",
            0,
            Some("job 1 exit 3, job 2 exit 4"),
        ),
        ("gh X & git 4 & wait 2 1 || true", 0, Some("job 2 exit 4")),
        ("gh X & wait 1 4 || true", 0, Some("job 1 exit 3")),
        ("gh X & wait 1 | cat", 0, Some("job 1 exit 3")),
        (
            "set -o pipefail; { gh X & git 4; } | cat",
            4,
            Some("job 1 exit 3"),
        ),
        ("gh X & x=$(wait $!) || true", 0, None),
        (
            "{ gh X; exit 4; } & wait || true",
            0,
            Some("job 1: gh exit 3, job 1 exit 4"),
        ),
        (
            "{ gh X; exit 4; } & wait; true",
            0,
            Some("job 1: gh exit 3, job 1 exit 4"),
        ),
        ("{ gh X | jq . & wait; } & wait", 0, None),
    ] {
        let outcome = interpreter(Limits::default()).run(script, &Provider::default());
        assert_eq!(outcome.exit_code.get(), exit, "{script}: {outcome:?}");
        assert_eq!(
            outcome.failed_commands.line(),
            failures.map(|items| format!("[failed, script continued: {items}]")),
            "{script}: {outcome:?}"
        );
    }
}

#[test]
fn a_jobs_failures_stay_out_of_wait_output_substitutions_and_result_pipes() {
    let line = "[failed, script continued: job 1: gh exit 3]";
    let start = "no background slots here, so this job runs in the foreground";
    for (script, output) in [
        (
            "gh X | jq . & echo ok & wait",
            format!("{start}\n[1]\n{start}\n[2]\nerror\nok"),
        ),
        (
            r#"gh X | jq . & x=$(wait $!); echo "<$x>""#,
            format!("{start}\n[1]\nerror\n<>"),
        ),
        (
            "gh X | jq . & wait; jobs --result 1 | jq -r .output",
            format!("{start}\n[1]\nerror\nerror"),
        ),
    ] {
        let outcome = interpreter(Limits::default()).run(script, &Provider::default());
        assert_eq!(outcome.output, output, "{script}");
        assert_eq!(
            outcome.failed_commands.line().as_deref(),
            Some(line),
            "{script}"
        );
    }
    let outcome = interpreter(Limits::default())
        .run("gh X | jq . & jobs --result 1 | cat", &Provider::default());
    let json: serde_json::Value =
        serde_json::from_str(outcome.output.lines().last().unwrap()).unwrap();
    assert_eq!(json["output"], "error");
    assert!(!outcome.output.contains("failed_commands"));
    assert!(!outcome.output.contains(line));
    assert_eq!(outcome.failed_commands.line().as_deref(), Some(line));
}
