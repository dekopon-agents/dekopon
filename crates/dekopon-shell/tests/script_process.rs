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

use dekopon_process::{CallBudget, CancelSignal, ExitCode, Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityDescription, CapabilityInvoker, CommandProposal, Interpreter,
    ProbeRun, RunCall, RunResult, ScriptOutcome, Streams,
};
use dekopon_test_support::shell_threads;
use parking_lot::Mutex;
use tracing::{field::Visit, span};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt as _},
    registry::LookupSpan,
};

#[derive(Default)]
struct Provider {
    cancelled: Vec<CancelSignal>,
    notes: Mutex<Vec<(String, Option<Duration>)>>,
    sizes: Mutex<Vec<usize>>,
}

impl CapabilityInvoker for Provider {
    fn cancel_signals(&self) -> Vec<CancelSignal> {
        self.cancelled.clone()
    }

    fn granted(&self) -> Vec<String> {
        ["probe.upper", "fs.read"].map(str::to_owned).into()
    }

    fn command_words(&self) -> Vec<String> {
        ["upper", "hold", "huge", "fs", "nested-call", "nested-steps"]
            .map(str::to_owned)
            .into()
    }

    fn command_word_help(&self) -> BTreeMap<String, String> {
        BTreeMap::from([("upper".to_owned(), "upper: print in capitals\n".to_owned())])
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
        self.sizes
            .lock()
            .push(call.argv.iter().map(|arg| arg.to_string().len()).sum());
        let _effect = tracing::info_span!("provider.effect", word = call.word).entered();
        let result = match call.word.as_str() {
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
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-shell-jq-worker").into());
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
        if fields.contains_key("shell.command.duration_ns") {
            fields.insert("shell.command.duration_ns".to_owned(), "some".to_owned());
        }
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
fn a_check_in_its_own_process_leaves_the_trace_it_left_in_the_gateway() {
    let script = "f() { upper called; }; echo hello | upper | head -1; f; nosuch; \
                  { echo a; false; } | cat; printf 'x%s' 1";
    let limits = Limits::default();
    let provider = Provider::default();
    let shell = interpreter(limits);
    let tree = || TreeContext::new(limits, CallBudget::new(32), shell_threads());
    let (here, expected) = traced(|| shell.run_with_tree(script, &provider, &tree()));
    let (there, actual) = traced(|| shell.run_probe(script, ProbeRun::Initial(&tree()), &provider));

    assert_eq!(
        (
            there.output,
            there.exit_code,
            there.capability_calls,
            there.steps
        ),
        (
            here.output,
            here.exit_code,
            here.capability_calls,
            here.steps
        )
    );
    assert_eq!(actual, expected);
    let effects: Vec<_> = actual
        .iter()
        .map(|(path, _)| path.join(" > "))
        .filter(|path| path.ends_with("provider.effect:"))
        .collect();
    assert_eq!(
        effects,
        [
            "check: > shell.script: > shell.command:f > shell.command:upper > provider.effect:",
            "check: > shell.script: > shell.command:nosuch > provider.effect:",
            "check: > shell.script: > shell.command:upper > provider.effect:",
        ]
    );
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
            assert_eq!(fields["outcome"], "timed-out", "{script}: {name}");
        }
    }
    let listed = std::process::Command::new("ps")
        .args(["-axo", "pid=,ppid=,command="])
        .output()
        .unwrap();
    let listed = String::from_utf8(listed.stdout).unwrap();
    let worker = env!("CARGO_BIN_EXE_dekopon-shell-jq-worker");
    let test = std::env::current_exe().unwrap();
    let programs = [worker, test.to_str().unwrap()];
    let living: Vec<_> = listed
        .lines()
        .filter(|line| programs.iter().any(|program| line.contains(program)))
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    let orphans: Vec<_> = listed
        .lines()
        .filter(|line| line.contains(worker))
        .filter(|line| {
            let parent = line.split_whitespace().nth(1);
            !living.contains(&parent.unwrap())
        })
        .collect();
    assert!(orphans.is_empty(), "{orphans:?}");
}

#[test]
fn a_stop_ends_the_check_and_names_the_command_it_cut_off() {
    let (stop, signal) = CancelSignal::pair();
    let provider = Provider {
        cancelled: vec![signal],
        ..Provider::default()
    };
    let outcome = std::thread::scope(|scope| {
        let check = scope.spawn(|| check_with("echo said; hold", Limits::default(), &provider));
        while provider.sizes.lock().is_empty() {
            std::thread::sleep(Duration::from_millis(5));
        }
        stop.cancel();
        check.join().unwrap()
    });
    assert_eq!(outcome.exit_code, ExitCode::CANCELLED);
    assert_eq!(
        outcome.output,
        "said\nprobe.upper: denied: stopped while running; it may have completed\ndekopon-shell: script cancelled"
    );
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
    assert_eq!(outcome.exit_code, ExitCode::DENIED);
    assert!(
        outcome.output.contains("it ran, but its answer is over"),
        "{outcome:?}"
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
fn a_check_still_reads_prev_help_capabilities_and_sends_notes() {
    let provider = Provider::default();
    let outcome = check_with(
        "echo $PREV; upper --help; cap --describe probe.upper | grep -c capitals; progress working --eta 5",
        Limits::default(),
        &provider,
    );
    assert_eq!(outcome.output, "before\nupper: print in capitals\n1");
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
fn a_command_the_gateway_cannot_start_stops_the_check_before_a_later_stage_answers() {
    let limits = Limits::default();
    let shell = interpreter(limits);

    // A provider's command in a pipe, and a file a builtin reads through one.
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
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{outcome:?}");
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
fn a_check_shares_its_turns_memory_and_steps_with_everything_else_in_the_turn() {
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
    let holds_12_mib = "x=aaaaaaaaaaaa; for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; \
                        do x=\"$x$x\"; done; echo ${#x}";
    let alone = tree();
    assert_eq!(
        check(holds_12_mib, &alone),
        ("12582912".to_owned(), ExitCode::SUCCESS)
    );
    assert_eq!(alone.value_bytes(), 0);
    let shared = tree();
    let held = shared.retain(24 << 20).unwrap();
    let (output, exit) = check(holds_12_mib, &shared);
    assert_eq!(exit, ExitCode::SYNTAX, "{output}");
    assert!(
        output.contains(&limits.max_value_bytes.to_string()),
        "{output}"
    );
    assert_eq!(shared.value_bytes(), held.bytes());

    // `loops(150)` takes 1,812 steps, and is lent 2,048.
    // `nested-steps` takes 3,000 of the turn's steps, as a script a provider starts does.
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
fn a_check_that_is_killed_has_spent_its_steps_and_holds_no_memory() {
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
    assert_eq!(tree.value_bytes(), 0);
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
fn a_check_ends_with_everything_it_started_when_its_gateway_dies() {
    const GATEWAY: &str = "TEST_IS_THE_GATEWAY";
    if std::env::var_os(GATEWAY).is_some() {
        check("jq -n 'def f: f; f' | hold");
        return;
    }
    let mut gateway = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "a_check_ends_with_everything_it_started_when_its_gateway_dies",
        ])
        .env(GATEWAY, "1")
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let listed = |column: usize, wanted: u32| {
        let listed = std::process::Command::new("ps")
            .args(["-axo", "ppid=,pgid=,pid=,stat="])
            .output()
            .unwrap();
        String::from_utf8(listed.stdout)
            .unwrap()
            .lines()
            // An ended process stays listed until its new parent collects it.
            .filter(|line| !line.contains('Z'))
            .map(|line| {
                line.split_whitespace()
                    .take(3)
                    .map(|number| number.parse::<u32>().unwrap())
                    .collect::<Vec<_>>()
            })
            .filter(|row| row[column] == wanted)
            .map(|row| row[2])
            .collect::<Vec<_>>()
    };
    let within = |wanted: &dyn Fn() -> bool| {
        let started = Instant::now();
        while !wanted() {
            assert!(started.elapsed() < Duration::from_secs(20));
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    within(&|| !listed(0, gateway.id()).is_empty());
    let process = listed(0, gateway.id())[0];
    within(&|| listed(1, process).len() == 2);
    gateway.kill().unwrap();
    gateway.wait().unwrap();
    within(&|| listed(1, process).is_empty());
}
