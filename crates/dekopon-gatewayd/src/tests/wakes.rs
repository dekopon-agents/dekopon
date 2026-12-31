async fn host_stub_broker(
    directory: &Path,
    responses: Vec<ResponseEnvelope>,
) -> (ResolvedBroker, mpsc::UnboundedReceiver<RequestEnvelope>) {
    stub_with_host_actions(
        directory,
        responses
            .into_iter()
            .map(|response| (response, vec![]))
            .collect(),
        FIXTURE_WAKE_ACTIONS,
    )
    .await
}

use std::time::SystemTime;

use dekopon_agent::{
    IdSequence,
    wake::{CancelledWake, ListedWake, WakeId, WakeRefusal},
};
use dekopon_broker_protocol::Trigger;
use dekopon_process::ExitCode;
use dekopon_shell::ScriptOutcome;
use dekopon_test_support::{GREEDY_OUTPUT, GREEDY_SCRIPTS};

use super::*;
use crate::{
    config::WakeBounds,
    wake::{Anchor, Baseline, Probe, Resolved, Verdict, WakeStore, run_tick, store::Schedule},
};

pub(super) struct NoProviders;

impl dekopon_shell::CapabilityInvoker for NoProviders {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn invoke(
        &self,
        _: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> dekopon_shell::CapabilityCallResult {
        dekopon_shell::secret_use_unsupported()
    }
}

pub(super) fn wake_store(directory: &Path) -> Arc<WakeStore> {
    wake_store_with_horizon(directory, Duration::from_secs(3600))
}

pub(super) fn wake_store_with_horizon(directory: &Path, horizon: Duration) -> Arc<WakeStore> {
    restored_wakes(directory, wake_bounds(horizon))
}

fn wake_bounds(horizon: Duration) -> WakeBounds {
    dekopon_test_support::supply_worker();
    WakeBounds {
        max_subscriptions_per_agent: 64,
        subscription_expiry: Duration::from_secs(14 * 24 * 60 * 60),
        min_interval: Duration::from_secs(1),
        watch_probe_max_runtime: Duration::from_secs(1),
        max_horizon: horizon,
    }
}

pub(super) fn restored_wakes(directory: &Path, bounds: WakeBounds) -> Arc<WakeStore> {
    let acquired = crate::store::DurableStore::acquire(&crate::store::DurableSettings {
        path: directory.join("wakes").join("state.sqlite"),
        sync: crate::store::SyncMode::Normal,
    })
    .expect("the store opens");
    let rows = acquired
        .store
        .restore(SystemTime::now())
        .expect("the store restores");
    let (store, replay) = WakeStore::restored(
        Some(&acquired.store),
        rows.wakes.into_iter().map(|(_, row)| row).collect(),
        None,
        rows.interrupted_jobs,
        bounds,
    );
    drop(replay);
    store
}

pub(super) fn delivered(end: crate::wake::TickEnd) -> Option<crate::wake::Delivery> {
    match end.result {
        crate::wake::TickResult::Fired(delivery) => Some(*delivery),
        crate::wake::TickResult::Rearmed
        | crate::wake::TickResult::Skipped
        | crate::wake::TickResult::Gone
        | crate::wake::TickResult::Panicked => None,
    }
}

pub(super) fn stored_wakes(store: &WakeStore) -> Vec<Value> {
    let durable = store.durable_for_test().expect("durable");
    durable
        .records_for_test()
        .iter()
        .filter_map(|key| durable.snapshot_for_test(key))
        .flat_map(|snapshot| snapshot.wakes)
        .map(|row| serde_json::to_value(row).expect("encodes"))
        .collect()
}

pub(super) fn slack_message(text: &str) -> InboundMessage {
    let mut message = message(text);
    message.transport_kind = dekopon_broker_protocol::ChatTransportKind::Slack;
    message.reply = ReplyTarget::Slack {
        channel: "d0123abc".to_owned(),
        thread_ts: None,
    };
    message
}

pub(super) fn anchor() -> Anchor {
    Anchor::from_inbound(&slack_message("anchor"), &journal_route()).expect("anchorable")
}

fn wake_route() -> crate::routes::BoundRoute {
    route(model_config())
}

fn runner_with_wakes(
    broker: ResolvedBroker,
    models: Arc<ModelScript>,
    store: &Arc<WakeStore>,
) -> Arc<SessionRunner> {
    let mut runner = Arc::into_inner(runner(broker, models, 4)).expect("sole owner");
    runner.wakes = Some(Arc::clone(store));
    Arc::new(runner)
}

pub(super) fn probe_tree() -> dekopon_process::TreeContext {
    dekopon_test_support::supply_worker();
    let limits = dekopon_process::Limits::default();
    dekopon_process::TreeContext::new(
        limits,
        dekopon_process::CallBudget::new(limits.max_capability_calls),
        dekopon_test_support::shell_threads(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_request_holds_the_wake_and_ask_pages_only_where_they_are_granted() {
    let page = |word: &str| {
        let shell = dekopon_shell::Interpreter::new(
            dekopon_process::Limits::default(),
            dekopon_test_support::shell_threads(),
        );
        let help =
            tokio::task::block_in_place(|| shell.run(&format!("{word} --help"), &NoProviders));
        format!("--help for `{word}`:\n{}", help.output)
    };
    let pages = [page("wake"), page("ask")];
    for advice in [
        "The gateway's time is UTC. If you don't know the person's zone, ask once, and name the zone when you confirm.",
        "Leave clocks and ages out of what the script prints.",
        "wake on https://github.com/owner/repo/tree/main 'Tell me here when the build on main breaks.'",
        "wake on https://github.com/owner/repo/discussions/42 'Tell me when an answer is chosen.'",
        "/discussions/42 wakes on a chosen answer and ends on close.",
        "With --comments, each registered writer's new comment",
        "Use --asked with wake every or wake on only when this person asked for it in this conversation",
        r#""Tell me when this is done" is a request. Use --asked."#,
        r#""I keep forgetting to stretch" is a hint. Leave --asked off so the gateway uses their choice or asks with buttons, ending this turn."#,
        "After Never or Not for 30 days, even --asked needs a button press.",
    ] {
        assert!(pages[0].contains(advice), "{}", pages[0]);
    }
    for (granted, expected) in [
        (&["cli-probe.upper"][..], [false, false]),
        (&["gateway-actions.ask"], [false, true]),
        (&["gateway-actions.list-wakes"], [true, false]),
        (
            &["gateway-actions.schedule-wake", "gateway-actions.ask"],
            [true, true],
        ),
    ] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(1, granted)).await;
        let models = ModelScript::new([answer("Done.")]);
        run_session(
            runner(broker, Arc::clone(&models), 4),
            wake_route(),
            message("Remind us tomorrow."),
            Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
        )
        .await;
        let tools = models.tools.lock();
        let bash = tools[0].iter().find(|tool| tool.name == "bash").unwrap();
        assert_eq!(
            pages.each_ref().map(|page| bash.description.contains(page)),
            expected,
            "{granted:?}: {}",
            bash.description
        );
        for word in ["wake", "ask"] {
            assert!(
                bash.description
                    .matches(&format!("--help for `{word}`"))
                    .count()
                    <= 1
            );
        }
    }
}

fn checks_examples() -> [String; 2] {
    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    let help = tokio::task::block_in_place(|| shell.run("wake --help", &NoProviders));
    let examples: Vec<_> = help
        .output
        .lines()
        .filter(|line| line.starts_with("    wake when '"))
        .map(|line| line.trim().to_owned())
        .collect();
    examples.try_into().unwrap()
}

fn checks_script() -> String {
    let [checks_example, _] = checks_examples();
    checks_example
        .strip_prefix("wake when '")
        .unwrap()
        .split_once("' --every")
        .unwrap()
        .0
        .to_owned()
}

fn outcome(exit: u8, output: &str, truncated: bool) -> ScriptOutcome {
    ScriptOutcome {
        output: output.to_owned(),
        exit_code: ExitCode::from(exit),
        truncated,
        capability_calls: 0,
        steps: 0,
        whole: None,
        failed_commands: Default::default(),
    }
}

pub(super) fn once(store: &WakeStore, note: &str, now: SystemTime) -> WakeId {
    store
        .register(
            anchor(),
            note.to_owned(),
            now,
            Schedule::Once {
                after: Duration::from_secs(1),
            },
        )
        .expect("registered")
        .id
}

#[test]
fn next_at_waits_behind_the_wake_state_holder_committing_a_change() {
    use dekopon_test_support::{CaptureLayer, Record};
    use tracing_subscriber::prelude::*;

    let directory = tempfile::tempdir().unwrap();
    let store = wake_store(directory.path());
    if tracing::level_filters::STATIC_MAX_LEVEL != tracing::level_filters::LevelFilter::TRACE {
        let now = SystemTime::now();
        once(&store, "wake", now);
        assert_eq!(store.next_at(), Some(now + Duration::from_secs(1)));
        return;
    }
    drop(dekopon_concurrency::report());
    let writer = CaptureLayer::new();
    let reader = CaptureLayer::new();
    let wait_site = |capture: &CaptureLayer, name: &str| {
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(wait) = capture.records().into_iter().find(|r| {
                matches!(
                    r,
                    Record::Span {
                        name: "sync.wait",
                        ..
                    }
                ) && r.field("sync.name") == Some(name)
            }) {
                return wait;
            }
            assert!(Instant::now() < until, "no wait on {name}");
            std::thread::yield_now();
        }
    };
    let now = SystemTime::now();
    let wait = std::thread::scope(|scope| {
        let connection = store.durable_for_test().unwrap().hold_for_test();
        scope.spawn(|| {
            let _subscriber = tracing_subscriber::registry()
                .with(writer.clone())
                .set_default();
            once(&store, "wake", now)
        });
        wait_site(&writer, "gateway.store");
        let next = scope.spawn(|| {
            let _subscriber = tracing_subscriber::registry()
                .with(reader.clone())
                .set_default();
            store.next_at()
        });
        let wait = wait_site(&reader, "wake.state");
        drop(connection);
        assert_eq!(next.join().unwrap(), Some(now + Duration::from_secs(1)));
        wait
    });
    let records = writer.records();
    let holder = records
        .iter()
        .find(|r| {
            matches!(
                r,
                Record::Span {
                    name: "sync.hold",
                    ..
                }
            ) && r.field("sync.name") == Some("wake.state")
        })
        .unwrap();
    let site = holder.field("sync.site").unwrap();
    assert!(site.contains("wake/store.rs:"));
    assert_eq!(wait.field("sync.blocked_by"), Some(site));
    assert_ne!(wait.field("sync.site"), Some(site));
}

pub(super) fn triggers(observed: &mut mpsc::UnboundedReceiver<RequestEnvelope>) -> Vec<Trigger> {
    let mut triggers = Vec::new();
    while let Ok(request) = observed.try_recv() {
        if let BrokerRequest::Capabilities {
            attestation: Some(claim),
            ..
        } = request.request
        {
            triggers.push(claim.scope.expect("a chat scope").trigger);
        }
    }
    triggers
}

#[test]
fn only_exit_zero_fires_only_exit_one_waits_and_oversized_output_is_a_failure() {
    assert_eq!(
        Verdict::from(outcome(0, "green", false)),
        Verdict::Fire {
            output: "green".to_owned()
        }
    );
    assert_eq!(
        Verdict::from(outcome(1, "red", false)),
        Verdict::Wait {
            output: "red".to_owned()
        }
    );
    for exit in [2, 5, 75, 124, 126, 127] {
        assert!(matches!(
            Verdict::from(outcome(exit, "", false)),
            Verdict::Failed { exit: code, .. } if code.get() == exit
        ));
    }
    assert!(matches!(
        Verdict::from(outcome(0, "green", true)),
        Verdict::Failed { .. }
    ));
    assert!(matches!(
        Verdict::from(outcome(1, &"x".repeat(9 * 1024), false)),
        Verdict::Failed { .. }
    ));
}

#[test]
fn a_probe_reports_an_xargs_stop_as_a_failed_check() {
    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    let probe = Probe::baseline(
        Baseline::Watch,
        &probe_tree(),
        r#"f() { return 255; }; echo first; test -n "$PREV" && echo a | xargs f"#.into(),
        &NoProviders,
        &shell,
    )
    .unwrap();
    assert_eq!(
        probe.tick(&NoProviders, &shell),
        Verdict::Failed {
            exit: ExitCode::XargsStopped,
            output: "first".into(),
        }
    );
}

#[test]
fn watch_baselines_and_ticks_use_the_probe_limit_instead_of_the_route_window() {
    use dekopon_core::tool_output::{Keep, Strategy, Unit};
    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    )
    .with_tool_output(Arc::new(Strategy {
        budget: [(Unit::Lines, 400)].into(),
        keep: Keep {
            head: [(Unit::Lines, 100)].into(),
            tail: [(Unit::Lines, 200)].into(),
        },
        whole_lines: true,
        ..Default::default()
    }));
    let script =
        |lines| format!("awk 'BEGIN {{ for(i=0;i<{lines};i++) print 1 }}'; test -n \"$PREV\"");
    for lines in [401, 2100] {
        let probe = Probe::baseline(
            Baseline::Watch,
            &probe_tree(),
            script(lines),
            &NoProviders,
            &shell,
        )
        .unwrap();
        assert_eq!(
            probe.tick(&NoProviders, &shell),
            Verdict::Fire {
                output: "1\n".repeat(lines).trim_end().into()
            }
        );
    }
    assert!(matches!(
        Probe::baseline(
            Baseline::Watch,
            &probe_tree(),
            script(4097),
            &NoProviders,
            &shell
        ),
        Err(WakeRefusal::Broken { .. })
    ));
}

#[test]
fn a_check_reads_all_the_error_output_it_captures_or_fails() {
    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    let check = |script: String| {
        Probe::baseline(Baseline::Watch, &probe_tree(), script, &NoProviders, &shell)
    };
    let log = "awk 'BEGIN { for(i=0;i<3000;i++) print \"ok\"; print \"FAILED\" }'";
    for found in [
        format!("{{ {log} >&2; }} 2>&1 | grep -c FAILED"),
        format!("{log} 2>diag >&2; grep -c FAILED diag"),
    ] {
        let first = check(found.clone());
        assert!(
            matches!(&first, Err(WakeRefusal::AlreadyReady { output }) if output == "1"),
            "{found}: {first:?}"
        );
        let probe = check(format!("{found}; test -n \"$PREV\"")).unwrap();
        assert_eq!(
            probe.tick(&NoProviders, &shell),
            Verdict::Fire { output: "1".into() },
            "{found}"
        );
    }
    let too_long = format!("{log} >&2 | cat");
    let first = check(too_long.clone());
    assert!(
        matches!(first, Err(WakeRefusal::Broken { exit: 0, .. })),
        "{first:?}"
    );
    let probe = check(format!("echo first; test -n \"$PREV\" && {too_long}")).unwrap();
    let tick = probe.tick(&NoProviders, &shell);
    assert!(
        matches!(&tick, Verdict::Failed { exit, .. } if *exit == ExitCode::SUCCESS),
        "{tick:?}"
    );
}

#[test]
fn a_check_out_of_memory_tells_why_ends_a_watch_and_keeps_a_repeat() {
    dekopon_test_support::supply_worker();
    std::thread::scope(|scope| {
        for greedy in GREEDY_SCRIPTS {
            scope.spawn(|| a_greedy_check_tells_why(greedy));
        }
    });
}

fn a_greedy_check_tells_why(greedy: &str) {
    let limits = dekopon_process::Limits::default();
    let threads = dekopon_test_support::shell_threads();
    let shell = &dekopon_shell::Interpreter::new(limits, threads.clone());
    for baseline in [Baseline::Watch, Baseline::Recurring] {
        let turn = dekopon_process::TreeContext::new(
            limits,
            dekopon_process::CallBudget::new(1),
            threads.clone(),
        );
        let refused = Probe::baseline(baseline, &turn, greedy.into(), &NoProviders, shell);
        assert!(
            matches!(&refused, Err(WakeRefusal::Broken { exit: 2, output }) if output.ends_with(GREEDY_OUTPUT)),
            "{refused:?}"
        );
    }

    let directory = temporary();
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    let probe = Probe::scripted_for_test(greedy);
    let every = Duration::from_secs(60);
    let watch = Schedule::Watch {
        probe: probe.clone(),
        every,
        until: Duration::from_secs(600),
    };
    let repeat = Schedule::Repeat {
        every_seconds: 60.try_into().unwrap(),
        probe: Some(probe),
        first: None,
    };
    for (schedule, left) in [(watch, 0), (repeat, 1)] {
        store
            .register(anchor(), "report".into(), now, schedule)
            .unwrap();
        let due = now + every;
        let tick = store.take_due(due).unwrap().ticks.pop().unwrap();
        let verdict = tick.run(&NoProviders, shell);
        let Resolved::Fired(told) = tick.resolve(&store, verdict, due).unwrap() else {
            panic!("the failure is told")
        };
        assert!(told.fired.into_inbound().text.contains(GREEDY_OUTPUT));
        told.ticket
            .settle(crate::wake::DeliveryDisposition::Handled)
            .unwrap();
        assert_eq!(store.take_due(due + every).unwrap().ticks.len(), left);
    }
}

#[test]
fn recurring_checks_baseline_success_and_refuse_broken_scripts() {
    let limits = &dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    assert!(
        Probe::baseline(
            Baseline::Recurring,
            &probe_tree(),
            "echo green; exit 0".to_owned(),
            &NoProviders,
            limits
        )
        .is_ok(),
        "a recurring check records its baseline"
    );
    assert!(matches!(
        Probe::baseline(
            Baseline::Recurring,
            &probe_tree(),
            "exit 2".to_owned(),
            &NoProviders,
            limits
        ),
        Err(WakeRefusal::Broken { exit: 2, .. })
    ));
    assert!(matches!(
        Probe::baseline(
            Baseline::Recurring,
            &probe_tree(),
            "no-such-word".to_owned(),
            &NoProviders,
            limits
        ),
        Err(WakeRefusal::Broken { exit: 127, .. })
    ));
}

struct ChecksStatus(u8);

impl dekopon_shell::CapabilityInvoker for ChecksStatus {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn command_words(&self) -> Vec<String> {
        vec!["gh".to_owned()]
    }

    fn run(
        &self,
        call: dekopon_shell::RunCall,
        streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> dekopon_shell::RunResult {
        assert_eq!(call.word, "gh");
        let argv = call
            .argv
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        assert_eq!(argv, ["pr", "checks", "42", "-R", "owner/repo"]);
        let stderr = match self.0 {
            2 => "checks unavailable",
            5 => "check before trying again",
            75 => "broker busy",
            124 => "time ran out",
            _ => "",
        };
        dekopon_shell::render_command(streams, "check table", stderr.to_owned(), self.0)
    }

    fn invoke(
        &self,
        _: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> dekopon_shell::CapabilityCallResult {
        dekopon_shell::secret_use_unsupported()
    }
}

#[test]
fn checks_recipe_waits_on_pending_fires_with_one_word_and_stops_on_errors() {
    let shell = &dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    let baseline = |status| {
        Probe::baseline(
            Baseline::Watch,
            &probe_tree(),
            checks_script(),
            &ChecksStatus(status),
            shell,
        )
    };
    assert!(
        matches!(baseline(2), Err(WakeRefusal::Broken { exit: 2, output }) if output.contains("checks unavailable"))
    );

    for (status, seconds, reason, output) in [
        (0, 120, "fired", "passed"),
        (1, 120, "fired", "failed"),
        (
            2,
            120,
            "stopped because its probe exited 2",
            "checks unavailable",
        ),
        (
            5,
            120,
            "stopped because its probe exited 5",
            "check before trying again",
        ),
        (
            75,
            120,
            "stopped because its probe exited 75",
            "broker busy",
        ),
        (
            124,
            120,
            "stopped because its probe exited 124",
            "time ran out",
        ),
        (8, 600, "gave up waiting", ""),
    ] {
        let directory = temporary();
        let store = wake_store(directory.path());
        let now = SystemTime::now();
        store
            .register(
                anchor(),
                "check the PR".to_owned(),
                now,
                Schedule::Watch {
                    probe: baseline(8).expect("pending registers"),
                    every: Duration::from_secs(60),
                    until: Duration::from_secs(600),
                },
            )
            .expect("registered");
        let check = |status, seconds| {
            let due = now + Duration::from_secs(seconds);
            let tick = store
                .take_due(due)
                .expect("readable")
                .ticks
                .pop()
                .expect("due");
            let verdict = tick.run(&ChecksStatus(status), shell);
            tick.resolve(&store, verdict, due).expect("resolved")
        };
        assert!(matches!(check(8, 60), Resolved::Rearmed));
        let Resolved::Fired(fired) = check(status, seconds) else {
            panic!("status {status} must retire the watch")
        };
        let inbound = fired.fired.into_inbound();
        assert_eq!(
            inbound.text,
            format!(
                "[gateway: wake 1 {reason}. Your note from when it was scheduled:]\ncheck the PR\n[gateway: the probe printed:]\n{output}"
            )
        );
        assert!(matches!(&inbound.message_id, MessageId::Wake { notice, .. }
            if notice == &format!("check the PR\n\n{output}")));
        assert!(matches!(
            &store.list(anchor().subject(), now)[..],
            [ListedWake::WaitingItsTurn { note, .. }] if note == "check the PR"
        ));
    }
}

#[test]
fn a_watch_gives_up_with_the_last_output_when_no_more_checks_fit() {
    let minute = |n: u64| Duration::from_secs(n * 60);
    let rounding = Duration::from_micros(1);
    let start = crate::store::CameDue::at(SystemTime::now()).time() - rounding;
    for (first, end, post, reopen, cancel) in [
        (minute(10), 15, false, false, false),
        (minute(10), 15, true, true, false),
        (minute(10) + Duration::from_millis(4), 20, true, true, false),
        (minute(11), 20, true, true, false),
        (minute(15) + rounding, 25, true, true, false),
        (minute(10), 15, false, false, true),
    ] {
        let directory = temporary();
        let mut store = wake_store(directory.path());
        let id = store
            .register(
                anchor(),
                "Check the build".into(),
                start,
                Schedule::Watch {
                    probe: Probe::scripted_for_test("exit 1").posting(post),
                    every: minute(10),
                    until: minute(end),
                },
            )
            .unwrap()
            .id;
        assert_eq!(store.next_at(), Some(start + minute(10)));
        let checked = start + first;
        let tick = store.take_due(checked).unwrap().ticks.remove(0);
        let mut deadline = start + minute(end);
        assert!(matches!(
            store.list(anchor().subject(), checked).as_slice(),
            [ListedWake::Ahead(summary)] if summary.due_at == deadline
        ));
        let waiting = Verdict::Wait {
            output: "still compiling".into(),
        };
        assert!(matches!(
            tick.resolve(&store, waiting, checked).unwrap(),
            Resolved::Rearmed
        ));
        if reopen {
            drop(store);
            store = wake_store(directory.path());
            deadline += rounding;
        }
        assert_eq!(store.next_at(), Some(deadline));
        assert!(matches!(
            store.list(anchor().subject(), checked).as_slice(),
            [ListedWake::Ahead(summary)] if summary.due_at == deadline
        ));
        let early = store.take_due(deadline - Duration::from_millis(1)).unwrap();
        assert!(early.ticks.is_empty() && early.fired.is_empty());
        if cancel {
            store.cancel_for(&anchor(), None, id).unwrap();
        }
        let mut due = store.take_due(deadline).unwrap();
        assert!(due.ticks.is_empty());
        if !cancel {
            let delivery = due.fired.pop().expect("timeout turn");
            assert!(delivery.fired.owes_turn());
            let message = delivery.fired.into_inbound();
            assert!(message.text.contains("gave up waiting"));
            assert!(message.text.ends_with("still compiling"));
            delivery
                .ticket
                .settle(crate::wake::DeliveryDisposition::Handled)
                .unwrap();
        }
        assert!(due.fired.is_empty());
        let later = store.take_due(checked + minute(10)).unwrap();
        assert!(later.ticks.is_empty() && later.fired.is_empty());
        assert!(store.list(anchor().subject(), deadline).is_empty());
    }
}

fn posting_watch(store: &WakeStore, start: SystemTime, every: Duration, until: Duration) {
    store
        .register(
            anchor(),
            "Check the build".into(),
            start,
            Schedule::Watch {
                probe: Probe::scripted_for_test("echo passed").posting(true),
                every,
                until,
            },
        )
        .unwrap();
}

#[test]
fn a_skipped_final_check_can_post_on_retry_after_the_deadline() {
    let directory = temporary();
    let store = wake_store(directory.path());
    let start = SystemTime::now();
    let every = Duration::from_secs(600);
    posting_watch(&store, start, every, every);
    let deadline = start + every;
    let skipped = store.take_due(deadline).unwrap().ticks.remove(0);
    let retry = deadline + store.reoffer_after();
    store.put_back(skipped.id(), retry).unwrap();
    assert_eq!(store.next_at(), Some(retry));
    let early = store.take_due(retry - Duration::from_millis(1)).unwrap();
    assert!(early.ticks.is_empty() && early.fired.is_empty());
    let tick = store.take_due(retry).unwrap().ticks.remove(0);
    assert_eq!(tick.due(), deadline);
    assert_final_post(&store, tick, retry);
}

#[test]
fn a_check_due_exactly_at_the_deadline_can_still_post() {
    let directory = temporary();
    let store = wake_store(directory.path());
    let start = crate::store::CameDue::at(SystemTime::now()).time();
    let every = Duration::from_secs(600);
    posting_watch(&store, start, every, every * 2);
    let first = start + every;
    let tick = store.take_due(first).unwrap().ticks.remove(0);
    let waiting = Verdict::Wait {
        output: "still compiling".into(),
    };
    assert!(matches!(
        tick.resolve(&store, waiting, first + Duration::from_secs(1))
            .unwrap(),
        Resolved::Rearmed
    ));
    drop(store);
    let store = wake_store(directory.path());
    let deadline = start + every * 2;
    assert_eq!(store.next_at(), Some(deadline));
    let tick = store.take_due(deadline).unwrap().ticks.remove(0);
    assert_eq!(tick.due(), deadline);
    assert_final_post(&store, tick, deadline);
}

#[test]
fn a_reopened_watch_counts_the_full_interval_from_the_last_start() {
    let mut bounds = wake_bounds(Duration::from_secs(90 * 60));
    bounds.min_interval = Duration::from_secs(6 * 60);
    let start = crate::store::CameDue::at(SystemTime::now()).time();
    let every = bounds.min_interval;
    for (lag_us, early_ms, next_ms) in [(4000, 1, 4), (4001, 4, 5)] {
        let directory = temporary();
        let store = restored_wakes(directory.path(), bounds);
        posting_watch(&store, start, every, bounds.max_horizon);
        let checked = start + every + Duration::from_micros(lag_us);
        let tick = store.take_due(checked).unwrap().ticks.remove(0);
        let waiting = Verdict::Wait {
            output: "still compiling".into(),
        };
        assert!(matches!(
            tick.resolve(&store, waiting, checked + Duration::from_secs(1))
                .unwrap(),
            Resolved::Rearmed
        ));
        assert_eq!(store.next_at(), Some(checked + every));
        drop(store);
        let store = restored_wakes(directory.path(), bounds);
        let early = store
            .take_due(start + every * 2 + Duration::from_millis(early_ms))
            .unwrap();
        assert!(early.ticks.is_empty() && early.fired.is_empty());
        let next = start + every * 2 + Duration::from_millis(next_ms);
        assert_eq!(store.next_at(), Some(next));
        let tick = store.take_due(next).unwrap().ticks.remove(0);
        assert_eq!(tick.due(), next);
    }
}

fn assert_final_post(store: &WakeStore, tick: crate::wake::Tick, checked: SystemTime) {
    assert_eq!(store.next_at(), None);
    let finished = checked + Duration::from_secs(1);
    let again = store.take_due(finished).unwrap();
    assert!(again.ticks.is_empty() && again.fired.is_empty());
    let finding = Verdict::Fire {
        output: "passed".into(),
    };
    let Resolved::Fired(delivery) = tick.resolve(store, finding, finished).unwrap() else {
        panic!("the final check must fire");
    };
    assert_eq!(
        delivery.fired.into_inbound().message_id.owed(),
        Some(&crate::store::Owed::Finding(
            "Check the build\n\npassed".into()
        ))
    );
}

#[test]
fn a_check_turn_cannot_anchor_a_wake() {
    let mut check = message("later");
    check.reply = ReplyTarget::Check;
    assert!(Anchor::from_inbound(&check, &journal_route()).is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_interval_longer_than_its_run_is_refused_before_any_probe() {
    use dekopon_agent::wake::{WakeRegistrar, WakeRequest};
    let directory = temporary();
    let store = wake_store(directory.path());
    let wakes = crate::wake::SessionWakes::new(
        (anchor(), crate::follow::BidTime::now()),
        IdSequence::for_session(),
        Arc::clone(&store),
        (
            ResolvedBroker {
                socket_path: directory.path().join("absent.sock"),
                server_uid: crate::current_uid(),
                frame: FrameLimits::default(),
                connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
            },
            Arc::default(),
        ),
        dekopon_shell::Interpreter::new(
            dekopon_process::Limits::default(),
            dekopon_test_support::shell_threads(),
        ),
        None,
    );
    let refused = tokio::task::spawn_blocking(move || {
        wakes.schedule(
            WakeRequest::Watch {
                note: "check".to_owned(),
                script: "exit 1".to_owned(),
                every: Duration::from_secs(u64::MAX),
                until: Duration::from_secs(60),
                post: false,
            },
            &probe_tree(),
        )
    })
    .await
    .expect("joined");
    assert!(matches!(refused, Err(WakeRefusal::Interval { .. })));
}

#[test]
fn a_due_watch_is_leased_once_and_a_cancel_mid_tick_never_fires() {
    let directory = temporary();
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    let probe = Probe::baseline(
        Baseline::Watch,
        &probe_tree(),
        "echo waiting; exit 1".to_owned(),
        &NoProviders,
        &dekopon_shell::Interpreter::new(
            dekopon_process::Limits::default(),
            dekopon_test_support::shell_threads(),
        ),
    )
    .expect("baseline");
    let id = store
        .register(
            anchor(),
            "check".to_owned(),
            now,
            Schedule::Watch {
                probe,
                every: Duration::from_secs(60),
                until: Duration::from_secs(600),
            },
        )
        .expect("registered")
        .id;

    let due = now + Duration::from_secs(61);
    let mut first = store.take_due(due).expect("readable");
    assert_eq!(first.ticks.len(), 1);
    assert!(
        store.take_due(due).expect("readable").ticks.is_empty(),
        "a leased watch is not leased again while its tick runs"
    );

    store.cancel_for(&anchor(), None, id).expect("cancelled");
    let tick = first.ticks.pop().expect("tick");
    let resolved = tick
        .resolve(
            &store,
            Verdict::Fire {
                output: "green".to_owned(),
            },
            due,
        )
        .expect("resolved");
    assert!(matches!(resolved, Resolved::Gone));
}

#[test]
fn a_one_shot_fires_once_and_only_after_its_row_is_gone() {
    let directory = temporary();
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    once(&store, "call mom", now);

    assert!(store.take_due(now).expect("readable").fired.is_empty());
    let due = now + Duration::from_secs(2);
    let mut fired = store.take_due(due).expect("readable").fired;
    assert_eq!(fired.len(), 1);
    assert!(store.take_due(due).expect("readable").fired.is_empty());
    let delivery = fired.pop().expect("one delivery");
    delivery
        .ticket
        .settle(crate::wake::DeliveryDisposition::Handled)
        .expect("settled");
    drop(delivery.fired);
    assert!(store.list(anchor().subject(), due).is_empty());
    let bounds = store.bounds();
    drop(store);
    assert!(
        restored_wakes(directory.path(), bounds).next_at().is_none(),
        "the retired row is gone from disk"
    );
}

#[test]
fn a_failed_write_fires_nothing_and_leaves_the_wake_pending() {
    let directory = temporary();
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    once(&store, "call mom", now);
    let durable = store.durable_for_test().expect("durable");
    durable.deny_writes_for_test(true);

    let result = store.take_due(now + Duration::from_secs(2));

    assert!(matches!(result, Err(crate::store::StoreFailed)));
    assert_eq!(store.list(anchor().subject(), now).len(), 1);
}

#[test]
fn a_cancel_that_cannot_be_saved_leaves_the_turn_in_line() {
    let directory = temporary();
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    let id = once(&store, "call mom", now - Duration::from_secs(2));
    let delivery = store.take_due(now).unwrap().fired.pop().expect("due");
    let durable = store.durable_for_test().expect("durable");
    durable.deny_writes_for_test(true);

    assert_eq!(
        store.cancel_for(&anchor(), None, id),
        Err(WakeRefusal::Store)
    );
    assert_eq!(store.list(anchor().subject(), now).len(), 1);
    assert!(delivery.fired.into_inbound().message_id.starts_its_turn());
}

#[test]
fn pending_wakes_survive_a_restart() {
    let directory = temporary();
    let now = SystemTime::now();
    {
        let store = wake_store(directory.path());
        once(&store, "first", now);
        once(&store, "second", now);
    }
    let store = wake_store(directory.path());
    let pending = store.list(anchor().subject(), now);
    assert_eq!(
        pending
            .iter()
            .map(|wake| match wake {
                ListedWake::Ahead(summary) => summary.note.as_str(),
                ListedWake::WaitingItsTurn { id, .. } => panic!("wake {id} isn't due"),
            })
            .collect::<Vec<_>>(),
        ["first", "second"]
    );
    assert_eq!(once(&store, "third", now), WakeId(3));
}

#[test]
fn one_person_can_have_more_than_twenty_pending_reminders() {
    let directory = temporary();
    let now = SystemTime::now();
    let store = restored_wakes(directory.path(), WakeBounds::default());
    let set: Vec<_> = (1..=21)
        .map(|number| once(&store, &format!("reminder {number}"), now))
        .collect();
    let listed = |store: &WakeStore| -> Vec<_> {
        store
            .list(anchor().subject(), now)
            .into_iter()
            .map(|wake| match wake {
                ListedWake::Ahead(summary) => summary.id,
                ListedWake::WaitingItsTurn { id, .. } => panic!("wake {id} isn't due"),
            })
            .collect()
    };
    assert_eq!(listed(&store), set);
    drop(store);

    let restored = restored_wakes(directory.path(), WakeBounds::default());
    assert_eq!(listed(&restored), set);
}

#[test]
fn a_pending_watch_restarts_with_its_probe_and_original_chat_anchor() {
    let directory = temporary();
    let now = SystemTime::now();
    {
        let store = wake_store(directory.path());
        store
            .register(
                anchor(),
                "check the PR".to_owned(),
                now,
                Schedule::Watch {
                    probe: Probe::baseline(
                        Baseline::Watch,
                        &probe_tree(),
                        "echo pass; test -n \"$PREV\"".to_owned(),
                        &NoProviders,
                        &dekopon_shell::Interpreter::new(
                            dekopon_process::Limits::default(),
                            dekopon_test_support::shell_threads(),
                        ),
                    )
                    .expect("baseline"),
                    every: Duration::from_secs(60),
                    until: Duration::from_secs(600),
                },
            )
            .expect("registered");
    }
    let store = wake_store(directory.path());
    let due = now + Duration::from_secs(61);
    let tick = store
        .take_due(due)
        .expect("readable")
        .ticks
        .pop()
        .expect("restored watch");
    let verdict = tick.run(
        &NoProviders,
        &dekopon_shell::Interpreter::new(
            dekopon_process::Limits::default(),
            dekopon_test_support::shell_threads(),
        ),
    );
    assert_eq!(
        verdict,
        Verdict::Fire {
            output: "pass".to_owned()
        }
    );
    let fired = tick.resolve(&store, verdict, due).expect("resolved");
    let Resolved::Fired(fired) = fired else {
        panic!("a terminal check must fire")
    };
    let inbound = fired.fired.into_inbound();
    assert_eq!(inbound.transport, anchor().transport().to_string());
    assert_eq!(
        inbound.subject,
        dekopon_core::AttestedSubject::one(anchor().subject().clone()).expect("one-form subject")
    );
    assert_eq!(inbound.conversation, anchor().conversation().clone());
    assert_eq!(inbound.reply, slack_message("anchor").reply);
    assert!(inbound.text.contains("pass"));
}

async fn run_next_tick(runner: &SessionRunner) -> Option<crate::wake::Delivery> {
    let store = runner.wakes.as_ref().expect("wakes enabled");
    let now = store.next_at().expect("registered");
    let tick = store
        .take_due(now)
        .expect("readable")
        .ticks
        .pop()
        .expect("the watch is due");
    let (store, broker) = (Arc::clone(store), runner.broker.clone());
    let runtime = tokio::runtime::Handle::current();
    delivered(
        tokio::task::spawn_blocking(move || {
            run_tick(
                tick,
                &store,
                &broker,
                &runtime,
                Some(dekopon_shell::Interpreter::new(
                    dekopon_process::Limits::default(),
                    dekopon_test_support::shell_threads(),
                )),
                None,
            )
        })
        .await
        .expect("tick joined"),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_pr_checks_resume_the_dm_with_the_request_and_promised_follow_up() {
    let directory = temporary();
    let listing = || ResponseEnvelope::capabilities(vec![], vec!["gh".to_owned()], BTreeMap::new());
    let checks = |status| rendered("check table", "", status);
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        vec![
            listing(),
            listing(),
            checks(8),
            listing(),
            checks(1),
            listing(),
        ],
    )
    .await;
    let request = "Fix the build on PR 42.";
    let promise = "Pushed a fix. I'll report back when the checks finish.";
    let models = ModelScript::new([
        script_call(&format!(
            "wake when '{}' --every 1m --for 1h 'Report checks on PR 42'",
            checks_script()
        )),
        answer(promise),
        answer("Checks failed."),
    ]);
    let store = wake_store(directory.path());
    let runner = runner_with_wakes(broker, Arc::clone(&models), &store);
    let driver = Arc::new(RecordingDriver::default());
    let route = persistent_route(model_config(), window());
    let dm = slack_message(request);
    let target = dm.reply.clone();
    run_session(
        Arc::clone(&runner),
        route.clone(),
        dm,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    {
        let tools = models.tools.lock();
        assert!(
            tools
                .iter()
                .flatten()
                .all(|tool| tool.name != "wake" && tool.name != "ask_question")
        );
    }
    assert!(tool_message(&models, 1).contains("waiting"));
    assert_eq!(driver.replies(), [promise]);
    let delivery = run_next_tick(&runner).await.expect("failure fires");
    let inbound = delivery.fired.into_inbound();
    assert_eq!(inbound.reply, target);
    crate::session::run_session_resolving(
        runner,
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        (String::new(), None, Some(delivery.ticket)),
        |_, queued| Some((queued.clone(), String::new())),
    )
    .await;
    let prompt = models.prompt(2);
    let [
        ..,
        (user, original),
        (assistant, reply),
        (system, notice),
        (wake, result),
    ] = prompt.as_slice()
    else {
        panic!("missing DM history: {prompt:?}");
    };
    assert_eq!(user, "user");
    assert!(original.ends_with(request), "{original}");
    assert_eq!(assistant, "assistant");
    assert_eq!(reply, promise);
    assert_eq!(system, "system");
    assert_eq!(notice, FIDELITY_NOTICE);
    assert_eq!(wake, "user");
    assert!(
        result.ends_with("Report checks on PR 42\n[gateway: the probe printed:]\nfailed"),
        "{result}"
    );
    assert_eq!(driver.replies(), [promise, "Checks failed."]);
    assert_eq!(
        triggers(&mut observed),
        [
            Trigger::Message,
            Trigger::Probe,
            Trigger::Probe,
            Trigger::Wake
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_carries_prev_between_probe_ticks_and_fires_once() {
    let directory = temporary();
    let listing = || {
        ResponseEnvelope::capabilities(
            vec![capability("cli-probe.upper")],
            Vec::new(),
            BTreeMap::new(),
        )
    };
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        vec![listing(), listing(), listing(), listing()],
    )
    .await;
    let script = r#"if [ -z "$PREV" ]; then echo one; exit 1; fi
if [ "$PREV" = one ]; then echo two; exit 1; fi
echo "after $PREV""#;
    let models = ModelScript::new([
        script_call(&format!(
            "wake when '{script}' --every 1m --for 1h 'tell them it is green'"
        )),
        answer("watching"),
    ]);
    let store = wake_store(directory.path());
    let runner = runner_with_wakes(broker, Arc::clone(&models), &store);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        Arc::clone(&runner),
        wake_route(),
        slack_message("tell me when it is green"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert!(!models.tool_names(0).iter().any(|name| name == "wake"));
    let receipt = tool_message(&models, 1);
    assert!(receipt.contains("last output:\none"), "{receipt}");

    assert!(run_next_tick(&runner).await.is_none());
    let delivery = run_next_tick(&runner).await.expect("the second tick fires");
    let text = delivery.fired.into_inbound().text;
    assert!(text.contains("tell them it is green"), "{text}");
    assert!(text.contains("after two"), "{text}");
    delivery
        .ticket
        .settle(crate::wake::DeliveryDisposition::Handled)
        .unwrap();
    assert!(store.list(anchor().subject(), SystemTime::now()).is_empty());
    assert_eq!(
        triggers(&mut observed),
        [
            Trigger::Message,
            Trigger::Probe,
            Trigger::Probe,
            Trigger::Probe
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fired_wake_answers_in_its_conversation_attested_as_a_wake() {
    let directory = temporary();
    let (broker, mut observed) =
        host_stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    once(&store, "check the PR", now);
    let fired = store
        .take_due(now + Duration::from_secs(2))
        .expect("readable")
        .fired
        .pop()
        .expect("due");
    let models = ModelScript::new([answer("it merged")]);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        wake_route(),
        fired.fired.into_inbound(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), ["it merged"]);
    let (_, prompt) = models.prompt(0).pop().expect("a user prompt");
    assert!(
        prompt.starts_with("[gateway: unmapped participant]\n[gateway: wake 1 fired."),
        "{prompt}"
    );
    assert!(prompt.contains("check the PR"), "{prompt}");
    assert_eq!(triggers(&mut observed), [Trigger::Wake]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wake_refused_busy_posts_nothing_and_stays_pending() {
    let directory = temporary();
    let (broker, mut observed) =
        host_stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    once(&store, "check the PR", now);
    let models = ModelScript::new([answer("it merged")]);
    let mut runner = Arc::into_inner(runner(broker, Arc::clone(&models), 1)).expect("sole owner");
    runner.wakes = Some(Arc::clone(&store));
    let runner = Arc::new(runner);
    let held = runner
        .gate
        .admit_probe(("other".to_owned(), "other".to_owned()))
        .expect("the first session is admitted");
    let driver = Arc::new(RecordingDriver::default());
    let deliver = |delivery: crate::wake::Delivery| {
        crate::session::run_session_resolving(
            Arc::clone(&runner),
            wake_route(),
            delivery.fired.into_inbound(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            (String::new(), None, Some(delivery.ticket)),
            |_, queued| Some((queued.clone(), String::new())),
        )
    };
    let due = |at: SystemTime| store.take_due(at).expect("readable").fired;

    deliver(due(now + Duration::from_secs(2)).pop().expect("due")).await;

    assert!(driver.replies().is_empty(), "{:?}", driver.replies());
    assert_eq!(models.requests(), 0);
    let deadline = store.next_at().expect("the refused wake is scheduled");
    assert!(due(deadline - Duration::from_millis(1)).is_empty());
    let mut reoffered = due(deadline);
    assert_eq!(reoffered.len(), 1);
    drop(held);

    deliver(reoffered.pop().expect("re-offered")).await;

    assert_eq!(driver.replies(), ["it merged"]);
    assert_eq!(triggers(&mut observed), [Trigger::Wake]);
    assert!(due(deadline + Duration::from_secs(120)).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wake_for_a_thread_that_waits_for_a_place_is_offered_again_and_not_kept() {
    let directory = temporary();
    let (broker, _observed) = host_stub_broker(directory.path(), Vec::new()).await;
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    once(&store, "check the PR", now);
    let runner = runner(broker, ModelScript::forbidden(), 1);
    let _held = runner
        .gate
        .admit_probe(("other".to_owned(), "other".to_owned()))
        .unwrap();
    let mut fired = store
        .take_due(now + Duration::from_secs(2))
        .expect("readable")
        .fired;
    let delivery = fired.pop().expect("due");
    let wake = delivery.fired.into_inbound();
    let person = InboundMessage {
        message_id: MessageId::Native("asked".into()),
        ..wake.clone()
    };
    let waiting = runner.gate.admit(
        &wake_route(),
        person,
        crate::collection::Dispositions::new(Vec::new()),
    );
    assert!(matches!(waiting, crate::session::Admit::Waiting(_)));
    assert!(store.next_at().is_none());
    crate::session::run_session_resolving(
        Arc::clone(&runner),
        wake_route(),
        wake,
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
        (String::new(), None, Some(delivery.ticket)),
        |_, queued| Some((queued.clone(), String::new())),
    )
    .await;
    assert!(store.next_at().is_some(), "the refused wake is scheduled");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wake_that_arrives_while_the_gateway_stops_starts_no_turn_and_is_not_offered_again() {
    let directory = temporary();
    let (broker, _observed) = host_stub_broker(directory.path(), Vec::new()).await;
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    once(&store, "check the PR", now);
    let later = now + Duration::from_secs(2);
    let delivery = store.take_due(later).unwrap().fired.pop().unwrap();
    let models = ModelScript::new([answer("too early")]);
    let driver = Arc::new(RecordingDriver::default());
    store.stop_checks();

    crate::session::run_session_resolving(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        wake_route(),
        delivery.fired.into_inbound(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        (String::new(), None, Some(delivery.ticket)),
        |_, queued| Some((queued.clone(), String::new())),
    )
    .await;

    assert_eq!(models.requests(), 0);
    assert!(driver.replies().is_empty());
    assert!(store.next_at().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fired_wake_with_no_route_is_settled_without_chat_delivery() {
    let directory = temporary();
    let store = wake_store(directory.path());
    once(
        &store,
        "check the PR",
        SystemTime::now() - Duration::from_secs(2),
    );
    let driver = Arc::new(RecordingDriver::default());
    let drivers: BTreeMap<String, Arc<dyn ChatDriver>> =
        BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let runner = runner_with_wakes(
        ResolvedBroker {
            socket_path: directory.path().join("absent.sock"),
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        ModelScript::forbidden(),
        &store,
    );
    let (_sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(crate::serve(
        runner,
        Arc::new(crate::routes::RoutingTable::default()),
        Arc::new(BTreeMap::new()),
        Arc::new(drivers),
        Arc::new(Vec::new()),
        receiver,
        async move {
            shutdown_rx.await.expect("shutdown signal");
        },
        Duration::from_secs(1),
    ));
    tokio::time::timeout(Duration::from_secs(3), async {
        while !store.list(anchor().subject(), SystemTime::now()).is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the orphaned wake settles");
    shutdown_tx.send(()).expect("serving shutdown receiver");
    assert!(matches!(
        serving.await.expect("serving joins"),
        crate::ServeOutcome::Shutdown
    ));
    assert!(driver.replies().is_empty());
    assert!(store.list(anchor().subject(), SystemTime::now()).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wake_queues_until_the_running_conversation_finishes() {
    let directory = temporary();
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper")],
                Vec::new(),
                BTreeMap::new(),
            ),
            ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper")],
                Vec::new(),
                BTreeMap::new(),
            ),
        ],
    )
    .await;
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    once(&store, "stop", now);
    let inbound = store
        .take_due(now + Duration::from_secs(2))
        .expect("readable")
        .fired
        .pop()
        .expect("due")
        .fired
        .into_inbound();
    let models = BlockedModel::new("finished");
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 4);
    let driver = Arc::new(RecordingDriver::default());
    let held = tokio::spawn(run_session(
        Arc::clone(&runner),
        wake_route(),
        slack_message("first"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    models.wait_until_entered().await;

    run_session(
        Arc::clone(&runner),
        wake_route(),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert!(
        driver.replies().is_empty(),
        "queueing sends no note-only reply"
    );
    models.release();
    held.await.expect("holder and follow-up finish");
    assert_eq!(driver.replies(), ["finished", "finished"]);
    assert_eq!(triggers(&mut observed), [Trigger::Message, Trigger::Wake]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_cancelled_while_its_turn_waits_never_starts() {
    let every_seconds = 60.try_into().unwrap();
    for (schedule, listed) in [
        (
            Schedule::Once {
                after: Duration::from_secs(1),
            },
            "wake 1: due now, waiting its turn\nnote: call the bank\nUse wake subscriptions to see GitHub watches.\nCancelled wake 1.",
        ),
        (
            Schedule::Watch {
                probe: Probe::scripted_for_test("echo ready"),
                every: Duration::from_secs(1),
                until: Duration::from_secs(60),
            },
            "wake 1: due now, waiting its turn\nnote: call the bank\nUse wake subscriptions to see GitHub watches.\nCancelled wake 1.",
        ),
        (
            Schedule::Repeat {
                every_seconds,
                first: None,
                probe: None,
            },
            "repeats every 60 seconds until cancelled\nUse wake subscriptions to see GitHub watches.\nCancelled wake 1.",
        ),
    ] {
        let directory = temporary();
        let (broker, mut observed) = host_stub_broker(
            directory.path(),
            vec![probe_listing(), probe_listing(), probe_listing()],
        )
        .await;
        let store = wake_store(directory.path());
        let now = SystemTime::now();
        let past = now - Duration::from_secs(61);
        store
            .register(anchor(), "call the bank".to_owned(), past, schedule)
            .unwrap();
        let mut due = store.take_due(now).unwrap();
        let delivery = match due.ticks.pop() {
            Some(tick) => {
                let output = "ready".to_owned();
                match tick.resolve(&store, Verdict::Fire { output }, now).unwrap() {
                    Resolved::Fired(delivery) => *delivery,
                    Resolved::Rearmed | Resolved::Gone => panic!("the watch finished"),
                }
            }
            None => due.fired.pop().expect("due"),
        };
        let models = InterruptibleModel::new([
            script_call("wake list; wake cancel 1"),
            answer("called off"),
            answer("the reminder came anyway"),
        ]);
        let mut runner =
            Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&models)), 4)).unwrap();
        runner.wakes = Some(Arc::clone(&store));
        let runner = Arc::new(runner);
        let driver = Arc::new(RecordingDriver::default());
        let held = tokio::spawn(run_session(
            Arc::clone(&runner),
            journal_route(),
            slack_message("forget the bank"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        models.wait_until_entered().await;
        crate::session::run_session_resolving(
            runner,
            journal_route(),
            delivery.fired.into_inbound(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            (String::new(), None, Some(delivery.ticket)),
            |_, queued| Some((queued.clone(), String::new())),
        )
        .await;
        models.release();
        held.await.unwrap();

        assert_eq!(driver.replies(), ["called off"]);
        let (_, told) = models.prompt(1).pop().unwrap();
        assert!(told.contains(listed), "{told}");
        assert_eq!(models.requests(), 2);
        assert_eq!(triggers(&mut observed), [Trigger::Message]);
        assert!(store.next_at().is_none());
        assert!(stored_wakes(&store).is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_cancelled_before_it_joins_the_line_asks_nobody() {
    let directory = temporary();
    let (broker, mut observed) = host_stub_broker(directory.path(), vec![]).await;
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    let id = every_minute(&store, anchor(), now);
    let delivery = store.take_due(now).unwrap().fired.pop().expect("due");
    assert_eq!(
        store.cancel_for(&anchor(), None, id),
        Ok(CancelledWake::BeforeItsTurn)
    );
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner_with_wakes(broker, ModelScript::forbidden(), &store),
        journal_route(),
        delivery.fired.into_inbound(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert!(driver.replies().is_empty());
    assert!(triggers(&mut observed).is_empty());
}

const STARTED: &str =
    "Wake 1 won't come again, but its turn has already started and this doesn't stop it.";

#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_cancelled_from_its_own_turn_finishes_it_and_never_comes_again() {
    let directory = temporary();
    let (broker, _observed) = host_stub_broker(directory.path(), vec![probe_listing()]).await;
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    let id = every_minute(&store, anchor(), now);
    let delivery = store.take_due(now).unwrap().fired.pop().expect("due");
    let models = ModelScript::new([script_call(&format!("wake cancel {id}")), answer("stretch")]);
    let driver = Arc::new(RecordingDriver::default());
    crate::session::run_session_resolving(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        journal_route(),
        delivery.fired.into_inbound(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        (String::new(), None, Some(delivery.ticket)),
        |_, queued| Some((queued.clone(), String::new())),
    )
    .await;
    assert_eq!(
        tool_message(&models, 1),
        format!(
            "{STARTED} They can stop it by saying stop in the chat it runs in.\n[exit code: 0]"
        )
    );
    assert_eq!(driver.replies(), ["stretch"]);
    assert!(store.next_at().is_none());
    assert!(stored_wakes(&store).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_a_channels_running_reminder_tells_nobody_to_say_stop() {
    let directory = temporary();
    let listing = |name: &str| {
        ResponseEnvelope::chat_capabilities(
            vec![capability("cli-probe.upper")],
            vec![],
            BTreeMap::new(),
            Some(name.parse().unwrap()),
        )
    };
    let person = listing("alice").with_space(Some(vec!["cli-probe.upper".parse().unwrap()]));
    let (broker, _observed) =
        host_stub_broker(directory.path(), vec![listing("channel-space"), person]).await;
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    let id = every_minute(&store, subscriptions::subscription_anchor(), now);
    let delivery = store.take_due(now).unwrap().fired.pop().expect("due");
    let models = InterruptibleModel::new([
        script_call(&format!("wake cancel {id}")),
        answer("it won't come again"),
        answer("stretch"),
    ]);
    let mut runner =
        Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&models)), 4)).unwrap();
    runner.wakes = Some(Arc::clone(&store));
    let runner = Arc::new(runner);
    let driver = Arc::new(RecordingDriver::default());
    let running = tokio::spawn(run_session(
        Arc::clone(&runner),
        journal_route(),
        delivery.fired.into_inbound(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    models.wait_until_entered().await;
    let mut other_thread = owned_slack_message("no more stretching", false);
    other_thread.conversation.thread = Some("1700000000.000009".to_owned());
    run_session(
        runner,
        journal_route(),
        other_thread,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    models.release();
    running.await.unwrap();
    let (_, told) = models.prompt(2).pop().unwrap();
    assert_eq!(told, format!("{STARTED}\n[exit code: 0]"));
    assert_eq!(driver.replies(), ["it won't come again", "stretch"]);
    drop(delivery.ticket);
    assert!(store.next_at().is_none());
}

#[test]
fn a_reminder_offered_again_waits_its_turn_again_and_a_cancel_ends_it() {
    use crate::wake::DeliveryDisposition;
    for restart in [false, true] {
        let directory = temporary();
        let mut store = wake_store(directory.path());
        let now = SystemTime::now();
        let id = once(&store, "call mom", now - Duration::from_secs(2));
        let delivery = store.take_due(now).unwrap().fired.pop().expect("due");
        let first = delivery.fired.into_inbound().message_id;
        assert!(first.starts_its_turn());
        assert!(store.list(anchor().subject(), now).is_empty());
        if restart {
            drop(delivery.ticket);
            drop(store);
            store = wake_store(directory.path());
        } else {
            delivery
                .ticket
                .settle(DeliveryDisposition::Rejected)
                .unwrap();
        }
        assert!(matches!(
            store.list(anchor().subject(), now)[..],
            [ListedWake::WaitingItsTurn { id: waiting, .. }] if waiting == id
        ));
        let later = now + Duration::from_secs(3600);
        let again = store.take_due(later).unwrap().fired.pop().expect("again");
        let second = again.fired.into_inbound().message_id;
        assert_eq!(
            store.cancel_for(&anchor(), None, id),
            Ok(CancelledWake::BeforeItsTurn)
        );
        assert!(second.withdrawn() && !second.starts_its_turn());
        drop(again.ticket);
        assert!(store.next_at().is_none());
    }
}

fn every_minute(store: &WakeStore, anchor: Anchor, due: SystemTime) -> WakeId {
    let repeat = Schedule::Repeat {
        every_seconds: 60.try_into().unwrap(),
        first: None,
        probe: None,
    };
    let set = due - Duration::from_secs(60);
    let summary = store.register(anchor, "stretch".to_owned(), set, repeat);
    summary.unwrap().id
}

pub(super) fn github_message() -> InboundMessage {
    InboundMessage {
        transport: "github".to_owned(),
        transport_kind: dekopon_broker_protocol::ChatTransportKind::Github,
        subject: dekopon_core::AttestedSubject::github_repository("owner", "repo", 42)
            .expect("webhook facts"),
        conversation: Conversation {
            kind: ConversationKind::Thread,
            container: Some("owner".to_owned()),
            id: "owner.repo".to_owned(),
            thread: Some("7".to_owned()),
        },
        reply: ReplyTarget::GithubTrace,
        ..message("review")
    }
}

#[test]
fn a_wake_or_job_from_a_github_turn_re_attests_the_stored_twin() {
    let directory = temporary();
    let now = SystemTime::now();
    let twin = github_message().subject;
    let anchor = Anchor::from_inbound(&github_message(), &journal_route()).expect("anchorable");
    assert_eq!(anchor.claim(Trigger::Job).subjects, twin);
    {
        let store = wake_store(directory.path());
        store
            .register(
                anchor,
                "re-review".to_owned(),
                now,
                Schedule::Once {
                    after: Duration::from_secs(1),
                },
            )
            .expect("registered");
    }
    let store = wake_store(directory.path());
    let fired = store
        .take_due(now + Duration::from_secs(2))
        .expect("readable")
        .fired
        .pop()
        .expect("restored wake");
    assert_eq!(fired.fired.into_inbound().subject, twin);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_private_repeat_wakes_once_per_finding_across_restarts_and_can_read_quietly() {
    let directory = temporary();
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            probe_listing(),
            probe_listing(),
            upper_proposal("details"),
            ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
            probe_listing(),
        ],
    )
    .await;
    let models = ModelScript::new([
        script_call(
            r#"wake every 1m 'check the build' --asked --script 'if [ -z "$PREV" ]; then echo build-1; exit 1; fi; echo "$PREV"'"#,
        ),
        answer("watching"),
        script_call("probe upper --text details"),
        decline_reply(),
        answer("second finding"),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    let store = wake_store(directory.path());
    run_session(
        runner_with_wakes(broker.clone(), Arc::clone(&models), &store),
        journal_route(),
        slack_message("keep checking"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert!(tool_message(&models, 1).contains("repeats every 60 seconds until cancelled"));
    let id = WakeId(1);
    assert!(tool_message(&models, 1).contains("wake 1:"));
    drop(store);
    let mut now = SystemTime::now() + Duration::from_secs(7200);
    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    for (exit, output, hit) in [
        (0, "build-1", Some(2)),
        (0, "build-1", None),
        (0, "  \n", None),
        (1, "", None),
        (1, "build-2", None),
        (0, "build-2", Some(4)),
    ] {
        let store = wake_store(directory.path());
        let mut due = store.take_due(now).unwrap();
        assert!(due.fired.is_empty());
        let tick = due.ticks.pop().expect("the repeat survived restart");
        assert_eq!(tick.id(), id);
        let verdict = if hit.is_some() {
            tokio::task::block_in_place(|| tick.run(&NoProviders, &shell))
        } else {
            Verdict::from(outcome(exit, output, false))
        };
        let result = tick.resolve(&store, verdict, now).unwrap();
        if let Some(request) = hit {
            let Resolved::Fired(delivery) = result else {
                panic!("missing hit")
            };
            assert!(
                store
                    .take_due(now + Duration::from_secs(600))
                    .unwrap()
                    .ticks
                    .is_empty()
            );
            crate::session::run_session_resolving(
                runner_with_wakes(broker.clone(), Arc::clone(&models), &store),
                journal_route(),
                delivery.fired.into_inbound(),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
                (String::new(), None, Some(delivery.ticket)),
                |_, queued| Some((queued.clone(), String::new())),
            )
            .await;
            let (_, prompt) = models.prompt(request).pop().unwrap();
            assert!(
                prompt.contains("check the build") && prompt.contains(output.trim()),
                "{prompt}"
            );
        } else {
            assert!(
                matches!(result, Resolved::Rearmed),
                "unexpected wake for {output:?}"
            );
        }
        now += Duration::from_secs(61);
    }
    assert_eq!(models.requests(), 5);
    assert_eq!(driver.replies(), ["watching", "second finding"]);
    assert!(tool_message(&models, 3).ends_with("[exit code: 0]"));
    let mut reads = 0;
    let mut starts = Vec::new();
    while let Ok(request) = observed.try_recv() {
        if let BrokerRequest::Run { word, .. } = request.request {
            assert_eq!(word, "probe");
            reads += 1;
        } else if let BrokerRequest::Capabilities {
            attestation: Some(claim),
            ..
        } = request.request
        {
            starts.push(claim.scope.unwrap().trigger);
        }
    }
    assert_eq!(reads, 1);
    assert_eq!(
        starts,
        [
            Trigger::Message,
            Trigger::Probe,
            Trigger::Wake,
            Trigger::Wake
        ]
    );
    let store = wake_store(directory.path());
    let tick = store.take_due(now).unwrap().ticks.pop().unwrap();
    store.cancel_for(&anchor(), None, id).unwrap();
    assert!(matches!(
        tick.resolve(
            &store,
            Verdict::Fire {
                output: "late".into()
            },
            now
        )
        .unwrap(),
        Resolved::Gone
    ));
    drop(store);
    assert!(wake_store(directory.path()).next_at().is_none());
}

#[test]
fn a_repeat_wakes_again_for_the_same_finding_only_after_it_clears() {
    use crate::wake::DeliveryDisposition;
    let directory = temporary();
    let mut now = SystemTime::now();
    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    let probe = Probe::baseline(
        Baseline::Recurring,
        &probe_tree(),
        "echo red".into(),
        &NoProviders,
        &shell,
    )
    .unwrap();
    wake_store(directory.path())
        .register(
            anchor(),
            "report regressions".into(),
            now,
            Schedule::Repeat {
                every_seconds: 60.try_into().unwrap(),
                first: None,
                probe: Some(probe),
            },
        )
        .unwrap();
    for (exit, output, expected) in [
        (0, "red", None),
        (0, "another failure", Some("another failure")),
        (0, "red", Some("red")),
        (0, "red", None),
        (1, "green", None),
        (1, "green", None),
        (0, "red", Some("red")),
        (0, "red", None),
        (0, "  \n", None),
        (0, "red", Some("red")),
    ] {
        now += Duration::from_secs(61);
        let store = wake_store(directory.path());
        let tick = store.take_due(now).unwrap().ticks.pop().unwrap();
        let verdict = Verdict::from(outcome(exit, output, false));
        match (tick.resolve(&store, verdict, now).unwrap(), expected) {
            (Resolved::Rearmed, None) => {}
            (Resolved::Fired(delivery), Some(finding)) => {
                assert_eq!(
                    delivery.fired.into_inbound().text.lines().last(),
                    Some(finding)
                );
                delivery
                    .ticket
                    .settle(DeliveryDisposition::Handled)
                    .unwrap();
            }
            _ => panic!(
                "unexpected result for exit {exit} and output {output:?}, expected {expected:?}"
            ),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn watch_permission_alone_refuses_repeats_and_preserves_the_watch_horizon() {
    let directory = temporary();
    let (broker, mut observed) = host_action_responses(
        directory.path(),
        vec![probe_listing(), probe_listing()],
        &[dekopon_agent::wake::WATCH_CAPABILITY],
    )
    .await;
    let store = wake_store(directory.path());
    let models = ModelScript::new([
        script_call("wake every 1m again --script 'exit 1'"),
        script_call("wake when 'exit 1' --every 1m --for 3601s 'too long'"),
        script_call("wake when 'exit 1' --every 1m --for 1h once"),
        answer("watching once"),
    ]);
    run_session(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        journal_route(),
        slack_message("watch"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert_eq!(
        tool_message(&models, 1),
        "Not authorized: gateway-actions.repeat. Report this in your reply.\n[exit code: 126]"
    );
    assert_eq!(
        tool_message(&models, 2),
        format!(
            "Not done: {}\nSee wake --help.\n[exit code: 1]",
            WakeRefusal::Horizon {
                maximum: store.bounds().max_horizon
            }
        )
    );
    assert!(tool_message(&models, 3).contains("waiting"));
    assert_eq!(triggers(&mut observed), [Trigger::Message, Trigger::Probe]);
    let rows = stored_wakes(&store);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["kind"]["type"], "watch");
}

#[test]
fn repeats_require_durable_storage_and_respect_the_minimum_interval_and_whatsapp_window() {
    let directory = temporary();
    let mut bounds = wake_bounds(Duration::from_secs(3600));
    bounds.min_interval = Duration::from_secs(60);
    let store = restored_wakes(directory.path(), bounds);
    let schedule = |store: &WakeStore, anchor, seconds: u32| {
        store.register(
            anchor,
            "remind me".into(),
            SystemTime::now(),
            Schedule::Repeat {
                every_seconds: seconds.try_into().unwrap(),
                first: None,
                probe: None,
            },
        )
    };
    let memory = Anchor::from_inbound(&slack_message("reminder"), &wake_route()).unwrap();
    assert_eq!(
        schedule(&store, memory, 60),
        Err(WakeRefusal::JournalRequired)
    );
    assert_eq!(
        schedule(&WakeStore::in_memory(bounds), anchor(), 60),
        Err(WakeRefusal::JournalRequired)
    );
    assert_eq!(
        schedule(&store, anchor(), 59),
        Err(WakeRefusal::Interval {
            minimum: bounds.min_interval
        })
    );
    let mut message = slack_message("reminder");
    message.transport_kind = dekopon_broker_protocol::ChatTransportKind::Whatsapp;
    let whatsapp = Anchor::from_inbound(&message, &journal_route()).unwrap();
    assert_eq!(
        schedule(&store, whatsapp, 60),
        Err(WakeRefusal::WhatsAppWindow)
    );
    assert!(stored_wakes(&store).is_empty());
}

#[test]
fn a_space_reminder_survives_long_downtime_and_retries_only_the_pending_delivery() {
    use crate::wake::DeliveryDisposition;
    let directory = temporary();
    let store = wake_store(directory.path());
    let space = subscriptions::subscription_anchor();
    let now = SystemTime::now();
    let every = Duration::from_secs(60);
    let id = store
        .register(
            space.clone(),
            "stretch".into(),
            now - Duration::from_secs(31 * 86400),
            Schedule::Repeat {
                every_seconds: 60.try_into().unwrap(),
                first: None,
                probe: None,
            },
        )
        .unwrap()
        .id;
    drop(store);
    let store = wake_store(directory.path());
    let mut at = now;
    for disposition in [
        DeliveryDisposition::Rejected,
        DeliveryDisposition::Handled,
        DeliveryDisposition::Handled,
    ] {
        let due = store.take_due(at).unwrap();
        assert!(due.ticks.is_empty());
        assert_eq!(due.fired.len(), 1);
        let delivery = due.fired.into_iter().next().unwrap();
        let inbound = delivery.fired.into_inbound();
        assert_eq!(inbound.subject.name(), space.subject());
        assert!(inbound.text.contains("stretch"));
        assert_eq!(inbound.message_id.trigger(), Trigger::Wake);
        delivery.ticket.settle(disposition).unwrap();
        at = store.next_at().unwrap();
        assert!(
            store
                .take_due(at - Duration::from_secs(1))
                .unwrap()
                .fired
                .is_empty()
        );
    }
    let kept = now.duration_since(std::time::UNIX_EPOCH).unwrap();
    let kept = std::time::UNIX_EPOCH + Duration::from_millis(kept.as_millis().try_into().unwrap());
    assert_eq!(at, kept + every * 2);
    store.cancel_for(&space, Some(&space), id).unwrap();
    assert!(store.next_at().is_none());
}

const DAY: Duration = Duration::from_secs(86400);

fn daily(store: &WakeStore, anchor: Anchor, now: SystemTime, first: Duration) -> WakeId {
    store
        .register(
            anchor,
            "stretch".into(),
            now,
            Schedule::Repeat {
                every_seconds: 86400.try_into().unwrap(),
                first: Some(first),
                probe: None,
            },
        )
        .unwrap()
        .id
}

#[test]
fn a_daily_repeat_keeps_its_hour_however_late_it_is_picked_up_or_delivered() {
    let nine = std::time::UNIX_EPOCH + DAY * 20_000 + Duration::from_secs(9 * 3600);
    let late = Duration::from_secs(600);
    for (picked_up, next) in [
        (nine, nine + DAY),
        (nine + late, nine + DAY),
        (nine + DAY * 3 + late, nine + DAY * 4),
    ] {
        let directory = temporary();
        daily(&wake_store(directory.path()), anchor(), nine - late, late);
        let store = wake_store(directory.path());
        assert_eq!(store.next_at(), Some(nine));
        let fired = store.take_due(picked_up).unwrap().fired;
        assert_eq!(fired.len(), 1);
        let rows = stored_wakes(&store);
        assert_eq!(
            rows[0]["nextAtMs"],
            serde_json::json!(crate::store::millis(next))
        );
        for delivery in fired {
            let removal = delivery
                .ticket
                .settle(crate::wake::DeliveryDisposition::Handled)
                .unwrap();
            assert_eq!(removal, None);
        }
        let ahead = store.next_at().unwrap();
        let wait = ahead.duration_since(SystemTime::now()).unwrap();
        assert!(wait <= DAY, "{wait:?}");
        assert_eq!(ahead.duration_since(nine).unwrap().as_secs() % 86400, 0);
    }
}

#[test]
fn a_repeats_skipped_check_is_retried_soon_and_the_next_one_keeps_its_hour() {
    let directory = temporary();
    let nine = std::time::UNIX_EPOCH + DAY * 20_000 + Duration::from_secs(9 * 3600);
    let retry = nine + Duration::from_secs(30);
    let set = nine - Duration::from_secs(60);
    let schedule = Schedule::Repeat {
        every_seconds: 86400.try_into().unwrap(),
        first: Some(Duration::from_secs(60)),
        probe: Some(Probe::scripted_for_test("echo ready")),
    };
    let store = wake_store(directory.path());
    let id = store
        .register(anchor(), "builds".into(), set, schedule)
        .unwrap()
        .id;
    assert_eq!(store.take_due(nine).unwrap().ticks.len(), 1);
    store.put_back(id, retry).unwrap();
    assert_eq!(store.next_at(), Some(retry));
    assert!(store.take_due(nine).unwrap().ticks.is_empty());
    assert_eq!(store.take_due(retry).unwrap().ticks.len(), 1);
    assert_eq!(store.next_at(), Some(nine + DAY));
    store.put_back(id, retry).unwrap();
    drop(store);
    let store = wake_store(directory.path());
    assert_eq!(store.next_at(), Some(nine), "a restart checks at once");
    assert_eq!(store.take_due(retry).unwrap().ticks.len(), 1);
    assert_eq!(store.next_at(), Some(nine + DAY));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_starts_at_its_clock_time_and_one_past_the_horizon_is_refused() {
    let directory = temporary();
    let (broker, _observed) = host_stub_broker(directory.path(), vec![probe_listing()]).await;
    let store = wake_store_with_horizon(directory.path(), DAY);
    let first = time::OffsetDateTime::now_utc()
        .replace_nanosecond(0)
        .unwrap()
        + Duration::from_secs(2 * 3600);
    let there = first.to_offset(time::macros::offset!(-5));
    let from = format!(
        "{}T{:02}:{:02}:{:02}-05:00",
        there.date(),
        there.hour(),
        there.minute(),
        there.second()
    );
    let models = ModelScript::new([
        script_call("wake at 2999-12-24T09:00-05:00 'too far'"),
        script_call("wake every 1d 'too far' --asked --from 2999-12-24T09:00-05:00"),
        script_call(&format!(
            "wake every 1d 'too late' --asked --from 2020-12-24T09:00-05:00; wake every 1d stretch --asked --from {from}"
        )),
        answer("Set."),
    ]);
    run_session(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        journal_route(),
        slack_message("every day"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let too_far = format!(
        "Not done: {}\nSee wake --help.\n[exit code: 1]",
        WakeRefusal::Horizon { maximum: DAY }
    );
    assert_eq!(tool_message(&models, 1), too_far);
    assert_eq!(tool_message(&models, 2), too_far);
    let set = tool_message(&models, 3);
    assert!(set.contains("give one still to come"), "{set}");
    let due = format!(
        "wake 1: due {}T{:02}:{:02}:{:02}Z, in 1h 59m ",
        first.date(),
        first.hour(),
        first.minute(),
        first.second()
    );
    assert!(set.contains(&due), "{set}");
    assert!(set.contains("\nnote: stretch\nrepeats every 86400"));
    let rows = stored_wakes(&store);
    assert_eq!(rows.len(), 1);
    let kept = rows[0]["nextAtMs"].as_u64().unwrap();
    assert!(
        kept.abs_diff(crate::store::millis(first.into())) <= 1,
        "{kept}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_repeat_goes_with_one_message_only_when_its_person_or_channel_lost_access() {
    use dekopon_broker_protocol::{ERROR_UNAUTHENTICATED, SessionRefusal};
    let denied = SessionRefusal::AgentDenied {
        principal: "alice".parse().unwrap(),
    };
    let nothing_granted = ResponseEnvelope::capabilities(Vec::new(), Vec::new(), BTreeMap::new());
    for (response, removed) in [
        (
            Some(ResponseEnvelope::session_refused(
                &SessionRefusal::UnmappedSubject,
            )),
            true,
        ),
        (Some(ResponseEnvelope::session_refused(&denied)), true),
        (Some(nothing_granted), true),
        (
            Some(ResponseEnvelope::session_refused(&SessionRefusal::Other)),
            false,
        ),
        (
            Some(ResponseEnvelope::error(ERROR_UNAUTHENTICATED, "refused")),
            false,
        ),
        (Some(probe_listing()), false),
        (None, false),
    ] {
        let mut group = slack_message("group");
        group.conversation.kind = dekopon_broker_protocol::ConversationKind::GroupDirectMessage;
        let group = Anchor::from_inbound(&group, &journal_route()).unwrap();
        for anchor in [anchor(), group, subscriptions::subscription_anchor()] {
            let directory = temporary();
            let broker = match &response {
                Some(response) => {
                    stub_broker(directory.path(), vec![response.clone()])
                        .await
                        .0
                }
                None => ResolvedBroker {
                    socket_path: directory.path().join("absent.sock"),
                    server_uid: crate::current_uid(),
                    frame: FrameLimits::default(),
                    connect_window: Duration::ZERO,
                },
            };
            let store = wake_store(directory.path());
            let id = daily(&store, anchor, SystemTime::now(), Duration::ZERO);
            let delivery = store
                .take_due(SystemTime::now())
                .unwrap()
                .fired
                .pop()
                .unwrap();
            let driver = Arc::new(RecordingDriver::default());
            crate::session::run_session_resolving(
                runner_with_wakes(broker, ModelScript::forbidden(), &store),
                journal_route(),
                delivery.fired.into_inbound(),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
                (String::new(), None, Some(delivery.ticket)),
                |_, _| None,
            )
            .await;
            let told = format!(
                "I removed repeating wake {id}, because the person or channel it ran for no longer has access here."
            );
            if removed {
                assert_eq!(driver.replies(), [told], "{response:?}");
            } else {
                assert!(!driver.replies().contains(&told), "{response:?}");
            }
            drop(store);
            assert_eq!(
                stored_wakes(&wake_store(directory.path())).is_empty(),
                removed,
                "{response:?}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_follow_goes_with_one_message_when_its_person_or_channel_lost_access() {
    for anchor in [anchor(), subscriptions::subscription_anchor()] {
        let directory = temporary();
        let refused = ResponseEnvelope::session_refused(
            &dekopon_broker_protocol::SessionRefusal::UnmappedSubject,
        );
        let (broker, _observed) = stub_broker(directory.path(), vec![refused]).await;
        let store = wake_store(directory.path());
        let now = SystemTime::now();
        let id = subscriptions::follow(&store, anchor, now).id;
        store.hear(&subscriptions::finished(1, 1), now).unwrap();
        let delivery = store.take_due(now).unwrap().fired.pop().unwrap();
        let driver = Arc::new(RecordingDriver::default());
        crate::session::run_session_resolving(
            runner_with_wakes(broker, ModelScript::forbidden(), &store),
            journal_route(),
            delivery.fired.into_inbound(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            (String::new(), None, Some(delivery.ticket)),
            |_, _| None,
        )
        .await;
        assert_eq!(
            driver.replies(),
            [format!(
                "I removed subscription {id}, because the person or channel it ran for no longer has access here."
            )]
        );
        drop(store);
        assert!(stored_wakes(&wake_store(directory.path())).is_empty());
    }
}

#[test]
fn a_repeat_cancelled_before_its_refusal_settles_has_nothing_to_report() {
    let directory = temporary();
    let store = wake_store(directory.path());
    let id = daily(&store, anchor(), SystemTime::now(), Duration::ZERO);
    let delivery = store
        .take_due(SystemTime::now())
        .unwrap()
        .fired
        .pop()
        .unwrap();
    store.cancel_for(&anchor(), None, id).unwrap();
    let removal = delivery
        .ticket
        .settle(crate::wake::DeliveryDisposition::Refused)
        .unwrap();
    assert_eq!(removal, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_whose_agent_was_removed_is_reported_once_and_gone_after_a_restart() {
    let directory = temporary();
    let store = wake_store(directory.path());
    let id = daily(&store, anchor(), SystemTime::now(), Duration::ZERO);
    let driver = Arc::new(RecordingDriver::default());
    let drivers: BTreeMap<String, Arc<dyn ChatDriver>> =
        BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let broker = ResolvedBroker {
        socket_path: directory.path().join("absent.sock"),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: Duration::ZERO,
    };
    let (_sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(crate::serve(
        runner_with_wakes(broker, ModelScript::forbidden(), &store),
        Arc::new(crate::routes::RoutingTable::default()),
        Arc::new(BTreeMap::new()),
        Arc::new(drivers),
        Arc::new(Vec::new()),
        receiver,
        async move {
            shutdown_rx.await.expect("shutdown signal");
        },
        Duration::from_secs(1),
    ));
    tokio::time::timeout(Duration::from_secs(3), async {
        while driver.replies().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the chat hears that the repeat is gone");
    shutdown_tx.send(()).expect("serving shutdown receiver");
    assert!(matches!(
        serving.await.expect("serving joins"),
        crate::ServeOutcome::Shutdown
    ));
    assert_eq!(
        driver.replies(),
        [format!(
            "I removed repeating wake {id}, because its agent no longer answers here."
        )]
    );
    drop(store);
    assert!(stored_wakes(&wake_store(directory.path())).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broken_space_repeat_requires_a_report_then_keeps_checking() {
    use crate::wake::{DeliveryDisposition, WakeOrigin};
    let directory = temporary();
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        vec![ResponseEnvelope::chat_capabilities(
            vec![capability("cli-probe.upper")],
            vec![],
            BTreeMap::new(),
            Some("channel-space".parse().unwrap()),
        )],
    )
    .await;
    let store = wake_store(directory.path());
    let space = subscriptions::subscription_anchor();
    let mut now = SystemTime::now();
    let id = store
        .register(
            space.clone(),
            "watch builds".into(),
            now,
            Schedule::Repeat {
                every_seconds: 60.try_into().unwrap(),
                first: None,
                probe: Some(Probe::scripted_for_test("echo recovered")),
            },
        )
        .unwrap()
        .id;
    now += Duration::from_secs(60);
    let tick = store.take_due(now).unwrap().ticks.pop().unwrap();
    let failure = || Verdict::from(outcome(2, "read failed", false));
    let Resolved::Fired(delivery) = tick.resolve(&store, failure(), now).unwrap() else {
        panic!("a broken repeat needs a report");
    };
    drop(delivery);
    drop(store);
    let store = wake_store(directory.path());
    let mut replay = store.take_due(now + Duration::from_secs(60)).unwrap();
    assert!(replay.ticks.is_empty());
    let delivery = replay.fired.pop().expect("the failure survived restart");
    let inbound = delivery.fired.into_inbound();
    assert_eq!(
        inbound.message_id.wake_origin(),
        Some(&WakeOrigin::Repeat(Some(crate::store::CheckState::Failed)))
    );
    assert!(inbound.text.contains("exit 2") && inbound.text.contains("read failed"));
    let mut bound = wake_route();
    bound.transport = inbound.transport.clone();
    let driver = Arc::new(RecordingDriver::default());
    bound.follow = true;
    let models = ModelScript::new([decline_reply(), answer("The build check failed.")]);
    run_session(
        runner(broker, models, 4),
        bound,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["The build check failed."]);
    assert_eq!(triggers(&mut observed), [Trigger::Wake]);
    delivery
        .ticket
        .settle(DeliveryDisposition::Handled)
        .unwrap();
    now += Duration::from_secs(60);
    let tick = store.take_due(now).unwrap().ticks.pop().unwrap();
    assert!(matches!(
        tick.resolve(&store, failure(), now).unwrap(),
        Resolved::Rearmed
    ));
    now += Duration::from_secs(60);
    let tick = store.take_due(now).unwrap().ticks.pop().unwrap();
    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    let verdict = tokio::task::block_in_place(|| tick.run(&NoProviders, &shell));
    let Resolved::Fired(hit) = tick.resolve(&store, verdict, now).unwrap() else {
        panic!("next finding")
    };
    let inbound = hit.fired.into_inbound();
    assert_eq!(
        inbound.message_id.wake_origin(),
        Some(&WakeOrigin::Repeat(Some(crate::store::CheckState::Ready)))
    );
    assert_eq!(inbound.subject.name(), space.subject());
    assert!(inbound.text.contains("recovered"));
    hit.ticket.settle(DeliveryDisposition::Handled).unwrap();
    store.cancel_for(&space, Some(&space), id).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_waiting_first_probe_registers_a_watch() {
    for (script, feedback, exit, stored) in [
        (
            "echo merged",
            "this would wake you now. Nothing was set.\nmerged",
            0,
            0,
        ),
        ("true", "this would wake you now. Nothing was set.", 0, 0),
        (
            "echo offline; exit 7",
            "exited 7 on its first run, so it was not stored:\noffline",
            1,
            0,
        ),
        (
            "wake list",
            "gateway-actions.list-wakes is unavailable here",
            1,
            0,
        ),
        ("echo pending; exit 1", "waiting", 0, 1),
    ] {
        let directory = temporary();
        let (broker, mut observed) =
            host_stub_broker(directory.path(), vec![probe_listing(), probe_listing()]).await;
        let store = wake_store(directory.path());
        let models = ModelScript::new([
            script_call(&format!("wake when '{script}' --every 5m --for 1h report")),
            answer("done"),
        ]);
        run_session(
            runner_with_wakes(broker, Arc::clone(&models), &store),
            journal_route(),
            slack_message("watch"),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let result = tool_message(&models, 1);
        assert!(result.contains(feedback), "{script}: {result}");
        assert!(
            result.ends_with(&format!("[exit code: {exit}]")),
            "{result}"
        );
        assert_eq!(triggers(&mut observed), [Trigger::Message, Trigger::Probe]);
        assert_eq!(stored_wakes(&store).len(), stored);
        assert_eq!(store.next_at().is_some(), stored == 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_that_posts_says_so_when_it_is_set_and_listed_and_a_post_with_no_check_is_refused()
{
    const POSTS: &str =
        "\nposts what it finds by itself, where it was set\nlast output:\nstill down";
    let nowhere = "nothing can be posted from here; leave --post off";
    let down = "'echo still down; exit 1'";
    let watch = format!("wake when {down} --every 5m --for 1h --post 'It is up.'");
    let repeat = format!("wake every 5m 'It changed.' --asked --script {down} --post");
    let no_check = "--post needs a check: wake every T NOTE --script SCRIPT --post.";
    let bare = "wake every 5m stretch --asked --post".to_owned();
    let direct = || slack_message("watch");
    for (message, command, told, stored) in [
        (direct(), format!("{watch}; wake list"), POSTS, 1),
        (direct(), format!("{repeat}; wake list"), POSTS, 1),
        (direct(), bare, no_check, 0),
        (github_message(), watch, nowhere, 0),
        (github_message(), repeat, nowhere, 0),
    ] {
        let directory = temporary();
        let responses = vec![probe_listing(), probe_listing()];
        let (broker, _observed) = host_stub_broker(directory.path(), responses).await;
        let store = wake_store(directory.path());
        let models = ModelScript::new([script_call(&command), answer("done")]);
        run_session(
            runner_with_wakes(broker, Arc::clone(&models), &store),
            journal_route(),
            message,
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let result = tool_message(&models, 1);
        assert_eq!(result.matches(told).count(), 1 + stored, "{result}");
        assert_eq!(stored_wakes(&store).len(), stored);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_help_examples_reach_their_first_check_where_the_shortest_interval_is_six_minutes() {
    let [wakes, posts] = checks_examples();
    assert!(posts.contains(" --post "), "{posts}");
    for (command, feedback) in [
        (wakes, "on its first run"),
        (posts, "on its first run"),
        (
            "wake when 'exit 1' --every 5m --for 1h report".to_owned(),
            "at most once every 360 seconds",
        ),
    ] {
        let directory = temporary();
        let (broker, _observed) =
            host_stub_broker(directory.path(), vec![probe_listing(), probe_listing()]).await;
        let mut bounds = wake_bounds(Duration::from_secs(6 * 60 * 60));
        bounds.min_interval = Duration::from_secs(6 * 60);
        let store = restored_wakes(directory.path(), bounds);
        let models = ModelScript::new([script_call(&command), answer("done")]);
        run_session(
            runner_with_wakes(broker, Arc::clone(&models), &store),
            journal_route(),
            slack_message("watch"),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let result = tool_message(&models, 1);
        assert!(result.contains(feedback), "{command}: {result}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_direct_message_lists_the_reminders_set_in_other_chats() {
    let chat = |kind, id: &str, thread: Option<&str>| {
        let mut message = owned_slack_message("remind me", false);
        message.conversation.kind = kind;
        message.conversation.id = id.to_owned();
        message.conversation.thread = thread.map(str::to_owned);
        message.thread_continuation = None;
        message.reply = ReplyTarget::Slack {
            channel: id.to_owned(),
            thread_ts: thread.map(str::to_owned),
        };
        message
    };
    let first = || chat(ConversationKind::Channel, "c0first", None);
    let second = || chat(ConversationKind::Channel, "c0second", None);
    let empty = || chat(ConversationKind::Channel, "c0empty", None);
    let thread = || {
        chat(
            ConversationKind::Thread,
            "c0first",
            Some("1700000000.000001"),
        )
    };
    let group = || {
        let root = Some("1700000000.000001");
        chat(ConversationKind::GroupDirectMessage, "g0group", root)
    };
    let direct = || chat(ConversationKind::DirectMessage, "d0direct", None);
    let directory = temporary();
    let store = wake_store(directory.path());
    let run = async |message: InboundMessage, script: &str| {
        let directory = temporary();
        let listing = ResponseEnvelope::chat_capabilities(
            vec![],
            vec![],
            BTreeMap::new(),
            Some("alice".parse().unwrap()),
        );
        let (broker, _observed) = host_stub_broker(directory.path(), vec![listing]).await;
        let models = ModelScript::new([script_call(script), answer("done")]);
        run_session(
            runner_with_wakes(broker, Arc::clone(&models), &store),
            journal_route(),
            message,
            Arc::new(RecordingDriver::default()),
        )
        .await;
        tool_message(&models, 1)
    };
    for (message, note) in [
        (first(), "note-first"),
        (second(), "note-second"),
        (group(), "note-group"),
        (direct(), "note-direct"),
    ] {
        let set = run(message, &format!("wake at 'in 30m' {note}")).await;
        assert!(set.contains("Scheduled."), "{set}");
    }

    let elsewhere = "\n\nReminders set in other chats aren't listed here.\nUse wake subscriptions to see GitHub watches.\n[exit code: 0]";
    for (message, note) in [
        (first(), "note-first"),
        (thread(), "note-first"),
        (second(), "note-second"),
        (group(), "note-group"),
    ] {
        let listed = run(message, "wake list").await;
        assert_eq!(listed.matches("note-").count(), 1, "{listed}");
        assert!(
            listed.ends_with(&format!("note: {note}{elsewhere}")),
            "{listed}"
        );
    }
    assert_eq!(
        run(empty(), "wake list").await,
        format!("No pending wakes.{elsewhere}")
    );
    let everywhere = run(direct(), "wake list").await;
    for note in ["note-first", "note-second", "note-group", "note-direct"] {
        assert!(everywhere.contains(note), "{everywhere}");
    }
    assert!(!everywhere.contains("other chats"), "{everywhere}");

    let direct_id = stored_wakes(&store)
        .iter()
        .find(|row| row["note"] == "note-direct")
        .unwrap()["id"]
        .clone();
    let cancelled = run(first(), &format!("wake cancel {direct_id}")).await;
    assert_eq!(
        cancelled,
        format!("Cancelled wake {direct_id}.\n[exit code: 0]")
    );
    assert_eq!(stored_wakes(&store).len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn each_ungranted_wake_names_its_own_capability() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let store = wake_store(directory.path());
    let cases = [
        ("at 5m later", "schedule-wake"),
        ("when false --every 1m --for 1h report", "watch"),
        ("every 5m repeat", "repeat"),
        ("digest true --every 1d --for 2d report", "schedule-digest"),
        ("list", "list-wakes"),
        ("cancel 1", "cancel-wake"),
        ("on https://github.com/acme/widget/pull/1 note", "subscribe"),
        ("on https://github.com/acme/widget/issues/1 note", "follow"),
        ("subscriptions", "list-subscriptions"),
        ("subscriptions cancel 1", "cancel-subscription"),
    ];
    let script = cases
        .iter()
        .map(|(args, _)| format!("wake {args}"))
        .collect::<Vec<_>>()
        .join("; ");
    let models = ModelScript::new([script_call(&script), answer("done")]);
    run_session(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        wake_route(),
        slack_message("watch"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let result = tool_message(&models, 1);
    for (_, capability) in cases {
        assert!(
            result.contains(&format!("Not authorized: gateway-actions.{capability}.")),
            "{result}"
        );
    }
    assert_eq!(triggers(&mut observed), [Trigger::Message]);
    assert!(store.next_at().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn first_probes_spend_the_turns_remaining_calls() {
    for command in [
        "wake when 'probe upper --text first' --every 5m --for 1h report",
        "wake digest 'probe upper --text first' --every 1d --for 2d report",
        "wake every 5m report --asked --script 'probe upper --text first'",
    ] {
        let directory = temporary();
        let (broker, mut observed) = host_stub_broker(
            directory.path(),
            vec![
                probe_listing().with_space(Some(vec!["cli-probe.upper".parse().unwrap()])),
                probe_listing(),
                upper_proposal("first"),
                ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
            ],
        )
        .await;
        let store = wake_store_with_horizon(directory.path(), Duration::from_secs(2 * 86400));
        let models = ModelScript::new([script_call(command), answer("done")]);
        let mut route = journal_route();
        route.limits.max_capability_calls = 1;
        run_session(
            runner_with_wakes(broker, Arc::clone(&models), &store),
            route,
            owned_slack_message("check", false),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let result = tool_message(&models, 1);
        assert!(
            result.contains("capability-call budget of 1 is spent"),
            "{command}: {result}"
        );
        assert_eq!(
            super::jobs_e2e::attested(&mut observed),
            (vec![Trigger::Message, Trigger::Probe], vec![])
        );
        assert!(stored_wakes(&store).is_empty());
    }
}

#[tokio::test]
async fn first_probes_draw_their_call_numbers_from_the_turn_that_set_them() {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let _subscriber = tracing_subscriber::registry()
        .with(capture.clone())
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("wake-ids")))
        .set_default();
    let directory = temporary();
    let store = wake_store(directory.path());
    let models = ModelScript::new([
        script_call("probe upper --text turn"),
        script_call(
            "wake when 'probe upper --text watch; exit 1' --every 5m --for 1h report; \
             wake every 5m report --asked --script 'probe upper --text repeat'; \
             probe upper --text after",
        ),
        answer("done"),
    ]);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, service) = start_chat_broker(
        directory.path(),
        r#"
            @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
            @id("calls") permit(principal, action in [Dekopon::Action::"cli-probe.upper",
                Dekopon::Action::"gateway-actions.watch", Dekopon::Action::"gateway-actions.deliver-wake",
                Dekopon::Action::"gateway-actions.repeat"], resource);
        "#,
        json!({
            "providers": [
                private_provider(directory.path(), "cli-probe-provider.wasm"),
                private_provider(directory.path(), "gateway-actions-provider.wasm"),
            ],
            "principals": {"alice": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]}},
            "capabilities": {
                "cli-probe": {
                    "constraints": {"timeoutMs": 30000},
                    "capabilities": {"cli-probe.upper": {}},
                },
                "gateway-actions": {
                    "constraints": {"timeoutMs": 30000},
                    "capabilities": {"gateway-actions.watch": {}, "gateway-actions.deliver-wake": {}, "gateway-actions.repeat": {}},
                },
            },
        }),
        stopped,
    )
    .await;
    let mut watch = subscriptions::request(
        subscriptions::subscription_target("acme/widget", 17),
        "watch".into(),
    );
    watch.comments = true;
    let now = SystemTime::now();
    let here =
        Anchor::from_inbound(&owned_slack_message("watch", false), &journal_route()).unwrap();
    store
        .subscribe(here, watch, now, subscriptions::FOLLOWED)
        .unwrap();
    store.quote(&subscriptions::visitor(7), now).unwrap();
    run_session(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        journal_route(),
        owned_slack_message("watch", false),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    stop.send(()).unwrap();
    service.await.unwrap();
    provider.force_flush().unwrap();
    assert_eq!(
        stored_wakes(&store).len(),
        3,
        "{}",
        tool_message(&models, 2)
    );

    let turn = exported
        .0
        .lock()
        .iter()
        .find(|span| span.name == "gateway.turn")
        .unwrap()
        .span_context
        .trace_id()
        .to_string();
    let calls = |event: (&str, &str)| {
        let mut calls = capture
            .events_where("dekopon_broker::audit", &[event])
            .iter()
            .filter_map(|record| {
                let invocation = record.field("invocation.id")?;
                invocation.starts_with(&turn).then(|| {
                    (
                        invocation.to_owned(),
                        record.field("capability.id").unwrap().to_owned(),
                    )
                })
            })
            .collect::<Vec<_>>();
        calls.sort();
        calls
    };
    let decided = calls(("decision.point", "invocation"));
    assert!(
        decided
            .iter()
            .any(|(_, name)| name == "gateway-actions.deliver-wake"),
        "{decided:?}"
    );
    let numbers = decided.iter().map(|(id, _)| id).collect::<BTreeSet<_>>();
    assert_eq!(numbers.len(), decided.len(), "{decided:?}");
    let probes = decided.iter().filter(|(_, name)| name == "cli-probe.upper");
    assert_eq!(probes.count(), 4, "{decided:?}");
    assert_eq!(calls(("audit.event", "broker.execution")), decided);
    provider.shutdown().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timed_out_script_cannot_leave_a_watch_behind() {
    let directory = temporary();
    let (broker, mut observed) =
        host_stub_broker(directory.path(), vec![probe_listing(), probe_listing()]).await;
    let mut bounds = wake_bounds(Duration::from_secs(3600));
    bounds.watch_probe_max_runtime = Duration::from_secs(10);
    let store = restored_wakes(directory.path(), bounds);
    let models = ModelScript::new([
        script_call(
            "wake when 'sleep 1; probe upper --text late; exit 1' --every 5m --for 1h report; echo after",
        ),
        answer("done"),
    ]);
    let mut route = journal_route();
    route.script_timeout = Duration::from_millis(400);
    run_session(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        route,
        slack_message("check"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert_eq!(
        super::jobs_e2e::attested(&mut observed),
        (vec![Trigger::Message, Trigger::Probe], vec![])
    );
    let result = tool_message(&models, 1);
    assert!(result.ends_with("[exit code: 124]"), "{result}");
    assert!(!result.contains("after"), "{result}");
    assert!(stored_wakes(&store).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_during_the_first_probe_prevents_registration() {
    let directory = temporary();
    let held = Arc::new(HeldRun::default());
    let (broker, _) = scripted_broker(
        directory.path(),
        vec![
            plain_response(probe_listing()),
            plain_response(probe_listing()),
            plain_response(upper_proposal("first")),
            plain_response(ResponseEnvelope::invocation(
                record_success(),
                vec![],
                vec![],
                vec![],
            )),
        ],
        FIXTURE_WAKE_ACTIONS,
        Some(Arc::clone(&held)),
    )
    .await;
    let store = wake_store(directory.path());
    let models = ModelScript::new([
        script_call("wake when 'probe upper --text first; exit 1' --every 5m --for 1h report"),
        answer("done"),
    ]);
    let runner = runner_with_wakes(broker, models, &store);
    let inbound = slack_message("check");
    let stop = crate::transport::CancelRequest::of(&inbound);
    let turn = tokio::spawn(run_session(
        Arc::clone(&runner),
        journal_route(),
        inbound,
        Arc::new(RecordingDriver::default()),
    ));
    tokio::time::timeout(Duration::from_secs(5), held.reached.notified())
        .await
        .unwrap();
    let stopped = runner.gate.cancel(&stop);
    held.release.notify_one();
    assert_eq!(stopped.running, crate::session::CancelOutcome::Cancelled);
    turn.await.unwrap();
    assert!(stored_wakes(&store).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_wake_authorization_reports_the_broker_error_without_scheduling() {
    let directory = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            listings(1, &["gateway-actions.schedule-wake"]).remove(0),
            ResponseEnvelope::invocation(
                record_result(InvocationOutcome::Failed, Some("provider trapped")),
                vec![],
                vec![],
                vec![],
            ),
        ],
    )
    .await;
    let store = wake_store(directory.path());
    let models = ModelScript::new([script_call("wake at 5m later"), answer("failed")]);
    run_session(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        journal_route(),
        slack_message("schedule"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert_eq!(
        tool_message(&models, 1),
        "gateway-actions.schedule-wake: failed: provider trapped\nReport this in your reply.\n[exit code: 1]"
    );
    assert!(stored_wakes(&store).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn buttonless_chats_and_background_jobs_cannot_start_unsolicited_repeats() {
    let directory = temporary();
    let (broker, _observed) = host_stub_broker(
        directory.path(),
        vec![
            super::slack_room_journal::mapped("alice", "cli-probe.upper"),
            probe_listing(),
        ],
    )
    .await;
    let store = wake_store(directory.path());
    store
        .durable_for_test()
        .unwrap()
        .patch_settings(
            &"alice".parse().unwrap(),
            &journal_route().agent,
            crate::settings::Patch::repeating_wakes(crate::settings::RepeatChoice::Never),
        )
        .unwrap();
    let models = ModelScript::new([
        script_call("wake every 1d review; wake on https://github.com/acme/widget/pull/42 check"),
        script_call("wake every 1d review & wait"),
        answer("Done."),
    ]);
    run_session(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        journal_route(),
        slack_message("review"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    for index in [1, 2] {
        let result = tool_message(&models, index);
        assert!(
            result.contains("Ask in your reply and use --asked"),
            "{result}"
        );
    }
    assert!(tool_message(&models, 1).contains("wake when 'gh pr checks 42"));
    assert!(stored_wakes(&store).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scheduled_turn_cannot_start_another_repeat_or_follow() {
    let directory = temporary();
    let (broker, _) = host_stub_broker(directory.path(), vec![probe_listing()]).await;
    let store = wake_store(directory.path());
    let now = SystemTime::now();
    store
        .register(
            anchor(),
            "check".into(),
            now,
            Schedule::Once {
                after: Duration::ZERO,
            },
        )
        .unwrap();
    let delivery = store.take_due(now).unwrap().fired.pop().unwrap();
    let models = ModelScript::new([
        script_call(
            "wake every 1d review; wake on https://github.com/acme/widget/pull/42 check --asked",
        ),
        answer("Done."),
    ]);
    crate::session::run_session_resolving(
        runner_with_wakes(broker, Arc::clone(&models), &store),
        journal_route(),
        delivery.fired.into_inbound(),
        Arc::new(RecordingDriver::default()),
        (String::new(), None, Some(delivery.ticket)),
        |_, queued| Some((queued.clone(), String::new())),
    )
    .await;
    let result = tool_message(&models, 1);
    assert_eq!(
        result.matches("Ask in your reply and use --asked").count(),
        2,
        "{result}"
    );
    assert!(stored_wakes(&store).is_empty());
}

fn event_recipe() -> AssistantTurn {
    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    let help = tokio::task::block_in_place(|| shell.run("wake --help", &NoProviders));
    assert_eq!(help.exit_code, ExitCode::SUCCESS);
    let command = help
        .output
        .lines()
        .find(|line| {
            line.starts_with("    wake on https://github.com/owner/repo/pull/42 --script ")
        })
        .unwrap();
    script_call(command.trim())
}

async fn register_event_recipe(directory: &Path, runner: &Arc<SessionRunner>) {
    use super::slack_question_restart::{Chat, inbound};
    use crate::settings::{Patch, RepeatChoice};

    let mut message = inbound(Chat::Direct, "Watch the checks.");
    message.addressed = Some(true);
    let mut doc = document(directory);
    doc["transports"] = json!([
        {"name":message.transport,"kind":"slackSocketMode","appTokenEnv":"APP","botTokenEnv":"BOT"},
        {"name":"github","kind":"githubWebhook","bind":"127.0.0.1:9080","secretEnv":"PATH"}
    ]);
    doc["routes"] = json!({(format!("/{}/{}",message.transport_kind,message.transport)):{"agent":"reviewer","memory":{"mode":"persistent"}},"/github/github/channel/repo":{"agent":"reviewer","id":"owner.repo","githubEvents":["workflow_run"],"memory":{"mode":"oneShot"}}});
    doc["sessions"] = json!({"memory":{"path":directory.join("journal")},"assets":{"path":directory.join("assets")}});
    let config = resolved(directory, &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    runner
        .wakes
        .as_ref()
        .unwrap()
        .durable_for_test()
        .unwrap()
        .patch_settings(
            &"alice".parse().unwrap(),
            &routes.route(&message).unwrap().agent,
            Patch::repeating_wakes(RepeatChoice::Yes),
        )
        .unwrap();
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let mut dispatcher = Dispatcher::new(runner, &routes).with_drivers(BTreeMap::from([(
        message.transport.clone(),
        slack(&http.base).driver(),
    )]));
    dispatcher.dispatch(NO_STOP_WORDS, message);
    dispatcher.finish_sessions().await;
}

const NO_CHECKS: &str = "no checks reported on the 'flag' branch\n";

fn checks_listing() -> ResponseEnvelope {
    ResponseEnvelope::capabilities(vec![], vec!["gh".to_owned()], BTreeMap::new())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_event_recipe_distinguishes_empty_checks_from_lookup_and_format_errors() {
    for (response, cause) in [
        (rendered("[]", "", 0), None),
        (
            rendered("", "permission denied", 1),
            Some("permission denied"),
        ),
        (rendered("", NO_CHECKS, 2), Some(NO_CHECKS.trim())),
        (rendered("not JSON", "", 0), Some("jq: invalid JSON input")),
        (rendered("[{}]", "", 0), Some("invalid checks")),
    ] {
        let directory = temporary();
        let store = wake_store(directory.path());
        let replies = vec![
            slack_room_journal::mapped("alice", "cli-probe.upper"),
            checks_listing(),
            response,
        ];
        let (broker, mut observed) = host_stub_broker(directory.path(), replies).await;
        let models = ModelScript::new([event_recipe(), answer("Done.")]);
        let runner = runner_with_wakes(broker, Arc::clone(&models), &store);
        register_event_recipe(directory.path(), &runner).await;
        let result = tool_message(&models, 1);
        assert_eq!(triggers(&mut observed), [Trigger::Message, Trigger::Probe]);
        if let Some(cause) = cause {
            assert!(
                result.contains("exited 2 on its first run") && result.contains(cause),
                "{result}"
            );
            assert!(stored_wakes(&store).is_empty());
        } else {
            assert!(
                result.contains("Following https://github.com/owner/repo/pull/42"),
                "{result}"
            );
            assert_eq!(stored_wakes(&store).len(), 1);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_event_recipe_waits_for_pending_checks_before_naming_failures() {
    let directory = temporary();
    let store = wake_store(directory.path());
    let pending = r#"[{"name":"lint","bucket":"fail"},{"name":"tests","bucket":"pending"},{"name":"build","bucket":"pending"}]"#;
    let done = r#"[{"name":"lint","bucket":"fail"},{"name":"tests","bucket":"pass"},{"name":"build","bucket":"fail"}]"#;
    let mut replies = vec![
        slack_room_journal::mapped("alice", "cli-probe.upper"),
        checks_listing(),
        rendered("", NO_CHECKS, 1),
    ];
    for status in [0, 0, 1, 8] {
        replies.extend([checks_listing(), rendered(pending, "", status)]);
    }
    for (checks, status) in [
        (done, 0),
        (done, 1),
        (done, 0),
        (r#"[{"name":"lint","bucket":"pass"}]"#, 0),
    ] {
        replies.extend([
            checks_listing(),
            rendered(checks, "", status),
            checks_listing(),
        ]);
    }
    let (broker, mut observed) = host_stub_broker(directory.path(), replies).await;
    let models = ModelScript::new(
        [event_recipe(), answer("Watching.")]
            .into_iter()
            .chain((0..4).map(|_| answer("Checked."))),
    );
    let runner = runner_with_wakes(broker, Arc::clone(&models), &store);
    register_event_recipe(directory.path(), &runner).await;
    let result = tool_message(&models, 1);
    assert!(
        result.contains("Following https://github.com/owner/repo/pull/42"),
        "{result}"
    );
    assert_eq!(stored_wakes(&store).len(), 1);
    assert_eq!(triggers(&mut observed), [Trigger::Message, Trigger::Probe]);
    assert_eq!(models.requests(), 2);
    let now = SystemTime::now();
    for id in 1..=6 {
        let mut event = subscriptions::finished(id, 1);
        let target = subscriptions::subscription_target("owner/repo", 42);
        event.repository = target.repository;
        event.numbers = vec![target.number];
        let crate::pr_subscription::News::RunFinished(run) = &mut event.news else {
            panic!("a run")
        };
        run.conclusion = dekopon_core::github::GithubWord::new("success").unwrap();
        store.hear(&event, now).unwrap();
        if id < 3 {
            for _ in 0..2 {
                assert!(run_next_tick(&runner).await.is_none());
            }
            assert_eq!(models.requests(), 2);
            let row = &stored_wakes(&store)[0]["kind"];
            assert_eq!(
                row["heard"][usize::try_from(id - 1).unwrap()],
                json!({"id":id,"attempt":1})
            );
            assert!(!row.to_string().contains("ci.yml"), "{row}");
            assert!(row.get("news").is_none());
            continue;
        }
        let delivery = run_next_tick(&runner).await.expect("completed checks");
        let inbound = delivery.fired.into_inbound();
        let reply = if id == 6 {
            "all passed"
        } else {
            "failed: lint, build"
        };
        assert!(inbound.text.contains(reply), "{}", inbound.text);
        assert!(inbound.text.contains(&format!("#{id} finished: success")));
        assert_eq!(inbound.text.matches(" finished:").count(), 1);
        crate::session::run_session_resolving(
            Arc::clone(&runner),
            journal_route(),
            inbound,
            Arc::new(RecordingDriver::default()),
            (String::new(), None, Some(delivery.ticket)),
            |_, queued| Some((queued.clone(), String::new())),
        )
        .await;
        assert_eq!(models.requests(), usize::try_from(id).unwrap());
        assert!(
            models
                .prompt(models.requests() - 1)
                .last()
                .unwrap()
                .1
                .contains(reply)
        );
    }
    assert_eq!(
        triggers(&mut observed),
        [
            Trigger::Probe,
            Trigger::Probe,
            Trigger::Probe,
            Trigger::Probe,
            Trigger::Probe,
            Trigger::Wake,
            Trigger::Probe,
            Trigger::Wake,
            Trigger::Probe,
            Trigger::Wake,
            Trigger::Probe,
            Trigger::Wake
        ]
    );
}
