pub(super) async fn host_stub_broker(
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

use super::*;
use crate::jobs::{JobContext, JobOwner, Jobs, ScopedRun};
use dekopon_broker_protocol::Trigger;
use dekopon_process::{ExitCode, JobId, JobOutcome, JobState, JobSummary};
use dekopon_shell::{CapabilityCallResult, CapabilityInvoker, JobRead, JobWait};

fn nested_broker(directory: &Path) -> (ResolvedBroker, UnixListener) {
    let socket = directory.join("broker.sock");
    let listener = UnixListener::bind(&socket).expect("bind fake broker");
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).expect("secure socket");
    let frame = FrameLimits {
        io_timeout: Duration::from_secs(300),
        ..FrameLimits::default()
    };
    (
        ResolvedBroker {
            socket_path: socket,
            server_uid: crate::current_uid(),
            frame,
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        listener,
    )
}

struct NestedRun {
    parent: DescriptorStream,
    child: DescriptorStream,
    stdout: std::os::unix::net::UnixStream,
}

impl NestedRun {
    async fn start(listener: &UnixListener, frame: FrameLimits, script: &str) -> Self {
        use dekopon_broker_protocol::{BrokerResponse, ProtocolVersion, UpcallStdin};
        use std::os::fd::AsFd as _;

        async fn next(
            listener: &UnixListener,
            frame: FrameLimits,
        ) -> (DescriptorStream, BrokerRequest) {
            let (stream, _) = listener.accept().await.expect("broker accepts connection");
            let mut stream = DescriptorStream::new(stream);
            let (request, descriptors) = stream
                .read_frame::<RequestEnvelope>(frame)
                .await
                .expect("request");
            drop(descriptors);
            (stream, request.request)
        }
        let (mut surface, request) = next(listener, frame).await;
        assert!(matches!(request, BrokerRequest::Capabilities { .. }));
        surface
            .write_frame(&probe_listing(), &[], frame)
            .await
            .expect("surface");
        let (mut parent, request) = next(listener, frame).await;
        assert!(matches!(request, BrokerRequest::Run { .. }));
        let (stdout, write) = std::os::unix::net::UnixStream::pair().expect("child stdout");
        parent
            .write_frame(
                &ResponseEnvelope {
                    api_version: ProtocolVersion::V1Alpha2,
                    response: BrokerResponse::Upcall {
                        parent: "invoke-parent".parse().expect("invocation id"),
                        script: script.to_owned(),
                        trace_parent: None,
                        stdin: UpcallStdin::None,
                    },
                },
                &[write.as_fd()],
                frame,
            )
            .await
            .expect("upcall");
        drop(write);
        let (child, request) = next(listener, frame).await;
        assert!(matches!(request, BrokerRequest::Run { .. }));
        Self {
            parent,
            child,
            stdout,
        }
    }
}

async fn parked_nested_broker(
    directory: &Path,
) -> (
    ResolvedBroker,
    tokio::sync::oneshot::Receiver<()>,
    tokio::task::JoinHandle<()>,
) {
    let (broker, listener) = nested_broker(directory);
    let frame = broker.frame;
    let (parked, observed) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let NestedRun {
            mut parent,
            mut child,
            stdout,
        } = NestedRun::start(&listener, frame, "probe upper").await;
        parked.send(()).expect("test awaits parked child");
        assert!(
            child.read_frame::<RequestEnvelope>(frame).await.is_err(),
            "child Invoke must close at deadline"
        );
        drop(stdout);
        drop(parent.read_frame::<RequestEnvelope>(frame).await);
    });
    (broker, observed, server)
}

#[test]
fn provider_failures_belong_to_the_message_or_job_that_ran_the_script() {
    use super::message_traces::{field, strings, summary};
    let spans = traced(async {
        let directory = temporary();
        let (broker, listener) = nested_broker(directory.path());
        let frame = broker.frame;
        let server = async {
            for arg in ["message", "job"] {
                let script = format!("probe {arg} || true");
                let mut run = NestedRun::start(&listener, frame, &script).await;
                run.child
                    .write_frame(&rendered("", arg, 3), &[], frame)
                    .await
                    .unwrap();
                let (reply, _) = run
                    .parent
                    .read_frame::<RequestEnvelope>(frame)
                    .await
                    .unwrap();
                assert!(matches!(
                    reply.request,
                    BrokerRequest::UpcallResult { status: 0, .. }
                ));
                run.parent
                    .write_frame(&rendered("", "", 0), &[], frame)
                    .await
                    .unwrap();
            }
        };
        let models = ModelScript::new([
            script_call("probe first; probe second & wait 1"),
            answer("done"),
        ]);
        let turn = run_settled(
            runner_with_jobs(broker, models, 1, 1),
            job_route(Duration::from_secs(5), Duration::from_secs(10)),
            message("run both"),
            Arc::new(RecordingDriver::default()),
        );
        tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(server, turn)
        })
        .await
        .unwrap();
    });
    for (name, arg, outcome) in [
        ("gateway.message", "message", "answered"),
        ("gateway.job", "job", "succeeded"),
    ] {
        let root = spans.iter().find(|s| s.name == name).unwrap();
        let row = summary(root);
        assert_eq!(field(row, "summary.outcome"), Some(&outcome.into()));
        assert_eq!(field(row, "summary.failed_tool_calls"), Some(&0_i64.into()));
        assert_eq!(field(row, "summary.failed_commands"), Some(&1_i64.into()));
        assert_eq!(
            strings(row, "summary.failure.commands"),
            [format!("probe {arg}")]
        );
        assert_eq!(
            strings(row, "summary.failure.reasons"),
            [format!("exit 3: {arg}")]
        );
        let command = spans
            .iter()
            .find(|s| {
                s.name == "shell.command"
                    && s.span_context.trace_id() == root.span_context.trace_id()
                    && attribute(s, "shell.command.arguments") == Some(json!([arg]).to_string())
            })
            .unwrap();
        assert_eq!(
            strings(row, "summary.failure.spans"),
            [command.span_context.span_id().to_string()]
        );
    }
}

pub(super) fn job_route(
    script_timeout: Duration,
    job_timeout: Duration,
) -> crate::routes::BoundRoute {
    crate::routes::BoundRoute {
        script_timeout,
        background_job_max_runtime: job_timeout,
        ..route(model_config())
    }
}

pub(super) fn runner_with_jobs(
    broker: ResolvedBroker,
    models: Arc<ModelScript>,
    max_concurrent: usize,
    max_jobs: usize,
) -> Arc<SessionRunner> {
    let mut runner = Arc::into_inner(runner(broker, models, max_concurrent))
        .expect("a fresh runner has one owner");
    runner.jobs = Arc::new(Jobs::new(max_jobs, Arc::clone(&runner.thread_owner)));
    Arc::new(runner)
}

pub(super) async fn settled(jobs: &Jobs, owner: &JobOwner, within: Duration) -> Vec<JobSummary> {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let rows = jobs.list(owner);
        let running = rows
            .iter()
            .any(|row| matches!(row.state, JobState::Running { .. }));
        if !running || tokio::time::Instant::now() >= deadline {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) fn finished(row: &JobSummary) -> (JobOutcome, ExitCode) {
    match row.state {
        JobState::Finished { outcome, exit, .. } => (outcome, exit),
        JobState::Running { .. } => panic!("job {} is still running", row.id),
    }
}

pub(super) fn job_triggers(
    observed: &mut mpsc::UnboundedReceiver<RequestEnvelope>,
) -> Vec<Trigger> {
    let mut triggers = Vec::new();
    while let Ok(request) = observed.try_recv() {
        if let BrokerRequest::Capabilities {
            attestation: Some(Attestation {
                scope: Some(scope), ..
            }),
            ..
        } = request.request
        {
            triggers.push(scope.trigger);
        }
    }
    triggers
}

async fn launch_parked_job(
    broker: ResolvedBroker,
    parked: tokio::sync::oneshot::Receiver<()>,
    dispatch: tracing::Dispatch,
) -> (Arc<Jobs>, JobOwner) {
    let jobs = Arc::new(Jobs::new(2, crate::threads::Owner::new(16)));
    let inbound = message("deadline");
    let owner = JobOwner::of(&inbound);
    let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).expect("anchor");
    let limits = dekopon_process::Limits {
        timeout: Duration::from_secs(30),
        ..dekopon_process::Limits::default()
    };
    let context = JobContext::for_turn(Arc::clone(&jobs), &inbound, anchor, broker, limits);
    dekopon_test_support::supply_worker();
    let threads = dekopon_process::ShellThreads::new(16, tokio::runtime::Handle::current());
    tokio::task::spawn_blocking(move || {
        tracing::dispatcher::with_default(&dispatch, || {
            dekopon_shell::Interpreter::new(limits, threads)
                .run("probe upper &", &ProbeInvoker(context))
        })
    })
    .await
    .expect("job launched");
    parked
        .await
        .expect("the job reached its nested child Invoke");
    (jobs, owner)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_job_ends_its_nested_invoke_at_tree_deadline() {
    let directory = temporary();
    let (broker, parked, server) = parked_nested_broker(directory.path()).await;
    let (jobs, owner) = launch_parked_job(
        broker,
        parked,
        tracing::dispatcher::get_default(Clone::clone),
    )
    .await;
    let start = tokio::time::Instant::now();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let rows = jobs.list(&owner);
            if rows.len() == 1 && !running(&rows) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("job finishes at the tree deadline");
    assert!(start.elapsed() <= Duration::from_secs(31));
    tokio::time::timeout(Duration::from_secs(1), server)
        .await
        .expect("broker released")
        .expect("broker completed");
    jobs.thread_owner.shutdown().await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_script_exports_its_start_event_while_its_job_is_still_running() {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("job-trace-test"))),
    );
    let directory = temporary();
    let (broker, parked, server) = parked_nested_broker(directory.path()).await;
    let (jobs, owner) = launch_parked_job(broker, parked, dispatch).await;
    provider.force_flush().unwrap();
    let early = exported.0.lock().clone();
    assert!(running(&jobs.list(&owner)));
    assert!(!early.iter().any(|span| span.name == "gateway.job"));
    let starter = early
        .iter()
        .find(|span| {
            span.name == "shell.script"
                && span.events.iter().any(|event| event.name == "job.started")
        })
        .expect("shell.script exports job.started while the nested call is parked");
    let job_trace = event_field(starter, "job.started", "job.trace_id");

    tokio::time::advance(Duration::from_secs(30)).await;
    jobs.thread_owner.drain().await;
    server.await.expect("broker completed");
    provider.force_flush().unwrap();
    provider.shutdown().unwrap();
    let spans = exported.0.lock();
    let mut starters = spans
        .iter()
        .filter(|span| span.span_context == starter.span_context);
    assert_eq!(starters.next().unwrap().end_time, starter.end_time);
    assert!(starters.next().is_none());
    let job = spans
        .iter()
        .find(|span| {
            span.name == "gateway.job" && span.span_context.trace_id().to_string() == job_trace
        })
        .expect("the announced job finished");
    assert!(starter.end_time < job.end_time);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_probe_tick_ends_its_nested_invoke_at_tree_deadline() {
    dekopon_test_support::supply_worker();
    use dekopon_agent::BrokerLeg;
    use dekopon_broker_protocol::BrokerClient;

    let directory = temporary();
    let (broker, parked, server) = parked_nested_broker(directory.path()).await;
    let inbound = message("watch");
    let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).expect("anchor");
    let client =
        BrokerClient::new(&broker.socket_path, broker.server_uid, broker.frame).expect("client");
    let leg = BrokerLeg::connect(client, Some(anchor.claim(Trigger::Probe)))
        .await
        .expect("probe leg");
    let limits = dekopon_process::Limits {
        timeout: Duration::from_secs(30),
        ..dekopon_process::Limits::default()
    };
    let probe = crate::wake::Probe::scripted_for_test("probe upper");
    let tick = tokio::task::spawn_blocking(move || {
        probe.tick(
            &leg,
            &dekopon_shell::Interpreter::new(limits, dekopon_test_support::shell_threads()),
        )
    });
    parked
        .await
        .expect("probe tick reached its nested child Invoke");
    let start = tokio::time::Instant::now();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::time::timeout(Duration::from_secs(1), tick)
        .await
        .expect("tick ends at tree deadline")
        .expect("tick joins");
    assert!(start.elapsed() <= Duration::from_secs(31));
    tokio::time::timeout(Duration::from_secs(1), server)
        .await
        .expect("broker released")
        .expect("broker completed");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_a_script_waits_for_counts_toward_that_scripts_usage() {
    let directory = temporary();
    let usage = dekopon_broker_protocol::CallUsage {
        fuel: 40,
        peak_memory_bytes: 65_536,
    };
    let costly = dekopon_broker_protocol::InvocationResult {
        usage: Some(usage),
        ..record_success()
    };
    let (broker, _observed) = host_stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            upper_proposal("job"),
            ResponseEnvelope::invocation(costly, Vec::new(), Vec::new(), Vec::new()),
        ],
    )
    .await;
    let jobs = Arc::new(Jobs::new(2, crate::threads::Owner::new(16)));
    let inbound = message("usage");
    let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).expect("anchor");
    let limits = dekopon_process::Limits::default();
    let context = JobContext::for_turn(Arc::clone(&jobs), &inbound, anchor, broker, limits);
    dekopon_test_support::supply_worker();
    let threads = dekopon_process::ShellThreads::new(16, tokio::runtime::Handle::current());
    let tree = dekopon_process::TreeContext::new(
        limits,
        dekopon_process::CallBudget::new(4),
        threads.clone(),
    );
    let script = tree.usage().clone();
    let outcome = tokio::task::spawn_blocking(move || {
        dekopon_shell::Interpreter::new(limits, threads).run_with_tree(
            "probe upper --text job & wait $!",
            &ProbeInvoker(context),
            &tree,
        )
    })
    .await
    .expect("the script ends");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
    assert_eq!(
        script.total(),
        dekopon_process::UsageTotal {
            calls: 1,
            fuel: usage.fuel,
            peak_memory_bytes: usage.peak_memory_bytes,
        }
    );
    jobs.thread_owner.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_finished_job_starts_a_notice_turn_with_its_output() {
    let directory = temporary();
    let routes = job_routes(directory.path(), Some(10_000)).await;
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("sleep 1 && echo finished &"),
        answer("started"),
        answer("noticed"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let driver = Arc::new(RecordingDriver::default());
    let drivers = Arc::new(BTreeMap::from([(
        "dev".to_owned(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )]));
    let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = tokio::spawn(crate::serve(
        Arc::clone(&runner),
        routes,
        Arc::new(BTreeMap::new()),
        drivers,
        Arc::new(Vec::new()),
        receiver,
        async move {
            stopped.await.ok();
        },
        Duration::from_secs(2),
    ));
    sender
        .send(TransportEvent::Message(Box::new(message("start"))))
        .await
        .unwrap();
    until(Duration::from_secs(10), || driver.replies().len() == 2).await;
    assert_eq!(
        driver.replies(),
        ["started", "noticed"],
        "requests={} prompt1={:?}",
        models.requests(),
        models.prompt(1)
    );
    {
        let callers = models.callers.lock();
        assert_eq!(callers.len(), 2);
        assert!(callers[0].subjects == callers[1].subjects);
        assert_eq!(callers[0].agent, callers[1].agent);
        assert_eq!(callers[1].scope.as_ref().unwrap().trigger, Trigger::Job);
    }
    let prompt = models.prompt(2);
    assert!(
        prompt.iter().any(|(role, text)| role == "user"
            && text.starts_with(
                "[gateway: unmapped participant]\n[gateway: job 1 finished, exit 0, after"
            )
            && text.contains("sleep 1 && echo finished\nfinished")),
        "{prompt:?}"
    );
    stop.send(()).unwrap();
    service.await.unwrap();
}

fn event_field(span: &opentelemetry_sdk::trace::SpanData, name: &str, field: &str) -> String {
    let mut matching = span.events.iter().filter(|event| event.name == name);
    let event = matching.next().unwrap_or_else(|| panic!("missing {name}"));
    assert!(matching.next().is_none(), "duplicate {name}");
    event
        .attributes
        .iter()
        .find(|a| a.key.as_str() == field)
        .unwrap_or_else(|| panic!("missing {field} on {name}"))
        .value
        .to_string()
}

fn assert_job_summaries(
    spans: &[opentelemetry_sdk::trace::SpanData],
    starter_trace: opentelemetry::trace::TraceId,
    job: &opentelemetry_sdk::trace::SpanData,
) {
    use super::message_traces::{field, strings, summary};
    let job_trace = job.span_context.trace_id();
    let root = spans
        .iter()
        .find(|s| s.name == "gateway.message" && s.span_context.trace_id() == starter_trace)
        .unwrap();
    assert_eq!(
        strings(summary(root), "summary.child_traces"),
        [job_trace.to_string()]
    );
    let row = summary(job);
    assert_eq!(field(row, "summary.answered"), Some(&"finished".into()));
    assert!(
        field(row, "summary.asked")
            .unwrap()
            .to_string()
            .contains("echo finished")
    );
    assert!(field(row, "summary.delivered").is_none());
}

fn assert_job_trace(
    starter: &opentelemetry_sdk::trace::SpanData,
    job: &opentelemetry_sdk::trace::SpanData,
    outcome: &str,
) {
    super::message_traces::summary(job);
    let starter_trace = starter.span_context.trace_id();
    let job_trace = job.span_context.trace_id();
    assert_ne!(starter_trace, job_trace);
    assert_eq!(job.parent_span_id, opentelemetry::trace::SpanId::INVALID);
    let [link] = job.links.links.as_slice() else {
        panic!("gateway.job links once to its starter: {:?}", job.links);
    };
    assert_eq!(link.span_context.trace_id(), starter_trace);
    assert_eq!(link.span_context.span_id(), starter.span_context.span_id());
    assert_eq!(
        event_field(starter, "job.started", "job.trace_id"),
        job_trace.to_string()
    );
    assert_eq!(
        attribute(job, "parent.trace_id"),
        Some(starter_trace.to_string())
    );
    assert_eq!(event_field(job, "job.finished", "job.outcome"), outcome);
    assert_eq!(attribute(job, "outcome").as_deref(), Some(outcome));
    assert_eq!(
        matches!(job.status, opentelemetry::trace::Status::Error { .. }),
        outcome == "failed"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detached_job_records_its_start_root_finish_and_notice() {
    use opentelemetry::trace::{TraceId, TracerProvider as _};
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let subscriber = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(capture.clone())
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("job-trace-test"))),
    );
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("echo finished &"),
        answer("started"),
        answer("noticed"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let driver = Arc::new(RecordingDriver::default());
    tracing::dispatcher::with_default(&subscriber, || {
        run_session(
            Arc::clone(&runner),
            job_route(Duration::from_secs(5), Duration::from_secs(10)),
            message("start"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    })
    .with_subscriber(subscriber.clone())
    .await;
    let mut notices = runner.jobs.take_notices();
    let notice = tokio::time::timeout(Duration::from_secs(5), notices.recv())
        .await
        .expect("job finishes")
        .expect("notice arrives");
    tracing::dispatcher::with_default(&subscriber, || {
        run_session(
            Arc::clone(&runner),
            job_route(Duration::from_secs(5), Duration::from_secs(10)),
            notice,
            driver as Arc<dyn ChatDriver>,
        )
    })
    .with_subscriber(subscriber)
    .await;
    let records = capture.records();
    assert!(records.iter().any(|record| matches!(record, dekopon_test_support::Record::Span { name: "gateway.job", parent: None, .. } if record.field("job.id") == Some("1"))), "{records:?}");
    assert!(records.iter().any(|record| matches!(record, dekopon_test_support::Record::Span { name: "shell.script", parent: Some(parent), .. } if parent == "gateway.job")), "{records:?}");
    for (field, value, parent) in [
        ("job.deadline_ms", None, Some("shell.script")),
        ("job.outcome", Some("succeeded"), Some("gateway.job")),
        (
            "job.notice.delivery",
            Some("new-turn"),
            Some("gateway.message"),
        ),
    ] {
        assert!(records.iter().any(|record| matches!(record, dekopon_test_support::Record::Event { parent: actual, .. } if actual.as_deref() == parent) && record.field("job.id") == Some("1") && record.field(field).is_some_and(|actual| value.is_none_or(|value| actual == value))), "{field}: {records:?}");
    }
    let conversation = message("start").conversation.key().to_string();
    let canonical = subject().canonical();
    assert!(
        records.iter().any(
            |record| matches!(record, dekopon_test_support::Record::Event { .. })
                && record.field("job.notice.delivery").is_some()
                && record.field("conversation.id") == Some(&*conversation)
                && record.field("subject") == Some(&*canonical)
                && record.field("agent").is_some()
        ),
        "{records:?}"
    );

    runner.thread_owner.drain().await;
    provider.force_flush().unwrap();
    let spans = exported.0.lock().clone();
    provider.shutdown().unwrap();
    let in_trace = |trace: TraceId, name: &str| {
        spans
            .iter()
            .any(|span| span.span_context.trace_id() == trace && span.name == name)
    };
    let job = spans
        .iter()
        .find(|span| span.name == "gateway.job")
        .expect("gateway.job exported");
    let job_trace = job.span_context.trace_id();
    let starter = spans
        .iter()
        .find(|span| span.events.iter().any(|event| event.name == "job.started"))
        .expect("job.started exported");
    let starter_trace = starter.span_context.trace_id();
    assert_job_summaries(&spans, starter_trace, job);
    assert_job_trace(starter, job, "succeeded");
    let logged = capture.events_where("job", &[("message", "job.started")]);
    let [log] = logged.as_slice() else {
        panic!("one start record: {logged:?}");
    };
    assert_eq!(
        log.field("job.trace_id"),
        Some(job_trace.to_string().as_str())
    );
    for (field, job_field, expected) in [
        ("agent", "gen_ai.agent.name", "reviewer"),
        ("conversation.id", "conversation.id", conversation.as_str()),
        ("subject", "subject", canonical.as_str()),
        ("job.script.head", "job.script.head", "echo finished"),
    ] {
        assert_eq!(log.field(field), Some(expected), "{field}");
        assert_eq!(
            event_field(starter, "job.started", field),
            expected,
            "{field}"
        );
        assert_eq!(
            attribute(job, job_field).as_deref(),
            Some(expected),
            "{job_field}"
        );
    }
    assert!(in_trace(starter_trace, "gateway.message"), "{spans:#?}");
    assert!(in_trace(job_trace, "shell.script"), "{spans:#?}");
    let notice = spans
        .iter()
        .find(|span| {
            span.links
                .iter()
                .any(|link| link.span_context.trace_id() == job_trace)
        })
        .expect("the notice links to its job");
    let notice_trace = notice.span_context.trace_id();
    assert_ne!(notice_trace, job_trace, "{spans:#?}");
    assert_ne!(notice_trace, starter_trace, "{spans:#?}");
    assert!(in_trace(notice_trace, "gateway.message"), "{spans:#?}");
    for link in &notice.links.links {
        assert_eq!(link.span_context.trace_id(), job_trace);
        assert!(
            spans.iter().any(
                |span| span.span_context.span_id() == link.span_context.span_id()
                    && span.span_context.trace_id() == job_trace
            ),
            "the notice links to an exported span of the job: {spans:#?}"
        );
    }
}

fn finished_job_span(
    script: &str,
    limits: dekopon_process::Limits,
) -> opentelemetry_sdk::trace::SpanData {
    let spans = traced(async {
        let directory = temporary();
        let (broker, _observed) =
            host_stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let threads = crate::threads::Owner::new(1);
        let jobs = Arc::new(Jobs::new(1, Arc::clone(&threads)));
        let inbound = message("start");
        let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap();
        let invoker = ProbeInvoker(JobContext::for_turn(
            Arc::clone(&jobs),
            &inbound,
            anchor,
            broker,
            limits,
        ));
        let shell = dekopon_shell::Interpreter::new(limits, dekopon_test_support::shell_threads());
        tokio::task::block_in_place(|| shell.run(script, &invoker));
        threads.drain().await;
    });
    let job = spans
        .into_iter()
        .find(|span| span.name == "gateway.job")
        .unwrap();
    super::message_traces::summary(&job);
    job
}

#[test]
fn a_job_past_its_step_limit_is_not_a_fault() {
    let job = finished_job_span(
        "while true; do true; done & wait",
        dekopon_process::Limits {
            max_steps: 200,
            ..Default::default()
        },
    );
    assert_eq!(event_field(&job, "job.finished", "job.exit_code"), "2");
    assert_eq!(attribute(&job, "outcome").as_deref(), Some("over_limit"));
    assert_eq!(job.status, opentelemetry::trace::Status::Unset);
}

#[test]
fn a_crashed_job_worker_is_a_fault() {
    let job = finished_job_span("jq -n 'def f: f + 1; f' & wait", Default::default());
    assert_eq!(event_field(&job, "job.finished", "job.exit_code"), "2");
    assert_eq!(attribute(&job, "outcome").as_deref(), Some("failed"));
    assert!(matches!(
        job.status,
        opentelemetry::trace::Status::Error { .. }
    ));
}

#[test]
fn a_finished_job_reports_its_own_exit() {
    for (code, word, red) in [
        (1, "exited_nonzero", false),
        (2, "exited_nonzero", false),
        (5, "outcome_unknown", true),
        (75, "over_limit", false),
        (124, "timed_out", true),
        (126, "refused_by_policy", false),
        (130, "cancelled", false),
    ] {
        let job = finished_job_span(&format!("exit {code} & wait"), Default::default());
        assert_eq!(attribute(&job, "outcome").as_deref(), Some(word));
        assert_eq!(
            matches!(job.status, opentelemetry::trace::Status::Error { .. }),
            red
        );
    }
}

#[test]
fn a_failed_thread_start_finishes_in_the_announced_job_trace() {
    let kind = std::io::ErrorKind::WouldBlock;
    let spans = traced(async {
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), vec![]).await;
        let mut threads = crate::threads::Owner::new(1);
        Arc::get_mut(&mut threads).unwrap().spawn_error = Some(kind);
        let jobs = Arc::new(Jobs::new(1, threads));
        let inbound = message("start");
        let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap();
        let limits = dekopon_process::Limits::default();
        let invoker = ProbeInvoker(JobContext::for_turn(
            Arc::clone(&jobs),
            &inbound,
            anchor,
            broker,
            limits,
        ));
        let shell = dekopon_shell::Interpreter::new(limits, dekopon_test_support::shell_threads());
        tokio::task::block_in_place(|| shell.run("echo unreachable &", &invoker));
        assert_eq!(
            finished(&jobs.list(&JobOwner::of(&inbound))[0]),
            (JobOutcome::Failed, ExitCode::FAILURE)
        );
    });
    let messages = Messages::of(spans);
    let jobs = messages.named("gateway.job");
    let [job] = jobs.as_slice() else {
        panic!("one job root: {jobs:?}");
    };
    let scripts = messages.named("shell.script");
    let [starter] = scripts.as_slice() else {
        panic!("only the starter ran: {scripts:?}");
    };
    assert_eq!(
        event_field(starter, "gateway.job.thread.failed", "error.type"),
        kind.to_string()
    );
    assert_job_trace(starter, job, "failed");
}

#[test]
fn a_killed_or_stopped_job_sends_nothing_after_its_reply_and_keeps_its_outcome() {
    use tracing_subscriber::prelude::*;
    let spans = dekopon_test_support::ExportedSpans::default();
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(capture.clone())
            .with(spans.layer()),
    );
    let _guard = tracing::dispatcher::set_default(&dispatch);
    super::message_traces::dispatched_runtime(&dispatch).block_on(kill_and_stop_jobs(&capture));
    for id in ["1", "2"] {
        let job = spans
            .find("gateway.job", &[("job.id", id), ("outcome", "cancelled")])
            .unwrap();
        assert_eq!(job.status, opentelemetry::trace::Status::Unset);
    }
}

async fn kill_and_stop_jobs(capture: &dekopon_test_support::CaptureLayer) {
    use tracing::instrument::WithSubscriber as _;
    let directory = temporary();
    let routes = job_routes(directory.path(), Some(3_600_000)).await;
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(6, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("sleep 3600 &"),
        answer("one started"),
        script_call("kill %1"),
        answer("killed"),
        script_call("sleep 3600 &"),
        answer("two started"),
        script_call("jobs"),
        answer("listed"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let driver = Arc::new(RecordingDriver::default());
    let drivers = Arc::new(BTreeMap::from([(
        "dev".to_owned(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )]));
    let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = tokio::spawn(
        crate::serve(
            Arc::clone(&runner),
            routes,
            Arc::new(BTreeMap::new()),
            drivers,
            Arc::new(vec!["stop".to_owned()]),
            receiver,
            async move {
                stopped.await.ok();
            },
            Duration::from_secs(2),
        )
        .with_current_subscriber(),
    );
    let owner = JobOwner::of(&message("start"));
    for (text, replies) in [
        ("start one", 1),
        ("kill it", 2),
        ("start two", 3),
        ("stop", 4),
    ] {
        sender
            .send(TransportEvent::Message(Box::new(message(text))))
            .await
            .unwrap();
        until(Duration::from_secs(10), || {
            driver.replies().len() == replies
        })
        .await;
    }
    let rows = settled(&runner.jobs, &owner, Duration::from_secs(5)).await;
    let outcomes = rows.iter().map(|row| finished(row).0).collect::<Vec<_>>();
    assert_eq!(outcomes, [JobOutcome::Killed, JobOutcome::Cancelled]);
    for row in rows {
        let JobRead::Finished(result) = runner.jobs.result(&owner, row.id, None).unwrap() else {
            panic!("expected a stopped job");
        };
        assert_eq!((result.outcome, result.exit), finished(&row));
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        driver.replies(),
        [
            "one started",
            "killed",
            "two started",
            crate::session::STOPPED_REPLY
        ]
    );
    assert_eq!(models.requests(), 6);
    assert!(
        capture
            .events_where("job", &[("message", "job.notice")])
            .is_empty()
    );
    sender
        .send(TransportEvent::Message(Box::new(message("list"))))
        .await
        .unwrap();
    until(Duration::from_secs(10), || driver.replies().len() == 5).await;
    let listing = tool_message(&models, 7);
    assert!(
        listing.contains("[1] killed") && listing.contains("[2] cancelled"),
        "{listing}"
    );
    stop.send(()).unwrap();
    service.await.unwrap();
    runner.thread_owner.drain().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_notice_with_a_large_output_is_bounded_to_sixteen_kibibytes() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call(
            "i=0; while [ $i -lt 1800 ]; do echo 0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ; i=$((i+1)); done &",
        ),
        answer("started"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let mut notices = runner.jobs.take_notices();
    run_session(
        Arc::clone(&runner),
        job_route(Duration::from_secs(10), Duration::from_secs(10)),
        message("start"),
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )
    .await;
    let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        notice
            .text
            .starts_with("[gateway: job 1 finished, exit 0, after")
    );
    assert!(notice.text.len() <= crate::transport::MAX_INBOUND_TEXT_BYTES);
    assert!(notice.text.contains(" tokens truncated…"));
    assert!(notice.text.ends_with(
        "[incomplete: 113,400 bytes, 1,800 lines; not kept: this agent can't read the workspace; for a read, the missing part comes back by running it again through grep, head or tail]"
    ));
}

pub(super) fn notice_for(inbound: &InboundMessage, id: u64) -> InboundMessage {
    let anchor = crate::wake::Anchor::for_job(inbound, &journal_route()).unwrap();
    anchor.job_inbound(
        JobId::new(id),
        format!("[gateway: job {id} finished, exit 0, after 1s]\necho done\ndone"),
        None,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mid_turn_job_notice_replays_in_place_before_and_after_restart() {
    for (step, restart) in [
        (answer("draft"), false),
        (script_call("jobs --result 1"), true),
    ] {
        let directory = temporary();
        let journal = temporary();
        let (broker, mut observed) =
            host_stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
        let models = InterruptibleModel::at_request(
            [
                script_call("echo finished &"),
                step,
                answer("finished"),
                answer("remembered"),
            ],
            2,
        );
        let factory = || Arc::new(Arc::clone(&models)) as Arc<dyn ModelFactory>;
        let runner = journaled_runner(broker.clone(), factory(), journal.path());
        let mut notices = runner.jobs.take_notices();
        let driver = Arc::new(RecordingDriver::default());
        let route = journal_route();
        let run = |runner, inbound| {
            run_session(
                runner,
                route.clone(),
                inbound,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
        };
        let held = tokio::spawn(run(Arc::clone(&runner), message("person said this")));
        models.wait_until_entered().await;
        let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
            .await
            .expect("job finishes")
            .expect("job notice");
        let text = notice.text.clone();
        assert!(text.contains("echo finished\nfinished"), "{text}");
        run(Arc::clone(&runner), notice).await;
        models.release();
        held.await.unwrap();
        assert_eq!(
            models.interrupted.load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        let sent = if restart {
            "finished"
        } else {
            "draft\n\nfinished"
        };
        assert_eq!(driver.replies(), [sent]);
        assert_eq!(capability_listings(&mut observed), 2);
        let saved = only_saved_turn(journal.path(), &route);
        assert!(saved.contains("person said this"), "{saved}");

        let live = models.prompt(2);
        let (role, previous) = &live[live.len() - 2];
        let next = if restart {
            assert_eq!(live.last().unwrap(), &("user".into(), text));
            assert_eq!(role, "tool");
            let result: Value = serde_json::from_str(previous.lines().next().unwrap()).unwrap();
            assert_eq!(result["output"], "finished");
            drop(runner);
            journaled_runner(broker, factory(), journal.path())
        } else {
            assert_eq!(role, "assistant");
            assert_eq!(previous, "draft");
            let shown = format!("{text}\n\n{}", steering_e2e::KEPT);
            assert_eq!(live.last().unwrap(), &("user".into(), shown));
            runner
        };
        run(next, message("what did the job say?")).await;
        let mut expected = live[2..].to_vec();
        expected.extend(transcript(&[
            ("assistant", "finished"),
            (
                "user",
                "[gateway: unmapped participant]\nwhat did the job say?",
            ),
        ]));
        assert_eq!(models.prompt(3)[2..], expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_notice_is_offered_again_without_a_busy_reply() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = BlockedModel::new("done");
    let mut runner =
        Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&models)), 1)).unwrap();
    let (store, _replay) = crate::wake::WakeStore::restored(
        None,
        Vec::new(),
        None,
        Vec::new(),
        crate::config::WakeBounds::default(),
    );
    runner.jobs = Arc::new(
        Jobs::new(1, Arc::clone(&runner.thread_owner)).with_ended_jobs(Arc::clone(&store)),
    );
    let mut arrivals = runner.jobs.take_arrivals();
    let runner = Arc::new(runner);
    let driver = Arc::new(RecordingDriver::default());
    let held = tokio::spawn(run_session(
        Arc::clone(&runner),
        job_route(Duration::from_secs(10), Duration::from_secs(10)),
        message("holding"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    models.wait_until_entered().await;
    let mut foreign = message("foreign");
    foreign.conversation.id = "different".to_owned();
    let admitted = runner.jobs.admit(
        (JobOwner::of(&foreign), foreign.received_at.into_std()),
        crate::wake::Anchor::for_job(&foreign, &journal_route()).unwrap(),
        None,
        Arc::from("make build"),
        &runner.shell_threads,
    );
    drop(admitted.unwrap());
    let Some(crate::jobs::Arrived::Finished(notice, ticket)) = arrivals.recv().await else {
        panic!("the job announces its end");
    };
    assert!(store.next_at().is_none());
    let room_id = notice.message_id.room_id();
    crate::session::run_session_resolving(
        Arc::clone(&runner),
        job_route(Duration::from_secs(10), Duration::from_secs(10)),
        notice,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        (String::new(), None, ticket),
        |_, queued| Some((queued.clone(), String::new())),
    )
    .await;
    assert!(driver.replies().is_empty());
    let again = store.next_at().expect("the notice is offered again");
    let mut offered = store.take_due(again).unwrap().jobs;
    let crate::wake::JobReport::Finished(job) = offered.pop().unwrap().report else {
        panic!("the job ended in this process");
    };
    assert_eq!(job.message("").message_id.room_id(), room_id);
    let records = capture.events_where(
        "job",
        &[
            ("message", "job.notice"),
            ("job.notice.delivery", "reoffered"),
        ],
    );
    assert_eq!(records.len(), 1, "{records:?}");
    models.release();
    held.await.unwrap();
    assert_eq!(driver.replies(), ["done"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_with_no_matching_route_drops_the_notice_once() {
    use tracing::instrument::WithSubscriber as _;
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let routes = Arc::new(RoutingTable::default());
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    let driver = Arc::new(RecordingDriver::default());
    let drivers = Arc::new(BTreeMap::from([(
        "dev".to_owned(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )]));
    let (_sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = tokio::spawn(
        crate::serve(
            Arc::clone(&runner),
            routes,
            Arc::new(BTreeMap::new()),
            drivers,
            Arc::new(Vec::new()),
            receiver,
            async move {
                stopped.await.ok();
            },
            Duration::from_secs(2),
        )
        .with_current_subscriber(),
    );
    drop(admitted(&runner.jobs, "a", "job").unwrap());
    until(Duration::from_secs(2), || {
        !capture
            .events_where(
                "job",
                &[
                    ("message", "job.notice"),
                    ("job.notice.delivery", "dropped"),
                ],
            )
            .is_empty()
    })
    .await;
    assert_eq!(
        capture
            .events_where(
                "job",
                &[
                    ("message", "job.notice"),
                    ("job.notice.delivery", "dropped")
                ]
            )
            .len(),
        1
    );
    assert!(driver.replies().is_empty());
    assert_eq!(models.requests(), 0);
    stop.send(()).unwrap();
    service.await.unwrap();
}

#[test]
fn a_full_notice_channel_drops_once_without_blocking_job_completion() {
    let (capture, _guard) = capture_spans();
    let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(16)));
    for job in ["first", "second", "third"] {
        drop(admitted(&jobs, "a", job).unwrap());
    }
    let records = capture.events_where(
        "job",
        &[
            ("message", "job.notice"),
            ("job.notice.delivery", "dropped"),
        ],
    );
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(jobs.free_permits(), 1);
}

#[test]
fn leftover_notices_and_person_steers_become_separate_followups() {
    let gate = crate::session::SessionGate::new(1);
    let route = job_route(Duration::from_secs(10), Duration::from_secs(10));
    let original = message("person");
    let admission = match gate.admit(
        &route,
        original,
        crate::collection::Dispositions::new(Vec::new()),
    ) {
        crate::session::Admit::Admitted(admission, _, _) => admission,
        crate::session::Admit::Steered
        | crate::session::Admit::Queued
        | crate::session::Admit::Waiting(_)
        | crate::session::Admit::Full(..)
        | crate::session::Admit::Saturated(..) => panic!("original admitted"),
    };
    let notice = notice_for(&message("person"), 11);
    assert!(matches!(
        gate.admit(
            &route,
            notice,
            crate::collection::Dispositions::new(Vec::new())
        ),
        crate::session::Admit::Steered
    ));
    assert!(matches!(
        gate.admit(
            &route,
            message("person's steer"),
            crate::collection::Dispositions::new(Vec::new())
        ),
        crate::session::Admit::Steered
    ));
    let (admission, first) = admission.next_or_release().expect("the notice follows");
    assert!(matches!(first.message.message_id, MessageId::Job { .. }));
    assert!(!first.message.text.contains("person's steer"));
    let key = (
        first.message.transport.clone(),
        first.message.conversation.key(),
    );
    assert!(gate.take_steers(&key).is_empty());
    let (admission, second) = admission
        .next_or_release()
        .expect("the person follows separately");
    assert!(matches!(second.message.message_id, MessageId::Native(_)));
    assert!(second.message.text.contains("person's steer"));
    assert!(!second.message.text.contains("[gateway: job"));
    assert!(admission.next_or_release().is_none());
}

#[test]
fn another_persons_notice_queues_behind_the_running_turn() {
    let gate = crate::session::SessionGate::new(1);
    let route = job_route(Duration::from_secs(10), Duration::from_secs(10));
    let admission = match gate.admit(
        &route,
        from("a", "running"),
        crate::collection::Dispositions::new(Vec::new()),
    ) {
        crate::session::Admit::Admitted(admission, _, _) => admission,
        crate::session::Admit::Steered
        | crate::session::Admit::Queued
        | crate::session::Admit::Waiting(_)
        | crate::session::Admit::Full(..)
        | crate::session::Admit::Saturated(..) => panic!("first person admitted"),
    };
    let second = from("b", "starting job");
    let notice = notice_for(&second, 12);
    assert!(matches!(
        gate.admit(
            &route,
            notice,
            crate::collection::Dispositions::new(Vec::new())
        ),
        crate::session::Admit::Queued
    ));
    let (_, followup) = admission
        .next_or_release()
        .expect("other person's notice follows");
    assert!(matches!(followup.message.message_id, MessageId::Job { .. }));
    assert_eq!(followup.message.subject, second.subject);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_past_max_jobs_runs_on_the_turn_without_taking_a_session_permit() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("sleep 30 &\necho here &\necho status=$?; wait $!; jobs --result $!"),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&runner),
        job_route(Duration::from_secs(30), Duration::from_secs(30)),
        message("two"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let tool = models
        .prompt(1)
        .into_iter()
        .find(|(role, _)| role == "tool")
        .map(|(_, text)| text)
        .expect("the script's output");
    assert!(
        tool.contains("the only background slot is busy, so this job runs in the foreground"),
        "{tool}"
    );
    assert!(tool.contains("[2]\nstatus=0\nhere\n"), "{tool}");
    let result: Value =
        serde_json::from_str(tool.lines().find(|line| line.starts_with('{')).unwrap()).unwrap();
    assert_eq!(result["output"], "here");
    assert_eq!(result["id"], 2);
    assert!(
        runner
            .gate
            .admit_probe(("dev".to_owned(), "elsewhere".to_owned()))
            .is_some(),
        "a running job holds a session permit"
    );
    let owner = JobOwner::of(&message("two"));
    runner.jobs.kill(&owner, JobId::new(1)).expect("kill");
    let [row, here] = settled(&runner.jobs, &owner, Duration::from_secs(5))
        .await
        .try_into()
        .expect("both jobs");
    assert_eq!(finished(&row).0, JobOutcome::Killed);
    assert_eq!(finished(&here).0, JobOutcome::Succeeded);
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_returns_the_last_jobs_exit_and_bare_wait_covers_all_started_jobs() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call(
            "sleep 1 && echo first && false & echo second & wait; echo status=$?; wait %1; echo first=$?",
        ),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&runner),
        job_route(Duration::from_secs(10), Duration::from_secs(10)),
        message("wait"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let output = models
        .prompt(1)
        .into_iter()
        .find(|(role, _)| role == "tool")
        .unwrap()
        .1;
    assert_eq!(
        output,
        "[1]\n[2]\nfirst\nsecond\nstatus=0\nfirst=1\n[failed, script continued: job 1 exit 1]\n[exit code: 0]"
    );
    assert_eq!(runner.jobs.free_permits(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn job_results_keep_their_own_images_for_later_provider_inputs() {
    use dekopon_broker_protocol::AssetSend;
    let directory = temporary();
    let (broker, mut observed) = stub_broker_assets(
        directory.path(),
        vec![
            plain_response(probe_listing()),
            plain_response(probe_listing()),
            plain_response(probe_listing()),
            plain_response(upper_proposal("moon")),
            asset_response(b"\x89PNG\r\n\x1a\nmoon", "image/png"),
            plain_response(upper_proposal("sun")),
            asset_response(b"\x89PNG\r\n\x1a\nsun", "image/png"),
            plain_response(upper_proposal("send")),
            plain_response(ResponseEnvelope::invocation(
                record_success(),
                vec![],
                vec![],
                vec![AssetSend::Unnamed(2), AssetSend::Unnamed(1)],
            )),
        ],
    )
    .await;
    let models = ModelScript::new([
        script_call(
            "sleep 2 && probe upper --text sun & sun=$!; sleep 1 && probe upper --text moon & moon=$!; wait; jobs --result $sun; jobs --result $moon; jobs --result $sun",
        ),
        script_call("probe send chat-asset:2 chat-asset:1"),
        answer("both"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let driver = Arc::new(RecordingDriver::default());
    let mut route = job_route(Duration::from_secs(10), Duration::from_secs(10));
    route.limits.max_capability_calls = 16;
    run_session(
        runner,
        route,
        message("draw"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let output = tool_message(&models, 1);
    let results = output
        .lines()
        .filter(|line| line.starts_with('{'))
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(results.len(), 3, "{output}");
    assert_eq!(results[0], results[2]);
    for (result, id, reference) in [
        (&results[0], 1, "chat-asset:2"),
        (&results[1], 2, "chat-asset:1"),
    ] {
        assert_eq!(result["id"], id);
        assert_eq!(result["assets"], json!([reference]));
        assert_eq!(result["exit"], 0);
    }
    let mut calls = Vec::new();
    while let Ok(request) = observed.try_recv() {
        if let BrokerRequest::Run {
            argv,
            assets,
            sends_remaining,
            ..
        } = request.request
        {
            calls.push((argv, assets, sends_remaining));
        }
    }
    assert_eq!(calls.len(), 3);
    for (call, name) in calls.iter().zip(["moon", "sun"]) {
        assert_eq!(
            call.0.last(),
            Some(&dekopon_broker_protocol::Arg::Text(name.to_owned()))
        );
        assert_eq!(call.2, 0);
    }
    assert_eq!(
        calls[2]
            .1
            .iter()
            .map(|asset| (asset.id, asset.bytes))
            .collect::<Vec<_>>(),
        [(2, Some(11)), (1, Some(12))]
    );
    assert_eq!(driver.image_bytes(), [vec![11, 12]]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_foreground_image_belongs_to_its_job_and_reports_retention_failures() {
    for nested in [true, false] {
        for retained in [true, false] {
            let directory = temporary();
            let mut responses = vec![plain_response(probe_listing())];
            if nested {
                responses.push(plain_response(probe_listing()));
            }
            responses.extend([
                plain_response(upper_proposal("moon")),
                asset_response(b"\x89PNG\r\n\x1a\nmoon", "image/png"),
            ]);
            let (broker, _) = stub_broker_assets(directory.path(), responses).await;
            let script = if nested {
                "{ probe upper --text moon & wait; jobs --result $!; } & wait; jobs --result $!"
            } else {
                "probe upper --text moon & wait; jobs --result $!"
            };
            let models = ModelScript::new([script_call(script), answer("done")]);
            let mut runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
            if !retained {
                Arc::get_mut(&mut runner).unwrap().assets =
                    Arc::new(AssetStore::with_retention(1, Duration::from_secs(60), 0));
            }
            let held = (!nested).then(|| admitted(&runner.jobs, "other", "held").unwrap());
            let output = tool_output_of(
                &runner,
                &models,
                job_route(Duration::from_secs(10), Duration::from_secs(10)),
                message("draw"),
            )
            .await;
            drop(held);
            let results = output
                .lines()
                .filter(|line| line.starts_with('{'))
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results.len(), if nested { 2 } else { 1 }, "{output}");
            let job = &results[0];
            assert_eq!(job["id"], 2, "{output}");
            assert_eq!(job["exit"], 0);
            if retained {
                assert_eq!(job["assets"], json!(["chat-asset:1"]), "{output}");
                assert!(job.get("asset_errors").is_none());
            } else {
                assert_eq!(job["assets"], json!([]));
                assert_eq!(
                    job["asset_errors"],
                    json!([format!(
                        "job asset 1: {}",
                        dekopon_model::asset::BlobError::Disabled
                    )]),
                    "{output}"
                );
                assert!(!output.contains("stored bytes"), "{output}");
            }
            if nested {
                assert_eq!(results[1]["assets"], json!([]), "{output}");
                assert!(results[1].get("asset_errors").is_none());
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_releases_an_evicted_job_after_publishing_its_files() {
    let directory = temporary();
    let (broker, _) = host_stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call(&format!(
            "{{ echo first > x & for i in {}; do true & done; }} 2>/dev/null; wait; echo refused=$?; cat x; wait; echo status=$?",
            "a ".repeat(256)
        )),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    runner.jobs.seal();
    let mut route = job_route(Duration::from_secs(30), Duration::from_secs(60));
    route.limits.max_capability_calls = 260;
    let output = tool_output_of(&runner, &models, route, message("eviction")).await;
    assert_eq!(
        output,
        "no job 1 of yours in this chat. `jobs` lists them.\nrefused=1\nfirst\nstatus=0\n[exit code: 0]"
    );
    assert_eq!(
        runner.jobs.list(&JobOwner::of(&message("eviction"))).len(),
        256
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_batch_leaves_earlier_results_readable() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call(
            "echo first > /tmp/x & wait $!; cat /tmp/x; echo second & wait; echo second=$?; echo third & wait; echo third=$?; jobs --result $!; jobs --result 1; echo first=$?",
        ),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    let output = tool_output_of(
        &runner,
        &models,
        job_route(Duration::from_secs(10), Duration::from_secs(10)),
        message("batches"),
    )
    .await;
    assert!(
        output.starts_with("[1]\nfirst\n[2]\nsecond\nsecond=0\n[3]\nthird\nthird=0\n"),
        "{output}"
    );
    assert!(output.contains("first=0"), "{output}");
    let result: Value =
        serde_json::from_str(output.lines().find(|line| line.starts_with('{')).unwrap()).unwrap();
    assert_eq!(
        result,
        json!({
            "id":3, "exit":0, "output":"third", "outcome":"succeeded", "truncated":false,
            "assets":[], "bytes":6, "lines":1, "kept":{"nowhere":"within the spool threshold"}
        })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_inline_job_cut_to_fit_a_notice_stays_whole_in_result_json() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("i=0; while [ $i -lt 2100 ]; do echo 0123456789-$i; i=$((i+1)); done &"),
        answer("started"),
        script_call("jobs --result %1"),
        answer("collected"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    let mut notices = runner.jobs.take_notices();
    let route = || job_route(Duration::from_secs(10), Duration::from_secs(10));
    tool_output_of(&runner, &models, route(), message("start")).await;
    let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(notice.text.contains("0123456789-2099"));
    assert!(notice.text.contains(" tokens truncated…"));
    assert!(!notice.text.contains("0123456789-1050"));
    let output = tool_output_of(&runner, &models, route(), notice).await;
    let result: Value = serde_json::from_str(output.lines().next().unwrap()).unwrap();
    assert_eq!(result["truncated"], false);
    let text = result["output"].as_str().unwrap();
    assert!(text.starts_with("0123456789-0\n"));
    assert!(text.ends_with("0123456789-2099"));
    assert!(text.contains("0123456789-1050"));
}

#[test]
fn only_the_starting_person_and_conversation_can_read_a_finished_result() {
    use dekopon_shell::JobRefusal;
    let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(16)));
    let run = admitted(&jobs, "a", "work").unwrap();
    let id = JobId::new(1);
    let JobRead::Running(output) = jobs.result(&owned_by("a"), id, None).unwrap() else {
        panic!("expected a running job");
    };
    assert_eq!(output.fit(|_| true).unwrap(), (String::new(), false));
    let mut elsewhere = from("a", "work");
    elsewhere.conversation.id = "elsewhere".to_owned();
    let check_owner = || {
        for owner in [owned_by("b"), JobOwner::of(&elsewhere)] {
            assert_eq!(
                jobs.result(&owner, id, None).unwrap_err(),
                JobRefusal::NotYours(id)
            );
        }
    };
    check_owner();
    drop(run);
    let JobRead::Finished(abandoned) = jobs.result(&owned_by("a"), id, None).unwrap() else {
        panic!("expected an abandoned job");
    };
    assert_eq!(abandoned.outcome, JobOutcome::Failed);
    assert_eq!(abandoned.exit, ExitCode::FAILURE);
    assert!(!abandoned.output.fit(|_| true).unwrap().0.is_empty());
    check_owner();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_reply_manages_the_jobs_its_channel_mention_started() {
    const ROOT: &str = "1700000000.000001";
    let socket = spawn_socket_mock(vec![
        events_envelope(
            "mention",
            app_mention("u9xyz", ROOT, None, "<@u0botbot> start the checks"),
        ),
        events_envelope(
            "reply",
            app_mention(
                "u9xyz",
                "1700000000.000002",
                Some(ROOT),
                "<@u0botbot> how did they go?",
            ),
        ),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url]));
    let mut transport = slack(&http.base);
    transport.connect().await.unwrap();
    let mention = next_message(&mut transport).await;
    let reply = next_message(&mut transport).await;
    assert_eq!(mention.conversation.kind, ConversationKind::Channel);
    assert_eq!(reply.conversation.kind, ConversationKind::Thread);

    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("echo green & sleep 30 &"),
        answer("started"),
        script_call(
            "wait 1; echo waited=$?; jobs; jobs --result 1; kill -9 2; echo killed=$?; wait 2; jobs",
        ),
        answer("collected"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let route = || job_route(Duration::from_secs(60), Duration::from_secs(60));
    tool_output_of(&runner, &models, route(), mention).await;
    let output = tool_output_of(&runner, &models, route(), reply).await;
    assert!(output.contains("waited=0\n"), "{output}");
    assert!(output.contains("[1] succeeded exit 0"), "{output}");
    assert!(output.contains("[2] running"), "{output}");
    let result: Value = output
        .lines()
        .find_map(|line| serde_json::from_str(line).ok())
        .unwrap_or_else(|| panic!("{output}"));
    assert_eq!(result["id"], 1);
    assert_eq!(result["output"], "green");
    assert!(output.contains("killed=0\n"), "{output}");
    assert!(output.contains("[2] killed exit"), "{output}");
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_a_persons_jobs_does_not_stop_someone_elses() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let models = ModelScript::new([script_call("sleep 5 &"), answer("done")]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&runner),
        job_route(Duration::from_secs(10), Duration::from_secs(10)),
        message("start"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let routes = job_routes(directory.path(), None).await;
    Dispatcher::new(&runner, &routes).press_stop(&cancel(SUBJECT, CancelVia::NativeStop));
    let rows = settled(
        &runner.jobs,
        &JobOwner::of(&message("start")),
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(finished(&rows[0]).0, JobOutcome::Cancelled);
    assert_eq!(runner.jobs.free_permits(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_self_restarting_job_chain_ends_at_the_root_jobs_deadline() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(12, &["cli-probe.upper"])).await;
    let models = ModelScript::new([script_call("f() { sleep 1; f & }; f &"), answer("looping")]);
    let runner = runner(broker, Arc::clone(&models), 1);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&runner),
        job_route(Duration::from_secs(30), Duration::from_millis(3_000)),
        message("loop"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    let rows = runner.jobs.list(&JobOwner::of(&message("loop")));
    assert!(!rows.is_empty());
    for row in &rows {
        let (outcome, _) = finished(row);
        assert!(
            matches!(outcome, JobOutcome::Deadline | JobOutcome::Succeeded),
            "{row:?}"
        );
    }
    assert!(
        rows.iter()
            .any(|row| finished(row).0 == JobOutcome::Deadline),
        "{rows:?}"
    );
}

pub(super) struct ProbeInvoker(pub(super) JobContext);

impl CapabilityInvoker for ProbeInvoker {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn job_control(&self) -> Option<&dyn dekopon_shell::JobControl> {
        Some(&self.0)
    }

    fn invoke(
        &self,
        _: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        CapabilityCallResult::Succeeded
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_background_failure_reaches_the_notice_and_later_scripts_outside_the_output() {
    let directory = temporary();
    let listing = ResponseEnvelope::capabilities(Vec::new(), vec!["gh".into()], BTreeMap::new());
    let (broker, _observed) =
        host_stub_broker(directory.path(), vec![listing, rendered("", "refused", 3)]).await;
    let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(16)));
    let mut notices = jobs.take_notices();
    let inbound = message("run");
    let anchor = crate::wake::Anchor::for_job(&inbound, &route(model_config())).unwrap();
    let limits = dekopon_process::Limits::default();
    let invoker = ProbeInvoker(JobContext::for_turn(
        Arc::clone(&jobs),
        &inbound,
        anchor,
        broker,
        limits,
    ));
    let shell = dekopon_shell::Interpreter::new(limits, dekopon_test_support::shell_threads());
    let run = |script| tokio::task::block_in_place(|| shell.run(script, &invoker));
    assert_eq!(run("gh search | jq . &").output, "[1]");
    let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        notice
            .text
            .starts_with("[gateway: job 1 finished, exit 0, after "),
        "{}",
        notice.text
    );
    assert!(
        notice
            .text
            .ends_with("\n[failed, script continued: gh exit 3]\nrefused"),
        "{}",
        notice.text
    );
    for script in ["wait 1", "jobs --result 1 | cat"] {
        let outcome = run(script);
        assert_eq!(
            outcome.failed_commands.line().as_deref(),
            Some("[failed, script continued: job 1: gh exit 3]")
        );
        assert!(!outcome.output.contains("failed"), "{outcome:?}");
        if script == "wait 1" {
            assert_eq!(outcome.output, "refused");
        } else {
            let result: Value = serde_json::from_str(&outcome.output).unwrap();
            assert_eq!(result["output"], "refused");
        }
    }
    jobs.thread_owner.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn running_results_keep_the_window_the_notice_and_the_full_wait() {
    for (script, bytes, lines, cut) in [
        ("{ echo first; probe gate; echo second; } &", 6, 1, false),
        (
            r#"{ awk 'BEGIN { for (i=0; i<40; i++) printf "%01023d\n", i }'; probe gate; } &"#,
            40960,
            40,
            true,
        ),
    ] {
        let directory = temporary();
        let gate = Arc::new(HeldRun::default());
        let (broker, _observed) = scripted_broker(
            directory.path(),
            vec![
                plain_response(probe_listing()),
                plain_response(rendered("", "", 0)),
            ],
            &[],
            Some(Arc::clone(&gate)),
        )
        .await;
        let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(16)));
        let mut notices = jobs.take_notices();
        let inbound = message("run");
        let anchor = crate::wake::Anchor::for_job(&inbound, &route(model_config())).unwrap();
        let limits = dekopon_process::Limits::default();
        let invoker = ProbeInvoker(JobContext::for_turn(
            Arc::clone(&jobs),
            &inbound,
            anchor,
            broker,
            limits,
        ));
        let shell = dekopon_shell::Interpreter::new(limits, dekopon_test_support::shell_threads());
        let framed = shell.clone().with_tool_output(Default::default());
        let started = tokio::task::block_in_place(|| framed.run(script, &invoker));
        assert_eq!(started.output, "[1]");
        tokio::time::timeout(Duration::from_secs(10), gate.reached.notified())
            .await
            .unwrap();
        let read = || {
            let result = tokio::task::block_in_place(|| shell.run("jobs --result 1", &invoker));
            assert_eq!(result.exit_code, ExitCode::SUCCESS, "{result:?}");
            serde_json::from_str::<serde_json::Value>(&result.output).unwrap()
        };
        let live = read();
        assert_eq!(read(), live);
        assert_eq!(live["outcome"], "running");
        assert_eq!(live.get("exit"), Some(&serde_json::Value::Null));
        assert_eq!(live["bytes"], bytes);
        assert_eq!(live["lines"], lines);
        assert_eq!(live["truncated"], cut);
        assert_eq!(live["assets"], json!([]));
        assert_eq!(live["kept"], json!({"nowhere": "job still running"}));
        gate.release.notify_one();
        let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
            .await
            .unwrap()
            .unwrap();
        let done = read();
        assert_eq!(done["outcome"], "succeeded");
        assert_eq!(done["exit"], 0);
        if cut {
            let window = |value: &serde_json::Value| {
                value["output"]
                    .as_str()
                    .unwrap()
                    .split_once("\n[incomplete:")
                    .unwrap()
                    .0
                    .to_owned()
            };
            assert!(window(&live).contains("tokens truncated"));
            assert!(window(&live).ends_with("39"));
            assert_eq!(window(&live), window(&done));
        } else {
            assert_eq!(live["output"], "first");
            assert!(notice.text.ends_with("first\nsecond"), "{}", notice.text);
            assert_eq!(
                tokio::task::block_in_place(|| shell.run("wait 1; wait 1", &invoker)).output,
                "first\nsecond"
            );
            assert_eq!(done["output"], "first\nsecond");
        }
    }
}

fn checking(
    run: &ScopedRun,
    anchor: crate::wake::Anchor,
    broker: ResolvedBroker,
    limits: dekopon_process::Limits,
) -> JobContext {
    let runtime = tokio::runtime::Handle::current();
    JobContext::from_probe(
        run,
        anchor,
        broker,
        runtime,
        limits,
        crate::follow::BidTime::now(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_a_probe_starts_attests_as_a_probe() {
    let directory = temporary();
    let (broker, mut observed) =
        host_stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let jobs = Arc::new(Jobs::new(2, crate::threads::Owner::new(16)));
    let inbound = message("watch");
    let route = route(model_config());
    let anchor = crate::wake::Anchor::for_job(&inbound, &route).expect("an anchor");
    let run = ScopedRun::begin(Arc::clone(&jobs));
    let context = checking(&run, anchor, broker, dekopon_process::Limits::default());
    let outcome = tokio::task::spawn_blocking(move || {
        dekopon_shell::Interpreter::new(
            dekopon_process::Limits::default(),
            dekopon_test_support::shell_threads(),
        )
        .run("true & wait; echo status=$?", &ProbeInvoker(context))
    })
    .await
    .expect("the probe script joins");
    assert_eq!(outcome.output, "[1]\nstatus=0");
    assert_eq!(job_triggers(&mut observed), [Trigger::Probe]);
}

pub(super) fn subject_named(name: &str) -> Subject {
    let number = if name == "a" {
        "16030000001"
    } else {
        "16030000002"
    };
    Subject::telephone(number).expect("a telephone subject")
}

fn admitted(
    jobs: &Arc<Jobs>,
    subject_text: &str,
    text: &str,
) -> Result<crate::jobs::JobRun, dekopon_shell::JobRefusal> {
    let mut inbound = message(subject_text);
    inbound.subject =
        dekopon_core::AttestedSubject::one(subject_named(subject_text)).expect("one-form subject");
    let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).expect("an anchor");
    jobs.admit(
        (JobOwner::of(&inbound), inbound.received_at.into_std()),
        anchor,
        None,
        Arc::from(text),
        &dekopon_test_support::shell_threads(),
    )
    .map(|admitted| admitted.run)
}

#[derive(Clone, Copy)]
enum Unanswerable {
    NoRoute,
    JobKilled,
    InvitationLapsed,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_no_turn_can_take_is_let_go() {
    use crate::children::tests::{direct, route, routes};
    use tracing::instrument::WithSubscriber as _;
    let table = routes().await;
    for (why, outcome) in [
        (Unanswerable::NoRoute, "route-lost"),
        (Unanswerable::JobKilled, "stopped"),
        (Unanswerable::InvitationLapsed, "follow-inactive"),
    ] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
        let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
        runner.follow = Some(Arc::new(crate::follow::FollowTable::restored(
            None,
            Vec::new(),
            SystemTime::now(),
        )));
        let runner = Arc::new(runner);
        let bound = route(&table, "writer");
        let mut inbound = message_from(crate::children::tests::SUBJECT, "start");
        inbound.conversation = direct("second");
        let routes = match why {
            Unanswerable::NoRoute => Arc::default(),
            Unanswerable::JobKilled => Arc::clone(&table),
            Unanswerable::InvitationLapsed => {
                inbound.message_id = MessageId::Follow("start".into(), 7);
                Arc::clone(&table)
            }
        };
        let owner = JobOwner::of(&inbound);
        let _run = runner
            .jobs
            .admit(
                (owner.clone(), inbound.received_at.into_std()),
                crate::wake::Anchor::for_job(&inbound, &bound).unwrap(),
                None,
                Arc::from("sleep 5"),
                &dekopon_test_support::shell_threads(),
            )
            .map(|admitted| admitted.run)
            .expect("job admitted");
        let id = runner.jobs.list(&owner)[0].id;
        let (asker, _subagent) =
            crate::children::tests::attached(&runner.jobs, crate::calls::Caller::Job(id));
        let answer = runner.jobs.ask(
            asker.subagent().unwrap(),
            "which release?".to_owned(),
            None,
            None,
        );
        match why {
            Unanswerable::JobKilled => runner.jobs.kill(&owner, id).unwrap(),
            Unanswerable::NoRoute | Unanswerable::InvitationLapsed => {}
        }
        let (_sender, receiver) = dekopon_concurrency::Queue::refusing("gateway.inbound", 1);
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let serving = tokio::spawn(
            crate::serve(
                Arc::clone(&runner),
                routes,
                Arc::default(),
                Arc::default(),
                Arc::default(),
                receiver,
                dekopon_test_support::shutdown_on(stopped),
                Duration::from_secs(1),
            )
            .with_current_subscriber(),
        );
        assert!(answer.expect("question sent").await.is_err());
        stop.send(()).unwrap();
        serving.await.unwrap();
        let let_go = capture.events_where(
            "dekopon_gatewayd",
            &[
                ("message", "gateway.input.disposition"),
                ("outcome", outcome),
            ],
        );
        assert_eq!(let_go.len(), 1, "{outcome}");
    }
}

pub(super) fn owned_by(subject_text: &str) -> JobOwner {
    let mut inbound = message(subject_text);
    inbound.subject =
        dekopon_core::AttestedSubject::one(subject_named(subject_text)).expect("one-form subject");
    JobOwner::of(&inbound)
}

#[test]
fn full_slots_protect_running_jobs_and_admission_preserves_results() {
    let jobs = Arc::new(Jobs::new(2, crate::threads::Owner::new(16)));
    let first = admitted(&jobs, "a", "a").expect("slot");
    let second = admitted(&jobs, "b", "b").expect("slot");
    assert!(admitted(&jobs, "a", "c").is_err());
    drop(first);
    let third = admitted(&jobs, "a", "c").expect("slot");
    let texts = |subject| {
        jobs.list(&owned_by(subject))
            .into_iter()
            .map(|row| row.text.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(texts("a"), ["a", "c"]);
    assert_eq!(texts("b"), ["b"]);
    drop((second, third));
}

#[test]
fn another_persons_twenty_jobs_leave_my_result_until_the_257th_completion() {
    let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(16)));
    let owner = owned_by("a");
    drop(admitted(&jobs, "a", "mine").unwrap());
    let id = JobId::new(1);
    for _ in 0..20 {
        drop(admitted(&jobs, "b", "theirs").unwrap());
    }
    assert!(jobs.result(&owner, id, None).is_ok());
    for _ in 21..256 {
        drop(admitted(&jobs, "b", "theirs").unwrap());
    }
    let next = admitted(&jobs, "b", "next").unwrap();
    assert!(jobs.result(&owner, id, None).is_ok());
    drop(next);
    assert_eq!(
        jobs.result(&owner, id, None),
        Err(dekopon_shell::JobRefusal::NotYours(id))
    );
    assert_eq!(jobs.list(&owned_by("b")).len(), 256);
}

#[test]
fn a_panicking_wait_callback_releases_its_waiter_slot() {
    let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(16)));
    let run = admitted(&jobs, "a", "first").expect("slot");
    let owner = owned_by("a");
    let id = jobs.list(&owner)[0].id;
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            jobs.wait(&owner, &[id], &|| panic!("caller panicked"));
        }))
        .is_err()
    );
    drop(run);
    for _ in 0..256 {
        drop(admitted(&jobs, "b", "next").unwrap());
    }
    assert!(jobs.list(&owner).is_empty());
}

#[test]
fn a_finished_job_keeps_its_row_while_a_wait_is_reading_it() {
    let jobs = Arc::new(Jobs::new(2, crate::threads::Owner::new(16)));
    let waited = admitted(&jobs, "a", "waited").expect("slot");
    drop(admitted(&jobs, "a", "spare").expect("slot"));
    let owner = owned_by("a");
    let id = jobs.list(&owner)[0].id;
    let (parked, on_park) = std::sync::mpsc::channel();
    let (release, on_release) = std::sync::mpsc::channel::<()>();
    let (table, owner) = (&jobs, &owner);
    std::thread::scope(|scope| {
        let waiter = scope.spawn(move || {
            table.wait(owner, &[id], &|| {
                parked.send(()).ok();
                on_release.recv().ok();
                false
            })
        });
        on_park.recv().expect("the wait parks");
        drop(waited);
        for _ in 0..256 {
            drop(admitted(&jobs, "b", "next").unwrap());
        }
        assert!(jobs.result(owner, id, None).is_ok());
        drop(release);
        let answers = waiter.join().expect("the waiter");
        drop(admitted(&jobs, "a", "evict").expect("released row"));
        assert_eq!(
            jobs.result(owner, id, None),
            Err(dekopon_shell::JobRefusal::NotYours(id))
        );
        let [Ok(JobWait::Exited(result))] = answers.as_slice() else {
            panic!("{answers:?}");
        };
        assert_eq!(result.exit, ExitCode::FAILURE);
        assert_eq!(
            result.output.fit(|_| true).unwrap().0,
            "[gateway: the job stopped before it could finish]"
        );
    });
}

pub(super) async fn until(within: Duration, mut reached: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + within;
    while !reached() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "not reached within {within:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub(super) fn from(subject_text: &str, text: &str) -> InboundMessage {
    let mut inbound = message(text);
    inbound.subject =
        dekopon_core::AttestedSubject::one(subject_named(subject_text)).expect("one-form subject");
    inbound
}

fn running(rows: &[JobSummary]) -> bool {
    rows.iter()
        .any(|row| matches!(row.state, JobState::Running { .. }))
}

pub(super) async fn job_routes(directory: &Path, job_timeout_ms: Option<u64>) -> Arc<RoutingTable> {
    let mut document = document(directory);
    if let Some(milliseconds) = job_timeout_ms {
        document["routes"]["/fauxlack/dev/dm"]["limits"] =
            json!({ "backgroundJobMaxRuntimeMs": milliseconds });
    }
    document["sessions"] = json!({ "wakes": {} });
    let config = resolved(directory, &document).await;
    Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("route binds"))
}

pub(super) async fn tool_output_of(
    runner: &Arc<SessionRunner>,
    models: &Arc<ModelScript>,
    route: crate::routes::BoundRoute,
    inbound: InboundMessage,
) -> String {
    let index = models.requests();
    run_session(
        Arc::clone(runner),
        route,
        inbound,
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )
    .await;
    tool_message(models, index + 1)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_word_from_an_unrouted_conversation_still_cancels_its_persons_jobs() {
    let directory = temporary();
    let (runner, routes) = idle_routing_loop(directory.path()).await;
    let mut inbound = message("stop");
    inbound.conversation.kind = ConversationKind::Channel;
    assert!(routes.route(&inbound).is_none(), "the fixture is unrouted");
    let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap();
    let (run, signal) = runner
        .jobs
        .admit(
            (JobOwner::of(&inbound), inbound.received_at.into_std()),
            anchor,
            None,
            Arc::from("sleep 5"),
            &runner.shell_threads,
        )
        .map(|admitted| (admitted.run, admitted.signal))
        .unwrap();
    let mut dispatcher = Dispatcher::new(&runner, &routes);
    dispatcher.dispatch(&["stop".to_owned()], inbound);
    assert!(signal.is_cancelled());
    drop(run);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_stop_word_ends_its_persons_running_turn_and_job_but_not_anothers_job() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("sleep 3600 &"),
        answer("b started"),
        script_call("sleep 3600 & { true & sleep 3600; } &"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 2, 2);
    let routes = job_routes(directory.path(), Some(3_600_000)).await;
    let driver = Arc::new(RecordingDriver::default());
    let turn = || job_route(Duration::from_secs(3600), Duration::from_secs(3600));
    run_session(
        Arc::clone(&runner),
        turn(),
        from("b", "start b"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let a_turn = tokio::spawn(run_session(
        Arc::clone(&runner),
        turn(),
        from("a", "start a"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    let (a, b) = (owned_by("a"), owned_by("b"));
    until(Duration::from_secs(10), || {
        runner.jobs.list(&a).len() == 2 && running(&runner.jobs.list(&b))
    })
    .await;
    let drivers = BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(drivers);
    dispatcher.dispatch(&["stop".to_owned()], from("a", "stop"));
    tokio::time::timeout(Duration::from_secs(2), a_turn)
        .await
        .expect("the stop word ends A's turn")
        .expect("A's turn joins");
    while dispatcher.sessions.join_next().await.is_some() {}
    let rows = settled(&runner.jobs, &a, Duration::from_secs(2)).await;
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(finished(&rows[0]).0, JobOutcome::Cancelled);
    assert_eq!(finished(&rows[1]).0, JobOutcome::Succeeded);
    assert_eq!(finished(&rows[2]).0, JobOutcome::Cancelled);
    assert!(running(&runner.jobs.list(&b)), "B's job keeps running");
    let stopped = format!("reply:{}", crate::session::STOPPED_REPLY);
    assert_eq!(
        driver
            .rendered()
            .iter()
            .filter(|event| **event == stopped)
            .count(),
        1,
        "{:?}",
        driver.rendered()
    );
    runner.jobs.seal();
}

#[test]
fn serve_shutdown_cancels_a_sleeping_job_whose_thread_exits_within_two_seconds() {
    let directory = temporary();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let owner = JobOwner::of(&message("start"));
    let (runner, service, _transport) = runtime.block_on(async {
        let routes = job_routes(directory.path(), Some(3_600_000)).await;
        let (broker, _observed) =
            host_stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
        let models = ModelScript::new([script_call("sleep 3600 &"), answer("started")]);
        let runner = runner_with_jobs(broker, models, 1, 2);
        let driver = Arc::new(RecordingDriver::default());
        let drivers = Arc::new(BTreeMap::from([(
            "dev".to_owned(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )]));
        let (transport, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
        let service = tokio::spawn(crate::serve(
            Arc::clone(&runner),
            routes,
            Arc::new(BTreeMap::new()),
            drivers,
            Arc::new(Vec::new()),
            receiver,
            async move {
                stopped.await.ok();
            },
            Duration::from_secs(5),
        ));
        transport
            .send(TransportEvent::Message(Box::new(message("start"))))
            .await
            .expect("serve receives");
        until(Duration::from_secs(10), || {
            driver.replies() == ["started"] && running(&runner.jobs.list(&owner))
        })
        .await;
        (runner, service, transport)
    });
    let shutdown = Instant::now();
    stop.send(()).expect("serve is listening");
    let outcome = runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(5), service).await })
        .expect("serve returns within its grace")
        .expect("serve joins");
    assert!(matches!(outcome, crate::ServeOutcome::Shutdown));
    let (joined, on_joined) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(runtime);
        joined.send(()).ok();
    });
    on_joined
        .recv_timeout(Duration::from_secs(2).saturating_sub(shutdown.elapsed()))
        .expect("every blocking thread, the job's included, exits within 2 s of shutdown");
    let [row] = runner.jobs.list(&owner).try_into().expect("one job");
    assert_eq!(finished(&row).0, JobOutcome::Cancelled);
    assert_eq!(runner.jobs.free_permits(), 2);
}

fn denied_probe_write() -> ResponseEnvelope {
    ResponseEnvelope::invocation(
        record_result(InvocationOutcome::Denied, Some("policy-denied")),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    )
}

pub(super) fn attested(
    observed: &mut mpsc::UnboundedReceiver<RequestEnvelope>,
) -> (Vec<Trigger>, Vec<Trigger>) {
    let (mut surfaces, mut invocations) = (Vec::new(), Vec::new());
    while let Ok(request) = observed.try_recv() {
        match request.request {
            BrokerRequest::Capabilities {
                attestation:
                    Some(Attestation {
                        scope: Some(scope), ..
                    }),
                ..
            } => surfaces.push(scope.trigger),
            BrokerRequest::Invoke {
                attestation:
                    Some(Attestation {
                        scope: Some(scope), ..
                    }),
                ..
            }
            | BrokerRequest::Run {
                attestation:
                    Some(Attestation {
                        scope: Some(scope), ..
                    }),
                ..
            } => invocations.push(scope.trigger),
            BrokerRequest::Capabilities { .. }
            | BrokerRequest::Run { .. }
            | BrokerRequest::Invoke { .. }
            | BrokerRequest::CarryWorkspace { .. }
            | BrokerRequest::ManageSpools { .. }
            | BrokerRequest::SpoolOutput { .. }
            | BrokerRequest::ResolveWriter { .. }
            | BrokerRequest::SignAwsPost { .. }
            | BrokerRequest::WouldPass { .. }
            | BrokerRequest::UpcallResult { .. }
            | BrokerRequest::ObserveGeneration => {}
        }
    }
    (surfaces, invocations)
}

fn watching(
    broker: ResolvedBroker,
    models: &Arc<ModelScript>,
    store: &Arc<crate::wake::WakeStore>,
) -> Arc<SessionRunner> {
    let mut runner = Arc::into_inner(runner_with_jobs(broker, Arc::clone(models), 2, 2))
        .expect("a fresh runner has one owner");
    runner.wakes = Some(Arc::clone(store));
    Arc::new(runner)
}

fn watch(script: &str) -> AssistantTurn {
    script_call(&format!(
        "wake when '{}' --every 1m --for 1h 'tell them'",
        script.replace('\'', "'\\''")
    ))
}

async fn tick_once(
    runner: &Arc<SessionRunner>,
    routes: &Arc<RoutingTable>,
    store: &Arc<crate::wake::WakeStore>,
) {
    let tick = store
        .take_due(std::time::SystemTime::now() + Duration::from_secs(61))
        .expect("readable")
        .ticks
        .pop()
        .expect("the watch is due");
    let mut ticks = tokio::task::JoinSet::new();
    crate::spawn_tick(runner, routes, None, store, &mut ticks, tick).expect("tick admitted");
    assert!(matches!(
        ticks.join_next().await,
        Some(Ok(crate::wake::TickEnd {
            result: crate::wake::TickResult::Rearmed | crate::wake::TickResult::Gone,
            ..
        }))
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_jobs_a_watch_starts_in_baseline_and_tick_attest_as_probes_and_observe_policy_denials()
{
    let directory = temporary();
    let routes = job_routes(directory.path(), Some(60_000)).await;
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            probe_listing(),
            probe_listing(),
            upper_proposal("x"),
            denied_probe_write(),
            probe_listing(),
            probe_listing(),
            upper_proposal("x"),
            denied_probe_write(),
        ],
    )
    .await;
    let script = "probe upper --text x & wait $!; echo job=$?; exit 1";
    let models = ModelScript::new([watch(script), answer("watching")]);
    let store = super::wakes::wake_store(directory.path());
    let runner = watching(broker, &models, &store);
    let inbound = super::wakes::slack_message("watch it");
    let route = routes.route(&inbound).cloned().expect("routed");
    let receipt = tool_output_of(&runner, &models, route, inbound.clone()).await;
    let denied = format!("job={}", ExitCode::DENIED.get());
    assert!(receipt.contains(&denied), "{receipt}");
    tick_once(&runner, &routes, &store).await;
    assert!(last_check(&store).contains(&denied));
    assert!(runner.jobs.list(&JobOwner::of(&inbound)).is_empty());
    assert_eq!(
        attested(&mut observed),
        (
            vec![
                Trigger::Message,
                Trigger::Probe,
                Trigger::Probe,
                Trigger::Probe,
                Trigger::Probe
            ],
            vec![Trigger::Probe, Trigger::Probe]
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn watch_baseline_and_tick_jobs_keep_the_window_without_writing_a_spool() {
    let directory = temporary();
    let routes = job_routes(directory.path(), None).await;
    let listings = (0..7)
        .map(|_| {
            ResponseEnvelope::capabilities(
                vec![capability("fs.read")],
                vec!["fs".into()],
                BTreeMap::new(),
            )
        })
        .collect();
    let (broker, mut observed) = host_stub_broker(directory.path(), listings).await;
    let script = r#"big() { awk 'BEGIN { for (i=0; i<40; i++) printf "%01023d\n", i }'; }
        { { big & wait $!; big; } & outer=$!; wait $outer; } > preview; head -n 1 preview
        for id in $outer $((outer+1)); do
          jobs --result $id | sed -E 's/"output":".*39.n.incomplete:[^"]*"/CUT/'
        done; exit 1"#;
    let models = ModelScript::new([watch(script), answer("watching")]);
    let store = super::wakes::wake_store(directory.path());
    let runner = watching(broker, &models, &store);
    let inbound = super::wakes::slack_message("watch it");
    let route = routes.route(&inbound).cloned().expect("routed");
    let receipt = tool_output_of(&runner, &models, route, inbound).await;
    let check = |printed: &str| {
        for row in [
            r#"CUT,"bytes":40986,"lines":42,"kept":{"nowhere":"checks and digests don't keep full output"},"truncated":true"#,
            r#"CUT,"bytes":40960,"lines":40,"kept":{"nowhere":"checks and digests don't keep full output"},"truncated":true"#,
        ] {
            assert!(printed.contains(row), "{printed}");
        }
    };
    check(&receipt);
    tick_once(&runner, &routes, &store).await;
    check(&last_check(&store));
    while let Ok(request) = observed.try_recv() {
        assert!(!matches!(
            request.request,
            BrokerRequest::SpoolOutput { .. }
        ));
    }
}

fn last_check(store: &crate::wake::WakeStore) -> String {
    use dekopon_agent::wake::{ListedWake, WakeSummary, WatchSummary};
    let watched = super::wakes::slack_message("watch it");
    let anchor = crate::wake::Anchor::for_job(&watched, &journal_route()).unwrap();
    let [watch] = store
        .list_for(&anchor, None, SystemTime::now())
        .try_into()
        .expect("one watch");
    match watch {
        ListedWake::Ahead(WakeSummary {
            watch: Some(WatchSummary::Bounded { last_output, .. }),
            ..
        }) => last_output,
        other @ (ListedWake::Ahead(_) | ListedWake::WaitingItsTurn { .. }) => {
            panic!("not a watch: {other:?}")
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_runs_jobs_side_by_side_with_only_the_watch_grants() {
    let directory = temporary();
    let routes = job_routes(directory.path(), None).await;
    let (broker, _) = host_action_responses(
        directory.path(),
        std::iter::repeat_with(probe_listing).take(7).collect(),
        &["gateway-actions.watch", "gateway-actions.check-watch"],
    )
    .await;
    let models = ModelScript::new([watch("echo a & echo b & wait; exit 1"), answer("watching")]);
    let store = super::wakes::wake_store(directory.path());
    let runner = watching(broker, &models, &store);
    let inbound = super::wakes::slack_message("watch it");
    let route = routes.route(&inbound).cloned().expect("routed");
    let receipt = tool_output_of(&runner, &models, route, inbound).await;
    assert!(receipt.contains("[1]\n[2]\na\nb"), "{receipt}");
    tick_once(&runner, &routes, &store).await;
    assert_eq!(last_check(&store), "[3]\n[4]\na\nb");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_cannot_see_wait_for_or_kill_the_persons_job() {
    let directory = temporary();
    let routes = job_routes(directory.path(), None).await;
    let (broker, _) = host_stub_broker(
        directory.path(),
        std::iter::repeat_with(probe_listing).take(4).collect(),
    )
    .await;
    let check = "jobs -p; kill 1; wait 1; jobs --result 1; kill s7; exit 1";
    let models = ModelScript::new([
        script_call(&format!(
            "sleep 3 && echo mine & wake when '{check}' --every 1m --for 1h 'tell them'"
        )),
        answer("watching"),
    ]);
    let store = super::wakes::wake_store(directory.path());
    let runner = watching(broker, &models, &store);
    let mut notices = runner.jobs.take_notices();
    let inbound = super::wakes::slack_message("watch it");
    let owner = JobOwner::of(&inbound);
    let route = routes.route(&inbound).cloned().expect("routed");
    let refused = ["no job 1 of yours in this chat. `jobs` lists them."; 3].join("\n");
    let receipt = tool_output_of(&runner, &models, route, inbound).await;
    let id = runner.jobs.list(&owner)[0].id;
    let (_, _subagent) =
        crate::children::tests::attached(&runner.jobs, crate::calls::Caller::Job(id));
    let refused = format!("{refused}\nno subagent s7 of yours in this chat. `jobs` lists them.");
    assert!(receipt.contains(&refused), "{receipt}");
    tick_once(&runner, &routes, &store).await;
    assert_eq!(last_check(&store), refused);
    assert!(
        runner.jobs.list(&owner)[0].subagents[0]
            .details
            .remaining
            .is_some()
    );
    assert!(running(&runner.jobs.list(&owner)));
    let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
        .await
        .unwrap()
        .unwrap();
    let (output, subagent) = notice.text.rsplit_once('\n').unwrap();
    assert!(output.ends_with("\nmine"), "{}", notice.text);
    assert!(subagent.starts_with("[s7 local-qwen "), "{subagent}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_a_check_leaves_running_stops_with_it_starts_no_turn_and_is_not_stored() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let routes = job_routes(directory.path(), Some(60_000)).await;
    let (broker, _) = host_stub_broker(
        directory.path(),
        std::iter::repeat_with(probe_listing).take(9).collect(),
    )
    .await;
    let models = ModelScript::new([
        script_call(
            "sleep 60 & wake when 'true & sleep 60 & sleep 0.3; exit 1' --every 1m --for 1h 'tell them'",
        ),
        answer("watching"),
    ]);
    let store = super::wakes::wake_store(directory.path());
    let folder = crate::session::Folder::new(store.durable_for_test().cloned());
    let mut runner = Arc::into_inner(watching(broker, &models, &store)).unwrap();
    runner.jobs =
        Arc::new(Jobs::new(3, Arc::clone(&runner.thread_owner)).with_folder(folder, None));
    let runner = Arc::new(runner);
    let mut notices = runner.jobs.take_notices();
    let mut inbound = super::wakes::slack_message("watch it");
    inbound.received_at = tokio::time::Instant::now();
    let mut route = routes.route(&inbound).cloned().expect("routed");
    route.memory = journal_route().memory;
    route.memory_knobs = journal_route().memory_knobs;
    let stored = || store.durable_for_test().unwrap().names("*").len();
    tool_output_of(&runner, &models, route, inbound).await;
    let ended = |count| {
        capture
            .events_where(
                "job",
                &[("message", "job.finished"), ("job.outcome", "cancelled")],
            )
            .len()
            == count
            && runner.jobs.free_permits() == 2
    };
    until(Duration::from_secs(5), || ended(1)).await;
    assert_eq!(stored(), 1, "only the person's own job");
    tick_once(&runner, &routes, &store).await;
    until(Duration::from_secs(5), || ended(2)).await;
    assert_eq!(stored(), 1, "only the person's own job");
    assert!(notices.try_recv().is_err());
    runner.jobs.seal();
    runner.thread_owner.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_ended_starts_no_job_and_keeps_no_result() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let jobs = Arc::new(Jobs::new(2, crate::threads::Owner::new(16)));
    let anchor = crate::wake::Anchor::for_job(&message("watch"), &journal_route()).unwrap();
    let run = ScopedRun::begin(Arc::clone(&jobs));
    let limits = dekopon_process::Limits::default();
    let invoker = ProbeInvoker(checking(&run, anchor, broker, limits));
    let shell = dekopon_shell::Interpreter::new(limits, dekopon_test_support::shell_threads());
    let shell = |script| tokio::task::block_in_place(|| shell.run(script, &invoker));
    assert_eq!(shell("true & wait; jobs -p").output, "[1]\n1");
    drop(run);
    assert_eq!(shell("jobs -p").output, "");
    let late = shell("sleep 60 & echo started");
    assert!(!late.output.contains("started"), "{late:?}");
    assert_eq!(jobs.free_permits(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_persons_stop_ends_a_job_a_scheduled_check_is_waiting_for() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let jobs = Arc::new(Jobs::new(2, crate::threads::Owner::new(16)));
    let inbound = message("stop");
    let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap();
    let run = ScopedRun::begin(Arc::clone(&jobs));
    let limits = dekopon_process::Limits::default();
    let context = checking(&run, anchor, broker, limits);
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    let check = tokio::task::spawn_blocking(move || {
        tracing::dispatcher::with_default(&dispatch, || {
            dekopon_shell::Interpreter::new(limits, dekopon_test_support::shell_threads())
                .run("sleep 60 & wait", &ProbeInvoker(context))
        })
    });
    let started = || capture.events_where("job", &[("message", "job.started")]);
    until(Duration::from_secs(5), || started().len() == 1).await;
    let stop = crate::transport::CancelRequest::of(&inbound);
    let (stopped, _) = jobs.cancel_owner_work(&stop, crate::transport::OwnerStop::All);
    assert_eq!(stopped.len(), 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    tokio::time::timeout_at(deadline, check)
        .await
        .expect("the check's wait ends")
        .unwrap();
    tokio::time::timeout_at(deadline, jobs.thread_owner.drain())
        .await
        .expect("the job worker exits");
    let starts = started();
    let finishes = capture.events_where("job", &[("message", "job.finished")]);
    let ([start], [finish]) = (starts.as_slice(), finishes.as_slice()) else {
        panic!("expected one start and one finish: {starts:?} {finishes:?}");
    };
    let id = stopped[0].id.to_string();
    assert_eq!(start.field("job.id"), Some(id.as_str()));
    assert_eq!(finish.field("job.id"), Some(id.as_str()));
    assert_eq!(finish.field("job.outcome"), Some("cancelled"));
    drop(run);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_digests_job_reads_only_lasts_across_its_steps_and_ends_with_its_turn() {
    let directory = temporary();
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        std::iter::repeat_with(probe_listing).take(2).collect(),
    )
    .await;
    let models = ModelScript::new([
        script_call("sleep 60 &"),
        script_call("jobs -p"),
        answer("digest"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let mut notices = runner.jobs.take_notices();
    let mut inbound = message("digest");
    inbound.message_id = MessageId::Wake {
        due: std::time::SystemTime::now(),
        id: dekopon_agent::wake::WakeId(1),
        notice: String::new(),
        origin: crate::wake::WakeOrigin::Digest(crate::store::CheckState::Ready),
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
    };
    let route = job_route(Duration::from_secs(10), Duration::from_secs(60));
    tool_output_of(&runner, &models, route, inbound).await;
    assert_eq!(tool_message(&models, 2), "1\n[exit code: 0]");
    until(Duration::from_secs(5), || runner.jobs.free_permits() == 2).await;
    assert!(notices.try_recv().is_err());
    assert_eq!(job_triggers(&mut observed), [Trigger::Probe; 2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn job_words_need_no_grant_and_spend_no_capability_calls() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        std::iter::repeat_with(probe_listing).take(4).collect(),
    )
    .await;
    let models = ModelScript::new([
        script_call(
            "jobs; echo a & echo b & wait; sleep 60 & kill $!; jobs --result 1 | grep -c '\"exit\":0'; jobs",
        ),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 3);
    let mut route = job_route(Duration::from_secs(10), Duration::from_secs(10));
    route.limits.max_capability_calls = 5;
    let output = tool_output_of(&runner, &models, route, message("try")).await;
    assert!(output.contains("[1]\n[2]\na\nb\n[3]\n1\n"), "{output}");
    assert_eq!(
        output
            .matches("This turn has 5 capability calls left.")
            .count(),
        2,
        "{output}"
    );
    assert_eq!(attested(&mut observed).1, []);
}

#[tokio::test(flavor = "multi_thread")]
async fn another_persons_jobs_kill_and_wait_refuse_with_the_same_message() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("sleep 30 &"),
        answer("a"),
        script_call("jobs; echo listed; kill %1; echo kill=$?; wait %1; echo wait=$?; kill s7"),
        answer("b"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let turn = || job_route(Duration::from_secs(10), Duration::from_secs(60));
    tool_output_of(&runner, &models, turn(), from("a", "start")).await;
    let id = runner.jobs.list(&owned_by("a"))[0].id;
    let (_, _subagent) =
        crate::children::tests::attached(&runner.jobs, crate::calls::Caller::Job(id));
    let output = tool_output_of(&runner, &models, turn(), from("b", "meddle")).await;
    assert!(
        output.contains("no subagent s7 of yours in this chat. `jobs` lists them."),
        "{output}"
    );
    assert!(
        runner.jobs.list(&owned_by("a"))[0].subagents[0]
            .details
            .remaining
            .is_some()
    );
    assert!(
        output.contains("capability calls left.\nlisted\n"),
        "{output}"
    );
    assert_eq!(
        output
            .matches("no job 1 of yours in this chat. `jobs` lists them.")
            .count(),
        2,
        "{output}"
    );
    assert!(output.contains("kill=1"), "{output}");
    assert!(output.contains("wait=1"), "{output}");
    assert!(runner.jobs.list(&owned_by("b")).is_empty());
    assert!(running(&runner.jobs.list(&owned_by("a"))));
    runner.jobs.seal();
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_prints_finished_jobs_on_both_sides_of_an_interrupted_job() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("echo first & sleep 30 & echo last & wait; echo after=$?"),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 3);
    let started = Instant::now();
    let output = tool_output_of(
        &runner,
        &models,
        job_route(Duration::from_secs(1), Duration::from_secs(60)),
        message("deadline"),
    )
    .await;
    assert!(started.elapsed() < Duration::from_secs(5), "{output}");
    assert_eq!(
        output,
        "[1]\n[2]\n[3]\nfirst\nlast\njob 2 (sleep 30): still running when this script ended; see `jobs --result 2`\ndekopon-shell: script exceeded its 1000ms deadline\n[exit code: 124]"
    );
    assert!(running(
        &runner.jobs.list(&JobOwner::of(&message("deadline")))
    ));
    runner.jobs.seal();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_wait_example_saves_the_report_after_the_script_times_out() {
    use dekopon_broker_protocol::{Arg, Streams};
    use dekopon_test_support::BrokerFixture;
    use std::io::Read as _;

    let directory = temporary();
    let report = directory.path().join("report.md");
    let path = report.clone();
    let broker = BrokerFixture::scripted(directory.path(), move |request, mut fds| {
        if let BrokerRequest::Capabilities { .. } = &request.request {
            return Some(plain_response(ResponseEnvelope::capabilities(
                vec![capability("fs.write")],
                vec!["fs".into()],
                BTreeMap::new(),
            )));
        }
        let BrokerRequest::Run {
            word,
            argv,
            streams,
            ..
        } = &request.request
        else {
            panic!("expected fs put, got {:?}", request.request)
        };
        assert_eq!(word, "fs");
        assert_eq!(*argv, ["put", "report.md"].map(|arg| Arg::Text(arg.into())));
        let streams = Streams::split_from(&mut fds, *streams).unwrap();
        tokio::task::block_in_place(|| {
            let input = fs::File::from(streams.stdin.unwrap());
            let bytes = std::io::read_to_string(input.take(6)).unwrap();
            fs::write(&path, bytes).unwrap();
        });
        Some(plain_response(invoked(
            "fs.write",
            json!({"path":"report.md"}),
        )))
    });
    let help = dekopon_shell::builtin_pages()
        .find(|page| page.name == "wait")
        .unwrap();
    let script = help
        .text
        .split('`')
        .find(|part| part.contains("fs put"))
        .unwrap();
    let models = ModelScript::new([script_call(script), answer("started")]);
    let endpoint = ResolvedBroker {
        socket_path: broker.socket().to_owned(),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    let runner = runner_with_jobs(endpoint, Arc::clone(&models), 1, 1);
    let inbound = message("report");
    let owner = JobOwner::of(&inbound);
    let route = job_route(Duration::from_secs(1), Duration::from_secs(10));
    let output = tool_output_of(&runner, &models, route, inbound).await;
    assert!(output.ends_with("[exit code: 124]"), "{output}");
    assert!(running(&runner.jobs.list(&owner)));
    assert!(!report.exists());
    let rows = settled(&runner.jobs, &owner, Duration::from_secs(10)).await;
    assert_eq!(
        finished(&rows[0]),
        (JobOutcome::Succeeded, ExitCode::SUCCESS)
    );
    assert_eq!(tokio::fs::read_to_string(report).await.unwrap(), "done\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupted_wait_shows_a_finished_job_and_then_its_deadline() {
    let directory = temporary();
    let (broker, _) = host_stub_broker(directory.path(), Vec::new()).await;
    let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(16)));
    let mut inbound = message("deadline");
    inbound.subject = dekopon_core::AttestedSubject::one(subject_named("a")).unwrap();
    let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap();
    let held = admitted(&jobs, "a", "held").unwrap();
    let limits = dekopon_process::Limits {
        timeout: Duration::from_millis(250),
        ..Default::default()
    };
    let invoker = ProbeInvoker(JobContext::for_turn(jobs, &inbound, anchor, broker, limits));
    let script = format!(
        "{{ {{ for i in 1 2 3 4 5 6; do echo {}; done; }} & }} >log; echo visible & wait 1 2 3",
        "x".repeat(800)
    );
    let shell = dekopon_shell::Interpreter::new(limits, dekopon_test_support::shell_threads());
    let outcome = tokio::task::block_in_place(|| shell.run(&script, &invoker));
    drop(held);
    assert_eq!(outcome.exit_code, ExitCode::TIMEOUT, "{outcome:?}");
    assert!(
        outcome
            .output
            .ends_with("[3]\nvisible\njob 1: still running when this script ended; see `jobs --result 1`\ndekopon-shell: script exceeded its 250ms deadline"),
        "{outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn job_refusals_name_the_command_to_try() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call(
            "sleep 10 & jobs --result 1; kill 1; wait 1; kill %1; echo kill=$?; jobs --result 7; kill 7",
        ),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let output = tool_output_of(
        &runner,
        &models,
        job_route(Duration::from_secs(10), Duration::from_secs(10)),
        message("finished"),
    )
    .await;
    let live: serde_json::Value = serde_json::from_str(output.lines().nth(1).unwrap()).unwrap();
    assert_eq!(live["outcome"], "running");
    assert_eq!(live.get("exit"), Some(&serde_json::Value::Null));
    assert!(
        output.contains("job 1 already finished. `jobs --result 1` has its output."),
        "{output}"
    );
    assert_eq!(
        output
            .matches("no job 7 of yours in this chat. `jobs` lists them.")
            .count(),
        2,
        "{output}"
    );
    assert!(output.contains("kill=1"), "{output}");
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_ends_with_the_room_left_after_listing_running_and_finished_rows() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call(
            "echo A & wait $!\nsleep 1 && echo B & jobs\necho ---\nwait $!\necho C & wait $!\njobs",
        ),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let output = tool_output_of(
        &runner,
        &models,
        job_route(Duration::from_secs(10), Duration::from_secs(10)),
        message("listing"),
    )
    .await;
    let (first, second) = output.split_once("---").expect("two listings");
    let rows = |listing: &str| {
        listing
            .lines()
            .filter(|line| line.contains(" exit ") || line.contains(" running "))
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    assert!(first.contains("echo B\n1 of 2 slots free. A job started now can run 10 s. This turn has 8 capability calls left."), "{output}");
    assert!(second.ends_with("echo C\n2 of 2 slots free. A job started now can run 10 s. This turn has 8 capability calls left.\n[exit code: 0]"), "{output}");
    let first = rows(first);
    assert_eq!(first.len(), 2, "{output}");
    assert!(
        first[0].starts_with("[1] succeeded exit 0 after "),
        "{output}"
    );
    assert!(first[0].ends_with(" echo A"), "{output}");
    assert_eq!(first[1], "[2] running 0s sleep 1 && echo B", "{output}");
    let second = rows(second);
    assert_eq!(second.len(), 3, "{output}");
    assert!(
        second[1].starts_with("[2] succeeded exit 0 after "),
        "{output}"
    );
    assert!(second[1].ends_with(" sleep 1 && echo B"), "{output}");
    assert!(
        second[2].starts_with("[3] succeeded exit 0 after "),
        "{output}"
    );
    assert!(second[2].ends_with(" echo C"), "{output}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_started_after_shutdown_runs_in_the_turn_or_probe() {
    let directory = temporary();
    let routes = job_routes(directory.path(), Some(60_000)).await;
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("sleep 2; echo here & wait; echo status=$?"),
        answer("drained"),
    ]);
    let runner = runner_with_jobs(broker.clone(), Arc::clone(&models), 1, 2);
    let driver = Arc::new(RecordingDriver::default());
    let drivers = Arc::new(BTreeMap::from([(
        "dev".to_owned(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )]));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (transport, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let service = tokio::spawn(crate::serve(
        Arc::clone(&runner),
        routes,
        Arc::new(BTreeMap::new()),
        drivers,
        Arc::new(Vec::new()),
        receiver,
        async move {
            stopped.await.ok();
        },
        Duration::from_secs(10),
    ));
    transport
        .send(TransportEvent::Message(Box::new(message("late"))))
        .await
        .expect("serve receives");
    until(Duration::from_secs(10), || models.requests() == 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.send(()).expect("serve is listening");
    let outcome = tokio::time::timeout(Duration::from_secs(10), service)
        .await
        .expect("serve drains the turn within its grace")
        .expect("serve joins");
    assert!(matches!(outcome, crate::ServeOutcome::Shutdown));
    assert_eq!(driver.replies(), ["drained"]);
    let output = tool_message(&models, 1);
    let line = "the gateway is shutting down, so this job runs in the foreground";
    assert!(
        output.contains(&format!("{line}\n[1]\nhere\nstatus=0")),
        "{output}"
    );
    let owner = JobOwner::of(&message("late"));
    assert_eq!(runner.jobs.list(&owner).len(), 1);

    let inbound = message("late");
    let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap();
    let run = ScopedRun::begin(Arc::clone(&runner.jobs));
    let probe = checking(&run, anchor, broker, dekopon_process::Limits::default());
    let probed = tokio::task::spawn_blocking(move || {
        dekopon_shell::Interpreter::new(
            dekopon_process::Limits::default(),
            dekopon_test_support::shell_threads(),
        )
        .run("true & echo status=$?", &ProbeInvoker(probe))
    })
    .await
    .expect("the probe script joins");
    assert_eq!(probed.output, format!("{line}\n[2]\nstatus=0"));
    assert_eq!(runner.jobs.list(&owner).len(), 1);
    assert_eq!(runner.jobs.free_permits(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_jobs_only_stop_reply_takes_a_refusal_permit_or_sends_nothing() {
    for full in [true, false] {
        let directory = temporary();
        let (runner, routes) = halting_routing_loop(directory.path()).await;
        let inbound = message("stop");
        let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap();
        let (run, signal) = runner
            .jobs
            .admit(
                (JobOwner::of(&inbound), inbound.received_at.into_std()),
                anchor,
                None,
                Arc::from("sleep 5"),
                &runner.shell_threads,
            )
            .map(|admitted| (admitted.run, admitted.signal))
            .unwrap();
        let held = std::iter::from_fn(|| full.then(|| runner.gate.refusal()).flatten())
            .collect::<Vec<_>>();
        assert_eq!(held.is_empty(), !full);
        let driver = Arc::new(RecordingDriver::default());
        let drivers =
            BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
        let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(drivers);
        dispatcher.dispatch(&["stop".to_owned()], inbound);
        assert!(signal.is_cancelled());
        assert_eq!(dispatcher.sessions.is_empty(), full);
        dispatcher.finish_sessions().await;
        let said: &[&str] = if full { &[] } else { &[HALTED] };
        assert_eq!(driver.replies(), said);
        drop(run);
    }
}

#[test]
fn a_multi_job_wait_holds_every_target_against_notices_and_eviction() {
    let jobs = Arc::new(Jobs::new(2, crate::threads::Owner::new(16)));
    let mut notices = jobs.take_notices();
    let first = admitted(&jobs, "a", "first").expect("slot");
    let second = admitted(&jobs, "a", "second").expect("slot");
    let owner = owned_by("a");
    let ids = jobs
        .list(&owner)
        .into_iter()
        .map(|row| row.id)
        .collect::<Vec<_>>();
    let (parked, on_park) = std::sync::mpsc::channel();
    let (table, owner, targets) = (&jobs, &owner, &ids);
    std::thread::scope(|scope| {
        let waiter = scope.spawn(move || {
            table.wait(owner, targets, &|| {
                parked.send(()).ok();
                true
            })
        });
        on_park.recv().expect("the wait parks");
        drop(second);
        for id in 3..=258 {
            let run = admitted(&jobs, "b", "evictor").unwrap();
            jobs.kill(&owned_by("b"), JobId::new(id)).unwrap();
            drop(run);
        }
        assert!(jobs.result(owner, targets[1], None).is_ok());
        drop(first);
        let answers = waiter.join().expect("the waiter");
        assert_eq!(answers.len(), 2);
        for answer in answers {
            assert!(
                matches!(answer, Ok(JobWait::Exited(result)) if result.exit == ExitCode::FAILURE)
            );
        }
    });
    assert!(notices.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_records_the_remaining_deadline_of_the_tree_it_runs_on() {
    use tracing_subscriber::prelude::*;

    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture.clone()));
    let jobs = Arc::new(Jobs::new(4, crate::threads::Owner::new(16)));
    let inbound = message("deadline");
    let anchor = || crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap();
    let limits = |seconds| dekopon_process::Limits {
        timeout: Duration::from_secs(seconds),
        ..dekopon_process::Limits::default()
    };
    let run = ScopedRun::begin(Arc::clone(&jobs));
    let probe = checking(&run, anchor(), broker.clone(), limits(3600));
    let turn = JobContext::for_turn(Arc::clone(&jobs), &inbound, anchor(), broker, limits(3));
    tokio::task::spawn_blocking(move || {
        tracing::dispatcher::with_default(&dispatch, || {
            dekopon_shell::Interpreter::new(limits(1), dekopon_test_support::shell_threads())
                .run("true &", &ProbeInvoker(probe));
            dekopon_shell::Interpreter::new(limits(30), dekopon_test_support::shell_threads())
                .run("{ sleep 1; true & } &", &ProbeInvoker(turn));
        });
    })
    .await
    .expect("the scripts join");
    let owner = JobOwner::of(&inbound);
    until(Duration::from_secs(10), || {
        let rows = jobs.list(&owner);
        rows.len() == 2 && !running(&rows)
    })
    .await;
    let deadlines = capture
        .records()
        .into_iter()
        .filter_map(|record| match record {
            dekopon_test_support::Record::Event { fields, .. } => {
                let field = |name| fields.get(name)?.parse::<u64>().ok();
                Some((field("job.id")?, field("job.deadline_ms")?))
            }
            dekopon_test_support::Record::Span { .. } => None,
        })
        .collect::<BTreeMap<_, _>>();
    let [probe, root, nested] = [1, 2, 3].map(|id| deadlines[&id]);
    assert!(probe <= 1_000, "{deadlines:?}");
    assert!((2_000..=3_000).contains(&root), "{deadlines:?}");
    assert!(nested <= 2_000, "{deadlines:?}");
}

#[test]
fn a_start_after_the_seal_is_off_even_with_every_permit_held() {
    let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(16)));
    let held = admitted(&jobs, "a", "sleep 9").expect("slot");
    jobs.seal();
    assert_eq!(
        admitted(&jobs, "a", "late").err(),
        Some(dekopon_shell::JobRefusal::Off)
    );
    drop(held);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_stop_word_ends_a_job_and_its_child_while_killing_the_child_leaves_its_starter_running()
{
    for kill_inner in [false, true] {
        let directory = temporary();
        let (broker, _observed) =
            host_stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
        let models = ModelScript::new([
            script_call("{ sleep 3600 & sleep 3600; } &"),
            answer("started"),
        ]);
        let runner = runner_with_jobs(broker, models, 1, 2);
        let routes = job_routes(directory.path(), Some(3_600_000)).await;
        let driver = Arc::new(RecordingDriver::default());
        let inbound = message("start");
        let owner = JobOwner::of(&inbound);
        run_session(
            Arc::clone(&runner),
            job_route(Duration::from_secs(30), Duration::from_secs(3600)),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        until(Duration::from_secs(10), || {
            let rows = runner.jobs.list(&owner);
            rows.len() == 2
                && rows
                    .iter()
                    .all(|row| matches!(row.state, JobState::Running { .. }))
        })
        .await;
        if kill_inner {
            runner
                .jobs
                .kill(&owner, JobId::new(2))
                .expect("kill only the child");
            until(Duration::from_secs(5), || {
                matches!(runner.jobs.list(&owner)[1].state, JobState::Finished { .. })
            })
            .await;
            assert_eq!(finished(&runner.jobs.list(&owner)[1]).0, JobOutcome::Killed);
            assert!(matches!(
                runner.jobs.list(&owner)[0].state,
                JobState::Running { .. }
            ));
        }
        let drivers =
            BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
        let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(drivers);
        dispatcher.dispatch(&["stop".to_owned()], message("stop"));
        while dispatcher.sessions.join_next().await.is_some() {}
        let rows = settled(&runner.jobs, &owner, Duration::from_secs(5)).await;
        assert_eq!(finished(&rows[0]).0, JobOutcome::Cancelled);
        assert_eq!(
            finished(&rows[1]).0,
            if kill_inner {
                JobOutcome::Killed
            } else {
                JobOutcome::Cancelled
            }
        );
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum StopBy {
    Button,
    Word,
}

impl StopBy {
    fn stop(self, dispatcher: &mut Dispatcher<'_>) {
        self.stop_for(dispatcher, SUBJECT);
    }

    fn stop_for(self, dispatcher: &mut Dispatcher<'_>, subject: &str) {
        match self {
            Self::Button => dispatcher.press_stop(&cancel(subject, CancelVia::Button)),
            Self::Word => dispatcher.dispatch(&["stop".to_owned()], message_from(subject, "stop")),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_and_kill_close_the_brokers_pending_http_request() {
    use futures_util::FutureExt as _;
    use tokio::io::AsyncReadExt as _;

    #[derive(Debug, Clone, Copy)]
    enum Action {
        Turn(StopBy),
        Job(StopBy),
        Kill,
    }

    const USER: &str = "drn:slack:user:t0123abc:u9xyz";
    let directory = temporary();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let component = directory.path().join("http-probe-provider.wasm");
    fs::copy(
        dekopon_test_support::provider_fixture("http-probe-provider.wasm"),
        &component,
    )
    .unwrap();
    fs::set_permissions(&component, fs::Permissions::from_mode(0o600)).unwrap();
    let config = json!({
        "providers": [component],
        "principals": {"alice": {"subjects": [USER]}},
        "capabilities": {"http-probe": {
            "constraints": {"timeoutMs": 30000, "http": {
                "allowedHosts": [authority], "allowedMethods": ["GET"], "maxRequests": 1,
                "maxRequestBytes": 1024, "maxResponseBytes": 1024, "allowPlaintextLoopback": true
            }},
            "capabilities": {"http-probe.fetch": {}}
        }}
    });
    let policy = r#"
        @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("fetch") permit(principal, action == Dekopon::Action::"http-probe.fetch", resource);
    "#;
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let (broker, server) = start_chat_broker(directory.path(), policy, config, stopped).await;
    let routes = job_routes(directory.path(), None).await;
    for action in [
        Action::Turn(StopBy::Button),
        Action::Turn(StopBy::Word),
        Action::Job(StopBy::Button),
        Action::Job(StopBy::Word),
        Action::Kill,
    ] {
        tokio::time::timeout(Duration::from_secs(10), async {
            let fetch = format!("httpprobe fetch --uri http://{authority}/pending");
            let mut turns = match action {
                Action::Turn(_) => vec![script_call(&fetch)],
                Action::Job(_) | Action::Kill => {
                    vec![script_call(&format!("{fetch} &")), answer("started")]
                }
            };
            if let Action::Kill = action {
                turns.extend([script_call("kill 1"), answer("killed")]);
            }
            let models = ModelScript::new(turns);
            let runner = runner_with_jobs(broker.clone(), models, 1, 1);
            let driver = Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>;
            let owner = JobOwner::of(&message_from(USER, "start"));
            let say = |text| {
                run_session(
                    Arc::clone(&runner),
                    job_route(Duration::from_secs(60), Duration::from_secs(60)),
                    message_from(USER, text),
                    Arc::clone(&driver),
                )
            };
            let mut turn = tokio::spawn(say("start"));
            let (mut peer, _) = listener.accept().await.unwrap();
            let (_, headers, body) = read_http_request_parts(&mut peer).await.unwrap();
            assert!(headers.starts_with("GET /pending HTTP/1.1\r\n"));
            let headers = headers.to_ascii_lowercase();
            assert!(headers.contains(&format!("\r\nhost: {authority}\r\n")));
            assert!(!headers.contains("authorization:"));
            assert!(body.is_empty());
            match action {
                Action::Turn(_) => assert!(!turn.is_finished()),
                Action::Job(_) | Action::Kill => {
                    (&mut turn).await.unwrap();
                    let jobs = runner.jobs.list(&owner);
                    assert_eq!(jobs.len(), 1);
                    assert_eq!(jobs[0].id, JobId::new(1));
                    assert!(running(&jobs));
                }
            }
            let mut dispatcher = Dispatcher::new(&runner, &routes)
                .with_drivers(BTreeMap::from([("dev".to_owned(), Arc::clone(&driver))]));
            assert_eq!(
                peer.try_read(&mut [0]).unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
            match action {
                Action::Turn(by) | Action::Job(by) => by.stop_for(&mut dispatcher, USER),
                Action::Kill => say("end job").await,
            }
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0, "{action:?}");
            dispatcher.finish_sessions().await;
            let jobs = settled(&runner.jobs, &owner, Duration::from_secs(5)).await;
            match action {
                Action::Turn(_) => turn.await.unwrap(),
                Action::Job(_) => assert_eq!(finished(&jobs[0]).0, JobOutcome::Cancelled),
                Action::Kill => assert_eq!(finished(&jobs[0]).0, JobOutcome::Killed),
            }
            assert!(
                listener.accept().now_or_never().is_none(),
                "one request per call"
            );
        })
        .await
        .unwrap_or_else(|_| panic!("{action:?} did not finish before the HTTP deadline"));
    }
    shutdown.send(()).unwrap();
    server.await.unwrap();
}

struct AboutToStart {
    context: JobContext,
    reached: std::sync::mpsc::Sender<()>,
    go: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl CapabilityInvoker for AboutToStart {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    // The interpreter asks for this right before it starts the job, after its own last check.
    fn job_control(&self) -> Option<&dyn dekopon_shell::JobControl> {
        self.reached.send(()).unwrap();
        self.go.lock().recv().unwrap();
        Some(&self.context)
    }

    fn invoke(
        &self,
        _: dekopon_shell::CommandProposal,
        _: dekopon_shell::Streams,
        _: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        CapabilityCallResult::Succeeded
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_about_to_start_when_its_turn_is_stopped_never_runs() {
    for by in [StopBy::Button, StopBy::Word] {
        let directory = temporary();
        let (runner, routes) = halting_routing_loop(directory.path()).await;
        let inbound = message("start");
        let limits = dekopon_process::Limits::default();
        let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap();
        let context = JobContext::for_turn(
            Arc::clone(&runner.jobs),
            &inbound,
            anchor,
            runner.broker.clone(),
            limits,
        );
        let owner = JobOwner::of(&inbound);
        let slots = runner.jobs.free_permits();
        let receipts = crate::collection::Dispositions::new(Vec::new());
        let crate::session::Admit::Admitted(turn, ..) =
            runner.gate.admit(&route(model_config()), inbound, receipts)
        else {
            panic!("the turn is admitted");
        };
        let threads = dekopon_test_support::shell_threads();
        let tree = dekopon_process::TreeContext::new(
            limits,
            dekopon_process::CallBudget::new(1),
            threads.clone(),
        )
        .with_cancel(vec![turn.cancellation().signal()]);
        let (reached, held) = std::sync::mpsc::channel();
        let (release, go) = std::sync::mpsc::channel();
        let script = tokio::task::spawn_blocking(move || {
            let go = Mutex::new(go);
            let invoker = AboutToStart {
                context,
                reached,
                go,
            };
            dekopon_shell::Interpreter::new(limits, threads).run_with_tree(
                "sleep 3600 &",
                &invoker,
                &tree,
            )
        });
        held.recv_timeout(Duration::from_secs(10)).unwrap();
        by.stop(&mut Dispatcher::new(&runner, &routes));
        assert!(turn.cancellation().signal().is_cancelled(), "{by:?}");
        release.send(()).unwrap();
        script.await.unwrap();
        assert!(runner.jobs.list(&owner).is_empty(), "{by:?}");
        assert_eq!(runner.jobs.free_permits(), slots, "{by:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn killing_a_job_ends_every_job_below_it() {
    use JobOutcome::{Killed, Succeeded};
    for (script, outcomes) in [
        (
            "{ { sleep 3600 & sleep 3600; } & sleep 3600; } &",
            [Killed, Killed, Killed],
        ),
        (
            "{ { sleep 3600 & } & sleep 3600; } &",
            [Killed, Succeeded, Killed],
        ),
    ] {
        let directory = temporary();
        let (broker, _observed) =
            host_stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
        let models = ModelScript::new([script_call(script), answer("started")]);
        let runner = runner_with_jobs(broker, models, 1, 3);
        let owner = JobOwner::of(&message("start"));
        run_session(
            Arc::clone(&runner),
            job_route(Duration::from_secs(30), Duration::from_secs(3600)),
            message("start"),
            Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
        )
        .await;
        let left_running = outcomes.iter().filter(|end| **end == Killed).count();
        until(Duration::from_secs(10), || {
            runner.jobs.list(&owner).len() == 3 && runner.jobs.free_permits() == 3 - left_running
        })
        .await;
        runner.jobs.kill(&owner, JobId::new(1)).unwrap();
        until(Duration::from_secs(5), || runner.jobs.free_permits() == 3).await;
        let ended = runner.jobs.list(&owner);
        let ended: Vec<_> = ended.iter().map(|row| finished(row).0).collect();
        assert_eq!(ended, outcomes);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_ended_by_itself_leaves_the_ones_it_started_running() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let models = ModelScript::new([script_call("{ sleep 3600 & } &"), answer("started")]);
    let runner = runner_with_jobs(broker, models, 1, 2);
    let owner = JobOwner::of(&message("start"));
    run_session(
        Arc::clone(&runner),
        job_route(Duration::from_secs(30), Duration::from_secs(3600)),
        message("start"),
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )
    .await;
    let first = JobId::new(1);
    until(Duration::from_secs(10), || {
        matches!(
            runner.jobs.list(&owner)[..],
            [
                JobSummary {
                    state: JobState::Finished { .. },
                    ..
                },
                _
            ]
        )
    })
    .await;
    assert_eq!(
        runner.jobs.kill(&owner, first),
        Err(dekopon_shell::JobRefusal::Finished(first))
    );
    assert!(running(&runner.jobs.list(&owner)));
    assert_eq!(runner.jobs.free_permits(), 1);
    runner.jobs.seal();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_goes_on_after_the_job_it_waits_for_is_killed() {
    let directory = temporary();
    let (broker, _observed) =
        host_stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("{ sleep 3600 & wait; echo went on; } &"),
        answer("started"),
    ]);
    let runner = runner_with_jobs(broker, models, 1, 2);
    let owner = JobOwner::of(&message("start"));
    run_session(
        Arc::clone(&runner),
        job_route(Duration::from_secs(30), Duration::from_secs(3600)),
        message("start"),
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )
    .await;
    until(Duration::from_secs(10), || {
        runner.jobs.list(&owner).len() == 2
    })
    .await;
    runner.jobs.kill(&owner, JobId::new(2)).unwrap();
    let rows = settled(&runner.jobs, &owner, Duration::from_secs(5)).await;
    assert_eq!(finished(&rows[0]).0, JobOutcome::Succeeded);
    assert_eq!(finished(&rows[1]).0, JobOutcome::Killed);
    let Ok(JobRead::Finished(result)) = runner.jobs.result(&owner, JobId::new(1), None) else {
        panic!("job 1 has a result");
    };
    assert!(result.output.fit(|_| true).unwrap().0.ends_with("went on"));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_next_turn_hears_once_which_jobs_a_stop_ended() {
    let remembers = || persistent_route(model_config(), window());
    let named = |job| {
        format!(
            "[gateway: the person stopped {job}. A stopped job doesn't report back, and what it already did was not undone.]"
        )
    };
    let ended = |job| {
        format!(
            "[gateway: {job} had already ended when the person said stop, and the stop dropped its report. `jobs --result 1` shows the result.]"
        )
    };
    let running_job = || named(r#"job 1 ("sleep 3600")"#);
    let ended_job = || ended(r#"job 1 ("true")"#);
    for (by, script, turn_runs, route, note) in [
        (
            StopBy::Word,
            "sleep 3600 &",
            false,
            remembers(),
            running_job(),
        ),
        (
            StopBy::Button,
            "sleep 3600 &",
            false,
            remembers(),
            running_job(),
        ),
        (
            StopBy::Button,
            "sleep 3600 & sleep 3600",
            true,
            remembers(),
            running_job(),
        ),
        (
            StopBy::Word,
            "sleep 3600 &",
            false,
            route(model_config()),
            named("job 1"),
        ),
        (
            StopBy::Word,
            "true & sleep 3600",
            true,
            remembers(),
            ended_job(),
        ),
        (
            StopBy::Button,
            "true & sleep 3600",
            true,
            remembers(),
            ended_job(),
        ),
        (
            StopBy::Word,
            "true & sleep 3600",
            true,
            route(model_config()),
            ended("job 1"),
        ),
    ] {
        let directory = temporary();
        let (broker, _observed) =
            host_stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
        let mut turns = vec![script_call(script)];
        if !turn_runs {
            turns.push(answer("I'll tell you when it's done."));
        }
        turns.extend([answer("on it"), answer("still on it")]);
        let next = turns.len() - 2;
        let models = ModelScript::new(turns);
        let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
        let routes = job_routes(directory.path(), None).await;
        let driver = Arc::new(RecordingDriver::default());
        let as_driver = || Arc::clone(&driver) as Arc<dyn ChatDriver>;
        let route = crate::routes::BoundRoute {
            script_timeout: Duration::from_secs(3600),
            background_job_max_runtime: Duration::from_secs(3600),
            ..route
        };
        let say = |text| {
            tokio::spawn(run_session(
                Arc::clone(&runner),
                route.clone(),
                message(text),
                as_driver(),
            ))
        };
        let owner = JobOwner::of(&message("start"));
        let first = say("start");
        until(Duration::from_secs(10), || {
            let jobs = runner.jobs.list(&owner);
            !jobs.is_empty() && running(&jobs) != script.starts_with("true")
        })
        .await;
        let first = if turn_runs {
            Some(first)
        } else {
            first.await.unwrap();
            None
        };
        let drivers = BTreeMap::from([("dev".to_owned(), as_driver())]);
        let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(drivers);
        by.stop(&mut dispatcher);
        while dispatcher.sessions.join_next().await.is_some() {}
        if let Some(first) = first {
            first.await.unwrap();
        }
        let stopped = format!("reply:{}", crate::session::STOPPED_REPLY);
        let said = driver.rendered();
        assert_eq!(
            said.iter().filter(|event| **event == stopped).count(),
            1,
            "{by:?}: {said:?}"
        );
        settled(&runner.jobs, &owner, Duration::from_secs(5)).await;
        say("go on").await.unwrap();
        let heard = &models.prompt(next).pop().unwrap().1;
        assert_eq!(heard.matches(&note).count(), 1, "{by:?}: {heard}");
        say("and then").await.unwrap();
        let heard = &models.prompt(next + 1).pop().unwrap().1;
        assert!(!heard.contains("the person"), "{by:?}: {heard}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_stopped_while_it_opens_leaves_the_stopped_job_for_the_next_turn_to_hear() {
    let directory = temporary();
    let socket_path = directory.path().join("broker.sock");
    let listener = UnixListener::bind(&socket_path).unwrap();
    fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600)).unwrap();
    let broker = ResolvedBroker {
        socket_path,
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    let (reached, mut opening) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(async move {
        let mut second_turn = Some((reached, released));
        let mut connection = 0;
        loop {
            connection += 1;
            let mut stream = DescriptorStream::new(listener.accept().await.unwrap().0);
            let _: (RequestEnvelope, _) = stream.read_frame(FrameLimits::default()).await.unwrap();
            if connection == 3
                && let Some((reached, released)) = second_turn.take()
            {
                reached.send(()).unwrap();
                released.await.unwrap();
            }
            stream
                .write_frame(&probe_listing(), &[], FrameLimits::default())
                .await
                .unwrap();
        }
    });
    let models = ModelScript::new([
        script_call("sleep 3600 &"),
        answer("started"),
        answer("on it"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let routes = job_routes(directory.path(), None).await;
    let owner = JobOwner::of(&message("start"));
    let say = |text| {
        tokio::spawn(run_session(
            Arc::clone(&runner),
            crate::routes::BoundRoute {
                background_job_max_runtime: Duration::from_secs(3600),
                ..persistent_route(model_config(), window())
            },
            message(text),
            Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
        ))
    };
    say("start").await.unwrap();
    until(Duration::from_secs(10), || {
        running(&runner.jobs.list(&owner))
    })
    .await;
    let second = say("and another thing");
    tokio::time::timeout(Duration::from_secs(10), &mut opening)
        .await
        .expect("the second turn asks the broker what it may do")
        .unwrap();
    Dispatcher::new(&runner, &routes).press_stop(&cancel(SUBJECT, CancelVia::Button));
    release.send(()).unwrap();
    second.await.unwrap();
    say("go on").await.unwrap();
    let heard = models.prompt(models.requests() - 1).pop().unwrap().1;
    assert!(
        heard.contains(r#"the person stopped job 1 ("sleep 3600")"#),
        "{heard}"
    );
    serving.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_job_of_a_probe_run_is_never_told_to_the_agent() {
    for probe in [false, true] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(16)));
        let inbound = message("start");
        let key = crate::conversation::ConversationKey::private(
            &"reviewer".parse().unwrap(),
            "dev",
            &inbound.conversation.id,
            inbound.subject.name(),
        );
        let access = crate::asset::AssetAccess::one_shot(key.clone(), String::new());
        let run = probe.then(|| ScopedRun::begin(Arc::clone(&jobs)));
        let anchor = crate::wake::Anchor::for_job(&inbound, &journal_route()).unwrap();
        let limits = dekopon_process::Limits::default();
        let context = JobContext::for_turn(Arc::clone(&jobs), &inbound, anchor, broker, limits)
            .with_history(
                crate::jobs::History {
                    key: key.clone(),
                    access,
                },
                Arc::default(),
            )
            .within(run.as_ref());
        let shell = dekopon_shell::Interpreter::new(limits, dekopon_test_support::shell_threads());
        tokio::task::block_in_place(|| shell.run("sleep 3600 &", &ProbeInvoker(context)));
        let stop = cancel(SUBJECT, CancelVia::Button);
        let (stopped, untold) = jobs.cancel_owner_work(&stop, crate::transport::OwnerStop::All);
        assert_eq!(stopped.len(), 1);
        jobs.keep_untold_stops(untold);
        assert_eq!(jobs.take_untold_stops(&key, "").is_none(), probe);
    }
}

#[derive(Default)]
struct AddressedDriver(Mutex<Vec<(ReplyTarget, String)>>);

#[async_trait::async_trait]
impl ChatDriver for AddressedDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::NONE
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        self.0.lock().push((target.clone(), reply.text));
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_button_press_answers_under_the_waiting_message_it_drops_and_leaves_the_running_turn() {
    let directory = temporary();
    let routes = job_routes(directory.path(), None).await;
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let model = BlockedModel::new("the first person's answer");
    let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 4);
    let driver = Arc::new(AddressedDriver::default());
    let drivers = BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(drivers);
    dispatcher.dispatch(NO_STOP_WORDS, message("first"));
    model.wait_until_entered().await;
    let second = "drn:tel:number::999";
    let theirs = pretend_reply(2);
    let waiting = InboundMessage {
        reply: theirs.clone(),
        ..message_from(second, "second")
    };
    dispatcher.dispatch(NO_STOP_WORDS, waiting.clone());
    until(Duration::from_secs(5), || runner.gate.has_waiting(&waiting)).await;
    dispatcher.press_stop(&cancel(second, CancelVia::Button));
    until(Duration::from_secs(5), || !driver.0.lock().is_empty()).await;
    model.release();
    while let Some(result) = dispatcher.sessions.join_next().await {
        result.unwrap();
    }
    assert_eq!(
        *driver.0.lock(),
        [
            (theirs, crate::session::STOPPED_REPLY.to_owned()),
            (pretend_reply(1), "the first person's answer".to_owned()),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn three_jobs_print_the_same_output_with_one_slot_as_with_six() {
    for slots in [1, 6] {
        let directory = temporary();
        let (broker, mut observed) =
            host_stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
        let models = ModelScript::new([
            script_call(
                "sleep 1 && echo a & echo b & { echo c; false; } & wait; echo status=$?; jobs -p | cat",
            ),
            answer("done"),
        ]);
        let runner = runner_with_jobs(broker, Arc::clone(&models), 1, slots);
        let output = tool_output_of(
            &runner,
            &models,
            job_route(Duration::from_secs(10), Duration::from_secs(20)),
            message("batch"),
        )
        .await;
        let fallback = "the only background slot is busy, so this job runs in the foreground\n";
        assert_eq!(
            output.matches(fallback).count(),
            if slots == 1 { 2 } else { 0 },
            "{output}"
        );
        assert_eq!(
            output.replace(fallback, ""),
            "[1]\n[2]\n[3]\na\nb\nc\nstatus=0\n1\n2\n3\n[failed, script continued: job 3 exit 1]\n[exit code: 0]"
        );
        assert_eq!(
            job_triggers(&mut observed).len(),
            if slots == 1 { 2 } else { 4 }
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_can_wait_for_its_child_while_holding_the_only_slot() {
    let directory = temporary();
    let (broker, _) = host_stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("{ echo child & wait; echo parent; } & wait"),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    let output = tool_output_of(
        &runner,
        &models,
        job_route(Duration::from_secs(10), Duration::from_secs(10)),
        message("nested"),
    )
    .await;
    assert!(
        output.ends_with("[2]\nchild\nparent\n[exit code: 0]"),
        "{output}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn foreground_recursion_reaches_the_script_depth_limit_even_without_wait() {
    let directory = temporary();
    let (broker, _) = host_stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("f() { f & }; f"),
        answer("done"),
        script_call("echo alive"),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    let held = admitted(&runner.jobs, "b", "held").unwrap();
    let mut route = job_route(Duration::from_secs(10), Duration::from_secs(10));
    route.limits.max_capability_calls = 100;
    let output = tool_output_of(&runner, &models, route.clone(), message("loop")).await;
    assert!(output.contains("nested deeper than 32 levels"), "{output}");
    assert_eq!(
        tool_output_of(&runner, &models, route, message("again")).await,
        "alive\n[exit code: 0]"
    );
    drop(held);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_thread_runs_the_job_here_and_sends_no_notice() {
    let directory = temporary();
    let (broker, _) = host_stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([script_call("jobs; echo here & wait"), answer("done")]);
    let mut runner = Arc::into_inner(runner_with_jobs(broker, Arc::clone(&models), 1, 1)).unwrap();
    runner.shell_threads = dekopon_process::ShellThreads::new(2, tokio::runtime::Handle::current());
    let runner = Arc::new(runner);
    let mut notices = runner.jobs.take_notices();
    let output = tool_output_of(
        &runner,
        &models,
        job_route(Duration::from_secs(10), Duration::from_secs(20)),
        message("busy"),
    )
    .await;
    let (room, output) = output.split_once('\n').unwrap();
    assert!(
        room.starts_with("1 of 1 slots free. A job started now can run "),
        "{room}"
    );
    assert!(!room.contains("20 s"), "{room}");
    assert_eq!(
        output,
        "no thread is free, so this job runs in the foreground\n[1]\nhere\n[exit code: 0]"
    );
    assert!(notices.try_recv().is_err());
    assert_eq!(runner.jobs.free_permits(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_command_deadline_collects_only_finished_jobs_without_waiting() {
    let directory = temporary();
    let listing = || ResponseEnvelope::capabilities(Vec::new(), vec!["gh".into()], BTreeMap::new());
    let (broker, _) = host_stub_broker(
        directory.path(),
        vec![listing(), listing(), rendered("", "refused", 3)],
    )
    .await;
    let models = ModelScript::new([
        script_call("sleep 30 & { gh search 2>/dev/null | jq .; echo ready; } & sleep 5; wait"),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    let inbound = message("deadline");
    let owner = JobOwner::of(&inbound);
    let output = tool_output_of(
        &runner,
        &models,
        job_route(Duration::from_secs(3), Duration::from_secs(60)),
        inbound,
    )
    .await;
    assert!(running(&runner.jobs.list(&owner)));
    runner.jobs.seal();
    runner.thread_owner.drain().await;
    assert_eq!(
        output,
        "[1]\nthe only background slot is busy, so this job runs in the foreground\n[2]\nready\ndekopon-shell: script exceeded its 3000ms deadline\n[failed, script continued: job 2: gh exit 3]\n[exit code: 124]"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_foreground_deadline_returns_only_this_scripts_finished_jobs() {
    let directory = temporary();
    let (broker, _) = host_stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("sleep 1 && echo first & { echo second; sleep 30; } & wait"),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    drop(admitted(&runner.jobs, "a", "earlier turn").unwrap());
    let output = tool_output_of(
        &runner,
        &models,
        job_route(Duration::from_secs(3), Duration::from_secs(20)),
        from("a", "batch"),
    )
    .await;
    assert_eq!(
        output,
        "[2]\nthe only background slot is busy, so this job runs in the foreground\n[3]\nfirst\nsecond\ndekopon-shell: script exceeded its 3000ms deadline\n[exit code: 124]"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_foreground_call_spends_the_turns_last_call_under_its_attestation() {
    let directory = temporary();
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            upper_proposal("here"),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            upper_proposal("past-budget"),
        ],
    )
    .await;
    let models = ModelScript::new([
        script_call(
            "echo earlier & { probe upper --text here; echo partial; probe upper --text past-budget; } & wait",
        ),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    runner.jobs.seal();
    let mut route = job_route(Duration::from_secs(10), Duration::from_secs(20));
    route.limits.max_capability_calls = 1;
    let output = tool_output_of(&runner, &models, route, message("budget")).await;
    assert!(
        output.ends_with("[2]\nearlier\npartial\ndekopon-shell: the turn's capability-call budget of 1 is spent\n[exit code: 2]"),
        "{output}"
    );
    assert_eq!(
        attested(&mut observed),
        (vec![Trigger::Message], vec![Trigger::Message])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_reports_empty_capacity_on_stderr() {
    let directory = temporary();
    let (broker, _) = host_stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        script_call("jobs 2> room; echo end; cat room"),
        answer("done"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 6);
    let output = tool_output_of(
        &runner,
        &models,
        job_route(Duration::from_secs(10), Duration::from_secs(3600)),
        message("room"),
    )
    .await;
    assert_eq!(
        output,
        "end\n6 of 6 slots free. A job started now can run 60 min. This turn has 8 capability calls left.\n[exit code: 0]"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ask_in_a_background_job_or_a_turn_without_buttons_suggests_a_text_reply() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["gateway-actions.ask"])).await;
    let models = ModelScript::new([
        script_call("ask 'Now?' Yes No & wait $!; ask 'Later?' Yes No"),
        answer("Now or later?"),
    ]);
    let runner = runner_with_jobs(broker, Arc::clone(&models), 1, 2);
    let output = tool_output_of(
        &runner,
        &models,
        job_route(Duration::from_secs(10), Duration::from_secs(10)),
        message("ask"),
    )
    .await;
    assert_eq!(
        output
            .matches("this turn cannot show buttons. Ask in the text of your reply instead.")
            .count(),
        2,
        "{output}"
    );
}

#[test]
fn first_probe_jobs_share_the_turn_budget_but_ticks_start_fresh() {
    let messages = Messages::of(traced(run_first_probe_and_tick()));
    let jobs = messages.named("gateway.job");
    let [first, tick] = jobs.as_slice() else {
        panic!("expected both probe jobs: {jobs:?}")
    };
    assert_eq!(attribute(first, "outcome").as_deref(), Some("over_limit"));
    assert_eq!(first.status, opentelemetry::trace::Status::Unset);
    assert_eq!(attribute(tick, "outcome").as_deref(), Some("succeeded"));
    assert_eq!(tick.status, opentelemetry::trace::Status::Unset);
}

async fn run_first_probe_and_tick() {
    let directory = temporary();
    let routes = job_routes(directory.path(), None).await;
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            probe_listing(),
            probe_listing(),
            probe_listing(),
            probe_listing(),
            upper_proposal("first"),
            ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
        ],
    )
    .await;
    let models = ModelScript::new([
        watch("probe upper --text first & wait $!; echo job=$?; exit 1"),
        answer("watching"),
    ]);
    let store = super::wakes::wake_store(directory.path());
    let runner = watching(broker, &models, &store);
    let inbound = super::wakes::slack_message("watch it");
    let mut route = routes.route(&inbound).cloned().unwrap();
    route.limits.max_capability_calls = 1;
    let receipt = tool_output_of(&runner, &models, route, inbound).await;
    assert!(receipt.contains("job=2"), "{receipt}");
    assert!(attested(&mut observed).1.is_empty());
    tick_once(&runner, &routes, &store).await;
    assert!(last_check(&store).ends_with("job=0"));
    assert_eq!(attested(&mut observed).1, [Trigger::Probe]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_cannot_use_the_foreground_slack_question_slot() {
    for slots in [1, 2] {
        let directory = temporary();
        let (broker, _) = host_action_responses(
            directory.path(),
            vec![probe_listing(), probe_listing()],
            &["gateway-actions.ask"],
        )
        .await;
        let models = ModelScript::new([
            script_call("ask Background Yes No & wait $!; jobs --result $!"),
            script_call("ask Foreground Yes No"),
            answer("no buttons"),
        ]);
        let mut inbound = super::wakes::slack_message("ask");
        inbound.liveness = Some(LivenessTarget::Slack {
            channel_id: "d0123abc".into(),
            thread_ts: "1712345678.000100".into(),
            message_ts: "1712345678.000100".into(),
            initiator_user_id: "u9xyz".into(),
            initiator_team_id: "T0123ABC".to_owned(),
            conversation_id: inbound.conversation.key(),
        });
        let http = spawn_http_mock(
            |_, _| json!({"ok":true, "channel":"d0123abc", "ts":"1712345678.000101"}),
        );
        let runner = runner_with_jobs(broker, Arc::clone(&models), 1, slots);
        let held = admitted(&runner.jobs, "b", "held").unwrap();
        run_session(
            runner,
            job_route(Duration::from_secs(10), Duration::from_secs(10)),
            inbound,
            slack(&http.base).driver(),
        )
        .await;
        drop(held);
        let output = tool_message(&models, 1);
        assert!(output.contains("this turn cannot show buttons"), "{output}");
        assert_eq!(
            output.contains("runs in the foreground"),
            slots == 1,
            "{output}"
        );
        let questions = http
            .calls()
            .into_iter()
            .filter(|(_, body)| body.contains("dekopon-answer-0"))
            .collect::<Vec<_>>();
        assert_eq!(questions.len(), 1);
        assert!(questions[0].1.contains("Foreground"));
    }
}
