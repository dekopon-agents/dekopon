use dekopon_agent::{
    BrokerLeg, SessionInvoker, ShellRuntime,
    progress::{ProgressEvent, ProgressSink, ToolOutcome},
    prompt::ScriptRuntime as _,
};
use dekopon_broker_protocol::{
    BrokerClient, BrokerRequest, BrokerResponse, DescriptorStream, FrameLimits, HeldWrite,
    InvocationOutcome, InvocationResult, ProtocolVersion, RequestEnvelope, ResponseEnvelope,
    RunOutcome,
};
use dekopon_process::{CallBudget, Limits};
use dekopon_shell::ScriptOutcome;
use dekopon_tui::{
    record::{CallOutcome, RecordingInvoker, Sequence, SessionEvent, SessionEvents},
    session::{LegHandle, NoDirect},
};
use serde_json::json;
use std::{fs, io::Read as _, os::unix::fs::PermissionsExt as _, path::PathBuf, sync::Arc};
use tokio::sync::{mpsc, oneshot};

const PUBLISH_ERROR: &str = "workspace publish failed";

async fn serve_held_put(
    listener: tokio::net::UnixListener,
    target: PathBuf,
    decision: HeldWrite,
    reply_outcome: InvocationOutcome,
    settled: oneshot::Sender<()>,
    can_reply: oneshot::Receiver<()>,
) {
    let limits = FrameLimits::default();
    let failed = reply_outcome == InvocationOutcome::Failed;
    let mut surface = DescriptorStream::new(listener.accept().await.unwrap().0);
    let (request, descriptors) = surface.read_frame::<RequestEnvelope>(limits).await.unwrap();
    assert!(matches!(
        request.request,
        BrokerRequest::Capabilities { .. }
    ));
    assert!(descriptors.is_empty());
    surface
        .write_frame(
            &ResponseEnvelope::capabilities(vec![], vec!["put".to_owned()], Default::default()),
            &[],
            limits,
        )
        .await
        .unwrap();

    let mut stream = DescriptorStream::new(listener.accept().await.unwrap().0);
    let (request, descriptors) = stream.read_frame::<RequestEnvelope>(limits).await.unwrap();
    let BrokerRequest::Run {
        invocation,
        word,
        argv,
        hold_commit,
        ..
    } = request.request
    else {
        panic!("expected a broker command request");
    };
    assert_eq!(word, "put");
    assert_eq!(
        argv,
        vec![dekopon_broker_protocol::Arg::Text("out".to_owned())]
    );
    assert!(hold_commit);
    let [stdin, stdout] = descriptors.try_into().unwrap();
    drop(stdout);
    let bytes = tokio::task::spawn_blocking(move || {
        let mut bytes = Vec::new();
        fs::File::from(stdin).read_to_end(&mut bytes).unwrap();
        bytes
    })
    .await
    .unwrap();
    assert_eq!(bytes, b"new\n");

    let capability = "fs.put".parse::<dekopon_core::CapabilityId>().unwrap();
    let input = json!({"path": "out"});
    let response = |outcome| ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::Ran { outcome },
    };
    stream
        .write_frame(
            &response(RunOutcome::Held {
                capability: capability.clone(),
                input: input.clone(),
                secret_use: None,
                usage: None,
            }),
            &[],
            limits,
        )
        .await
        .unwrap();
    let (request, descriptors) = stream.read_frame::<RequestEnvelope>(limits).await.unwrap();
    assert!(descriptors.is_empty());
    assert!(matches!(request.request, BrokerRequest::Settle { write } if write == decision));
    settled.send(()).unwrap();
    can_reply.await.unwrap();

    if decision == HeldWrite::Commit && !failed {
        fs::write(target, bytes).unwrap();
    }
    let decision = serde_json::from_value(json!({
        "decisionId": "test-decision",
        "authorizedBy": "test-broker",
        "policyDigest": "a".repeat(64),
    }))
    .unwrap();
    let terminal = response(RunOutcome::Invoked {
        capability,
        input,
        secret_use: None,
        result: InvocationResult {
            invocation,
            decision,
            outcome: reply_outcome,
            exit_status: None,
            error: failed.then(|| PUBLISH_ERROR.to_owned()),
            detail: None,
            evidence: vec![],
            usage: None,
        },
        attached: vec![],
        removed: vec![],
        sent: vec![],
    });
    stream.write_frame(&terminal, &[], limits).await.unwrap();
}

fn run_console_pipeline(
    script: &str,
    leg: BrokerLeg,
    calls: CallBudget,
    events: SessionEvents,
    manual: bool,
) -> ScriptOutcome {
    let leg = LegHandle(Arc::new(leg));
    let limits = Limits::default();
    let threads = dekopon_test_support::shell_threads();
    if manual {
        ShellRuntime {
            invoker: leg,
            limits,
            calls,
            threads,
        }
        .run_script(script, None)
    } else {
        ShellRuntime {
            invoker: RecordingInvoker::new(
                SessionInvoker {
                    direct: NoDirect,
                    broker: Some(Box::new(leg)),
                },
                events,
                Sequence::default(),
            ),
            limits,
            calls,
            threads,
        }
        .run_script(script, None)
    }
}

#[tokio::test]
async fn console_pipeline_writes_record_the_settled_broker_outcome() {
    struct Progress(mpsc::UnboundedSender<ProgressEvent>);
    impl ProgressSink for Progress {
        fn emit(&self, event: ProgressEvent) {
            self.0.send(event).unwrap();
        }
    }

    for (manual, decision, reply_outcome) in [
        (true, HeldWrite::Discard, InvocationOutcome::Succeeded),
        (false, HeldWrite::Discard, InvocationOutcome::Succeeded),
        (false, HeldWrite::Commit, InvocationOutcome::Succeeded),
        (false, HeldWrite::Commit, InvocationOutcome::Failed),
    ] {
        let script = match decision {
            HeldWrite::Discard => "{ echo new; exit 7; } | put out",
            HeldWrite::Commit => "echo new | put out",
        };
        let directory = tempfile::tempdir().unwrap();
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let socket = directory.path().join("broker.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
        let file = directory.path().join("out");
        fs::write(&file, "old").unwrap();
        let limits = FrameLimits::default();
        let client =
            BrokerClient::new(&socket, rustix::process::geteuid().as_raw(), limits).unwrap();
        let (settled, settlement) = oneshot::channel();
        let (reply, can_reply) = oneshot::channel();
        let failed = reply_outcome == InvocationOutcome::Failed;
        let target = file.clone();
        let broker = tokio::spawn(serve_held_put(
            listener,
            target,
            decision,
            reply_outcome,
            settled,
            can_reply,
        ));

        let (progress, mut progress_events) = mpsc::unbounded_channel();
        let calls = CallBudget::new(4);
        let leg = BrokerLeg::connect(client, None)
            .await
            .unwrap()
            .with_progress(Arc::new(Progress(progress)), calls.clone());
        let (events, mut recorded) = mpsc::unbounded_channel();
        let run = tokio::task::spawn_blocking(move || {
            run_console_pipeline(script, leg, calls, events, manual)
        });
        settlement.await.unwrap();
        assert!(matches!(
            progress_events.try_recv().unwrap(),
            ProgressEvent::ToolStarted { .. }
        ));
        assert_eq!(
            progress_events.try_recv().unwrap_err(),
            mpsc::error::TryRecvError::Empty
        );
        if !manual {
            assert_eq!(
                recorded.try_recv().unwrap_err(),
                mpsc::error::TryRecvError::Empty
            );
        }
        assert_eq!(fs::read_to_string(&file).unwrap(), "old");
        reply.send(()).unwrap();

        let outcome = run.await.unwrap();
        broker.await.unwrap();
        let (expected, progress_outcome, output) = match decision {
            HeldWrite::Discard => (
                CallOutcome::Discarded,
                ToolOutcome::Cancelled,
                "fs.put: write discarded: an earlier stage of the pipeline failed".to_owned(),
            ),
            HeldWrite::Commit if failed => (
                CallOutcome::Failed(PUBLISH_ERROR.to_owned()),
                ToolOutcome::Failed,
                format!("fs.put: failed: {PUBLISH_ERROR}"),
            ),
            HeldWrite::Commit => (
                CallOutcome::Succeeded,
                ToolOutcome::Succeeded,
                String::new(),
            ),
        };
        assert_eq!(outcome.exit_code.get(), u8::from(failed));
        assert_eq!(outcome.output, output);
        assert!(
            matches!(progress_events.try_recv().unwrap(), ProgressEvent::ToolFinished { outcome, .. } if outcome == progress_outcome)
        );
        assert_eq!(
            progress_events.try_recv().unwrap_err(),
            mpsc::error::TryRecvError::Disconnected
        );
        if !manual {
            let SessionEvent::Capability(call) = recorded.try_recv().unwrap() else {
                panic!("expected a recorded capability call");
            };
            assert_eq!(
                (
                    call.sequence,
                    call.capability.as_str(),
                    call.input,
                    call.outcome
                ),
                (0, "fs.put", json!({"path": "out"}), expected)
            );
            assert_eq!(
                recorded.try_recv().unwrap_err(),
                mpsc::error::TryRecvError::Disconnected
            );
        }
        assert_eq!(
            fs::read_to_string(&file).unwrap(),
            if progress_outcome == ToolOutcome::Succeeded {
                "new\n"
            } else {
                "old"
            }
        );
    }
}
