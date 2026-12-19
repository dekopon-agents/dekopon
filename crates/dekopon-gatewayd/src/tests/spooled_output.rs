use super::*;
use std::os::unix::fs::FileExt as _;

const NEEDLE: &str = "NEEDLE-ONLY-IN-THE-MIDDLE";
const BIG: &str = r#"awk 'BEGIN { for (i = 0; i < 3000; i++) if (i == 1500) print "NEEDLE-ONLY-IN-THE-MIDDLE"; else printf "%033d\n", i }'"#;

fn big_output() -> String {
    (0..3000)
        .map(|index| {
            if index == 1500 {
                format!("{NEEDLE}\n")
            } else {
                format!("{index:033}\n")
            }
        })
        .collect()
}

#[derive(Clone, Copy)]
enum Workspace {
    Writes,
    Full,
    Absent,
}

struct Spool {
    name: String,
    bytes: Vec<u8>,
}

#[allow(
    clippy::let_underscore_must_use,
    reason = "the stub's socket and channel are test-owned; a failure shows up as a missing spool"
)]
async fn spool_broker(
    directory: &Path,
    workspace: Workspace,
) -> (ResolvedBroker, mpsc::UnboundedReceiver<Spool>) {
    let socket = directory.join("broker.sock");
    let listener = UnixListener::bind(&socket).expect("bind stub broker");
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).expect("secure stub socket");
    let (spools, received) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mut stream = DescriptorStream::new(stream);
            let Ok((request, descriptors)) = stream
                .read_frame::<RequestEnvelope>(FrameLimits::default())
                .await
            else {
                return;
            };
            let response = match request.request {
                BrokerRequest::Capabilities { .. } => listings(1, &["cli-probe.upper"]).remove(0),
                BrokerRequest::SpoolOutput { name, bytes, .. } => {
                    let file = std::fs::File::from(descriptors.into_iter().next().expect("fd"));
                    let mut copied = vec![0; usize::try_from(bytes).unwrap()];
                    file.read_exact_at(&mut copied, 0)
                        .expect("the spooled bytes");
                    let path = format!("spool/{name}");
                    drop(spools.send(Spool {
                        name,
                        bytes: copied,
                    }));
                    match workspace {
                        Workspace::Writes => ResponseEnvelope::spooled(path),
                        Workspace::Full => ResponseEnvelope::error(
                            dekopon_broker_protocol::ERROR_STORAGE_QUOTA,
                            "the workspace is full: storage.fs.perPool.maxBytes used 1 of 1",
                        ),
                        Workspace::Absent => ResponseEnvelope::error(
                            dekopon_broker_protocol::ERROR_STORAGE_ABSENT,
                            "this conversation has no workspace",
                        ),
                    }
                }
                other @ (BrokerRequest::Run { .. }
                | BrokerRequest::Invoke { .. }
                | BrokerRequest::RecordDeliveredTurn { .. }
                | BrokerRequest::CarryWorkspace { .. }
                | BrokerRequest::UpcallResult { .. }
                | BrokerRequest::Settle { .. }
                | BrokerRequest::PrepareGeneration { .. }
                | BrokerRequest::CommitGeneration { .. }
                | BrokerRequest::AbortGeneration { .. }
                | BrokerRequest::ObserveGeneration) => {
                    panic!("unexpected broker request: {other:?}")
                }
            };
            drop(
                stream
                    .write_frame(&response, &[], FrameLimits::default())
                    .await,
            );
        }
    });
    (
        ResolvedBroker {
            socket_path: socket,
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
        },
        received,
    )
}

async fn one_turn(workspace: Workspace, script: &str) -> (String, Vec<Spool>) {
    let directory = temporary();
    let (broker, mut received) = spool_broker(directory.path(), workspace).await;
    let models = ModelScript::new([script_call(script), answer("done")]);
    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("run it"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let mut spools = Vec::new();
    while let Ok(spool) = received.try_recv() {
        spools.push(spool);
    }
    (tool_message(&models, 1), spools)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_big_result_is_spooled_whole_and_every_turn_sees_only_its_first_and_last_lines() {
    let directory = temporary();
    let journal = temporary();
    let (broker, mut received) = spool_broker(directory.path(), Workspace::Writes).await;
    let models = ModelScript::new([script_call(BIG), answer("done"), answer("still done")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());

    for text in ["run it", "and now?"] {
        run_settled(
            Arc::clone(&runner),
            journal_route(),
            message(text),
            Arc::new(RecordingDriver::default()),
        )
        .await;
    }

    let spool = received.try_recv().expect("one spool");
    assert!(received.try_recv().is_err(), "the result is spooled once");
    assert_eq!(spool.bytes, big_output().as_bytes());
    let (stamp, call) = spool.name.split_once('-').expect("stamp-call");
    assert_eq!(stamp.len(), "20261216T101530.123Z".len(), "{stamp}");
    assert_eq!(call, "script-call.txt");
    let path = format!("spool/{}", spool.name);
    let tool = tool_message(&models, 1);
    let (preview, notes) = tool
        .split_once("\n[incomplete: ")
        .expect("the incomplete line");
    assert!(preview.len() <= 16 * 1024, "{}", preview.len());
    assert!(preview.starts_with(&format!("{:033}\n", 0)), "{preview}");
    assert!(preview.ends_with(&format!("{:033}", 2999)), "{preview}");
    assert!(!tool.contains(NEEDLE));
    assert_eq!(
        notes,
        format!(
            "101,992 bytes, 3,000 lines; the whole output is in {path}; read it with fs cat \
             {path} --lines A:B or rg -n PATTERN {path}]\n[exit code: 0]"
        )
    );
    let replayed = models
        .prompt(2)
        .into_iter()
        .filter(|(role, _)| role == "tool")
        .collect::<Vec<_>>();
    assert_eq!(replayed, [("tool".to_owned(), tool)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_result_passes_through_and_spools_nothing() {
    let (tool, spools) = one_turn(
        Workspace::Writes,
        r#"awk 'BEGIN { for (i = 0; i < 128; i++) printf "%031d\n", i }'"#,
    )
    .await;

    assert!(spools.is_empty());
    let printed = (0..128)
        .map(|index| format!("{index:031}\n"))
        .collect::<String>();
    assert_eq!(tool, format!("{printed}[exit code: 0]"));
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_workspace_the_model_gets_todays_cut_and_marker() {
    let (tool, _) = one_turn(Workspace::Absent, BIG).await;

    assert!(
        tool.contains("... Output truncated (1000 of 3000 lines omitted)."),
        "{tool}"
    );
    assert!(!tool.contains("[incomplete"), "{tool}");
    assert!(!tool.contains("could not be kept"), "{tool}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_spool_leaves_todays_cut_and_names_why() {
    let (tool, spools) = one_turn(Workspace::Full, BIG).await;

    assert_eq!(spools.len(), 1);
    assert!(tool.contains("... Output truncated ("), "{tool}");
    assert!(
        tool.ends_with(
            "\n[the whole output could not be kept: the workspace is full: \
             storage.fs.perPool.maxBytes used 1 of 1]\n[exit code: 0]"
        ),
        "{tool}"
    );
}
