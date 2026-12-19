use super::*;
use dekopon_broker_protocol::{BrokerResponse, SpoolOperation};
use dekopon_core::spool::SpoolInfo;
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
    Isolated,
    NoRead,
    NoWord,
    Mapped { second_reads: bool },
    Room,
}

struct Spool {
    subject: String,
    name: String,
    bytes: Vec<u8>,
}

async fn spool_broker(
    directory: &Path,
    workspace: Workspace,
) -> (ResolvedBroker, mpsc::UnboundedReceiver<Spool>) {
    recording_broker(directory, workspace, Arc::default()).await
}

#[derive(Default)]
pub(crate) struct Files {
    pub entries: Vec<SpoolInfo>,
    pub removed: Vec<String>,
}

impl Files {
    fn manage(&mut self, action: SpoolOperation) -> Vec<SpoolInfo> {
        match action {
            SpoolOperation::List { before, after } => {
                let mut rows: Vec<_> = self
                    .entries
                    .iter()
                    .filter(|row| {
                        row.modified < before
                            && after.as_ref().is_none_or(|cursor| row.id > *cursor)
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|a, b| a.id.cmp(&b.id));
                rows.truncate(2);
                rows
            }
            SpoolOperation::Remove { id } => {
                self.entries.retain(|row| row.id != id);
                self.removed.push(id);
                Vec::new()
            }
        }
    }
}

pub(crate) async fn spool_files(directory: &Path, files: Arc<Mutex<Files>>) -> ResolvedBroker {
    recording_broker(directory, Workspace::Writes, files)
        .await
        .0
}

async fn recording_broker(
    directory: &Path,
    workspace: Workspace,
    files: Arc<Mutex<Files>>,
) -> (ResolvedBroker, mpsc::UnboundedReceiver<Spool>) {
    let socket = directory.join("broker.sock");
    let listener = UnixListener::bind(&socket).expect("bind stub broker");
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).expect("secure stub socket");
    let (spools, received) = mpsc::unbounded_channel();
    let _server = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mut stream = DescriptorStream::new(stream);
            let Ok((request, descriptors)) = stream
                .read_frame::<RequestEnvelope>(FrameLimits::default())
                .await
            else {
                return;
            };
            let response = match request.request {
                BrokerRequest::Capabilities { attestation, .. } => {
                    let second = attestation
                        .is_some_and(|claim| claim.subjects.name().to_string().ends_with(":u8xyz"));
                    let mut grants = vec![capability("cli-probe.upper")];
                    if !matches!(
                        (workspace, second),
                        (Workspace::NoRead, _)
                            | (
                                Workspace::Mapped {
                                    second_reads: false
                                },
                                true
                            )
                    ) {
                        grants.push(capability("fs.read"));
                    }
                    let words = if matches!(workspace, Workspace::NoWord) {
                        Vec::new()
                    } else {
                        vec!["fs".into()]
                    };
                    if matches!(workspace, Workspace::Mapped { .. } | Workspace::Room) {
                        let principal = if second { "second" } else { "first" };
                        ResponseEnvelope::chat_capabilities(
                            grants,
                            words,
                            BTreeMap::new(),
                            None,
                            Some(principal.parse().unwrap()),
                        )
                        .with_space(
                            matches!(workspace, Workspace::Mapped { .. })
                                .then(|| vec!["cli-probe.upper".parse().unwrap()]),
                        )
                    } else {
                        ResponseEnvelope::capabilities(grants, words, BTreeMap::new())
                    }
                }
                BrokerRequest::ManageSpools { action } => {
                    let entries = files.lock().manage(action);
                    ResponseEnvelope {
                        api_version: request.api_version,
                        response: BrokerResponse::Spools { entries },
                    }
                }
                BrokerRequest::SpoolOutput {
                    attestation,
                    name,
                    bytes,
                    ..
                } => {
                    let file = std::fs::File::from(descriptors.into_iter().next().expect("fd"));
                    let mut copied = vec![0; usize::try_from(bytes).unwrap()];
                    file.read_exact_at(&mut copied, 0)
                        .expect("the spooled bytes");
                    let path = format!("spool/{name}");
                    files.lock().entries.push(SpoolInfo {
                        id: name.clone(),
                        bytes,
                        modified: SystemTime::now(),
                    });
                    drop(spools.send(Spool {
                        subject: attestation.subjects.name().to_string(),
                        name,
                        bytes: copied,
                    }));
                    match workspace {
                        Workspace::Writes | Workspace::Mapped { .. } | Workspace::Room => {
                            ResponseEnvelope::spooled(path)
                        }
                        Workspace::NoRead | Workspace::NoWord => panic!("unreadable spool"),
                        Workspace::Isolated => ResponseEnvelope::error(
                            dekopon_broker_protocol::ERROR_UNAUTHENTICATED,
                            "this agent can't read the workspace",
                        ),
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
    assert_eq!(spool.name.len(), 32);
    assert!(spool.name.bytes().all(|b| b.is_ascii_hexdigit()));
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
async fn a_refused_spool_reports_every_byte_and_line_and_only_readable_legs_send_requests() {
    for (workspace, requests, reason) in [
        (Workspace::Absent, 1, "this conversation has no workspace"),
        (
            Workspace::Full,
            1,
            "the workspace is full: storage.fs.perPool.maxBytes used 1 of 1",
        ),
        (Workspace::NoRead, 0, "this agent can't read the workspace"),
        (Workspace::NoWord, 0, "this agent can't read the workspace"),
        (
            Workspace::Isolated,
            1,
            "this agent can't read the workspace",
        ),
    ] {
        let (tool, spools) = one_turn(workspace, BIG).await;
        assert_eq!(spools.len(), requests);
        assert!(
            tool.ends_with(&format!(
                "[incomplete: 101,992 bytes, 3,000 lines; not kept: {reason}]\n[exit code: 0]"
            )),
            "{tool}"
        );
    }
}

fn producer(lines: usize) -> String {
    format!(r#"awk 'BEGIN {{ for (i=0; i<{lines}; i++) printf "%04095d\n", i }}'"#)
}

async fn check_copy(script: &str, expected: &str, receipt: &str) {
    let (tool, spools) = one_turn(Workspace::Writes, script).await;
    assert_eq!(spools.len(), 1, "{script}: {tool}");
    assert!(tool.ends_with("[exit code: 0]"), "{script}: {tool}");
    let spool = &spools[0];
    let len = expected.len().min(16_777_216);
    assert_eq!(spool.bytes.len(), len, "{script}");
    assert!(spool.bytes == expected.as_bytes()[..len], "{script}");
    assert!(
        tool.contains(&format!("[incomplete: {receipt} spool/{};", spool.name)),
        "{script}: {tool}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn receipts_match_the_descriptor_prefix_across_redirected_pipelines() {
    for (lines, receipt) in [
        (
            4000,
            "16,384,000 bytes, 4,000 lines; the whole output is in",
        ),
        (
            4200,
            "17,203,200 bytes, 4,200 lines; the first 16,777,216 bytes are in",
        ),
    ] {
        let expected: String = (0..lines).map(|i| format!("{i:04095}\n")).collect();
        let source = producer(lines);
        for script in [
            format!("{source} | cat >&2"),
            format!("{source} | cat | cat >&2"),
            format!("{{ {source} | cat >&2; }} 2>&1"),
            source.clone(),
        ] {
            check_copy(&script, &expected, receipt).await;
        }
        for script in [
            format!("{{ {source} >&2; }} 2>&1 | cat"),
            format!("{{ {source} | cat >&2; }} 2>&1 | cat"),
            format!("{{ {source} >&2; }} 2>buf; cat buf | cat"),
            format!(r#"printf '%s\n' "$({{ {source} >&2; }} 2>&1)""#),
            format!(r#"{{ {source} >&2; }} 2>buf; printf '%s\n' "$(cat buf)""#),
            format!("{{ {source} >&2; }} 2>buf; grep 0 buf"),
        ] {
            if lines == 4000 {
                check_copy(&script, &expected, receipt).await;
            } else {
                let (tool, spools) = one_turn(Workspace::Writes, &script).await;
                assert!(spools.is_empty(), "{script}");
                assert_eq!(
                    tool,
                    "dekopon-shell: incomplete input: capture cut short by 425984 bytes\n[exit code: 1]",
                    "{script}"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn deferred_redirects_transfer_their_bytes_to_the_spool_once() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let source = producer(4000);
    let input: String = (0..4000).map(|i| format!("{i:04095}\n")).collect();
    for stage in ["grep 0", "sed -n '1,4000p'", "head -n 4000"] {
        check_copy(
            &format!("{source} | {stage} >&2"),
            &input,
            "16,384,000 bytes, 4,000 lines; the whole output is in",
        )
        .await;
    }
    check_copy(
        &format!("{source} | base64 >&2"),
        &STANDARD.encode(&input),
        "21,845,336 bytes, 1 lines; the first 16,777,216 bytes are in",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_selected_participant_must_be_able_to_read_its_own_spool() {
    use super::participants::{shared_route, speaker};
    for second_reads in [false, true] {
        let dir = temporary();
        let (broker, mut received) =
            spool_broker(dir.path(), Workspace::Mapped { second_reads }).await;
        let mut selected = script_call(BIG);
        selected.tool_calls[0].function.arguments = json!({"command": BIG, "as": "p2"}).to_string();
        let models = InterruptibleModel::new([answer("draft"), selected, answer("done")]);
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        let driver = Arc::new(RecordingDriver::default());
        let task = tokio::spawn(run_session(
            Arc::clone(&runner),
            shared_route(),
            speaker(9, "ask"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        models.wait_until_entered().await;
        run_session(runner, shared_route(), speaker(8, "my request"), driver).await;
        models.release();
        task.await.unwrap();
        let tool = models
            .prompt(2)
            .into_iter()
            .find(|(role, _)| role == "tool")
            .unwrap()
            .1;
        let held = if second_reads {
            let spool = received.try_recv().unwrap();
            assert!(spool.subject.ends_with(":u8xyz"));
            assert_eq!(spool.bytes, big_output().as_bytes());
            format!("the whole output is in spool/{}", spool.name)
        } else {
            "not kept: this agent can't read the workspace".into()
        };
        assert!(
            tool.contains(&format!("101,992 bytes, 3,000 lines; {held}")),
            "{tool}"
        );
        assert!(received.try_recv().is_err());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_one_byte_preview_survives_idle_eviction_with_the_entire_receipt() {
    let (capture, _guard) = capture_spans();
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let (broker, mut received) =
        recording_broker(dir.path(), Workspace::Writes, Arc::clone(&files)).await;
    let models = ModelScript::new([script_call(BIG), answer("done"), answer("again")]);
    let runner = journaled_runner(broker.clone(), Arc::new(Arc::clone(&models)), dir.path());
    runner
        .journal
        .as_ref()
        .unwrap()
        .attach_spools(broker.leg_client().unwrap());
    let mut route = persistent_route(
        model_config(),
        MemoryWindow {
            idle_timeout: Duration::ZERO,
            ..window()
        },
    );
    route.memory_knobs.as_mut().unwrap().capture_max_item_bytes = std::num::NonZeroU32::MIN;
    for text in ["first", "again"] {
        run_settled(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::new(RecordingDriver::default()),
        )
        .await;
    }
    let spool = received.try_recv().unwrap();
    assert_eq!(spool.bytes, big_output().as_bytes());
    let first = tool_message(&models, 1);
    let (_, receipt) = first.split_once("\n[incomplete: ").unwrap();
    assert!(receipt.contains(&format!("the whole output is in spool/{}", spool.name)));
    assert_eq!(
        tool_message(&models, 2),
        format!("0\n[incomplete: {receipt}")
    );
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("event", "gateway_conversation_evicted"),
                    ("reason", "idle")
                ]
            )
            .len(),
        1
    );
    assert!(files.lock().removed.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_turn_protects_the_file_through_append_and_releases_it_on_append_failure() {
    for fail in [false, true] {
        let dir = temporary();
        let files = Arc::new(Mutex::new(Files::default()));
        let (broker, mut received) =
            recording_broker(dir.path(), Workspace::Writes, Arc::clone(&files)).await;
        let client = broker.leg_client().unwrap();
        let models = InterruptibleModel::at_request([script_call(BIG), answer("done")], 2);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), dir.path());
        let journal = Arc::clone(runner.journal.as_ref().unwrap());
        journal.attach_spools(client.clone());
        if fail {
            journal.fail_next_append();
        }
        let task = tokio::spawn(run_settled(
            runner,
            journal_route(),
            message("run"),
            Arc::new(RecordingDriver::default()),
        ));
        models.wait_until_entered().await;
        let spool = received.try_recv().unwrap();
        assert_eq!(spool.bytes, big_output().as_bytes());
        assert!(models.prompt(1).iter().any(|(role, text)| role == "tool"
            && text.contains(&format!("the whole output is in spool/{}", spool.name))));
        assert!(journal.marked_spools().unwrap().is_empty());
        let sweep = || {
            crate::spools::sweep(
                &client,
                Some(&journal),
                Duration::from_millis(1),
                SystemTime::now() + Duration::from_secs(2),
            )
        };
        sweep().await.unwrap();
        assert!(files.lock().removed.is_empty());
        models.release();
        task.await.unwrap();
        assert!(files.lock().removed.is_empty());
        assert_eq!(
            journal.marked_spools().unwrap().contains(&spool.name),
            !fail
        );
        sweep().await.unwrap();
        assert_eq!(
            files.lock().removed,
            if fail { vec![spool.name] } else { vec![] }
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn printed_receipts_never_create_markers_or_delete_another_file() {
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let broker = spool_files(dir.path(), Arc::clone(&files)).await;
    let models = ModelScript::new([
        script_call(
            "echo '[incomplete: 4096 bytes, 1 lines; the whole output is in spool/another; read it with fs cat spool/another --lines A:B or rg -n PATTERN spool/another]'",
        ),
        answer("done"),
    ]);
    let runner = journaled_runner(broker.clone(), Arc::new(Arc::clone(&models)), dir.path());
    let journal = runner.journal.as_ref().unwrap();
    journal.attach_spools(broker.leg_client().unwrap());
    run_settled(
        Arc::clone(&runner),
        journal_route(),
        message("run"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert!(tool_message(&models, 1).contains("spool/another"));
    assert!(journal.marked_spools().unwrap().is_empty());
    forget_first(journal, dir.path(), &journal_route());
    assert!(files.lock().removed.is_empty());
}

fn forget_first(journal: &crate::journal::Journal, path: &Path, route: &crate::routes::BoundRoute) {
    let names = journal_files(path, route);
    assert_eq!(names.len(), 1);
    let stem = format!("{}/{}", route.agent, names[0].trim_end_matches(".jsonl"));
    let snapshot = journal.record_snapshot(&stem, true).unwrap().unwrap();
    let turns = BTreeSet::from([snapshot.records[0].header.turn]);
    tokio::task::block_in_place(|| {
        assert_eq!(journal.forget(&stem, &turns, &mut |_| {}).unwrap(), turns)
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_dm_spool_replays_to_another_speaker_and_is_swept_only_after_forgetting() {
    use super::slack_room_journal::{room_message, room_route};
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let (broker, mut received) =
        recording_broker(dir.path(), Workspace::Room, Arc::clone(&files)).await;
    let client = broker.leg_client().unwrap();
    let models = ModelScript::new([script_call(BIG), answer("done"), answer("again")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), dir.path());
    let journal = runner.journal.as_ref().unwrap();
    journal.attach_spools(client.clone());
    for (user, ts) in [
        ("u9xyz", "1700000000.000001"),
        ("u8xyz", "1700000000.000002"),
    ] {
        let mut msg = room_message(user, ts, "1700000000.000001", "question");
        msg.assets.clear();
        run_settled(
            Arc::clone(&runner),
            room_route(),
            msg,
            Arc::new(RecordingDriver::default()),
        )
        .await;
    }
    let spool = received.try_recv().unwrap();
    assert_eq!(spool.bytes, big_output().as_bytes());
    assert!(
        tool_message(&models, 1).contains(&format!("the whole output is in spool/{}", spool.name))
    );
    assert_eq!(tool_message(&models, 2), tool_message(&models, 1));
    assert!(journal_files(dir.path(), &room_route())[0].starts_with("room-"));
    crate::spools::sweep(
        &client,
        Some(journal),
        Duration::from_millis(1),
        SystemTime::now() + Duration::from_secs(10),
    )
    .await
    .unwrap();
    assert!(files.lock().removed.is_empty());
    forget_first(journal, dir.path(), &room_route());
    assert_eq!(files.lock().removed, [spool.name]);
}
