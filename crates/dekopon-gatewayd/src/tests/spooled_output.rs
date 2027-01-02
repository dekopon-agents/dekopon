use super::*;
use dekopon_broker_protocol::{BrokerResponse, SpoolOperation};
use dekopon_core::spool::SpoolInfo;
use std::os::unix::fs::FileExt as _;

pub(super) const NEEDLE: &str = "NEEDLE-ONLY-IN-THE-MIDDLE";
pub(crate) const BIG: &str = r#"awk 'BEGIN { for (i = 0; i < 3000; i++) if (i == 1500) print "NEEDLE-ONLY-IN-THE-MIDDLE"; else printf "%033d\n", i }'"#;

pub(super) fn big_output() -> String {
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
    Pools,
}

const STAY: &str = "dekopon-provider-follow.stay";

impl Workspace {
    fn host(self, directory: &Path) -> Option<dekopon_storage_host::StorageHost> {
        matches!(self, Workspace::Pools).then(|| {
            dekopon_storage_host::StorageHost::open(
                directory.canonicalize().unwrap().join("storage"),
                Default::default(),
            )
            .unwrap()
        })
    }

    fn capabilities(self, attestation: Option<&Attestation>) -> ResponseEnvelope {
        let second =
            attestation.is_some_and(|claim| claim.subjects.name().to_string().ends_with(":u8xyz"));
        let mut grants = vec![capability("cli-probe.upper")];
        if !matches!(
            (self, second),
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
        let words = if matches!(self, Workspace::Room) {
            grants.push(capability(STAY));
            vec!["fs".into(), "follow".into()]
        } else if matches!(self, Workspace::NoWord) {
            Vec::new()
        } else {
            vec!["fs".into()]
        };
        if matches!(
            self,
            Workspace::Mapped { .. } | Workspace::Room | Workspace::Pools
        ) {
            let principal = if second { "second" } else { "first" };
            ResponseEnvelope::chat_capabilities(
                grants,
                words,
                BTreeMap::new(),
                Some(principal.parse().unwrap()),
            )
            .with_space(
                matches!(self, Workspace::Mapped { .. })
                    .then(|| vec!["cli-probe.upper".parse().unwrap()]),
            )
        } else {
            ResponseEnvelope::capabilities(grants, words, BTreeMap::new())
        }
    }

    fn spooled(self, path: String) -> ResponseEnvelope {
        match self {
            Workspace::Writes | Workspace::Mapped { .. } | Workspace::Room | Workspace::Pools => {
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
}

struct Spool {
    subject: String,
    trigger: dekopon_broker_protocol::Trigger,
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
    reads: Vec<Vec<u8>>,
    wait_for: Option<(Arc<crate::jobs::Jobs>, dekopon_process::JobId)>,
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

fn spool_identity(claim: &Attestation) -> dekopon_storage_host::PoolIdentity {
    use dekopon_storage_host::{AttestedConversation, PoolIdentity, PoolIsolation};
    let scope = claim.scope.as_ref().unwrap();
    PoolIdentity::new(
        claim.agent.as_str(),
        scope.level.unwrap_or_default(),
        PoolIsolation::Shared,
        &AttestedConversation {
            transport_kind: scope.kind.to_string(),
            transport: scope.transport.to_string(),
            channel: scope.conversation.id.clone(),
            thread: scope.conversation.thread.clone(),
        },
    )
}

pub(super) fn pool(
    host: &dekopon_storage_host::StorageHost,
    claim: &Attestation,
) -> Arc<dekopon_storage_host::Pool> {
    use dekopon_capability::{StorageAccess, StorageInterface, StorageIsolation, StorageScope};
    use dekopon_storage_host::StorageGrantRequest;
    let scope = claim.scope.as_ref().unwrap();
    let request = StorageGrantRequest::new(
        "read".parse().unwrap(),
        "fs.read".parse().unwrap(),
        "fs".parse().unwrap(),
        StorageInterface::Workspace,
        StorageAccess::ReadOnly,
        StorageScope::SharedConversation,
        claim.agent.clone(),
        scope.kind.to_string(),
        scope.transport.to_string(),
        scope.conversation.id.clone(),
        scope.conversation.key(),
    )
    .with_workspace(
        scope.level.unwrap_or_default(),
        StorageIsolation::Shared,
        scope.conversation.thread.clone(),
    );
    host.begin_workspace(host.grant(request).unwrap())
        .unwrap()
        .pool()
}

async fn wait_for_collector(files: &Mutex<Files>) {
    let gate = files.lock().wait_for.take();
    if let Some((jobs, id)) = gate {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !jobs.waiting_for(id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("wait registered before spool reply");
    }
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
    let host = workspace.host(directory);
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
                    workspace.capabilities(attestation.as_ref())
                }
                BrokerRequest::Run { word, .. } if word == "follow" => invoked(STAY, json!({})),
                BrokerRequest::Invoke { invocation, .. }
                    if invocation.capability.as_str() == STAY =>
                {
                    ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![])
                }
                BrokerRequest::Run { word, argv, .. }
                    if word == "fs"
                        && argv == [dekopon_broker_protocol::Arg::Text("fail".into())] =>
                {
                    ResponseEnvelope {
                        api_version: request.api_version,
                        response: BrokerResponse::Ran {
                            outcome: dekopon_broker_protocol::RunOutcome::Rendered {
                                stdout: String::new(),
                                stderr: "missing file".into(),
                                status: 3,
                            },
                        },
                    }
                }
                BrokerRequest::Run {
                    word,
                    argv,
                    attestation: Some(claim),
                    ..
                } if word == "fs" => {
                    use dekopon_broker_protocol::{Arg, RunOutcome};
                    let pool = pool(host.as_ref().unwrap(), &claim);
                    let [Arg::Text(command), Arg::Text(path)] = &argv[..] else {
                        panic!("{argv:?}");
                    };
                    let stdout = match command.as_str() {
                        "cat" => {
                            let bytes = pool.open(path).unwrap().read_at(0, 1 << 20).unwrap();
                            files.lock().reads.push(bytes.clone());
                            String::from_utf8(bytes).unwrap()
                        }
                        "ls" if pool.stat(path).unwrap().is_none() => String::new(),
                        "ls" => pool
                            .list(path, None, 100)
                            .unwrap()
                            .entries
                            .into_iter()
                            .map(|entry| format!("{}\n", entry.name))
                            .collect(),
                        _ => panic!("{command}"),
                    };
                    ResponseEnvelope {
                        api_version: request.api_version,
                        response: BrokerResponse::Ran {
                            outcome: RunOutcome::Rendered {
                                stdout,
                                stderr: String::new(),
                                status: 0,
                            },
                        },
                    }
                }
                BrokerRequest::ManageSpools { action } => {
                    if let (Some(host), SpoolOperation::Remove { id }) = (&host, &action) {
                        host.remove_spool(id).unwrap();
                    }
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
                    if let Some(host) = &host {
                        let identity = spool_identity(&attestation);
                        assert_eq!(
                            host.spool_output(&identity, &name, &file, bytes).unwrap(),
                            path
                        );
                    }
                    files.lock().entries.push(SpoolInfo {
                        id: name.clone(),
                        bytes,
                        modified: SystemTime::now(),
                    });
                    drop(spools.send(Spool {
                        subject: attestation.subjects.name().to_string(),
                        trigger: attestation.scope.unwrap().trigger,
                        name,
                        bytes: copied,
                    }));
                    wait_for_collector(&files).await;
                    workspace.spooled(path)
                }
                other @ (BrokerRequest::Run { .. }
                | BrokerRequest::Invoke { .. }
                | BrokerRequest::CarryWorkspace { .. }
                | BrokerRequest::UpcallResult { .. }
                | BrokerRequest::ResolveWriter { .. }
                | BrokerRequest::SignAwsPost { .. }
                | BrokerRequest::WouldPass { .. }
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
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        received,
    )
}

async fn one_turn(workspace: Workspace, script: &str) -> (String, Vec<Spool>) {
    with_output(workspace, script, Arc::default()).await
}

async fn with_output(
    workspace: Workspace,
    script: &str,
    strategy: Arc<dekopon_core::tool_output::Strategy>,
) -> (String, Vec<Spool>) {
    let directory = temporary();
    let (broker, mut received) = spool_broker(directory.path(), workspace).await;
    let models = ModelScript::new([script_call(script), answer("done")]);
    let mut route = route(model_config());
    route.tool_output = strategy;
    run_settled(
        super::jobs_e2e::runner_with_jobs(broker, Arc::clone(&models), 4, 6),
        route,
        message("run it"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let mut spools = Vec::new();
    while let Ok(spool) = received.try_recv() {
        spools.push(spool);
    }
    if spools.is_empty() {
        assert!(!directory.path().join("storage/workspace/pools").exists());
    }
    (tool_message(&models, 1), spools)
}

#[test]
fn a_job_summary_keeps_the_answer_outside_a_head_only_preview() {
    use super::message_traces::{field, summary};

    for spool in [true, false] {
        let spans = traced(async {
            let mut strategy = dekopon_core::tool_output::builtins()
                .remove("claude")
                .unwrap();
            strategy.spool = spool;
            let script = r#"{ awk 'BEGIN { for (i=0; i<31; i++) printf "%01000d", 0; print "\nfinished" }' & wait; } > preview; jobs --result 1"#;
            let (tool, copies) = with_output(Workspace::Writes, script, Arc::new(strategy)).await;
            let result = job_json(tool.strip_prefix("[1]\n").unwrap());
            assert_eq!(result["bytes"], 31_010);
            assert_eq!(result["lines"], 2);
            assert_eq!(result["truncated"], true);
            let preview = result["output"].as_str().unwrap();
            assert!(preview.contains(&format!("\n{}\n", "0".repeat(2000))));
            assert!(!preview.contains("finished"));
            assert_eq!(copies.len(), usize::from(spool));
            if spool {
                assert_eq!(
                    copies[0].bytes,
                    format!("{}\nfinished\n", "0".repeat(31_000)).as_bytes()
                );
                assert_eq!(
                    result["kept"],
                    json!({"spool":format!("spool/{}", copies[0].name),"whole":true})
                );
            } else {
                assert_eq!(
                    result["kept"],
                    json!({"nowhere":"this route's strategy keeps no copy"})
                );
            }
        });
        let mut jobs = spans.iter().filter(|s| s.name == "gateway.job");
        let row = summary(jobs.next().unwrap());
        assert!(jobs.next().is_none());
        assert_eq!(field(row, "summary.answered"), Some(&"finished".into()));
    }
}

#[test]
fn a_job_summary_excerpts_the_start_of_a_line_longer_than_the_tail() {
    use super::message_traces::{field, summary};

    let spans = traced(async {
        let script = r#"awk 'BEGIN { print "before"; printf "start🙂"; for (i=0; i<41; i++) printf "%01000d", 0; printf "end" }' & wait"#;
        let (tool, _) = one_turn(Workspace::NoRead, script).await;
        assert!(tool.contains("tokens truncated"));
        assert!(tool.contains("end\n[incomplete:"));
    });
    let job = spans.iter().find(|s| s.name == "gateway.job").unwrap();
    assert_eq!(
        field(summary(job), "summary.answered"),
        Some(&format!("start🙂{}…", "0".repeat(193)).into())
    );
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
    assert!(preview.len() <= 40_200, "{}", preview.len());
    assert!(preview.starts_with(
        "Warning: truncated output (original token count: 25498)\nTotal output lines: 3000\n"
    ));
    assert!(preview.contains(&format!("\n{:033}\n", 0)));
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
        let (tool, spools) = one_turn(workspace, LINES).await;
        assert_eq!(spools.len(), requests);
        assert_eq!(
            tool,
            transcript("codex", Printed::Lines, Receipt::NotKept(reason))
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
        &(STANDARD.encode(&input) + "\n"),
        "21,845,337 bytes, 1 lines; the first 16,777,216 bytes are in",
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
async fn a_one_byte_capture_can_drop_the_receipt_without_reopening_the_spool() {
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
    route.memory_knobs.as_mut().unwrap().capture_max_item_bytes = 1;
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
    assert_eq!(tool_message(&models, 2), "W");
    assert!(
        runner
            .journal
            .as_ref()
            .unwrap()
            .marked_spools()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("message", "gateway.conversation.evicted"),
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
    forget_in(journal, route, &names[0]);
}

fn forget_in(journal: &crate::journal::Journal, route: &crate::routes::BoundRoute, name: &str) {
    let stem = format!("{}/{}", route.agent, name.trim_end_matches(".jsonl"));
    let snapshot = journal.record_snapshot(&stem, true).unwrap().unwrap();
    let turns = BTreeSet::from([snapshot.records[0].header.turn]);
    tokio::task::block_in_place(|| {
        assert_eq!(journal.forget(&stem, &turns, &mut |_| {}).unwrap(), turns)
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_dm_spool_replays_to_another_speaker_and_is_swept_only_after_forgetting() {
    for script in [BIG, &format!("{BIG} & wait")] {
        check_group_dm_spool(script).await;
    }
}

async fn check_group_dm_spool(script: &str) {
    use super::slack_room_journal::{room_message, room_route};
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let (broker, mut received) =
        recording_broker(dir.path(), Workspace::Room, Arc::clone(&files)).await;
    let client = broker.leg_client().unwrap();
    let models = ModelScript::new([script_call(script), answer("done"), answer("again")]);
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

const LINES: &str = r#"awk 'BEGIN { for(i=0;i<400;i++) printf "%034d\n",i; for(i=400;i<3000;i++) printf "%033d\n",i }'"#;

#[derive(Clone, Copy, Debug)]
enum Printed {
    Lines,
    Long,
    Short,
}

impl Printed {
    fn script(self) -> &'static str {
        match self {
            Printed::Lines => LINES,
            Printed::Long => r#"awk 'BEGIN { for(i=0;i<13100;i++) printf "%010d",i }'"#,
            Printed::Short => r#"awk 'BEGIN { printf "%04096d",7 }'"#,
        }
    }

    fn output(self) -> String {
        match self {
            Printed::Lines => (0..400)
                .map(|i| format!("{i:034}\n"))
                .chain((400..3000).map(|i| format!("{i:033}\n")))
                .collect(),
            Printed::Long => (0..13100).map(|i| format!("{i:010}")).collect(),
            Printed::Short => format!("{:04096}", 7),
        }
    }
}

enum Receipt<'a> {
    Saved(&'a str),
    NotKept(&'a str),
}

// The cut points and counts are literals because taking one from the code under test would let both move together.
fn transcript(style: &str, printed: Printed, receipt: Receipt<'_>) -> String {
    let output = printed.output();
    let offset = |(line, byte): (usize, usize)| {
        let before = output.split_inclusive('\n').take(line - 1);
        before.map(str::len).sum::<usize>() + byte
    };
    let cut = |from, to| &output[offset(from)..offset(to)];
    let (pi, claude, kept) = match receipt {
        Receipt::Saved(id) => (
            format!(". Full output: spool/{id}"),
            format!(" Full output saved to: spool/{id}"),
            match printed {
                Printed::Lines => format!(
                    "the whole output is in spool/{id}; read it with fs cat spool/{id} --lines A:B or rg -n PATTERN spool/{id}"
                ),
                Printed::Long | Printed::Short => format!(
                    "the whole output is in spool/{id}; read it with cut -c 1-200 spool/{id} or, for JSON, jq '.status' spool/{id}"
                ),
            },
        ),
        Receipt::NotKept(reason) => (
            String::new(),
            String::new(),
            format!(
                "not kept: {reason}; for a read, the missing part comes back by running it again through grep, head or tail"
            ),
        ),
    };
    let codex = |tokens, lines, head, omitted, tail| {
        format!(
            "Warning: truncated output (original token count: {tokens})\nTotal output lines: {lines}\n{head}\n…{omitted} tokens truncated…\n{tail}"
        )
    };
    let claude = |size, head| {
        format!(
            "<persisted-output>\nOutput too large ({size}).{claude}\n\nPreview (first 2KB):\n{head}\n...\n</persisted-output>"
        )
    };
    let size = match printed {
        Printed::Lines => "102,400 bytes, 3,000 lines",
        Printed::Long => "131,000 bytes, 1 lines",
        Printed::Short => return format!("{output}\n[exit code: 0]"),
    };
    let shown = match (style, printed) {
        ("codex", Printed::Lines) => codex(
            25600,
            3000,
            cut((1, 0), (577, 16)),
            15600,
            cut((2412, 26), (3000, 33)),
        ),
        ("codex", Printed::Long | Printed::Short) => codex(
            32750,
            1,
            cut((1, 0), (1, 20_000)),
            22750,
            cut((1, 111_000), (1, 131_000)),
        ),
        ("pi", Printed::Lines) => format!(
            "{}\n[Showing lines 1496-3000 of 3000 (50KB limit){pi}]",
            cut((1496, 0), (3000, 33))
        ),
        ("pi", Printed::Long | Printed::Short) => format!(
            "{}\n[Showing last 50KB of line 1 (line is 128KB){pi}]",
            cut((1, 79_800), (1, 131_000))
        ),
        ("claude", Printed::Lines) => claude("100.0KB", cut((1, 0), (58, 5))),
        ("claude", Printed::Long | Printed::Short) => claude("127.9KB", cut((1, 0), (1, 2_000))),
        (other, _) => panic!("no transcript for {other}"),
    };
    format!("{shown}\n[incomplete: {size}; {kept}]\n[exit code: 0]")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_first_large_result_can_be_listed_and_read_in_full_at_its_receipt_path() {
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let (broker, mut received) =
        recording_broker(dir.path(), Workspace::Pools, Arc::clone(&files)).await;
    let models = ModelScript::new([script_call(LINES), answer("saved")]);
    let runner = runner(broker, Arc::clone(&models), 4);
    let run = || {
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            message("run"),
            Arc::new(RecordingDriver::default()),
        )
    };
    assert!(!dir.path().join("storage/workspace/pools").exists());
    run().await;

    let spool = received.try_recv().unwrap();
    let tool = tool_message(&models, 1);
    let path = tool
        .split_once("the whole output is in ")
        .unwrap()
        .1
        .split_once(';')
        .unwrap()
        .0;
    assert_eq!(path, format!("spool/{}", spool.name));
    models.turns.lock().extend([
        Ok(script_call(&format!("fs ls spool; fs cat {path} | wc -c"))),
        Ok(answer("read")),
    ]);
    run().await;
    assert_eq!(
        tool_message(&models, 3),
        format!("{}\n102400\n[exit code: 0]", spool.name)
    );
    assert!(files.lock().reads == [Printed::Lines.output().as_bytes()]);
    assert!(received.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_receipt_commands_read_a_slice_and_a_small_json_field_without_spooling_again() {
    let dir = temporary();
    let (broker, mut received) = spool_broker(dir.path(), Workspace::Pools).await;
    let script = r#"awk 'BEGIN {
        printf "{\"before\":\""
        for (i=0; i<64; i++) printf "%01024d", i
        printf "\",\"status\":\"ready\",\"after\":\""
        for (i=0; i<64; i++) printf "%01024d", i
        print "\"}"
    }'"#;
    let models = ModelScript::new([script_call(script), answer("saved")]);
    let runner = runner(broker, Arc::clone(&models), 4);
    let run = || {
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            message("run"),
            Arc::new(RecordingDriver::default()),
        )
    };
    run().await;
    let spool = received.try_recv().expect("saved JSON");
    let tool = tool_message(&models, 1);
    assert!(!tool.contains("ready"));
    let advice = tool
        .strip_suffix("]\n[exit code: 0]")
        .unwrap()
        .split_once("; read it with ")
        .unwrap()
        .1;
    let (cut, jq) = advice.split_once(" or, for JSON, ").expect("both commands");
    models
        .turns
        .lock()
        .extend([Ok(script_call(&format!("{jq}; {cut}"))), Ok(answer("read"))]);
    run().await;
    let slice = std::str::from_utf8(&spool.bytes[..200]).unwrap();
    assert_eq!(
        tool_message(&models, 3),
        format!("\"ready\"\n{slice}\n[exit code: 0]")
    );
    assert!(received.try_recv().is_err(), "no second spool");
}

#[tokio::test(flavor = "multi_thread")]
async fn builtins_match_the_model_transcripts_with_and_without_a_workspace() {
    for (name, strategy) in dekopon_core::tool_output::builtins() {
        for printed in [Printed::Lines, Printed::Long, Printed::Short] {
            for (workspace, refusal) in [
                (Workspace::Writes, None),
                (
                    Workspace::Absent,
                    Some("this conversation has no workspace"),
                ),
            ] {
                let case = format!("{name} {printed:?} {refusal:?}");
                let (text, copies) =
                    with_output(workspace, printed.script(), Arc::new(strategy.clone())).await;
                let output = printed.output();
                assert_eq!(copies.len(), usize::from(output.len() != 4096), "{case}");
                let id = copies.first().map_or("", |copy| {
                    assert!(copy.bytes == output.as_bytes(), "{case}");
                    copy.name.as_str()
                });
                let receipt = refusal.map_or(Receipt::Saved(id), Receipt::NotKept);
                assert_eq!(text, transcript(name, printed, receipt), "{case}");
            }
        }
    }
}

const BIG_JOB: &str = r#"awk 'BEGIN { for (i=0; i<2200; i++) printf "%061d\n", i; for (i=2200; i<5000; i++) printf "%060d\n", i }' &"#;

fn job_json(tool: &str) -> Value {
    let object = tool
        .strip_suffix("\n[exit code: 0]")
        .expect("successful result");
    assert!(object.len() < 40_000);
    serde_json::from_str(object).expect("one complete job result")
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_shares_room_between_inline_results_and_keeps_short_jobs_whole() {
    let job = |label, lines| {
        format!(r#"awk 'BEGIN {{ for (i=0; i<{lines}; i++) printf "{label}%060d\n", i }}' &"#)
    };
    for (lines, rest) in [
        (480, "echo small & wait".to_owned()),
        (480, "wait; echo small & wait".to_owned()),
        (330, format!("{} wait", job('c', 330))),
    ] {
        let script = format!("{} {} {rest}", job('a', lines), job('b', lines));
        let (tool, spools) = one_turn(Workspace::Writes, &script).await;
        assert!(spools.is_empty(), "{script}");
        let labels = if lines == 330 { "abc" } else { "ab" };
        for (index, label) in labels.chars().enumerate() {
            assert!(tool.contains(&format!("{label}{:060}\n", 0)), "{script}");
            assert!(
                tool.contains(&format!("jobs --result {}", index + 1)),
                "{script}"
            );
        }
        if lines == 480 {
            assert!(tool.ends_with("\nsmall\n[exit code: 0]"), "{script}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_shares_room_between_inline_and_saved_output() {
    let script =
        format!(r#"awk 'BEGIN {{ for (i=0; i<399; i++) printf "%099d\n", i }}' & {BIG_JOB} wait"#);
    let (tool, spools) = one_turn(Workspace::Writes, &script).await;
    assert_eq!(spools.len(), 1);
    assert!(tool.contains(&format!("spool/{}", spools[0].name)));
    assert!(tool.contains("jobs --result 1"));
    assert!(tool.contains(&format!("{:099}\n", 1)));
    assert!(tool.contains(&format!("{:061}\n", 1)));
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_prints_unequal_jobs_whole_when_they_fit_together() {
    let script = r#"awk 'BEGIN { for (i=0; i<300; i++) printf "%099d\n", i }' & awk 'BEGIN { for (i=0; i<50; i++) printf "%099d\n", i }' & wait"#;
    let (tool, spools) = one_turn(Workspace::Writes, script).await;
    let expected = (0..300)
        .chain(0..50)
        .map(|n| format!("{n:099}\n"))
        .collect::<String>();
    assert!(spools.is_empty());
    assert_eq!(tool, format!("[1]\n[2]\n{expected}[exit code: 0]"));
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_leaves_room_for_later_output_even_across_separate_waits() {
    for rest in [
        "echo small & wait",
        "echo small & wait 1; wait 2",
        "wait; echo small",
    ] {
        let (tool, spools) = one_turn(Workspace::Writes, &format!("{BIG_JOB} {rest}")).await;
        assert!(tool.ends_with("\nsmall\n[exit code: 0]"), "{rest}: {tool}");
        assert_eq!(spools.len(), 1);
        assert_eq!(spools[0].bytes.len(), 307_200);
        assert_eq!(tool.matches("[incomplete:").count(), 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_shares_the_window_between_large_jobs() {
    for waits in ["wait", "wait 1; echo between; wait 2"] {
        let script = format!("{BIG_JOB} {BIG_JOB} {waits}");
        let (tool, spools) = one_turn(Workspace::Writes, &script).await;
        assert_eq!(spools.len(), 2, "{waits}");
        for spool in spools {
            assert_eq!(spool.bytes.len(), 307_200);
            assert!(tool.contains(&format!("spool/{}", spool.name)));
        }
        assert_eq!(tool.matches("[incomplete:").count(), 2);
        assert_eq!(tool.matches(&format!("{:061}\n", 1)).count(), 2);
        assert_eq!(tool.matches(&format!("{:060}\n", 4999)).count(), 2);
        if waits != "wait" {
            assert!(tool.contains("\nbetween\nWarning:"));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_on_terminal_stderr_shares_the_scripts_output_budget() {
    let script = format!("{{ {BIG_JOB} wait; }} >&2");
    let (tool, spools) = one_turn(Workspace::Writes, &script).await;
    assert_eq!(spools.len(), 1);
    assert_eq!(spools[0].trigger, dekopon_broker_protocol::Trigger::Job);
    assert_eq!(spools[0].bytes.len(), 307_200);
    assert!(tool.starts_with("[1]\nWarning: truncated output"));
    assert_eq!(tool.matches("Warning: truncated output").count(), 1);
    assert_eq!(tool.matches("[incomplete:").count(), 1);
    assert!(tool.contains(&format!("spool/{}", spools[0].name)));
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_fits_the_job_in_the_remaining_output_with_one_receipt_and_one_file() {
    let script = format!("echo before; {BIG_JOB} wait; wait 1");
    let (tool, spools) = one_turn(Workspace::Writes, &script).await;
    assert_eq!(spools.len(), 1);
    let spool = &spools[0];
    assert_eq!(spool.trigger, dekopon_broker_protocol::Trigger::Job);
    assert_eq!(spool.bytes.len(), 307_200);
    assert!(tool.starts_with("before\n[1]\nWarning: truncated output"));
    assert!(tool.ends_with("\n[exit code: 0]"));
    assert_eq!(tool.matches("[incomplete:").count(), 1);
    assert!(tool.contains(&format!(
        "[incomplete: 307,200 bytes, 5,000 lines; the whole output is in spool/{};",
        spool.name
    )));
}

async fn sweep_old_spools(
    client: &dekopon_broker_protocol::BrokerClient,
    journal: &Arc<crate::journal::Journal>,
) {
    crate::spools::sweep(
        client,
        Some(journal),
        Duration::from_millis(1),
        SystemTime::now() + Duration::from_secs(1),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_retains_the_job_and_script_receipts_after_loud_output() {
    check_wait_replay(&[format!("{BIG}; {BIG_JOB} wait")], false, 2).await;
    check_wait_replay(&[format!("{BIG_JOB} {BIG_JOB} {BIG}; wait")], false, 3).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_hint_after_loud_output_skips_the_child_marker() {
    let dir = temporary();
    let (broker, mut received) = spool_broker(dir.path(), Workspace::Writes).await;
    let script = format!("{BIG}; {{ {BIG_JOB} wait; }} & wait 1");
    let models = ModelScript::new([script_call(&script), answer("done")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), dir.path());
    run_settled(
        Arc::clone(&runner),
        persistent_route(model_config(), window()),
        message("run"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let child = received.try_recv().unwrap();
    let outer = received.try_recv().unwrap();
    let tool = tool_message(&models, 1);
    assert!(tool.contains("[see jobs --result 1]"));
    assert!(!tool.contains(&child.name));
    assert!(tool.contains(&outer.name));
    let journal = runner.journal.as_ref().unwrap();
    assert_eq!(journal.marked_spools().unwrap(), [outer.name].into());
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_retains_receipts_through_pipes() {
    check_wait_replay(&[format!("{{ {BIG_JOB} wait; }} | tail -n 20")], false, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_retains_receipts_through_substitution() {
    check_wait_replay(&[format!(r#"x=$({BIG_JOB} wait); echo "$x""#)], false, 2).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_retains_a_background_groups_child_receipt() {
    check_wait_replay(
        &[format!("{{ {BIG_JOB} wait; }} &"), "wait 1".into()],
        false,
        1,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_retains_a_foreground_groups_child_receipt() {
    check_wait_replay(&[format!("{{ {BIG_JOB} wait; }} & wait")], true, 1).await;
}

fn last_tool(models: &InterruptibleModel, index: usize) -> String {
    models
        .prompt(index)
        .into_iter()
        .rev()
        .find_map(|(role, text)| (role == "tool").then_some(text))
        .unwrap()
}

async fn check_wait_replay(scripts: &[String], foreground: bool, copies: usize) {
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let (broker, mut received) =
        recording_broker(dir.path(), Workspace::Writes, Arc::clone(&files)).await;
    let client = broker.leg_client().unwrap();
    let models = InterruptibleModel::at_request(
        scripts
            .iter()
            .map(|script| script_call(script))
            .chain([answer("done"), answer("again")]),
        scripts.len() + 1,
    );
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), dir.path());
    if foreground {
        runner.jobs.seal();
    }
    let route = persistent_route(model_config(), window());
    let journal = runner.journal.as_ref().unwrap();
    journal.attach_spools(client.clone());
    let run = |text| {
        run_settled(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::new(RecordingDriver::default()),
        )
    };
    let task = tokio::spawn(run("run"));
    models.wait_until_entered().await;
    sweep_old_spools(&client, journal).await;
    models.release();
    task.await.unwrap();
    run("again").await;
    let mut ids = BTreeSet::new();
    while let Ok(spool) = received.try_recv() {
        assert!(ids.insert(spool.name));
    }
    assert_eq!(ids.len(), copies, "{scripts:?}");
    let replay = last_tool(&models, scripts.len() + 1);
    assert_eq!(
        replay.matches("[incomplete:").count(),
        copies,
        "{scripts:?}"
    );
    for id in &ids {
        assert!(replay.contains(&format!("spool/{id}")), "{scripts:?}");
    }
    assert!(files.lock().removed.is_empty());
    assert_eq!(
        journal.marked_spools().unwrap(),
        ids.iter().cloned().collect()
    );
    sweep_old_spools(&client, journal).await;
    assert!(files.lock().removed.is_empty());
    forget_first(journal, dir.path(), &route);
    assert_eq!(
        files
            .lock()
            .removed
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>(),
        ids
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_in_a_private_thread_keeps_the_receipt_in_both_opening_records() {
    use super::slack_room_journal::room_message;
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let (broker, mut received) =
        recording_broker(dir.path(), Workspace::Room, Arc::clone(&files)).await;
    let client = broker.leg_client().unwrap();
    let models = ModelScript::new([
        script_call("follow stay"),
        script_call(&format!("{BIG_JOB} wait")),
        answer("done"),
        answer("again"),
    ]);
    let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), dir.path());
    Arc::get_mut(&mut runner).unwrap().follow = Some(Arc::new(
        crate::follow::FollowTable::restored(None, Vec::new(), SystemTime::now()),
    ));
    let journal = runner.journal.as_ref().unwrap();
    journal.attach_spools(client);
    let mut route = persistent_route(model_config(), window());
    route.follow = true;
    let root = "1700000000.000001";
    let run = |user, id, followed| {
        let mut msg = room_message(user, id, root, "question");
        msg.assets.clear();
        msg.conversation.kind = ConversationKind::Thread;
        msg.slack_private_follow = followed;
        run_settled(
            Arc::clone(&runner),
            route.clone(),
            msg,
            Arc::new(RecordingDriver::default()),
        )
    };
    run("u9xyz", root, false).await;
    let spool = received.try_recv().unwrap();
    let names = journal_files(dir.path(), &route);
    assert_eq!(names.len(), 2);
    let private = names
        .iter()
        .find(|name| !name.starts_with("room-"))
        .unwrap();
    let room = names.iter().find(|name| name.starts_with("room-")).unwrap();
    for name in [private, room] {
        let stem = format!("{}/{}", route.agent, name.trim_end_matches(".jsonl"));
        let snapshot = journal.record_snapshot(&stem, true).unwrap().unwrap();
        let receipts = &snapshot.records[0].header.job_receipts;
        assert_eq!(receipts.len(), 1, "{name}");
        assert_eq!(receipts[0].spool(), Some((spool.name.as_str(), 307_200)));
    }
    forget_in(journal, &route, private);
    assert!(files.lock().removed.is_empty());
    run("u8xyz", "1700000000.000002", true).await;
    assert!(tool_message(&models, 3).contains(&format!("spool/{}", spool.name)));
    forget_in(journal, &route, room);
    assert_eq!(files.lock().removed, [spool.name]);
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_keeps_the_job_spool_through_append_and_replay_until_forgotten() {
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let (broker, mut received) =
        recording_broker(dir.path(), Workspace::Writes, Arc::clone(&files)).await;
    let client = broker.leg_client().unwrap();
    let models = InterruptibleModel::at_request(
        [
            script_call(&format!("{BIG_JOB} wait; wait 1")),
            answer("done"),
        ],
        2,
    );
    let runner = journaled_runner(broker.clone(), Arc::new(Arc::clone(&models)), dir.path());
    files.lock().wait_for = Some((Arc::clone(&runner.jobs), dekopon_process::JobId::new(1)));
    let mut notices = runner.jobs.take_notices();
    let route = persistent_route(model_config(), window());
    let journal = runner.journal.as_ref().unwrap();
    journal.attach_spools(client.clone());
    let task = tokio::spawn(run_settled(
        Arc::clone(&runner),
        route.clone(),
        message("run"),
        Arc::new(RecordingDriver::default()),
    ));
    models.wait_until_entered().await;
    let spool = received.try_recv().unwrap();
    assert_eq!(spool.trigger, dekopon_broker_protocol::Trigger::Job);
    assert_eq!(spool.bytes.len(), 307_200);
    assert!(journal.marked_spools().unwrap().is_empty());
    sweep_old_spools(&client, journal).await;
    assert!(files.lock().removed.is_empty());
    models.release();
    task.await.unwrap();
    assert!(notices.try_recv().is_err());
    assert_eq!(
        journal.marked_spools().unwrap(),
        [spool.name.clone()].into()
    );
    assert!(files.lock().removed.is_empty());
    drop(runner);

    let replay = ModelScript::new([answer("again")]);
    let restarted = journaled_runner(broker, Arc::new(Arc::clone(&replay)), dir.path());
    let journal = restarted.journal.as_ref().unwrap();
    journal.attach_spools(client.clone());
    run_settled(
        Arc::clone(&restarted),
        route.clone(),
        message("again"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let tool = tool_message(&replay, 0);
    assert_eq!(tool.matches("[incomplete:").count(), 1);
    assert!(
        tool.lines().any(|line| line.starts_with("[incomplete:")
            && line.contains(&format!("spool/{}", spool.name)))
    );
    assert!(received.try_recv().is_err());
    assert_eq!(
        journal.marked_spools().unwrap(),
        [spool.name.clone()].into()
    );
    sweep_old_spools(&client, journal).await;
    assert!(files.lock().removed.is_empty());
    forget_first(journal, dir.path(), &route);
    assert_eq!(files.lock().removed, [spool.name]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_hint_or_failed_append_leaves_the_job_spool_for_the_sweep() {
    use dekopon_core::tool_output::{Keep, Strategy, Unit};

    for hint in [true, false] {
        let dir = temporary();
        let files = Arc::new(Mutex::new(Files::default()));
        let (broker, mut received) =
            recording_broker(dir.path(), Workspace::Writes, Arc::clone(&files)).await;
        let client = broker.leg_client().unwrap();
        let models = ModelScript::new([script_call(&format!("{BIG_JOB} wait")), answer("done")]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), dir.path());
        let journal = runner.journal.as_ref().unwrap();
        journal.attach_spools(client.clone());
        let mut route = persistent_route(model_config(), window());
        if hint {
            route.tool_output = Arc::new(Strategy {
                budget: [(Unit::Bytes, 128)].into(),
                keep: Keep {
                    head: [(Unit::Bytes, 64)].into(),
                    tail: [(Unit::Bytes, 64)].into(),
                },
                ..Default::default()
            });
        } else {
            journal.fail_next_append();
        }
        run_settled(
            Arc::clone(&runner),
            route,
            message("run"),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let spool = received.try_recv().unwrap();
        assert!(received.try_recv().is_err());
        let tool = tool_message(&models, 1);
        assert_eq!(tool.contains("[see jobs --result 1]"), hint);
        assert_eq!(tool.contains(&format!("spool/{}", spool.name)), !hint);
        assert!(journal.marked_spools().unwrap().is_empty());
        sweep_old_spools(&client, journal).await;
        assert_eq!(files.lock().removed, [spool.name]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_on_stderr_marks_whole_and_prefix_copies_until_their_last_turn() {
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let (broker, mut received) =
        recording_broker(dir.path(), Workspace::Writes, Arc::clone(&files)).await;
    let client = broker.leg_client().unwrap();
    let models = InterruptibleModel::at_request(
        [
            script_call(&format!("{{ {BIG_JOB} {} & wait; }} >&2", producer(4200))),
            answer("done"),
            script_call("wait 2"),
            answer("again"),
        ],
        4,
    );
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), dir.path());
    let journal = runner.journal.as_ref().unwrap();
    journal.attach_spools(client.clone());
    let route = persistent_route(model_config(), window());
    let run = |text| {
        run_settled(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::new(RecordingDriver::default()),
        )
    };
    run("run").await;
    let task = tokio::spawn(run("again"));
    models.wait_until_entered().await;
    let mut copies = [received.try_recv().unwrap(), received.try_recv().unwrap()];
    assert!(received.try_recv().is_err());
    copies.sort_by_key(|copy| copy.bytes.len());
    let [whole, prefix] = copies;
    assert_eq!(whole.bytes.len(), 307_200);
    assert_eq!(
        prefix.bytes.len() as u64,
        dekopon_core::MAX_SPOOLED_OUTPUT_BYTES
    );
    let first = last_tool(&models, 1);
    assert_eq!(first.matches("[incomplete:").count(), 2);
    assert!(first.contains(&format!("spool/{}", whole.name)));
    assert!(first.contains(&format!("spool/{}", prefix.name)));
    assert!(last_tool(&models, 3).contains(&format!("spool/{}", prefix.name)));
    assert_eq!(
        journal.marked_spools().unwrap(),
        [whole.name.clone(), prefix.name.clone()].into()
    );
    forget_first(journal, dir.path(), &route);
    assert!(journal.marked_spools().unwrap().is_empty());
    sweep_old_spools(&client, journal).await;
    models.release();
    task.await.unwrap();
    assert_eq!(files.lock().removed, std::slice::from_ref(&whole.name));
    assert_eq!(
        journal.marked_spools().unwrap(),
        [prefix.name.clone()].into()
    );
    forget_first(journal, dir.path(), &route);
    assert_eq!(files.lock().removed, [whole.name, prefix.name]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_foreground_job_spools_once_on_the_turns_connection() {
    let directory = temporary();
    let (broker, mut received) = spool_broker(directory.path(), Workspace::Writes).await;
    let models = ModelScript::new([script_call(&format!("{BIG_JOB} wait")), answer("done")]);
    let runner = super::jobs_e2e::runner_with_jobs(broker, Arc::clone(&models), 1, 1);
    runner.jobs.seal();
    let output =
        super::jobs_e2e::tool_output_of(&runner, &models, route(model_config()), message("run it"))
            .await;
    let spool = received.try_recv().expect("the job's output");
    assert_eq!(spool.trigger, dekopon_broker_protocol::Trigger::Message);
    assert_eq!(spool.bytes.len(), 307_200);
    assert_eq!(output.matches("[incomplete:").count(), 1);
    assert!(output.contains(&format!("spool/{}", spool.name)));
    assert!(received.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn job_output_is_readable_only_in_its_conversation() {
    use super::slack_room_journal::room_message;
    let root = "1700000000.000001";
    for kind in [
        ConversationKind::DirectMessage,
        ConversationKind::GroupDirectMessage,
        ConversationKind::Thread,
        ConversationKind::Channel,
    ] {
        let inbound = |user: &str, id: &str| {
            if kind == ConversationKind::DirectMessage {
                return message("run");
            }
            let mut msg = room_message(user, id, root, "run");
            msg.assets.clear();
            msg.conversation.kind = kind;
            if kind == ConversationKind::Channel {
                msg.conversation.thread = None;
            }
            msg
        };
        let dir = temporary();
        let files = Arc::new(Mutex::new(Files::default()));
        let (broker, mut received) =
            recording_broker(dir.path(), Workspace::Pools, Arc::clone(&files)).await;
        let models = ModelScript::new([
            script_call(BIG_JOB),
            answer("started"),
            script_call("jobs --result 1"),
            answer("done"),
            script_call("jobs --result 1 | cat"),
            answer("piped"),
        ]);
        let runner = runner(broker, Arc::clone(&models), 4);
        let mut notices = runner.jobs.take_notices();
        let run = |msg| {
            run_session(
                Arc::clone(&runner),
                route(model_config()),
                msg,
                Arc::new(RecordingDriver::default()),
            )
        };
        run(inbound("u9xyz", root)).await;
        let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
            .await
            .unwrap()
            .unwrap();
        let spool = received.try_recv().expect("job's spool");
        assert_eq!(spool.trigger, dekopon_broker_protocol::Trigger::Job);
        let expected = (0..5000)
            .map(|i| {
                if i < 2200 {
                    format!("{i:061}\n")
                } else {
                    format!("{i:060}\n")
                }
            })
            .collect::<String>();
        assert!(spool.bytes == expected.as_bytes());
        let path = format!("spool/{}", spool.name);
        assert!(notice.text.contains(&format!(
            "[incomplete: 307,200 bytes, 5,000 lines; the whole output is in {path};"
        )));
        run(inbound("u9xyz", "1700000000.000002")).await;
        let result = job_json(&tool_message(&models, 3));
        assert_eq!(result["bytes"], 307200);
        assert_eq!(result["lines"], 5000);
        assert_eq!(result["kept"], json!({"spool":path,"whole":true}));
        assert_eq!(result["truncated"], true);
        let output = result["output"].as_str().unwrap();
        assert!(output.starts_with("Warning: truncated output"));
        assert!(output.contains(&format!("\n{:061}\n", 0)));
        assert!(output.contains(&format!("{:060}\n[incomplete:", 4999)));
        run(inbound("u9xyz", "1700000000.000003")).await;
        assert_eq!(job_json(&tool_message(&models, 5)), result);
        models.turns.lock().extend([
            Ok(script_call(&format!("fs ls spool; fs cat {path} | wc -c"))),
            Ok(answer("read")),
            Ok(script_call("fs ls spool")),
            Ok(answer("other")),
        ]);
        let reader = inbound("u8xyz", "1700000000.000004");
        run(reader.clone()).await;
        assert_eq!(
            tool_message(&models, 7),
            format!("{}\n307200\n[exit code: 0]", spool.name)
        );
        assert!(files.lock().reads == [expected.as_bytes()]);
        let mut other = reader;
        other.conversation.id = "other".into();
        run(other).await;
        assert_eq!(tool_message(&models, 9), "[exit code: 0]");
        assert!(received.try_recv().is_err(), "no second spool");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn unavailable_job_spools_leave_parseable_json_with_counts_and_cause() {
    for (workspace, reason, writes) in [
        (Workspace::Absent, "this conversation has no workspace", 1),
        (
            Workspace::Full,
            "the workspace is full: storage.fs.perPool.maxBytes used 1 of 1",
            1,
        ),
        (Workspace::NoRead, "this agent can't read the workspace", 0),
        (Workspace::NoWord, "this agent can't read the workspace", 0),
    ] {
        let (tool, spools) = one_turn(
            workspace,
            &format!("{{ {BIG_JOB} wait; }} > preview; jobs --result 1"),
        )
        .await;
        let result = job_json(tool.strip_prefix("[1]\n").expect("job id"));
        assert_eq!(spools.len(), writes);
        assert_eq!(result["bytes"], 307200);
        assert_eq!(result["lines"], 5000);
        assert_eq!(result["kept"], json!({"nowhere":reason}));
        assert_eq!(result["truncated"], true);
        assert!(
            result["output"]
                .as_str()
                .unwrap()
                .contains(&format!("{:060}\n[incomplete:", 4999))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn small_job_output_keeps_the_final_newline_in_its_counts_only() {
    let (tool, spools) = one_turn(
        Workspace::Writes,
        r#"{ awk 'BEGIN { printf "%04095d\n", 1 }' & wait; } > preview; jobs --result 1"#,
    )
    .await;
    assert!(spools.is_empty());
    let result = job_json(tool.strip_prefix("[1]\n").unwrap());
    assert_eq!(
        result,
        json!({"id":1, "outcome":"succeeded", "exit":0, "output":format!("{:04095}",1), "assets":[], "truncated":false, "bytes":4096, "lines":1, "kept":{"nowhere":"within the spool threshold"}})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_spools_piped_stderr_with_stdout_in_order() {
    let (tool, spools) = one_turn(Workspace::Writes, r#"{ { echo before; awk 'BEGIN { for (i=0; i<200; i++) printf "%01023d\n", i }' | cat >&2; echo after; } & wait; } > preview; jobs --result 1"#).await;
    assert_eq!(spools.len(), 1);
    let stderr = (0..200).map(|i| format!("{i:01023}\n")).collect::<String>();
    assert!(spools[0].bytes == format!("before\n{stderr}after\n").as_bytes());
    let result = job_json(tool.strip_prefix("[1]\n").unwrap());
    assert_eq!(result["bytes"], 204813);
    assert_eq!(result["lines"], 202);
    assert_eq!(result["kept"]["whole"], true);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_beyond_the_file_ceiling_reports_a_prefix_and_counts_the_rest() {
    let script = format!(
        "{{ {} & wait; }} > preview; jobs --result 1",
        producer(4200)
    );
    let (tool, spools) = one_turn(Workspace::Writes, &script).await;
    assert_eq!(spools.len(), 1);
    let spool = &spools[0];
    assert_eq!(
        spool.bytes.len() as u64,
        dekopon_core::MAX_SPOOLED_OUTPUT_BYTES
    );
    let result = job_json(tool.strip_prefix("[1]\n").unwrap());
    assert_eq!(result["bytes"], 17_203_200);
    assert_eq!(result["lines"], 4200);
    assert_eq!(
        result["kept"],
        json!({"spool":format!("spool/{}", spool.name), "whole":false})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_notice_record_owns_the_job_spool_across_restart() {
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let (broker, mut received) =
        recording_broker(dir.path(), Workspace::Pools, Arc::clone(&files)).await;
    let models = ModelScript::new([
        script_call(r#"awk 'BEGIN { for (i=0; i<100; i++) printf "%01023d\n", i }' &"#),
        answer("started"),
        answer("noticed"),
    ]);
    let runner = journaled_runner(broker.clone(), Arc::new(Arc::clone(&models)), dir.path());
    let mut notices = runner.jobs.take_notices();
    let route = persistent_route(model_config(), window());
    let run = |msg| {
        run_settled(
            Arc::clone(&runner),
            route.clone(),
            msg,
            Arc::new(RecordingDriver::default()),
        )
    };
    run(message("start")).await;
    let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
        .await
        .unwrap()
        .unwrap();
    let spool = received.try_recv().unwrap();
    let marker = notice.text.lines().last().unwrap().to_owned();
    assert!(notice.text.len() <= 16 * 1024);
    assert_eq!(
        marker,
        format!(
            "[incomplete: 102,400 bytes, 100 lines; the whole output is in spool/{}; read it with fs cat spool/{} --lines A:B or rg -n PATTERN spool/{}]",
            spool.name, spool.name, spool.name
        )
    );
    assert!(
        runner
            .journal
            .as_ref()
            .unwrap()
            .marked_spools()
            .unwrap()
            .is_empty()
    );
    let client = broker.leg_client().unwrap();
    let journal = runner.journal.as_ref().unwrap();
    sweep_old_spools(&client, journal).await;
    assert!(files.lock().removed.is_empty());
    let crate::transport::MessageId::Job { id, .. } = &notice.message_id else {
        panic!("expected job notice");
    };
    runner.jobs.report_taken(*id);
    runner.jobs.report_refused(*id);
    sweep_old_spools(&client, journal).await;
    assert!(files.lock().removed.is_empty());
    run(notice).await;
    assert!(
        models
            .prompt(2)
            .iter()
            .any(|(role, text)| role == "user" && text.contains(&marker))
    );
    let restarted = journaled_runner(broker.clone(), Arc::new(Arc::clone(&models)), dir.path());
    let journal = restarted.journal.as_ref().unwrap();
    journal.attach_spools(broker.leg_client().unwrap());
    assert!(journal.marked_spools().unwrap().contains(&spool.name));
    let name = &journal_files(dir.path(), &route)[0];
    let records = journal_records(&dir.path().join(route.agent.as_str()).join(name));
    assert_eq!(records.len(), 2);
    let items = records[1].1.as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(
        items[0]["user"]["text"]
            .as_str()
            .unwrap()
            .matches(&marker)
            .count(),
        1
    );
    assert_eq!(items[1]["assistant"]["text"], "noticed");
    forget_first(journal, dir.path(), &route);
    assert!(files.lock().removed.is_empty());
    let stem = format!("{}/{}", route.agent, name.trim_end_matches(".jsonl"));
    tokio::task::block_in_place(|| {
        journal.maintain(
            &stem,
            SystemTime::now() + Duration::from_secs(7200),
            1,
            &mut |_| {},
        )
    });
    assert_eq!(files.lock().removed, [spool.name]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_steered_job_spool_expires_with_the_receiving_turn() {
    let dir = temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let (broker, mut received) =
        recording_broker(dir.path(), Workspace::Writes, Arc::clone(&files)).await;
    let models = InterruptibleModel::at_request(
        [
            script_call("awk 'BEGIN { printf \"%04095d\", 1 }' &"),
            answer("started"),
            answer("draft"),
            answer("noticed"),
        ],
        3,
    );
    let runner = journaled_runner(broker.clone(), Arc::new(Arc::clone(&models)), dir.path());
    let mut notices = runner.jobs.take_notices();
    let journal = runner.journal.as_ref().unwrap();
    journal.attach_spools(broker.leg_client().unwrap());
    let mut route = persistent_route(model_config(), window());
    route.tool_output = Arc::new(dekopon_core::tool_output::Strategy {
        budget: [(dekopon_core::tool_output::Unit::Tokens, 256)].into(),
        keep: dekopon_core::tool_output::Keep {
            head: [(dekopon_core::tool_output::Unit::Tokens, 128)].into(),
            tail: [(dekopon_core::tool_output::Unit::Tokens, 128)].into(),
        },
        ..Default::default()
    });
    let run = |msg| {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            msg,
            Arc::new(RecordingDriver::default()),
        )
    };
    run(message("start")).await;
    let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
        .await
        .unwrap()
        .unwrap();
    let spool = received.try_recv().unwrap();
    let pending = tokio::spawn(run(message("new turn")));
    models.wait_until_entered().await;
    run(notice).await;
    models.release();
    pending.await.unwrap();
    assert!(models.prompt(3).iter().any(|(role, text)| role == "user"
        && text.contains(&format!(
            "4,095 bytes, 1 lines; the whole output is in spool/{}",
            spool.name
        ))));
    forget_first(journal, dir.path(), &route);
    assert!(files.lock().removed.is_empty());
    forget_first(journal, dir.path(), &route);
    assert_eq!(files.lock().removed, [spool.name]);
}

#[tokio::test(flavor = "multi_thread")]
async fn configured_windows_cut_the_script_and_spool_only_when_requested() {
    let dir = temporary();
    let mut input = document(dir.path());
    input["toolOutput"] = json!({"strategies":{
        "head-and-tail-lines":{"budget":{"lines":400},"keep":{"head":{"lines":100},"tail":{"lines":200}},"wholeLines":true,"text":{"elision":"[{omittedLines} lines cut]"}},
        "last":{"from":"pi","budget":{"lines":100},"keep":{"tail":{"lines":100}}}
    }});
    for (i,choice) in [
        json!("head-and-tail-lines"),
        json!("last"),
        json!({"strategy":"codex","budget":{"tokens":2000},"keep":{"head":{"tokens":1000},"tail":{"tokens":1000}},"spool":false})
    ].into_iter().enumerate() {
        input["routes"]["/fauxlack/dev/dm"]["limits"] = json!({"toolOutput":choice});
        let config = load(dir.path(),&input).await.unwrap();
        let (tool,copies) = with_output(Workspace::Writes,LINES,Arc::clone(&config.routes[0].tool_output)).await;
        let (preview,receipt) = tool.split_once("\n[incomplete: 102,400 bytes, 3,000 lines; ").unwrap();
        match i {
            0 => {
                let (first,last) = preview.split_once("\n[2700 lines cut]\n").unwrap();
                assert_eq!(first.lines().count(),100);
                assert!(first.ends_with(&format!("{:034}",99)));
                assert_eq!(last.lines().count(),200);
                assert!(last.starts_with(&format!("{:033}",2800)));
                assert_eq!(copies.len(),1);
            }
            1 => {
                assert_eq!(preview.lines().count(),101);
                assert!(preview.contains("[Showing lines 2901-3000 of 3000. Full output: spool/"));
                assert!(!preview.contains("KB limit"));
            }
            _ => {
                assert!(copies.is_empty());
                assert!(receipt.starts_with("not kept: this route's strategy keeps no copy; for a read, the missing part comes back by running it again through grep, head or tail]"));
                let (head,tail) = preview.split_once("\n…23600 tokens truncated…\n").unwrap();
                assert_eq!(head.split_once("Total output lines: 3000\n").unwrap().1.len(),4000);
                assert_eq!(tail.len(),3999);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_session_with_workspace_tools_sees_the_workspace_lifetime_in_system_instructions() {
    for (workspace, expected) in [
        (Workspace::Writes, true),
        (Workspace::NoRead, false),
        (Workspace::NoWord, false),
    ] {
        let directory = temporary();
        let (broker, _received) = spool_broker(directory.path(), workspace).await;
        let models = ModelScript::new([answer("done")]);
        run_session(
            runner(broker, Arc::clone(&models), 1),
            route(model_config()),
            message("hello"),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let prompt = models.prompt(0);
        let count = prompt
            .iter()
            .filter(|(role, _)| role == "system")
            .flat_map(|(_, text)| text.lines())
            .filter(|line| *line == "Your workspace can persist between turns. When space runs low, the least recently used idle workspace may be emptied, including unpushed changes.")
            .count();
        assert_eq!(count, usize::from(expected), "{prompt:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_output_keeps_the_failure_before_the_receipt_under_every_strategy() {
    let line = "[failed, script continued: fs exit 3]";
    for (name, strategy) in dekopon_core::tool_output::builtins() {
        let directory = temporary();
        let (broker, mut received) = spool_broker(directory.path(), Workspace::Writes).await;
        let script = format!("fs fail 2>/dev/null; {BIG}");
        let models = ModelScript::new([script_call(&script), answer("done"), answer("again")]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), directory.path());
        let mut history = window();
        history.limits.max_bytes = 1536;
        let mut route = persistent_route(model_config(), history);
        route.memory_knobs.as_mut().unwrap().capture_max_item_bytes = 2048;
        route.tool_output = Arc::new(strategy);
        for text in ["first", "again"] {
            run_settled(
                Arc::clone(&runner),
                route.clone(),
                message(text),
                Arc::new(RecordingDriver::default()),
            )
            .await;
        }
        let spool = received.try_recv().expect("saved output");
        assert_eq!(spool.bytes, big_output().as_bytes());
        let first = tool_message(&models, 1);
        let replay = tool_message(&models, 2);
        assert!(
            first.len() > 2048 && replay.len() <= history.limits.max_bytes,
            "{name}"
        );
        let (_, receipt) = first.split_once("\n[incomplete: ").unwrap();
        assert!(receipt.contains(&format!("the whole output is in spool/{}", spool.name)));
        assert!(receipt.ends_with("]\n[exit code: 0]"));
        for result in [first.as_str(), &replay] {
            assert_eq!(
                result.matches(line).count(),
                1,
                "{name} {} bytes, tail {:?}",
                result.len(),
                result.lines().rev().take(6).collect::<Vec<_>>()
            );
            assert!(
                result.ends_with(&format!("{line}\n[incomplete: {receipt}")),
                "{name}"
            );
        }
    }
}
