use crate::tests::*;
use dekopon_broker_protocol::{BrokerResponse, EffectKind, ProtocolVersion, RunOutcome};

pub(crate) fn capability(id: &str) -> AvailableCapability {
    capability_with(id, EffectKind::ReadOnly)
}

pub(crate) fn capability_with(id: &str, effect: EffectKind) -> AvailableCapability {
    serde_json::from_value(json!({
        "provider": "cli-probe",
        "capability": {
            "id": id,
            "description": "Upper-cases the text",
            "effect": effect,
            "risk": "Low",
            "inputSchema": {"type": "object"}
        }
    }))
    .expect("capability fixture decodes")
}

pub(crate) fn record_result(outcome: InvocationOutcome, error: Option<&str>) -> InvocationResult {
    serde_json::from_value(json!({
        "invocation": "record-result-fixture",
        "outcome": outcome,
        "error": error
    }))
    .expect("record result fixture decodes")
}

pub(crate) fn record_success() -> InvocationResult {
    record_result(InvocationOutcome::Succeeded, None)
}

pub(crate) fn probe_listing() -> ResponseEnvelope {
    probe_listing_of(vec![capability("cli-probe.upper")])
}

pub(crate) fn writing_probe_listing() -> ResponseEnvelope {
    probe_listing_of(vec![capability_with(
        "cli-probe.upper",
        EffectKind::LocalWrite,
    )])
}

pub(crate) fn probe_listing_of(capabilities: Vec<AvailableCapability>) -> ResponseEnvelope {
    ResponseEnvelope::capabilities(
        capabilities,
        vec!["probe".to_owned()],
        BTreeMap::from([("probe".to_owned(), "Usage: probe <COMMAND>\n".to_owned())]),
    )
}

fn ran(outcome: RunOutcome) -> ResponseEnvelope {
    ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::Ran { outcome },
    }
}

pub(crate) fn rendered(stdout: &str, stderr: &str, status: u8) -> ResponseEnvelope {
    ran(RunOutcome::Rendered {
        stdout: stdout.to_owned(),
        stderr: stderr.to_owned(),
        status,
    })
}

pub(crate) fn invoked(capability: &str, input: Value) -> ResponseEnvelope {
    ran(RunOutcome::Invoked {
        capability: capability.parse().expect("valid capability fixture"),
        input,
        secret_use: None,
        result: record_success(),
        attached: Vec::new(),
        removed: Vec::new(),
        sent: Vec::new(),
    })
}

pub(crate) fn refused_command(stderr: &str) -> ResponseEnvelope {
    rendered("", stderr, 127)
}

pub(crate) fn upper_proposal(text: &str) -> ResponseEnvelope {
    invoked("cli-probe.upper", json!({"text": text}))
}

#[allow(
    clippy::let_underscore_must_use,
    reason = "the stub's observation channel is unbounded and its reply goes to a socket the test \
              owns; either failing shows up as the test's own missing request or timeout"
)]
pub(crate) async fn stub_broker(
    directory: &Path,
    responses: Vec<ResponseEnvelope>,
) -> (ResolvedBroker, mpsc::UnboundedReceiver<RequestEnvelope>) {
    stub_broker_assets(
        directory,
        responses
            .into_iter()
            .map(|response| (response, Vec::new()))
            .collect(),
    )
    .await
}

#[allow(
    clippy::let_underscore_must_use,
    reason = "fixture observer and socket are test-owned; absent observations fail the calling test"
)]
pub(crate) async fn stub_broker_assets(
    directory: &Path,
    responses: Vec<(ResponseEnvelope, Vec<std::os::fd::OwnedFd>)>,
) -> (ResolvedBroker, mpsc::UnboundedReceiver<RequestEnvelope>) {
    stub_with_host_actions(directory, responses, &[]).await
}

pub(crate) const FIXTURE_WAKE_ACTIONS: &[&str] = &[
    "gateway-actions.schedule-wake",
    "gateway-actions.watch",
    "gateway-actions.repeat",
    "gateway-actions.schedule-digest",
    "gateway-actions.list-wakes",
    "gateway-actions.cancel-wake",
    "gateway-actions.subscribe",
    dekopon_core::github::FOLLOW_CAPABILITY,
    dekopon_core::github::FOLLOW_COMMENTS_CAPABILITY,
    "gateway-actions.list-subscriptions",
    "gateway-actions.cancel-subscription",
    "gateway-actions.check-watch",
    "gateway-actions.deliver-wake",
];

#[allow(
    clippy::let_underscore_must_use,
    reason = "closed test sockets signal failure to the caller"
)]
pub(crate) async fn host_action_responses(
    directory: &Path,
    responses: Vec<ResponseEnvelope>,
    actions: &[&str],
) -> (ResolvedBroker, mpsc::UnboundedReceiver<RequestEnvelope>) {
    stub_with_host_actions(
        directory,
        responses
            .into_iter()
            .map(|response| (response, vec![]))
            .collect(),
        actions,
    )
    .await
}

pub(crate) async fn stub_with_host_actions(
    directory: &Path,
    responses: Vec<(ResponseEnvelope, Vec<std::os::fd::OwnedFd>)>,
    actions: &[&str],
) -> (ResolvedBroker, mpsc::UnboundedReceiver<RequestEnvelope>) {
    scripted_broker(directory, responses, actions, None).await
}

#[derive(Default)]
pub(crate) struct HeldRun {
    pub(crate) command: Option<(&'static str, Vec<dekopon_broker_protocol::Arg>)>,
    pub(crate) reached: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
}

pub(crate) async fn scripted_broker(
    directory: &Path,
    responses: Vec<(ResponseEnvelope, Vec<std::os::fd::OwnedFd>)>,
    actions: &[&str],
    mut hold: Option<Arc<HeldRun>>,
) -> (ResolvedBroker, mpsc::UnboundedReceiver<RequestEnvelope>) {
    let actions: Vec<String> = actions.iter().map(ToString::to_string).collect();
    let socket = directory.join("broker.sock");
    let listener = UnixListener::bind(&socket).expect("bind stub broker");
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).expect("secure stub socket");
    let (observed, receiver) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut responses = responses.into_iter().collect();
        while !VecDeque::is_empty(&responses) || !actions.is_empty() {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let mut stream = DescriptorStream::new(stream);
            let (request, _inputs) = match stream
                .read_frame::<RequestEnvelope>(FrameLimits::default())
                .await
            {
                Ok(frame) => frame,
                Err(error) => {
                    tracing::debug!(?error, "stub broker received no complete request");
                    continue;
                }
            };
            if let BrokerRequest::Run { word, argv, .. } = &request.request
                && let Some(hold) = hold.take_if(|hold| {
                    hold.command
                        .as_ref()
                        .is_none_or(|(name, args)| word == name && argv == args)
                })
            {
                hold.reached.notify_one();
                hold.release.notified().await;
            }
            let authorization = matches!(&request.request, BrokerRequest::Invoke { invocation, .. }
                if actions.iter().any(|action| action == invocation.capability.as_str()));
            let probe = matches!(request.request, BrokerRequest::ObserveGeneration)
                && !responses.front().is_some_and(|(next, _)| {
                    matches!(next.response, BrokerResponse::Generation(_))
                });
            let (mut response, descriptors) = if probe {
                (
                    ResponseEnvelope::error(
                        dekopon_broker_protocol::ERROR_CAPACITY_EXHAUSTED,
                        "busy",
                    ),
                    vec![],
                )
            } else if authorization {
                (
                    ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
                    vec![],
                )
            } else {
                let reply = dekopon_test_support::next_broker_reply(&request, &mut responses);
                drop(observed.send(request));
                let Some(reply) = reply else {
                    return;
                };
                reply
            };
            if let BrokerResponse::Capabilities { capabilities, .. } = &mut response.response {
                capabilities.extend(actions.iter().map(|action| capability(action)));
            }
            use std::os::fd::AsFd;
            let passed: Vec<_> = descriptors.iter().map(AsFd::as_fd).collect();
            drop(
                stream
                    .write_frame(&response, &passed, FrameLimits::default())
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
        receiver,
    )
}

pub(crate) fn asset_response(
    bytes: &[u8],
    label: &str,
) -> (ResponseEnvelope, Vec<std::os::fd::OwnedFd>) {
    let blob = dekopon_model::asset::DiskBlob::from_bytes(bytes).unwrap();
    let metadata = dekopon_broker_protocol::NewAsset {
        descriptor: 0,
        content_type: label.to_owned(),
        encoding: dekopon_broker_protocol::AssetEncoding::Identity,
        bytes: bytes.len() as u64,
        sha256: "0".repeat(64),
        derivation: None,
    };
    (
        ResponseEnvelope::invocation(record_success(), vec![metadata], Vec::new(), Vec::new()),
        vec![blob.descriptor().unwrap()],
    )
}

pub(crate) fn plain_response(
    response: ResponseEnvelope,
) -> (ResponseEnvelope, Vec<std::os::fd::OwnedFd>) {
    (response, Vec::new())
}

pub(crate) fn queued_response(id: u64) -> (ResponseEnvelope, Vec<std::os::fd::OwnedFd>) {
    plain_response(ResponseEnvelope::invocation(
        record_success(),
        Vec::new(),
        Vec::new(),
        vec![dekopon_broker_protocol::AssetSend::Unnamed(id)],
    ))
}

pub(crate) fn capability_listings(
    observed: &mut mpsc::UnboundedReceiver<RequestEnvelope>,
) -> usize {
    let mut count = 0;
    while let Ok(request) = observed.try_recv() {
        assert!(
            matches!(
                request.request,
                BrokerRequest::Capabilities {
                    attestation: Some(Attestation { scope: Some(_), .. }),
                    ..
                }
            ),
            "every session opens a chat-scoped attested leg: {request:?}"
        );
        count += 1;
    }
    count
}

pub(crate) fn listings(count: usize, capabilities: &[&str]) -> Vec<ResponseEnvelope> {
    (0..count)
        .map(|_| {
            ResponseEnvelope::capabilities(
                capabilities
                    .iter()
                    .map(|identifier| capability(identifier))
                    .collect(),
                Vec::new(),
                BTreeMap::new(),
            )
        })
        .collect()
}

pub(crate) fn principal_listing(principal: &str) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        vec![capability("cli-probe.upper")],
        Vec::new(),
        BTreeMap::new(),
        Some(principal.parse().expect("valid principal fixture")),
    )
}

pub(crate) fn principal_listings(principals: &[&str]) -> Vec<ResponseEnvelope> {
    principals
        .iter()
        .map(|principal| principal_listing(principal))
        .collect()
}

pub(crate) async fn parked_broker(
    directory: &Path,
    answer_first: Vec<ResponseEnvelope>,
    parked_answer: ResponseEnvelope,
) -> (
    ResolvedBroker,
    Arc<tokio::sync::Notify>,
    Arc<tokio::sync::Notify>,
) {
    let socket = directory.join("broker.sock");
    let listener = UnixListener::bind(&socket).expect("bind parked broker");
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600))
        .expect("secure parked broker socket");
    let reached = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let entered = Arc::clone(&reached);
    let released = Arc::clone(&release);
    tokio::spawn(async move {
        let mut responses = answer_first
            .into_iter()
            .chain([parked_answer])
            .map(|response| (response, Vec::new()))
            .collect();
        while !VecDeque::is_empty(&responses) {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let mut stream = DescriptorStream::new(stream);
            let Ok((request, inputs)) = stream
                .read_frame::<RequestEnvelope>(FrameLimits::default())
                .await
            else {
                return;
            };
            let (response, _) =
                dekopon_test_support::next_broker_reply(&request, &mut responses).unwrap();
            if responses.is_empty() {
                entered.notify_one();
                released.notified().await;
            }
            drop(inputs);
            if stream
                .write_frame(&response, &[], FrameLimits::default())
                .await
                .is_err()
            {
                return;
            }
        }
    });
    (
        ResolvedBroker {
            socket_path: socket,
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        reached,
        release,
    )
}

pub(crate) async fn start_chat_broker(
    directory: &Path,
    policy: &str,
    mut config: Value,
    stopped: tokio::sync::oneshot::Receiver<()>,
) -> (ResolvedBroker, tokio::task::JoinHandle<()>) {
    let socket = directory.join("broker.sock");
    let config_path = directory.join("broker.json");
    let policy_path = directory.join("policies.cedar");
    config["apiVersion"] = json!(dekopon_brokerd::CONFIG_API_VERSION);
    config["socketPath"] = json!(socket);
    config["policiesPath"] = json!(policy_path);
    config["identities"] = json!([{"uid": crate::current_uid(), "principal": "dekopon-gatewayd",
        "actor": {"type":"service", "principal":"dekopon-gatewayd"}, "attestor":{"namespaces":["drn:slack:*:*:*"]}}]);
    fs::write(&policy_path, policy).unwrap();
    fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
    fs::set_permissions(&policy_path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::set_permissions(&config_path, fs::Permissions::from_mode(0o600)).unwrap();
    serve_chat_broker(config_path, socket, stopped).await
}

pub(crate) async fn serve_chat_broker(
    config_path: PathBuf,
    socket: PathBuf,
    stopped: tokio::sync::oneshot::Receiver<()>,
) -> (ResolvedBroker, tokio::task::JoinHandle<()>) {
    use tracing::instrument::WithSubscriber as _;

    dekopon_brokerd::enable_test_component_memoization();
    let broker_task = tokio::spawn(
        async move {
            dekopon_brokerd::run(
                config_path,
                async move {
                    stopped.await.unwrap();
                },
                dekopon_brokerd::ShutdownDeadline::default(),
            )
            .await
            .expect("broker runs");
        }
        .with_current_subscriber(),
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while !socket.exists() {
            assert!(!broker_task.is_finished(), "broker starts");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("broker socket ready");
    let broker = ResolvedBroker {
        socket_path: socket,
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    (broker, broker_task)
}

#[allow(
    clippy::let_underscore_must_use,
    reason = "fixture observer and socket are test-owned; absent observations fail the calling test"
)]
pub(crate) async fn naming_broker(
    directory: &Path,
    names: &[(&str, &str)],
) -> (ResolvedBroker, Arc<Mutex<Vec<String>>>) {
    let socket = directory.join("broker.sock");
    let listener = UnixListener::bind(&socket).expect("bind stub broker");
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).expect("secure stub socket");
    let names = names
        .iter()
        .map(|(subject, principal)| ((*subject).to_owned(), (*principal).to_owned()))
        .collect::<HashMap<_, _>>();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&asked);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mut stream = DescriptorStream::new(stream);
            let Ok((request, _)) = stream
                .read_frame::<RequestEnvelope>(FrameLimits::default())
                .await
            else {
                continue;
            };
            let BrokerRequest::Capabilities {
                attestation: Some(claim),
                ..
            } = request.request
            else {
                continue;
            };
            let subject = claim.subjects.name().canonical();
            observed.lock().push(subject.clone());
            let response = match names.get(&subject) {
                Some(principal) => ResponseEnvelope::chat_capabilities(
                    vec![capability("cli-probe.upper")],
                    Vec::new(),
                    BTreeMap::new(),
                    Some(principal.parse().expect("valid principal fixture")),
                ),
                None => ResponseEnvelope::error(
                    dekopon_broker_protocol::ERROR_UNAUTHENTICATED,
                    "attestation refused",
                ),
            };
            let _ = stream
                .write_frame(&response, &[], FrameLimits::default())
                .await;
        }
    });
    (
        ResolvedBroker {
            socket_path: socket,
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        asked,
    )
}
