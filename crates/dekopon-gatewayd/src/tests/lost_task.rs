use super::*;

pub(super) async fn cold_asset_broker(
    directory: &Path,
    responses: Vec<ResponseEnvelope>,
    consume: fn(Vec<std::os::fd::OwnedFd>),
) -> (ResolvedBroker, mpsc::UnboundedReceiver<RequestEnvelope>) {
    let socket = directory.join("broker.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
    let (observed, receiver) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut responses = responses
            .into_iter()
            .map(|reply| (reply, Vec::new()))
            .collect();
        while !VecDeque::is_empty(&responses) {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = DescriptorStream::new(stream);
            let (request, inputs) = stream
                .read_frame::<RequestEnvelope>(FrameLimits::default())
                .await
                .unwrap();
            if let BrokerRequest::Run { assets, .. } = &request.request {
                assert_eq!(assets.len(), 1);
                dekopon_concurrency::offload(move || consume(inputs))
                    .await
                    .unwrap();
            }
            let (response, descriptors) =
                dekopon_test_support::next_broker_reply(&request, &mut responses).unwrap();
            assert!(descriptors.is_empty());
            observed.send(request).unwrap();
            stream
                .write_frame(&response, &[], FrameLimits::default())
                .await
                .unwrap();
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

#[tokio::test(flavor = "multi_thread")]
async fn a_native_session_never_loses_its_task_when_image_edit_reads_a_cold_chat_asset() {
    cold_asset_turn(Some("image edit --image chat-asset:1")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_native_session_never_loses_its_task_when_asset_reads_a_cold_chat_asset() {
    cold_asset_turn(Some("asset read chat-asset:1")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_native_session_never_loses_its_task_when_the_model_fetches_a_cold_chat_asset() {
    cold_asset_turn(None).await;
}

struct ColdImage(Arc<AtomicUsize>);
impl AssetFetcher for ColdImage {
    fn fetch(&self, _: &AssetSourceRef, _: u64) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(b"pixels".to_vec()) })
    }
}

async fn cold_asset_turn(command: Option<&str>) {
    let directory = temporary();
    let mut responses = vec![ResponseEnvelope::capabilities(
        vec![capability("image.edit")],
        vec!["image".to_owned(), "asset".to_owned()],
        BTreeMap::new(),
    )];
    let first = match command {
        Some(command) => {
            responses.push(ResponseEnvelope::command_run(
                serde_json::from_value(json!({
                    "outcome": "proposed",
                    "capability": "image.edit",
                    "input": {"image": "chat-asset:1"}
                }))
                .unwrap(),
            ));
            responses.push(ResponseEnvelope::invocation(
                record_success(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ));
            script_call(command)
        }
        None => AssistantTurn::new(
            None,
            vec![ModelToolCall {
                id: "cold-fetch".into(),
                kind: "function".into(),
                function: ModelFunctionCall {
                    name: "fetch_chat_asset".into(),
                    arguments: json!({"id": 1}).to_string(),
                },
            }],
            None,
        ),
    };
    let (broker, mut observed) = cold_asset_broker(directory.path(), responses, |inputs| {
        let descriptor = inputs.into_iter().next().expect("the input descriptor");
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut std::fs::File::from(descriptor), &mut bytes).unwrap();
        assert_eq!(bytes, b"pixels");
    })
    .await;
    let models = ModelScript::new([first, answer("The command completed.")]);
    models.capture_images.store(true, Ordering::SeqCst);
    let fetches = Arc::new(AtomicUsize::new(0));
    let mut runner = runner(broker, Arc::clone(&models), 4);
    Arc::get_mut(&mut runner)
        .unwrap()
        .asset_fetchers
        .insert("dev".into(), Arc::new(ColdImage(Arc::clone(&fetches))));
    let mut model = model_config();
    if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
        *modalities = vec![crate::config::Modality::Image];
    }
    let mut inbound = message("Use this attachment");
    inbound.assets = vec![pending("input.png", "image/png", 6)];
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner,
        route(model),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["The command completed."], "{command:?}");
    assert_eq!(models.requests(), 2, "{command:?}");
    assert_eq!(fetches.load(Ordering::SeqCst), 1, "{command:?}");
    assert!(matches!(
        observed.recv().await.unwrap().request,
        BrokerRequest::Capabilities { .. }
    ));
    match command {
        Some(command) => {
            let BrokerRequest::Run {
                word, argv, assets, ..
            } = observed.recv().await.unwrap().request
            else {
                panic!("the script must run the command with its cold input");
            };
            let argv = argv
                .into_iter()
                .map(|arg| match arg {
                    dekopon_broker_protocol::Arg::Text(text) => text,
                    dekopon_broker_protocol::Arg::Asset(index) => {
                        format!("chat-asset:{}", assets[usize::from(index.get())].id)
                    }
                })
                .collect::<Vec<_>>();
            let (expected_word, expected_argv) = command.split_once(' ').unwrap();
            assert_eq!(word, expected_word);
            assert_eq!(argv.join(" "), expected_argv);
            assert_eq!(assets.len(), 1);
            assert_eq!(assets[0].id, 1);
            assert_eq!(assets[0].bytes, Some(6));
        }
        None => assert_eq!(*models.image_bytes.lock(), [b"pixels".to_vec()]),
    }
    assert!(observed.recv().await.is_none(), "no retry");
}

pub(super) fn python_responses() -> Vec<ResponseEnvelope> {
    vec![
        ResponseEnvelope::capabilities(
            vec![capability("python.eval")],
            vec!["python".into()],
            BTreeMap::new(),
        ),
        ResponseEnvelope::command_run(
            serde_json::from_value(json!({
                "outcome": "proposed", "capability": "python.eval", "input": {}
            }))
            .unwrap(),
        ),
        ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
    ]
}

const PDF_BYTES: usize = 80_000_000;
struct LargePdf(parking_lot::Mutex<Option<Vec<u8>>>);

impl AssetFetcher for LargePdf {
    fn fetch(
        &self,
        _: &AssetSourceRef,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        assert!(max_bytes >= PDF_BYTES as u64);
        Box::pin(async { Ok(self.0.lock().take().expect("reuse the admitted original")) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pdf_too_large_for_model_preview_reaches_python_intact() {
    use sha2::{Digest as _, Sha256};
    let mut pdf = Vec::with_capacity(PDF_BYTES);
    pdf.extend_from_slice(
        b"%PDF-1.7\n\
        1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n\
        2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj\n\
        3 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] >> endobj\n",
    );
    let trailer = b"xref\n0 4\n0000000000 65535 f \n0000000009 00000 n \n0000000058 00000 n \n0000000115 00000 n \n\
        trailer << /Size 4 /Root 1 0 R >>\nstartxref\n79999852\n%%EOF\n";
    pdf.resize(PDF_BYTES - trailer.len(), b' ');
    pdf.extend_from_slice(trailer);
    let digest: String = Sha256::digest(&pdf)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let directory = temporary();
    let (broker, mut observed) =
        cold_asset_broker(directory.path(), python_responses(), |inputs| {
            let [pdf, stdout] = inputs.try_into().expect("asset and stdout");
            let script = "import hashlib, sys
h = hashlib.sha256()
for chunk in iter(lambda: sys.stdin.buffer.read(65536), b''):
    h.update(chunk)
print(h.hexdigest())";
            let status = std::process::Command::new("python3")
                .args(["-I", "-c", script])
                .stdin(pdf)
                .stdout(stdout)
                .status()
                .expect("Python reads the received descriptor");
            assert!(status.success());
        })
        .await;
    let models = ModelScript::new([
        fetch_asset_call(1),
        script_call("python chat-asset:1"),
        answer("Checked the original."),
    ]);
    let mut runner = runner(broker, Arc::clone(&models), 4);
    Arc::get_mut(&mut runner).unwrap().asset_fetchers.insert(
        "dev".into(),
        Arc::new(LargePdf(parking_lot::Mutex::new(Some(pdf)))),
    );
    let mut inbound = message("Check the PDF");
    inbound.assets = vec![pending("input.pdf", "application/pdf", PDF_BYTES as u64)];
    run_session(
        runner,
        route(model_config()),
        inbound,
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert!(model_files(&models, 1).is_empty());
    let refusal = tool_message(&models, 1);
    assert!(
        refusal.contains("80000000") && refusal.contains("40 MiB") && refusal.contains("command"),
        "{refusal}"
    );
    assert!(matches!(
        observed.recv().await.unwrap().request,
        BrokerRequest::Capabilities { .. }
    ));
    let BrokerRequest::Run {
        word, argv, assets, ..
    } = observed.recv().await.unwrap().request
    else {
        panic!("expected Python run")
    };
    assert_eq!(word, "python");
    assert_eq!(
        argv,
        [dekopon_broker_protocol::Arg::Asset(0.try_into().unwrap())]
    );
    assert_eq!(assets[0].id, 1);
    assert_eq!(assets[0].bytes, Some(PDF_BYTES as u64));
    assert_eq!(assets[0].content_type, "application/pdf");
    assert_eq!(
        tool_message(&models, 2).trim(),
        format!("{digest}\n[exit code: 0]")
    );
}
