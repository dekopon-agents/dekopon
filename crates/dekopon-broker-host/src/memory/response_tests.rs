use std::{
    os::unix::net::UnixStream as StdUnixStream,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use dekopon_capability::{ExecutionConstraints, HttpConstraints};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream, UnixStream},
    task::JoinSet,
};

use super::MemoryBudget;
use crate::{
    BrokerHostError, BrokerHostLimits, BrokerHostOptions, BrokerInvocationFailure,
    BrokerInvocationOutput, BrokerProviderRegistry, BrokerWasmProvider, Streams,
    asset::AssetInputs,
};

const MIB: usize = 1024 * 1024;
const PIECE: usize = 64 * 1024;
const HEAD_ROOM: u64 = 64 * 1024;

type Outcome = Result<BrokerInvocationOutput, BrokerInvocationFailure>;

struct Host {
    registry: BrokerProviderRegistry,
    listener: TcpListener,
}

impl Host {
    async fn new(call_bytes: usize, total_bytes: usize) -> Self {
        let limits = BrokerHostLimits {
            max_memory_bytes: call_bytes,
            max_http_response_bytes: 256 * MIB as u64,
            max_timeout: Duration::from_secs(60),
            ..BrokerHostLimits::default()
        };
        let options = BrokerHostOptions {
            max_total_memory_bytes: Some(total_bytes),
            ..BrokerHostOptions::default()
        };
        let registry = BrokerProviderRegistry::load_with_options(
            [dekopon_test_support::provider_fixture(
                "http-probe-provider.wasm",
            )],
            limits,
            None,
            &options,
        )
        .await
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self { registry, listener }
    }

    fn provider(&self) -> BrokerWasmProvider {
        self.registry.providers[0].clone()
    }

    fn budget(&self) -> Arc<MemoryBudget> {
        Arc::clone(self.provider().runtime.memory_budget.as_ref().unwrap())
    }

    fn used(&self) -> usize {
        self.budget().used.load(Ordering::Relaxed)
    }

    async fn used_reaches(&self, bytes: usize) {
        tokio::time::timeout(Duration::from_secs(30), async {
            while self.used() < bytes {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the bodies are charged");
    }

    fn arguments(&self, path: usize) -> Value {
        let authority = self.listener.local_addr().unwrap();
        json!({"uri": format!("http://{authority}/{path}")})
    }

    fn call(
        &self,
        arguments: Value,
        body_bytes: usize,
        inputs: AssetInputs,
    ) -> impl Future<Output = Outcome> + Send + 'static {
        let provider = self.provider();
        let authority = self.listener.local_addr().unwrap().to_string();
        async move {
            let constraints = ExecutionConstraints {
                timeout_ms: 60_000,
                http: Some(HttpConstraints {
                    allowed_hosts: vec![authority],
                    allowed_methods: vec!["GET".to_owned()],
                    max_requests: 1,
                    max_request_bytes: 64 * 1024,
                    max_response_bytes: body_bytes as u64 + HEAD_ROOM,
                    allow_plaintext_loopback: true,
                    propagate_trace: false,
                    request_templates: Vec::new(),
                    web_socket: None,
                    signed_download: None,
                }),
                ..ExecutionConstraints::default()
            };
            provider
                .invoke(
                    None,
                    &"http-probe.fetch".parse().unwrap(),
                    &arguments,
                    &constraints,
                    None,
                    Default::default(),
                    None,
                    inputs,
                    None,
                )
                .await
        }
    }

    async fn accept(&self, body_bytes: usize) -> (usize, TcpStream) {
        let (mut stream, request) = tokio::time::timeout(Duration::from_secs(30), async {
            let (mut stream, _) = self.listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
            }
            (stream, request)
        })
        .await
        .expect("the call sends its request");
        let path = std::str::from_utf8(&request)
            .unwrap()
            .split(['/', ' '])
            .nth(2)
            .unwrap()
            .parse()
            .unwrap();
        stream
            .write_all(
                format!("HTTP/1.1 200 OK\r\nContent-Length: {body_bytes}\r\n\r\n").as_bytes(),
            )
            .await
            .unwrap();
        (path, stream)
    }

    async fn fetch(&self, body_bytes: usize) -> (Outcome, Option<Value>) {
        let (inputs, mut stdout) = piped();
        let mut arguments = self.arguments(0);
        arguments["catchError"] = true.into();
        let serve = async {
            let (_, mut stream) = self.accept(body_bytes).await;
            // A refused call hangs up before the whole body is sent.
            stream.write_all(&vec![b'x'; body_bytes]).await.ok();
        };
        let read = async {
            let mut output = String::new();
            stdout.read_to_string(&mut output).await.unwrap();
            (!output.is_empty()).then(|| serde_json::from_str(&output).unwrap())
        };
        let (outcome, (), output) =
            tokio::join!(self.call(arguments, body_bytes, inputs), serve, read);
        (outcome, output)
    }
}

fn piped() -> (AssetInputs, UnixStream) {
    let (stdout, peer) = StdUnixStream::pair().unwrap();
    // A small buffer keeps the guest inside its first write until the test reads.
    rustix::net::sockopt::set_socket_send_buffer_size(&stdout, 4096).unwrap();
    peer.set_nonblocking(true).unwrap();
    let inputs = AssetInputs {
        streams: Some(Streams {
            stdin: None,
            stdout: stdout.into(),
        }),
        ..AssetInputs::default()
    };
    (inputs, UnixStream::from_std(peer).unwrap())
}

fn discarded() -> AssetInputs {
    let (inputs, mut stdout) = piped();
    tokio::spawn(async move { stdout.read_to_end(&mut Vec::new()).await });
    inputs
}

fn refused(outcome: &Outcome) -> bool {
    matches!(
        outcome,
        Err(failure) if matches!(*failure.error, BrokerHostError::MemoryBudgetExhausted { .. })
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_responses_stay_inside_the_budget_and_refuse_what_does_not_fit() {
    const CALLS: usize = 8;
    const BODY: usize = 24 * MIB;
    let host = Host::new(64 * MIB, 96 * MIB).await;
    let budget = host.budget();
    let sampler = tokio::spawn({
        let budget = Arc::clone(&budget);
        async move {
            loop {
                assert!(budget.used.load(Ordering::Relaxed) <= 96 * MIB);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    });
    let mut calls = JoinSet::new();
    for path in 0..CALLS {
        let call = host.call(host.arguments(path), BODY, discarded());
        calls.spawn(async move { (path, call.await) });
    }
    let mut streams = Vec::new();
    for _ in 0..CALLS {
        streams.push(host.accept(BODY).await);
    }
    let idle = host.used();
    for (_, stream) in &mut streams {
        stream.write_all(&[b'x'; PIECE]).await.unwrap();
    }
    host.used_reaches(idle + CALLS * PIECE).await;

    let (first, mut stream) = streams.remove(0);
    stream.write_all(&vec![b'x'; BODY - PIECE]).await.unwrap();
    let (path, outcome) = calls.join_next().await.unwrap().unwrap();
    assert_eq!(path, first);
    outcome.unwrap();

    let rest = vec![b'x'; PIECE];
    for _ in 1..BODY / PIECE {
        for (_, stream) in &mut streams {
            // A refused call hangs up before its whole body is sent.
            stream.write_all(&rest).await.ok();
        }
    }
    let mut refusals = 0;
    while let Some(joined) = calls.join_next().await {
        let (_, outcome) = joined.unwrap();
        if refused(&outcome) {
            refusals += 1;
        } else {
            outcome.unwrap();
        }
    }
    assert!(refusals > 0);
    assert_eq!(host.used(), 0);
    assert!(!sampler.is_finished());
    sampler.abort();
}

#[tokio::test]
async fn a_refused_a_timed_out_a_cancelled_and_a_dropped_call_give_everything_back() {
    let host = Host::new(8 * MIB, 8 * MIB).await;
    let (outcome, output) = host.fetch(12 * MIB).await;
    assert!(refused(&outcome), "{outcome:?}");
    assert_eq!(output, None);
    assert_eq!(host.used(), 0);

    let stalled = async |inputs| {
        let call = tokio::spawn(host.call(host.arguments(0), 4 * MIB, inputs));
        let (_, mut stream) = host.accept(4 * MIB).await;
        let idle = host.used();
        stream.write_all(&vec![b'x'; MIB]).await.unwrap();
        host.used_reaches(idle + MIB).await;
        (call, stream)
    };

    let (call, _stream) = stalled(AssetInputs::default()).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
    let error = call.await.unwrap().unwrap_err().error;
    assert!(
        matches!(*error, BrokerHostError::Timeout { .. })
            || matches!(&*error, BrokerHostError::ProviderFailure { stderr, .. } if stderr.starts_with("timeout: ")),
        "{error:?}"
    );
    assert_eq!(host.used(), 0);

    let (cancel, cancelled) = tokio::sync::watch::channel(false);
    let (call, _stream) = stalled(AssetInputs {
        cancel: Some(cancelled),
        ..AssetInputs::default()
    })
    .await;
    cancel.send(true).unwrap();
    let error = call.await.unwrap().unwrap_err().error;
    assert!(
        matches!(*error, BrokerHostError::PeerDisconnected),
        "{error:?}"
    );
    assert_eq!(host.used(), 0);

    let (call, _stream) = stalled(AssetInputs::default()).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    assert_eq!(host.used(), 0);
}

#[tokio::test]
async fn one_large_response_fits_a_large_budget() {
    let host = Host::new(256 * MIB, 1024 * MIB).await;
    let (outcome, output) = host.fetch(128 * MIB).await;
    outcome.unwrap();
    assert_eq!(output.unwrap()["bodyBytes"], 128 * MIB);
    assert_eq!(host.used(), 0);
}

#[tokio::test]
async fn both_copies_of_a_response_count_while_the_component_takes_it() {
    for (total, fits) in [(40 * MIB, false), (56 * MIB, true)] {
        let host = Host::new(40 * MIB, total).await;
        let (outcome, output) = host.fetch(24 * MIB).await;
        assert_eq!(outcome.is_ok(), fits, "{outcome:?}");
        assert_eq!(
            output.map(|output| output["bodyBytes"].clone()),
            fits.then(|| json!(24 * MIB))
        );
        assert_eq!(refused(&outcome), !fits, "{outcome:?}");
    }
}

#[tokio::test]
async fn a_response_is_given_back_at_the_components_next_host_call() {
    const BODY: usize = 8 * MIB;
    let host = Host::new(32 * MIB, 32 * MIB).await;
    let (inputs, mut stdout) = piped();
    let call = tokio::spawn(host.call(host.arguments(0), BODY, inputs));
    let (_, mut stream) = host.accept(BODY).await;
    stream.write_all(&vec![b'x'; BODY]).await.unwrap();
    stdout.readable().await.unwrap();
    assert!(!call.is_finished());
    let used = host.used();
    assert!((BODY..2 * BODY).contains(&used), "{used}");
    stdout.read_to_end(&mut Vec::new()).await.unwrap();
    call.await.unwrap().unwrap();
    assert_eq!(host.used(), 0);
}

#[cfg(feature = "native-test")]
#[tokio::test]
async fn a_signed_download_answer_that_does_not_fit_ends_the_call() {
    use dekopon_capability::{AssetConstraints, SignedDownload};
    use dekopon_http_host::{BoundCredential, Response, test_transport::Transport};

    let host = Host::new(8 * MIB, 8 * MIB).await;
    let answer = |bytes| Response {
        status: 200,
        headers: Vec::new(),
        body: vec![b'x'; bytes],
    };
    for (bytes, fits) in [(MIB, true), (12 * MIB, false)] {
        let imports = crate::TestImports {
            http_transport: Some(Transport::new(
                ("api.example.test".to_owned(), vec![answer(bytes)]),
                ("storage.example.test".to_owned(), answer(0)),
                1,
            )),
            ..Default::default()
        };
        let credential = BoundCredential::bearer(
            "Bearer",
            dekopon_core::Redacted::new("synthetic-credential".to_owned()),
            vec!["api.example.test".to_owned()],
        )
        .unwrap();
        let constraints = ExecutionConstraints {
            timeout_ms: 60_000,
            asset: Some(AssetConstraints::default()),
            http: Some(HttpConstraints {
                allowed_hosts: vec!["api.example.test".to_owned()],
                allowed_methods: vec!["GET".to_owned()],
                max_requests: 1,
                max_request_bytes: 64 * 1024,
                max_response_bytes: bytes as u64 + HEAD_ROOM,
                allow_plaintext_loopback: false,
                propagate_trace: false,
                request_templates: Vec::new(),
                web_socket: None,
                signed_download: Some(SignedDownload::GithubActionsLogsV1),
            }),
            ..ExecutionConstraints::default()
        };
        let root = tempfile::tempdir().unwrap();
        let outcome = host
            .provider()
            .invoke(
                Some(&imports),
                &"http-probe.fetch".parse().unwrap(),
                &json!({
                    "assetMode": "signed-download",
                    "uri": "https://api.example.test/repos/owner/repo/actions/jobs/1/logs"
                }),
                &constraints,
                Some(credential),
                Default::default(),
                None,
                discarded(),
                Some(dekopon_http_host::asset::AssetDirectory::new(
                    root.path().to_owned(),
                    MIB as u64,
                )),
            )
            .await;
        assert_eq!(outcome.is_ok(), fits, "{outcome:?}");
        assert_eq!(refused(&outcome), !fits, "{outcome:?}");
        assert_eq!(host.used(), 0);
    }
}

#[test]
fn web_socket_buffers_stay_charged_across_host_calls_until_close() {
    let budget = Arc::new(MemoryBudget::new(1024));
    let limiter = super::MemoryLimiter::new(Default::default(), Some(Arc::clone(&budget)), "probe");
    limiter.socket_reserve().unwrap()(768).unwrap();
    let body = limiter.body_reserve().unwrap();
    body(256).unwrap();
    limiter.release_responses();
    assert_eq!(budget.used.load(Ordering::Relaxed), 768);
    assert!(body(512).is_err());
    limiter.release_socket();
    assert_eq!(budget.used.load(Ordering::Relaxed), 0);
}
