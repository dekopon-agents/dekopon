use parking_lot::Mutex;
use std::{
    io::{BufRead as _, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use serde_json::Value;

pub(crate) struct MockResponse {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
    hang_up: bool,
    delivery: Delivery,
    headers: Vec<(&'static str, String)>,
    header_gate: Option<HeaderGate>,
}

struct HeaderGate {
    ready: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

enum Delivery {
    Whole,
    Split(usize),
    Interrupted(usize),
    Stalled {
        prefix: usize,
        ready: tokio::sync::oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    },
}

impl MockResponse {
    pub(crate) fn held_before_headers(
        mut self,
    ) -> (
        Self,
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (ready, observed) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        self.header_gate = Some(HeaderGate {
            ready,
            release: released,
        });
        (self, observed, release)
    }

    pub(crate) fn interrupted_at(mut self, bytes: usize) -> Self {
        self.delivery = Delivery::Interrupted(bytes);
        self
    }

    pub(crate) fn split(mut self, bytes_per_write: usize) -> Self {
        self.delivery = Delivery::Split(bytes_per_write);
        self
    }

    pub(crate) fn header(mut self, name: &'static str, value: &str) -> Self {
        self.headers.push((name, value.to_owned()));
        self
    }

    pub(crate) fn stalled(
        self,
    ) -> (
        Self,
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        self.stalled_after(0)
    }

    pub(crate) fn stalled_after(
        self,
        prefix: usize,
    ) -> (
        Self,
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (ready, observed) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        (
            Self {
                delivery: Delivery::Stalled {
                    prefix,
                    ready,
                    release: released,
                },
                ..self
            },
            observed,
            release,
        )
    }
    pub(crate) fn json(body: Value) -> Self {
        Self {
            status: 200,
            content_type: "application/json",
            body: body.to_string().into_bytes(),
            hang_up: false,
            delivery: Delivery::Whole,
            headers: Vec::new(),
            header_gate: None,
        }
    }

    pub(crate) fn sse(body: &str) -> Self {
        Self::sse_bytes(body.as_bytes())
    }

    pub(crate) fn sse_bytes(body: &[u8]) -> Self {
        Self {
            status: 200,
            content_type: "text/event-stream",
            body: body.to_owned(),
            hang_up: false,
            delivery: Delivery::Whole,
            headers: Vec::new(),
            header_gate: None,
        }
    }

    pub(crate) fn event_stream(body: Vec<u8>) -> Self {
        Self {
            body,
            content_type: "application/vnd.amazon.eventstream",
            ..Self::sse_bytes(&[])
        }
    }

    pub(crate) fn failure(status: u16, body: Value) -> Self {
        Self {
            status,
            content_type: "application/json",
            body: body.to_string().into_bytes(),
            hang_up: false,
            delivery: Delivery::Whole,
            headers: Vec::new(),
            header_gate: None,
        }
    }

    pub(crate) fn hang_up() -> Self {
        Self {
            status: 0,
            content_type: "text/plain",
            body: Vec::new(),
            hang_up: true,
            delivery: Delivery::Whole,
            headers: Vec::new(),
            header_gate: None,
        }
    }
}

pub(crate) struct MockServer {
    address: String,
    scheme: &'static str,
    connections: Arc<AtomicUsize>,
    pub(crate) requests: Arc<Mutex<Vec<String>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockServer {
    pub(crate) fn start(responses: Vec<MockResponse>) -> Self {
        Self::start_with(
            "http",
            responses
                .into_iter()
                .map(|response| (response, None))
                .collect(),
        )
    }

    pub(crate) fn start_tls(responses: Vec<(MockResponse, Arc<rustls::ServerConfig>)>) -> Self {
        Self::start_with(
            "https",
            responses
                .into_iter()
                .map(|(response, config)| (response, Some(config)))
                .collect(),
        )
    }

    fn start_with(
        scheme: &'static str,
        responses: Vec<(MockResponse, Option<Arc<rustls::ServerConfig>>)>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock endpoint");
        let address = listener
            .local_addr()
            .expect("mock endpoint address")
            .to_string();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let connections = Arc::new(AtomicUsize::new(0));
        let thread_connections = Arc::clone(&connections);
        let thread_requests = Arc::clone(&requests);
        let handle = thread::spawn(move || {
            let mut held = Vec::new();
            for (response, tls) in responses {
                let Ok((stream, _)) = listener.accept() else {
                    break;
                };
                thread_connections.fetch_add(1, Ordering::SeqCst);
                stream
                    .set_nodelay(true)
                    .expect("disable Nagle for split regression");
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                match tls {
                    Some(config) => handle_request(
                        rustls::StreamOwned::new(
                            rustls::ServerConnection::new(config).unwrap(),
                            stream,
                        ),
                        response,
                        &thread_requests,
                        &mut held,
                    ),
                    None => handle_request(stream, response, &thread_requests, &mut held),
                }
            }
            for worker in held {
                worker.join().expect("held response thread");
            }
        });
        Self {
            address,
            scheme,
            connections,
            requests,
            handle: Some(handle),
        }
    }

    pub(crate) fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    pub(crate) fn base_url(&self) -> String {
        match self.scheme {
            "https" => format!(
                "https://localhost:{}",
                self.address.rsplit_once(':').unwrap().1
            ),
            _ => format!("http://{}", self.address),
        }
    }

    pub(crate) fn request_uris(&self) -> Vec<String> {
        self.requests()
            .iter()
            .map(|request| {
                let target = request
                    .lines()
                    .next()
                    .unwrap()
                    .split_whitespace()
                    .nth(1)
                    .unwrap();
                let host = request
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("host"))
                    .unwrap()
                    .1
                    .trim();
                format!("{}://{host}{target}", self.scheme)
            })
            .collect()
    }

    pub(crate) fn requests(&self) -> Vec<String> {
        self.requests.lock().clone()
    }
}

fn handle_request<S: Read + Write + Send + 'static>(
    mut stream: S,
    mut response: MockResponse,
    requests: &Mutex<Vec<String>>,
    held: &mut Vec<thread::JoinHandle<()>>,
) {
    let Some(request) = read_request(&mut stream) else {
        return;
    };
    requests.lock().push(request);
    if response.hang_up {
        return;
    }
    if let Some(gate) = response.header_gate.take() {
        held.push(thread::spawn(move || {
            let _receiver_closed = gate.ready.send(());
            let _released_or_dropped = gate.release.recv_timeout(Duration::from_secs(5));
            write_response(&mut stream, response);
        }));
    } else {
        write_response(&mut stream, response);
    }
}

fn write_response(stream: &mut impl Write, response: MockResponse) {
    let headers = response
        .headers
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect::<String>();
    if write!(
        stream,
        "HTTP/1.1 {} OK\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n{}\r\n",
        response.status,
        response.content_type,
        response.body.len(),
        headers
    )
    .is_err()
    {
        return;
    }
    match response.delivery {
        Delivery::Whole => {
            let _closed = stream.write_all(&response.body);
        }
        Delivery::Interrupted(bytes) => {
            let prefix = response.body.get(..bytes).expect("fixture prefix");
            let _closed = stream.write_all(prefix);
        }
        Delivery::Split(size) => {
            for chunk in response.body.chunks(size) {
                if stream.write_all(chunk).is_err() {
                    break;
                }
                thread::sleep(Duration::from_millis(1));
            }
        }
        Delivery::Stalled {
            prefix,
            ready,
            release,
        } => {
            if stream.write_all(&response.body[..prefix]).is_err() {
                return;
            }
            let _receiver_closed = ready.send(());
            let _released_or_dropped = release.recv_timeout(Duration::from_secs(5));
            if prefix > 0 {
                let _closed = stream.write_all(&response.body[prefix..]);
            }
        }
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        let Some(handle) = self.handle.take() else {
            return;
        };
        while !handle.is_finished() {
            drop(TcpStream::connect(&self.address));
            thread::sleep(Duration::from_millis(10));
        }
        handle.join().expect("mock server thread");
    }
}

fn read_request(stream: &mut impl Read) -> Option<String> {
    let mut reader = BufReader::new(stream);
    let mut request = String::new();
    let mut content_length = 0_usize;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).ok()? == 0 {
            return None;
        }
        request.push_str(&line);
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            content_length = value.trim().parse().expect("content length");
        }
        if line == "\r\n" {
            break;
        }
    }
    let mut body = vec![0; content_length];
    reader.read_exact(&mut body).ok()?;
    request.push_str(&String::from_utf8(body).expect("UTF-8 request"));
    Some(request)
}

#[derive(Default)]
pub(crate) struct ModelCall {
    pub(crate) text: Vec<String>,
    pub(crate) answered_retries: usize,
    pub(crate) retries: Vec<tokio::time::Instant>,
    pub(crate) trace: crate::trace_capture::TraceCapture,
}

impl ModelCall {
    pub(crate) async fn finish_slow_retry(
        &mut self,
        client: &crate::inference::ModelClient,
        release: std::sync::mpsc::Sender<()>,
    ) -> crate::model::AssistantTurn {
        let control = crate::control::TurnControl::new(
            tokio::sync::watch::channel(false).1,
            Duration::from_secs(600),
        )
        .unwrap();
        let trace = self.trace.clone();
        let (result, ()) = tokio::join!(self.run(client, &control, &[2]), async {
            while trace.field("timing.first_event_ms").is_none() {
                tokio::task::yield_now().await;
            }
            tokio::time::advance(Duration::from_secs(81)).await;
            release.send(()).unwrap();
        });
        let turn = result.unwrap();
        assert_eq!(self.answered_retries, 1);
        turn
    }

    pub(crate) async fn generate(
        &mut self,
        client: &crate::inference::ModelClient,
        control: &crate::control::TurnControl,
    ) -> Result<crate::model::AssistantTurn, crate::error::InferenceError> {
        use crate::{
            TurnEvent,
            inference::{GenerateRequest, InferenceModel as _},
            model::{CompletionOptions, ModelMessage},
        };
        use tracing::instrument::WithSubscriber as _;

        client
            .generate(
                GenerateRequest {
                    messages: &[ModelMessage::user("hello")],
                    tools: &[],
                    options: &CompletionOptions::default().with_prompt_cache_key("conversation"),
                },
                &mut |event| {
                    match event {
                        TurnEvent::TextDelta(delta) => self.text.push(delta.as_str().to_owned()),
                        TurnEvent::RetryAnswered => self.answered_retries += 1,
                        TurnEvent::Retrying { deadline } => self.retries.push(deadline),
                    }
                    std::ops::ControlFlow::Continue(())
                },
                control,
            )
            .with_subscriber(self.trace.subscriber())
            .await
    }

    pub(crate) async fn run(
        &mut self,
        client: &crate::inference::ModelClient,
        control: &crate::control::TurnControl,
        waits: &[u64],
    ) -> Result<crate::model::AssistantTurn, crate::error::InferenceError> {
        let trace = self.trace.clone();
        let mut call = std::pin::pin!(self.generate(client, control));
        let attempts = || trace.text().matches("model.complete").count();
        let mut finished = 0;
        loop {
            if let std::task::Poll::Ready(result) = futures_util::poll!(&mut call) {
                assert_eq!(finished, waits.len());
                assert_eq!(attempts(), finished + 1);
                return result;
            }
            if trace.text().matches("outcome=\"failed\"").count() > finished {
                let wait = Duration::from_secs(*waits.get(finished).expect("unexpected retry"));
                finished += 1;
                tokio::time::advance(wait - Duration::from_millis(50)).await;
                assert!(futures_util::poll!(&mut call).is_pending());
                assert_eq!(attempts(), finished);
                tokio::time::advance(Duration::from_millis(100)).await;
                assert!(futures_util::poll!(&mut call).is_pending());
                assert_eq!(attempts(), finished + 1);
            }
            tokio::task::yield_now().await;
        }
    }
}
