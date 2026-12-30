#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
use parking_lot::Mutex;
use std::{
    io::{self, BufRead as _, BufReader, ErrorKind, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use serde_json::Value;

pub(crate) fn client_trusting(roots: &[dekopon_core::Redacted<String>]) -> reqwest::Client {
    let mut builder = reqwest::Client::builder()
        .use_rustls_tls()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none());
    for root in roots {
        builder = builder.add_root_certificate(
            reqwest::Certificate::from_pem(root.expose().as_bytes()).unwrap(),
        );
    }
    builder.build().unwrap()
}

pub(crate) fn generated_refresh_issuer()
-> (dekopon_core::Redacted<String>, Arc<rustls::ServerConfig>) {
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap();
    let key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["localhost".to_owned()])
        .unwrap()
        .signed_by(&key, &ca)
        .unwrap();
    let config = rustls::ServerConfig::builder_with_provider(dekopon_core::ring_provider())
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS versions")
        .with_no_client_auth()
        .with_single_cert(
            vec![leaf.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap();
    (dekopon_core::Redacted::new(ca.pem()), Arc::new(config))
}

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

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StallError {
    Accept(ErrorKind),
    ReadRequest(ErrorKind),
    WriteHeaders(ErrorKind),
    WritePrefix(ErrorKind),
}

enum Delivery {
    Whole,
    Split(usize),
    Interrupted(usize),
    Stalled {
        prefix: usize,
        ready: tokio::sync::oneshot::Sender<Result<(), StallError>>,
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

    fn fail(self, error: StallError) {
        match self.delivery {
            Delivery::Stalled { ready, .. } => {
                let _receiver_closed = ready.send(Err(error));
            }
            Delivery::Whole | Delivery::Split(_) | Delivery::Interrupted(_) => {}
        }
    }

    pub(crate) fn stalled(
        self,
    ) -> (
        Self,
        impl Future<Output = Result<(), StallError>>,
        std::sync::mpsc::Sender<()>,
    ) {
        self.stalled_after(0)
    }

    pub(crate) fn stalled_after(
        self,
        prefix: usize,
    ) -> (
        Self,
        impl Future<Output = Result<(), StallError>>,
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
            async move { observed.await.expect("stalled response sender") },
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
        Self::start_at("127.0.0.1:0", responses)
    }

    pub(crate) fn start_at(address: &str, responses: Vec<MockResponse>) -> Self {
        Self::start_with(
            address,
            "http",
            responses
                .into_iter()
                .map(|response| (response, None))
                .collect(),
        )
    }

    pub(crate) fn start_tls(responses: Vec<(MockResponse, Arc<rustls::ServerConfig>)>) -> Self {
        Self::start_with(
            "127.0.0.1:0",
            "https",
            responses
                .into_iter()
                .map(|(response, config)| (response, Some(config)))
                .collect(),
        )
    }

    fn start_with(
        address: &str,
        scheme: &'static str,
        responses: Vec<(MockResponse, Option<Arc<rustls::ServerConfig>>)>,
    ) -> Self {
        let listener = TcpListener::bind(address).expect("bind mock endpoint");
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
                let (stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) => {
                        response.fail(StallError::Accept(error.kind()));
                        break;
                    }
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
    match read_request(&mut stream) {
        Ok(request) => requests.lock().push(request),
        Err(error) => {
            response.fail(StallError::ReadRequest(error.kind()));
            return;
        }
    }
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
    if let Err(error) = write!(
        stream,
        "HTTP/1.1 {} OK\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n{}\r\n",
        response.status,
        response.content_type,
        response.body.len(),
        headers
    ) {
        response.fail(StallError::WriteHeaders(error.kind()));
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
            if let Err(error) = stream.write_all(&response.body[..prefix]) {
                let _receiver_closed = ready.send(Err(StallError::WritePrefix(error.kind())));
                return;
            }
            let _receiver_closed = ready.send(Ok(()));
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

fn read_request(stream: &mut impl Read) -> io::Result<String> {
    let mut reader = BufReader::new(stream);
    let mut request = String::new();
    let mut content_length = 0_usize;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if !line.ends_with('\n') {
            return Err(ErrorKind::UnexpectedEof.into());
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
    reader.read_exact(&mut body)?;
    request.push_str(&String::from_utf8(body).expect("UTF-8 request"));
    Ok(request)
}

#[tokio::test]
async fn stalled_readiness_reports_a_peer_closing_mid_request() {
    for suffix in ["", " 8\r\n\r\nshort"] {
        let (response, ready, _release) = MockResponse::sse("body").stalled();
        let server = MockServer::start(vec![response]);
        let mut peer = TcpStream::connect(&server.address).unwrap();
        write!(peer, "POST / HTTP/1.1\r\nContent-Length:{suffix}").unwrap();
        peer.shutdown(std::net::Shutdown::Write).unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), ready)
                .await
                .unwrap(),
            Err(StallError::ReadRequest(ErrorKind::UnexpectedEof))
        );
    }
}

#[tokio::test]
async fn stalled_readiness_distinguishes_header_and_prefix_write_failures() {
    let body = "ab";
    let mut whole = Vec::new();
    write_response(&mut whole, MockResponse::sse(body));
    let headers = whole.len() - body.len();
    for (capacity, expected) in [
        (0, StallError::WriteHeaders(ErrorKind::WriteZero)),
        (headers, StallError::WritePrefix(ErrorKind::WriteZero)),
    ] {
        let (response, ready, release) = MockResponse::sse(body).stalled_after(1);
        drop(release);
        write_response(&mut &mut whole[..capacity], response);
        assert_eq!(ready.await, Err(expected));
    }
}
