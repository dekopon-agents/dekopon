use dekopon_test_support::content_length;
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use rustls::pki_types::PrivatePkcs8KeyDer;
use std::{
    io::{ErrorKind, Read as _, Write as _},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};

pub(crate) struct TestTls {
    pub(crate) ca_pem: String,
    config: Arc<rustls::ServerConfig>,
}

impl TestTls {
    pub(crate) fn new() -> Self {
        Self::for_names(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
    }

    pub(crate) fn for_names(names: Vec<String>) -> Self {
        let now = time::OffsetDateTime::now_utc();
        let mut ca_params = CertificateParams::new(Vec::new()).expect("CA parameters");
        ca_params.not_before = now - time::Duration::days(1);
        ca_params.not_after = now + time::Duration::days(1);
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        let ca_key = KeyPair::generate().expect("generate CA key");
        let ca = ca_params.self_signed(&ca_key).expect("CA certificate");

        let mut server_params = CertificateParams::new(names).expect("server names");
        server_params.not_before = ca_params.not_before;
        server_params.not_after = ca_params.not_after;
        server_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let server_key = KeyPair::generate().expect("generate server key");
        let server_cert = server_params
            .signed_by(&server_key, &Issuer::from_params(&ca_params, &ca_key))
            .expect("server certificate");
        let config = rustls::ServerConfig::builder_with_provider(dekopon_core::ring_provider())
            .with_safe_default_protocol_versions()
            .expect("ring supports the default TLS versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![server_cert.into()],
                PrivatePkcs8KeyDer::from(server_key.serialize_der()).into(),
            )
            .expect("server configuration");
        Self {
            ca_pem: ca.pem(),
            config: Arc::new(config),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ApiFailure {
    NoClientAccepted,
    Accept(ErrorKind),
    TlsHandshake(SocketAddr, ErrorKind),
    ReadRequest(ErrorKind),
    WriteResponse(ErrorKind),
    FlushResponse(ErrorKind),
}

pub(crate) struct TokenApi {
    pub(crate) endpoint: String,
    pub(crate) requests: mpsc::Receiver<Vec<u8>>,
    listener: Arc<TcpListener>,
    task: Option<thread::JoinHandle<Result<(), ApiFailure>>>,
}

fn set_timeouts(stream: &TcpStream) {
    let timeout = Some(Duration::from_secs(5));
    stream.set_read_timeout(timeout).expect("read timeout");
    stream.set_write_timeout(timeout).expect("write timeout");
}

impl TokenApi {
    pub(crate) fn serving(tls: &TestTls, responses: Vec<Vec<u8>>) -> Self {
        Self::serving_with(
            tls,
            responses
                .into_iter()
                .map(|response| move || response)
                .collect(),
        )
    }

    pub(crate) fn serving_with(
        tls: &TestTls,
        responses: Vec<impl FnOnce() -> Vec<u8> + Send + 'static>,
    ) -> Self {
        let config = Arc::clone(&tls.config);
        let listener = Arc::new(TcpListener::bind("127.0.0.1:0").expect("API listener"));
        let worker = Arc::clone(&listener);
        let endpoint = format!("https://{}", listener.local_addr().expect("address"));
        let (sender, requests) = mpsc::channel();
        let task = thread::spawn(move || {
            for response in responses {
                let (mut stream, peer) =
                    worker.accept().map_err(|e| ApiFailure::Accept(e.kind()))?;
                set_timeouts(&stream);
                let mut connection =
                    rustls::ServerConnection::new(Arc::clone(&config)).expect("TLS");
                connection
                    .complete_io(&mut stream)
                    .map_err(|e| ApiFailure::TlsHandshake(peer, e.kind()))?;
                let mut stream = rustls::StreamOwned::new(connection, stream);
                let mut request = Vec::new();
                loop {
                    let mut chunk = [0; 4096];
                    let count = stream
                        .read(&mut chunk)
                        .map_err(|e| ApiFailure::ReadRequest(e.kind()))?;
                    if count == 0 {
                        return Err(ApiFailure::ReadRequest(ErrorKind::UnexpectedEof));
                    }
                    request.extend_from_slice(&chunk[..count]);
                    assert!(request.len() <= 32 * 1024, "bounded test request");
                    if let Some(end) = request.windows(4).position(|part| part == b"\r\n\r\n")
                        && request.len() >= end + 4 + content_length(&request[..end])
                    {
                        break;
                    }
                }
                sender.send(request).expect("record request");
                stream
                    .write_all(&response())
                    .map_err(|e| ApiFailure::WriteResponse(e.kind()))?;
                stream
                    .flush()
                    .map_err(|e| ApiFailure::FlushResponse(e.kind()))?;
            }
            Ok(())
        });
        Self {
            endpoint,
            requests,
            listener,
            task: Some(task),
        }
    }

    pub(crate) fn finish(&mut self) -> Result<(), ApiFailure> {
        let task = self.task.take().expect("test task");
        let wake = (!task.is_finished()).then(|| {
            let address = self.listener.local_addr().expect("API address");
            TcpStream::connect(address)
                .expect("wake API listener")
                .local_addr()
                .expect("wake address")
        });
        let result = task.join().expect("API task");
        if let Err(ApiFailure::TlsHandshake(peer, _)) = result
            && Some(peer) == wake
        {
            return Err(ApiFailure::NoClientAccepted);
        }
        result
    }
}

impl Drop for TokenApi {
    fn drop(&mut self) {
        if self.task.is_none() {
            return;
        }
        let Err(failure) = self.finish() else {
            return;
        };
        match failure {
            ApiFailure::NoClientAccepted => return,
            ApiFailure::TlsHandshake(..) | ApiFailure::ReadRequest(_) => {}
            ApiFailure::Accept(_) | ApiFailure::WriteResponse(_) | ApiFailure::FlushResponse(_) => {
                if !thread::panicking() {
                    panic!("{}: {failure:?}", self.endpoint);
                }
            }
        }
        eprintln!("{}: {failure:?}", self.endpoint);
    }
}

#[test]
fn closing_before_tls_is_distinct_from_waking_the_listener() -> std::io::Result<()> {
    let tls = TestTls::new();
    let mut api = TokenApi::serving(&tls, vec![response("200 OK", "{}")]);
    let client = TcpStream::connect(api.listener.local_addr()?)?;
    let peer = client.local_addr()?;
    drop(client);
    assert_eq!(
        api.finish(),
        Err(ApiFailure::TlsHandshake(peer, ErrorKind::UnexpectedEof))
    );
    assert!(api.requests.try_recv().is_err());
    Ok(())
}

#[test]
fn closing_mid_request_reports_only_the_stage_and_cause() -> std::io::Result<()> {
    let tls = TestTls::new();
    let mut api = TokenApi::serving(&tls, vec![response("200 OK", "{}")]);
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(
            rustls::pki_types::pem::PemObject::from_pem_slice(tls.ca_pem.as_bytes())
                .expect("CA PEM"),
        )
        .expect("test CA");
    let config = rustls::ClientConfig::builder_with_provider(dekopon_core::ring_provider())
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = "localhost".try_into().expect("server name");
    let client = rustls::ClientConnection::new(Arc::new(config), name).expect("TLS client");
    let socket = TcpStream::connect(api.listener.local_addr()?)?;
    set_timeouts(&socket);
    let mut stream = rustls::StreamOwned::new(client, socket);
    stream.write_all(b"GET /items HTTP/1.1\r\nAuthorization: Bearer sentinel\r\n")?;
    stream.conn.send_close_notify();
    stream.flush()?;
    assert_eq!(
        api.finish(),
        Err(ApiFailure::ReadRequest(ErrorKind::UnexpectedEof))
    );
    assert!(api.requests.try_recv().is_err());
    Ok(())
}

pub(crate) fn response(status: &str, body: &str) -> Vec<u8> {
    let metadata = "x".repeat(1536);
    format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nX-Metadata: {metadata}\r\nConnection: close\r\n\r\n{body}", body.len()).into_bytes()
}
