use dekopon_capability::{ExecutionConstraints, HttpConstraints};
use dekopon_http_host::LoopbackHttpsPin;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use tokio_tungstenite::{WebSocketStream, accept_hdr_async, tungstenite::handshake::server};

pub struct Peer {
    listener: TcpListener,
    tls: TlsAcceptor,
    pub pin: LoopbackHttpsPin,
    pub uri: String,
    pub constraints: ExecutionConstraints,
}

impl Peer {
    pub async fn bind() -> Self {
        let cert =
            rcgen::generate_simple_self_signed(vec!["socket.example.test".to_owned()]).unwrap();
        let config = rustls::ServerConfig::builder_with_provider(dekopon_core::ring_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der())
                    .into(),
            )
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let authority = format!("socket.example.test:{}", address.port());
        Self {
            listener,
            tls: TlsAcceptor::from(std::sync::Arc::new(config)),
            pin: LoopbackHttpsPin::new(&authority, address, cert.cert.pem().into_bytes()).unwrap(),
            uri: format!("https://{authority}/echo"),
            constraints: ExecutionConstraints {
                timeout_ms: 10_000,
                http: Some(HttpConstraints {
                    allowed_hosts: vec![authority],
                    allowed_methods: vec!["GET".into()],
                    max_requests: 1,
                    max_request_bytes: 4096,
                    max_response_bytes: 4096,
                    allow_plaintext_loopback: false,
                    propagate_trace: false,
                    request_templates: vec![],
                    signed_download: None,
                    web_socket: Some(Default::default()),
                }),
                ..Default::default()
            },
        }
    }

    pub async fn accept(&self) -> WebSocketStream<TlsStream<TcpStream>> {
        let stream = self
            .tls
            .accept(self.listener.accept().await.unwrap().0)
            .await
            .unwrap();
        accept_hdr_async(
            stream,
            |req: &server::Request, mut response: server::Response| {
                assert_eq!(req.method(), "GET");
                assert_eq!(
                    format!(
                        "https://{}{}",
                        req.headers()["host"].to_str().unwrap(),
                        req.uri()
                    ),
                    self.uri
                );
                assert!(!req.headers().contains_key("authorization"));
                assert_eq!(req.headers()["sec-websocket-protocol"], "echo.v1");
                response
                    .headers_mut()
                    .insert("sec-websocket-protocol", "echo.v1".parse().unwrap());
                Ok(response)
            },
        )
        .await
        .unwrap()
    }
}
