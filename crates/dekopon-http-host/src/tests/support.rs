use std::net::SocketAddr;

use dekopon_capability::{HttpConstraints, HttpPathRule, RequestTemplate, SecretUseGrant};
use dekopon_core::{Redacted, SecretSinkKind};

use crate::{BoundCredential, BufferedHttpClient, Header, HttpHostCeilings, Request};

pub(super) fn grant(authority: String, method: &str) -> HttpConstraints {
    HttpConstraints {
        allowed_hosts: vec![authority],
        allowed_methods: vec![method.to_owned()],
        max_requests: 2,
        max_request_bytes: 64 * 1024,
        max_response_bytes: 64 * 1024,
        allow_plaintext_loopback: true,
        propagate_trace: false,
        request_templates: Vec::new(),
        web_socket: None,
        signed_download: None,
    }
}

pub(super) fn address(ip: &str, port: u16) -> SocketAddr {
    SocketAddr::new(ip.parse().expect("valid fixture address"), port)
}

pub(super) fn secret_grant(
    authority: &str,
    sink: SecretSinkKind,
    username: Option<&str>,
    path: &str,
) -> SecretUseGrant {
    SecretUseGrant {
        secret: "drn:secret:api/credential".parse().expect("canonical DRN"),
        sink,
        basic_username: username.map(str::to_owned),
        header: None,
        allowed_hosts: vec![authority.to_owned()],
        allowed_methods: vec!["GET".to_owned()],
        allowed_paths: vec![HttpPathRule::Exact {
            path: path.to_owned(),
        }],
        allow_query: false,
        max_injections: 1,
        binding_id: "api-credential".to_owned(),
        map_revision: None,
    }
}

pub(super) fn credential_for(authority: &str) -> BoundCredential {
    BoundCredential::bearer(
        "Bearer",
        Redacted::new("fixture-secret-value".to_owned()),
        vec![authority.to_owned()],
    )
    .expect("valid fixture credential")
}

pub(super) fn templated(authority: &str, template: serde_json::Value) -> HttpConstraints {
    HttpConstraints {
        allowed_methods: vec!["GET".to_owned(), "POST".to_owned()],
        web_socket: None,
        signed_download: None,
        request_templates: vec![
            serde_json::from_value::<RequestTemplate>(template).expect("template fixture"),
        ],
        ..grant(authority.to_owned(), "GET")
    }
}

pub(super) fn slack_replies(authority: &str) -> HttpConstraints {
    templated(
        authority,
        serde_json::json!({
            "method": "GET",
            "path": "/api/conversations.replies",
            "query": {
                "pinned": {"channel": "conversation.id", "ts": "conversation.thread"},
                "allowed": ["limit", "cursor"]
            }
        }),
    )
}

pub(super) fn json_request(method: &str, uri: &str, body: &[u8]) -> Request {
    Request {
        method: method.to_owned(),
        uri: uri.to_owned(),
        headers: vec![Header {
            name: "content-type".to_owned(),
            value: b"application/json".to_vec(),
        }],
        body: body.to_vec(),
    }
}

pub(super) struct ListedLoopback {
    listener: tokio::net::TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    pub(super) authority: String,
    address: SocketAddr,
    pub(super) ceilings: HttpHostCeilings,
}

impl ListedLoopback {
    pub(super) async fn bind(bind: &str) -> Option<Self> {
        Self::with_protocol(bind, b"h2").await
    }

    pub(super) async fn with_protocol(bind: &str, protocol: &[u8]) -> Option<Self> {
        let listener = tokio::net::TcpListener::bind(bind).await.ok()?;
        let address = listener.local_addr().unwrap();
        let authority = format!("localhost:{}", address.port());
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let mut config = rustls::ServerConfig::builder_with_provider(dekopon_core::ring_provider())
            .with_safe_default_protocol_versions()
            .expect("ring supports the default TLS versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![certified.cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der())
                    .into(),
            )
            .unwrap();
        config.alpn_protocols = vec![protocol.to_vec()];
        let ceilings = HttpHostCeilings {
            extra_ca_bundles: std::sync::Arc::new(vec![certified.cert.pem().into_bytes()]),
            non_public_https: std::sync::Arc::new(vec![
                super::NonPublicHttpsAuthority::new(&authority).unwrap(),
            ]),
            ..HttpHostCeilings::default()
        };
        Some(Self {
            listener,
            acceptor: tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config)),
            authority,
            address,
            ceilings,
        })
    }

    pub(super) fn resolving_to_itself(&self, client: &mut BufferedHttpClient) {
        client.resolver_answer = Some(vec![self.address]);
    }

    pub(super) async fn tls(&self) -> tokio_rustls::server::TlsStream<tokio::net::TcpStream> {
        let (stream, _) = self.listener.accept().await.unwrap();
        self.acceptor.accept(stream).await.unwrap()
    }

    pub(super) async fn connection(
        &self,
    ) -> h2::server::Connection<tokio_rustls::server::TlsStream<tokio::net::TcpStream>, bytes::Bytes>
    {
        h2::server::handshake(self.tls().await).await.unwrap()
    }

    pub(super) async fn answer_once(self) -> (http::request::Parts, Vec<u8>) {
        let mut connection = self.connection().await;
        let (request, mut respond) = connection.accept().await.unwrap().unwrap();
        tokio::spawn(async move { while let Some(Ok(_)) = connection.accept().await {} });
        let (parts, mut body) = request.into_parts();
        let mut received = Vec::new();
        while let Some(chunk) = body.data().await {
            let chunk = chunk.unwrap();
            body.flow_control().release_capacity(chunk.len()).unwrap();
            received.extend_from_slice(&chunk);
        }
        respond
            .send_response(http::Response::new(()), true)
            .unwrap();
        (parts, received)
    }

    pub(super) async fn refuse_writes(
        self,
        attempts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        loop {
            let mut connection = self.connection().await;
            let attempts = std::sync::Arc::clone(&attempts);
            tokio::spawn(async move {
                while let Some(Ok((request, mut respond))) = connection.accept().await {
                    if request.method() == http::Method::GET {
                        respond
                            .send_response(http::Response::new(()), true)
                            .unwrap();
                        continue;
                    }
                    attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    respond.send_reset(h2::Reason::REFUSED_STREAM);
                }
            });
        }
    }
}

pub(super) fn header_grant(authority: &str) -> SecretUseGrant {
    SecretUseGrant {
        header: Some("X-Api-Key".to_owned()),
        ..secret_grant(authority, SecretSinkKind::HttpHeader, None, "/echo")
    }
}
