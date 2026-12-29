use super::*;
use dekopon_broker_host::CallAllowance;
use futures_util::{SinkExt as _, StreamExt as _};
use std::{io::Write as _, os::unix::net::UnixStream, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
        protocol::CloseFrame,
    },
};

const EXCHANGE: &str = "socket-probe.exchange";
const PATH: &str = "/api/echo?channel=1";

struct Site {
    listener: TcpListener,
    tls: TestTls,
    deployment: Deployment,
    origin: String,
    verifier: Verifier,
}

impl Site {
    async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = format!("localhost:{}", listener.local_addr().unwrap().port());
        let origin = format!("https://{host}");
        let tls = TestTls::new();
        let mut deployment = Deployment::new(&tls, &[&host]);
        let root = deployment.root.path();
        write_owner_only(
            &root.join("socket-probe.wasm"),
            &fs::read(provider_fixture("socket-probe-provider.wasm")).expect("socket probe"),
        );
        deployment.document["providers"]
            .as_array_mut()
            .unwrap()
            .push(json!("socket-probe.wasm"));
        deployment.document["http"] =
            json!({"nonPublicHttps":[host],"hostCABundles":{(host.clone()):root.join("ca.pem")}});
        deployment.document["capabilities"]["socket-probe"] = json!({
            "constraints":{"timeoutMs":10000,"http":{"allowedHosts":[host],"allowedMethods":["GET"],"maxRequests":1,"maxRequestBytes":4096,"maxResponseBytes":4096}},
            "capabilities":{EXCHANGE:{"constraints":{"http":{"webSocket":{}}}}}
        });
        deployment.policies = POLICIES.replace(
            "action in [",
            "action in [Dekopon::Action::\"socket-probe.exchange\", ",
        );
        deployment.login(LOGIN_A, "service-a", &[EXCHANGE], &host);
        deployment.list("socket-probe", json!({"default":[LOGIN_A]}));
        let verifier = deployment.sign_first_login(&origin);
        let binding = &mut deployment.secrets[0]["bindings"][0];
        binding["allowedMethods"] = json!(["GET"]);
        binding["allowedPaths"] = json!([{"match":"segmentPrefix","path":"/api"}]);
        binding["allowQuery"] = json!(true);
        Self {
            listener,
            tls,
            deployment,
            origin,
            verifier,
        }
    }

    fn input(&self) -> Value {
        json!({"uri":format!("{}{PATH}",self.origin)})
    }

    async fn accept(
        &self,
    ) -> (
        WebSocketStream<tokio_rustls::server::TlsStream<TcpStream>>,
        String,
    ) {
        let (tcp, _) = self.listener.accept().await.unwrap();
        let wire = tokio_rustls::TlsAcceptor::from(std::sync::Arc::clone(&self.tls.config))
            .accept(tcp)
            .await
            .unwrap();
        let mut token = String::new();
        let socket = accept_hdr_async(wire, |request: &Request, mut response: Response| {
            assert_eq!(request.method(), "GET");
            assert_eq!(
                format!("https://{}", request.headers()["host"].to_str().unwrap()),
                self.origin
            );
            assert_eq!(request.uri().to_string(), PATH);
            assert_eq!(request.headers()["sec-websocket-version"], "13");
            assert_eq!(request.headers()["sec-websocket-protocol"], "echo.v1");
            assert_eq!(request.headers().get_all("authorization").iter().count(), 1);
            token = request.headers()["authorization"]
                .to_str()
                .unwrap()
                .strip_prefix("Bearer ")
                .unwrap()
                .into();
            response
                .headers_mut()
                .insert("sec-websocket-protocol", "echo.v1".parse().unwrap());
            Ok(response)
        })
        .await
        .unwrap();
        self.verifier
            .verify_http(&token, "api.access", RequestBody::Empty)
            .await
            .expect("signed bodyless GET");
        (socket, token)
    }

    async fn denied(&self, input: Value) {
        let broker = self.deployment.serving().await;
        let active = broker.active();
        tokio::select! {
            biased;
            _ = self.listener.accept() => panic!("the broker connected"),
            (result, _) = run(&active, EXCHANGE, input, None) => {
                assert_eq!(result.result.outcome, Denied, "{:?}", result.result.error);
            }
        }
    }

    async fn exchange(&self, secret: Option<&str>, stdin: Option<UnixStream>) -> String {
        let broker = self.deployment.serving().await;
        let active = broker.active();
        let server = async {
            let (mut socket, token) = self.accept().await;
            let message = socket.next().await.unwrap().unwrap();
            let reply = match message {
                Message::Text(text) => Message::text(text.to_uppercase()),
                Message::Binary(bytes) => {
                    Message::binary(bytes.iter().rev().copied().collect::<Vec<_>>())
                }
                Message::Ping(_) | Message::Pong(_) | Message::Close(_) | Message::Frame(_) => {
                    panic!("expected input")
                }
            };
            socket.send(reply).await.unwrap();
            socket
                .close(Some(CloseFrame {
                    code: 4001.into(),
                    reason: "done".into(),
                }))
                .await
                .unwrap();
            token
        };
        let call = run_with_assets(
            &active,
            login_request(EXCHANGE, self.input(), secret),
            chat_claim(),
            AssetInputs::default(),
            stdin.map(Into::into),
        );
        let ((result, printed), token) = timeout(Duration::from_secs(12), async {
            tokio::join!(call, server)
        })
        .await
        .expect("the exchange finished");
        assert_eq!(
            result.result.outcome, Succeeded,
            "{:?}",
            result.result.error
        );
        assert!(!printed.contains(&token));
        printed
    }
}

#[tokio::test]
async fn a_provider_sends_input_reads_output_that_depends_on_it_and_gets_the_close_code() {
    let (reader, mut writer) = UnixStream::pair().unwrap();
    writer.write_all(b"input").unwrap();
    drop(writer);
    assert_eq!(
        Site::new().await.exchange(None, Some(reader)).await,
        "echo.v1\ntupni4001 done\n"
    );
}

#[tokio::test]
async fn a_named_and_a_host_selected_login_each_reach_the_server() {
    let site = Site::new().await;
    for login in [Some(LOGIN_A), None] {
        assert_eq!(
            site.exchange(login, None).await,
            "echo.v1\nHELLO\n4001 done\n"
        );
    }
}

#[tokio::test]
async fn a_host_path_or_query_outside_the_grant_opens_no_connection() {
    let mut site = Site::new().await;
    site.denied(json!({"uri":format!("{}{PATH}",site.origin.replace("localhost","127.0.0.1"))}))
        .await;
    site.denied(json!({"uri":format!("{}/apix",site.origin)}))
        .await;
    site.deployment.secrets[0]["bindings"][0]["allowQuery"] = json!(false);
    site.denied(site.input()).await;
}

#[tokio::test]
async fn a_cedar_forbid_on_the_opening_opens_no_connection() {
    let mut site = Site::new().await;
    site.deployment.policies.push_str(r#"
@id("no-upgrade")
forbid(principal,action == Dekopon::Action::"socket-probe.exchange",resource)
when { context has request }
when { context.request has headers && context.request.headers has upgrade && context.request.headers["upgrade"] == "websocket" };
"#);
    site.denied(site.input()).await;
}

#[tokio::test]
async fn an_unlisted_private_address_opens_no_connection() {
    let mut site = Site::new().await;
    site.deployment.document["http"]["nonPublicHttps"] = json!([]);
    site.denied(site.input()).await;
}

#[tokio::test]
async fn a_capability_that_may_get_a_path_opens_no_stream_without_web_socket() {
    let mut site = Site::new().await;
    site.deployment.document["capabilities"]["socket-probe"]["capabilities"][EXCHANGE] = json!({});
    site.denied(site.input()).await;
}

#[tokio::test]
async fn the_login_is_absent_from_provider_memory_and_logs() {
    use tracing::instrument::WithSubscriber as _;
    let site = Site::new().await;
    let broker = site.deployment.serving().await;
    let active = broker.active();
    let captured = CaptureLayer::new();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let server = async {
        let (mut socket, token) = site.accept().await;
        socket.send(Message::text(token.clone())).await.unwrap();
        token
    }
    .with_subscriber(tracing::subscriber::NoSubscriber::default());
    let ((result, printed), token) = timeout(Duration::from_secs(12), async {
        tokio::join!(run(&active, EXCHANGE, site.input(), None), server)
    })
    .await
    .unwrap();
    assert!(!printed.contains(&token));
    assert!(!format!("{:?}", captured.records()).contains(&token));
    assert_eq!(result.result.outcome, Denied);
    assert!(printed.contains("LoginEchoed"));
}

#[tokio::test]
async fn the_audit_record_has_the_opening_time_bytes_and_end_without_contents() {
    let site = Site::new().await;
    let captured = CaptureLayer::workspace();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    site.exchange(None, None).await;
    let audit = |name| captured.events_where("dekopon_http_host::audit", &[("audit.event", name)]);
    let opens = audit("accounting.http.request");
    assert_eq!(opens.len(), 1);
    assert_eq!(opens[0].field("http.response.status_code"), Some("101"));
    let records = audit("accounting.http.websocket");
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert!(record.field("websocket.open_ms").is_some());
    assert_eq!(record.field("websocket.sent_bytes"), Some("5"));
    assert_eq!(record.field("websocket.received_bytes"), Some("5"));
    assert_eq!(record.field("websocket.close_code"), Some("4001"));
    assert_eq!(record.field("outcome"), Some("peer-closed"));
    for content in ["hello", "HELLO", "done"] {
        assert!(!format!("{records:?}").contains(content));
    }
}

enum Interrupt {
    Cancel,
    Shutdown,
}

async fn interrupt(kind: Interrupt) {
    let site = Site::new().await;
    let broker = site.deployment.serving().await;
    let active = broker.active();
    let (cancel, rx) = tokio::sync::watch::channel(false);
    let allowance = CallAllowance::new(Duration::ZERO);
    let assets = AssetInputs {
        cancel: Some(rx),
        call: allowance.begin(),
        ..Default::default()
    };
    let call = run_with_assets(
        &active,
        login_request(EXCHANGE, site.input(), None),
        chat_claim(),
        assets,
        None,
    );
    tokio::pin!(call);
    let mut peer = tokio::select! {
        (result, _) = &mut call => panic!("call ended before cancellation: {:?}", result.result.error),
        peer = async {
            let (mut peer, _) = site.accept().await;
            assert_eq!(peer.next().await.unwrap().unwrap(), Message::text("hello"));
            peer
        } => peer,
    };
    match kind {
        Interrupt::Cancel => cancel.send(true).unwrap(),
        Interrupt::Shutdown => allowance.start(),
    }
    timeout(Duration::from_secs(1), async {
        let ((result, _), message) = tokio::join!(call, peer.next());
        assert_ne!(result.result.outcome, Succeeded);
        assert!(matches!(
            message,
            None | Some(Err(_) | Ok(Message::Close(_)))
        ));
    })
    .await
    .expect("both sides close");
}

#[tokio::test]
async fn cancel_closes_both_sides_within_a_second() {
    interrupt(Interrupt::Cancel).await;
}

#[tokio::test]
async fn broker_shutdown_closes_both_sides_within_a_second() {
    interrupt(Interrupt::Shutdown).await;
}
