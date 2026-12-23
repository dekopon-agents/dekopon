use super::*;

#[tokio::test]
async fn routes_are_not_blamed_for_a_transport_list_that_failed_itself() {
    let directory = temporary();

    let mut empty = document(directory.path());
    empty["transports"] = json!([]);
    let error = load(directory.path(), &empty)
        .await
        .expect_err("a gateway with no transport cannot start");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::NoTransports
    )));
    assert!(
        !reports(&error, |problem| matches!(
            problem,
            ConfigProblem::UnknownRouteTransport { .. }
        )),
        "the route did not make the list empty: {error}"
    );

    let mut unnamed = document(directory.path());
    unnamed["transports"][0]["name"] = json!("   ");
    let error = load(directory.path(), &unnamed)
        .await
        .expect_err("a transport with no name cannot be routed to");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::UnnamedTransport
    )));
    assert!(
        !reports(&error, |problem| matches!(
            problem,
            ConfigProblem::UnknownRouteTransport { .. }
        )),
        "the route named the transport the operator meant to name: {error}"
    );

    let mut duplicate = document(directory.path());
    duplicate["transports"] = json!([
        { "name": "dev", "kind": "local", "socketPath": directory.path().join("dev.sock") },
        { "name": "dev", "kind": "local", "socketPath": directory.path().join("other.sock") }
    ]);
    duplicate["routes"]
        .as_array_mut()
        .expect("routes array")
        .push(json!({
            "transport": "typo",
            "conversation": {"kind": ["channel"]},
            "agent": "reviewer"
        }));
    let error = load(directory.path(), &duplicate)
        .await
        .expect_err("a duplicate transport name and an unknown one are two problems");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::DuplicateTransport { .. }
    )));
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::UnknownRouteTransport { .. }
    )));
}

#[tokio::test]
async fn every_missing_transport_credential_is_named_before_anything_connects() {
    const SLACK_APP_TOKEN: &str = "DEKOPON_GATEWAYD_TEST_MISSING_SLACK_APP_4F1B02";
    const SLACK_BOT_TOKEN: &str = "DEKOPON_GATEWAYD_TEST_MISSING_SLACK_BOT_4F1B02";
    const TELEGRAM_TOKEN: &str = "DEKOPON_GATEWAYD_TEST_MISSING_TELEGRAM_BOT_4F1B02";
    for variable in [SLACK_APP_TOKEN, SLACK_BOT_TOKEN, TELEGRAM_TOKEN] {
        assert!(
            std::env::var_os(variable).is_none(),
            "fixture must stay unset"
        );
    }

    let directory = temporary();
    let slack = std::net::TcpListener::bind("127.0.0.1:0").expect("loopback Slack stand-in");
    let telegram = std::net::TcpListener::bind("127.0.0.1:0").expect("loopback Telegram stand-in");
    for listener in [&slack, &telegram] {
        listener
            .set_nonblocking(true)
            .expect("the listener is polled, never waited on");
    }

    fs::write(
        directory.path().join("dekopon.yaml"),
        catalog_text(true, Some("reasoning")),
    )
    .expect("catalog fixture writes");

    let mut document = document(directory.path());
    document["transports"] = json!([
        {
            "name": "support-slack",
            "kind": "slackSocketMode",
            "appTokenEnv": SLACK_APP_TOKEN,
            "botTokenEnv": SLACK_BOT_TOKEN,
            "endpoint": format!("http://{}", slack.local_addr().expect("bound address"))
        },
        {
            "name": "community-telegram",
            "kind": "telegramLongPoll",
            "botTokenEnv": TELEGRAM_TOKEN,
            "endpoint": format!("http://{}", telegram.local_addr().expect("bound address"))
        }
    ]);
    document["routes"][0]["transport"] = json!("support-slack");
    let path = write_config(directory.path(), &document);

    let error = crate::run(&path, std::future::pending(), 32)
        .await
        .expect_err("two unset chat credentials are a startup refusal");
    let crate::GatewaydError::Startup { problems } = &error else {
        panic!("one refusal naming both transports, not the first one: {error:?}");
    };
    assert_eq!(problems.len(), 2, "{problems:?}");
    let rendered = error.to_string();
    for variable in [SLACK_APP_TOKEN, TELEGRAM_TOKEN] {
        assert!(
            rendered.contains(variable),
            "the refusal names the variable and never its value: {rendered}"
        );
    }
    assert!(
        rendered.contains("support-slack") && rendered.contains("community-telegram"),
        "the refusal names both transports: {rendered}"
    );

    for listener in [&slack, &telegram] {
        assert!(
            matches!(
                listener.accept(),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
            ),
            "a transport whose credential is unusable must never authenticate"
        );
    }
}

async fn bootable_with(
    directory: &Path,
    transports: Value,
) -> (PathBuf, mpsc::UnboundedReceiver<RequestEnvelope>) {
    fs::write(
        directory.join("dekopon.yaml"),
        catalog_text(true, Some("reasoning")),
    )
    .expect("write catalog");
    let mut responses = listings(2, &["cli-probe.upper"]);
    responses[1] = ResponseEnvelope {
        api_version: dekopon_broker_protocol::ProtocolVersion::V1Alpha2,
        response: dekopon_broker_protocol::BrokerResponse::Generation(broker_generation(
            dekopon_broker_protocol::GenerationOutcome::Active,
        )),
    };
    let (broker, observed) = stub_broker(directory, responses).await;
    let mut document = document(directory);
    document["broker"]["serverUid"] = json!(broker.server_uid);
    document["routes"][0]["transport"] = transports[0]["name"].clone();
    document["transports"] = transports;
    (write_config(directory, &document), observed)
}

#[tokio::test]
async fn a_permanent_failure_of_the_only_transport_stops_the_gateway_and_preserves_its_cause() {
    let directory = temporary();
    let refused = directory.path().join("only.sock");
    fs::write(&refused, "not a socket").expect("write protected non-socket fixture");
    let (path, mut observed) = bootable_with(
        directory.path(),
        json!([{ "name": "only", "kind": "local", "socketPath": refused }]),
    )
    .await;
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        crate::run(&path, std::future::pending(), 32),
    )
    .await
    .expect("startup is bounded")
    .expect_err("a non-socket path refuses transport startup");
    let crate::GatewaydError::TransportConnect { problems } = &error else {
        panic!("expected a terminal transport refusal: {error:?}");
    };
    let [problem] = problems.as_slice() else {
        panic!("expected one refusal: {problems:?}");
    };
    assert!(
        matches!(&problem.source, TransportError::InsecureSocket { path }
            if path == &refused.display().to_string())
    );
    let rendered = error.to_string();
    assert!(rendered.contains("chat transport only failed"));
    assert!(
        rendered.contains(&problem.source.to_string()),
        "cause is rendered: {rendered}"
    );
    assert_eq!(
        fs::read_to_string(&refused).expect("fixture survives"),
        "not a socket"
    );
    assert!(matches!(
        observed.try_recv(),
        Ok(RequestEnvelope {
            request: BrokerRequest::Capabilities { .. },
            ..
        })
    ));
    assert!(matches!(
        observed.try_recv(),
        Ok(RequestEnvelope {
            request: BrokerRequest::ObserveGeneration,
            ..
        })
    ));
    assert!(
        observed.try_recv().is_err(),
        "startup sends no retired report"
    );
}

#[tokio::test]
async fn a_transport_refused_at_boot_leaves_the_gateway_running_for_the_other() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let refused = directory.path().join("refused.sock");
    fs::write(&refused, "not a socket").expect("write protected non-socket fixture");
    let healthy = directory.path().join("healthy.sock");
    let (path, _observed) = bootable_with(
        directory.path(),
        json!([
            { "name": "healthy", "kind": "local", "socketPath": healthy },
            { "name": "refused", "kind": "local", "socketPath": refused }
        ]),
    )
    .await;
    let settled = async {
        while capture
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("event", "gateway_transport_down"),
                    ("transport", "refused"),
                ],
            )
            .is_empty()
            || tokio::net::UnixStream::connect(&healthy).await.is_err()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), crate::run(&path, settled, 32))
        .await
        .expect("the healthy transport listens and the refused one is reported")
        .expect("the gateway ends only when it is asked to");
}

#[tokio::test]
async fn aggregate_telegram_connect_failures_never_render_bot_tokens() {
    use std::error::Error as _;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let tokens = [
        "synthetic-telegram-token-first",
        "synthetic-telegram-token-second",
    ];
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback peer");
    let endpoint = format!("http://{}", listener.local_addr().expect("bound address"));
    let peer = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(5), async {
            for token in tokens {
                let (mut stream, _) = listener.accept().await.expect("accept getMe");
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    assert!(request.len() < 8192, "bounded request headers");
                    request.push(stream.read_u8().await.expect("read request byte"));
                }
                assert!(
                    String::from_utf8(request)
                        .expect("ASCII headers")
                        .starts_with(&format!("GET /bot{token}/getMe "))
                );
                if token == tokens[1] {
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{",
                        )
                        .await
                        .expect("send truncated body");
                }
            }
        })
        .await
        .expect("peer lifetime is bounded");
    });
    let mut problems = Vec::new();
    for (name, token) in ["first-telegram", "second-telegram"]
        .into_iter()
        .zip(tokens)
    {
        let mut transport = crate::transport::telegram::TelegramTransport::new(
            name.to_owned(),
            endpoint.clone(),
            token.to_owned(),
            LivenessSettings::default(),
        )
        .expect("build token-owning transport");
        let source = tokio::time::timeout(Duration::from_secs(5), transport.connect())
            .await
            .expect("connect is bounded")
            .expect_err("broken peer refuses startup");
        let TransportError::Request(cause) = &source else {
            panic!("expected typed request failure");
        };
        let request = cause
            .downcast_ref::<reqwest::Error>()
            .expect("reqwest cause preserved");
        assert!(request.is_request() || request.is_body() || request.is_decode());
        assert!(request.url().is_none(), "credential-bearing URL is removed");
        assert!(
            request.source().is_some(),
            "underlying failure remains inspectable"
        );
        problems.push(crate::TransportConnectProblem {
            transport: name.to_owned(),
            source,
        });
    }
    peer.await.expect("peer completed");
    let error = crate::GatewaydError::TransportConnect { problems };
    for rendered in [
        error.to_string(),
        format!("{error:?}"),
        dekopon_core::error_chain(&error).to_string(),
    ] {
        for token in tokens {
            assert!(
                !rendered.contains(token),
                "bot token must never be rendered"
            );
        }
        for name in ["first-telegram", "second-telegram"] {
            assert!(
                rendered.contains(name),
                "both failing transports remain named"
            );
        }
    }
    let display = error.to_string();
    assert_eq!(display.matches("chat service request failed").count(), 2);
    assert!(
        display.contains("error sending request"),
        "send cause remains useful"
    );
    assert!(
        display.contains("error decoding response body"),
        "body cause remains useful"
    );
}
