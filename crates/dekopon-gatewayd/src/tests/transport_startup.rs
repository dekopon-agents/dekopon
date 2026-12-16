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

#[tokio::test]
async fn a_permanent_transport_failure_stops_the_gateway_and_preserves_its_cause() {
    let directory = temporary();
    fs::write(
        directory.path().join("dekopon.yaml"),
        catalog_text(true, Some("reasoning")),
    )
    .expect("write catalog");
    let mut responses = listings(2, &["cli-probe.upper"]);
    responses[1] = ResponseEnvelope {
        api_version: dekopon_broker_protocol::ProtocolVersion::V1Alpha2,
        response: dekopon_broker_protocol::BrokerResponse::Generation {
            digest: "b".repeat(64),
            outcome: dekopon_broker_protocol::GenerationOutcome::Active,
        },
    };
    let (broker, mut observed) = stub_broker(directory.path(), responses).await;
    let mut document = document(directory.path());
    document["broker"]["serverUid"] = json!(broker.server_uid);
    let paths = [
        directory.path().join("first.sock"),
        directory.path().join("second.sock"),
    ];
    for path in &paths {
        fs::write(path, "not a socket").expect("write protected non-socket fixture");
    }
    document["transports"] = json!([
        { "name": "first", "kind": "local", "socketPath": paths[0] },
        { "name": "second", "kind": "local", "socketPath": paths[1] }
    ]);
    document["routes"][0]["transport"] = json!("first");
    let path = write_config(directory.path(), &document);
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        crate::run(&path, std::future::pending(), 32),
    )
    .await
    .expect("startup is bounded")
    .expect_err("both non-socket paths refuse transport startup");
    let crate::GatewaydError::TransportConnect { problems } = &error else {
        panic!("expected a terminal transport refusal: {error:?}");
    };
    assert_eq!(problems.len(), 1);
    let rendered = error.to_string();
    for problem in problems {
        let name = problem.transport.as_str();
        let path = &paths[usize::from(name == "second")];
        assert!(
            matches!(&problem.source, TransportError::InsecureSocket { path: refused }
            if refused == &path.display().to_string())
        );
        assert!(rendered.contains(&format!("chat transport {name} failed")));
        assert!(
            rendered.contains(&problem.source.to_string()),
            "cause is rendered: {rendered}"
        );
        assert_eq!(
            fs::read_to_string(path).expect("fixture survives"),
            "not a socket"
        );
    }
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

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn telegram_call_failures_never_render_bot_tokens() {
    use std::error::Error as _;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    const TOKEN: &str = "synthetic-telegram-token-every-call";
    const FILE_PATH: &str = "documents/report.pdf";

    let described = format!(r#"{{"ok":true,"result":{{"file_path":"{FILE_PATH}"}}}}"#);
    let answered = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{described}",
        described.len()
    );
    let truncated = "HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{";
    let script: Vec<(String, Option<String>)> = vec![
        (format!("GET /bot{TOKEN}/getUpdates?"), None),
        (format!("GET /bot{TOKEN}/getFile?"), None),
        (format!("GET /bot{TOKEN}/getFile?"), Some(answered.clone())),
        (format!("GET /file/bot{TOKEN}/{FILE_PATH} "), None),
        (format!("GET /bot{TOKEN}/getFile?"), Some(answered)),
        (
            format!("GET /file/bot{TOKEN}/{FILE_PATH} "),
            Some(truncated.to_owned()),
        ),
        (format!("POST /bot{TOKEN}/sendChatAction "), None),
        (
            format!("POST /bot{TOKEN}/sendChatAction "),
            Some(truncated.to_owned()),
        ),
        (format!("POST /bot{TOKEN}/sendMessage "), None),
        (format!("POST /bot{TOKEN}/sendPhoto "), None),
    ];

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback peer");
    let endpoint = format!("http://{}", listener.local_addr().expect("bound address"));
    let peer = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(10), async {
            for (expected, answer) in script {
                let (mut stream, _) = listener.accept().await.expect("accept Bot API call");
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    assert!(request.len() < 8192, "bounded request headers");
                    request.push(stream.read_u8().await.expect("read request byte"));
                }
                let request = String::from_utf8(request).expect("ASCII headers");
                assert!(
                    request.starts_with(&expected),
                    "the credential is on the wire: expected {expected:?}"
                );
                if let Some(answer) = answer {
                    stream
                        .write_all(answer.as_bytes())
                        .await
                        .expect("send scripted answer");
                }
            }
        })
        .await
        .expect("peer lifetime is bounded");
    });

    let mut transport = crate::transport::telegram::TelegramTransport::new(
        "token-bearing-telegram".to_owned(),
        endpoint,
        TOKEN.to_owned(),
        liveness_settings(LivenessMode::Native),
    )
    .expect("build token-owning transport");
    let fetcher = transport
        .asset_fetcher()
        .expect("Telegram fetches its own attachments");
    let driver = transport.driver();
    let typing = driver.typing().expect("Telegram leases a typing indicator");
    let asset = AssetSourceRef::Telegram {
        file_id: "synthetic-file-id".to_owned(),
    };
    let showing = LivenessTarget::Telegram {
        chat_id: 4242,
        message_thread_id: None,
        message_id: 77,
    };
    let answering = ReplyTarget::Telegram {
        chat_id: 4242,
        reply_to: None,
        message_thread_id: None,
    };

    let failures = tokio::time::timeout(Duration::from_secs(10), async {
        vec![
            (
                "poll",
                transport.poll_once().await.expect_err("broken peer"),
            ),
            (
                "fetch: getFile",
                fetcher.fetch(&asset, 1024).await.expect_err("broken peer"),
            ),
            (
                "fetch: download",
                fetcher.fetch(&asset, 1024).await.expect_err("broken peer"),
            ),
            (
                "fetch: download body",
                fetcher.fetch(&asset, 1024).await.expect_err("broken peer"),
            ),
            (
                "typing",
                typing.renew(&showing).await.expect_err("broken peer"),
            ),
            (
                "typing: response body",
                typing.renew(&showing).await.expect_err("broken peer"),
            ),
            (
                "send_text",
                driver
                    .reply(&answering, OutboundReply::text("an answer"))
                    .await
                    .expect_err("broken peer"),
            ),
            (
                "send_photo",
                driver
                    .reply(
                        &answering,
                        OutboundReply::with_images("a caption", generated_images(1)),
                    )
                    .await
                    .expect_err("broken peer"),
            ),
        ]
    })
    .await
    .expect("every call fails promptly");
    peer.await.expect("peer completed");

    for (call, error) in &failures {
        let TransportError::Request(cause) = error else {
            panic!("{call}: expected a typed request failure, got {error:?}");
        };
        let request = cause
            .downcast_ref::<reqwest::Error>()
            .expect("reqwest cause preserved");
        assert!(
            request.is_request() || request.is_body() || request.is_decode(),
            "{call}: a send or a read of the answer failed"
        );
        assert!(
            request.url().is_none(),
            "{call}: credential-bearing URL is removed"
        );
        assert!(
            request.source().is_some(),
            "{call}: underlying failure remains inspectable"
        );
        for rendered in [
            error.to_string(),
            format!("{error:?}"),
            dekopon_core::error_chain(error),
        ] {
            assert!(
                !rendered.contains(TOKEN),
                "{call}: bot token must never be rendered: {rendered}"
            );
        }
        assert_eq!(error.category(), "request");
    }
}
