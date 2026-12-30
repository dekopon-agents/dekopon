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
            ConfigProblem::Folder(crate::FolderProblem::UnknownConnection { .. })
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
            ConfigProblem::Folder(crate::FolderProblem::UnknownConnection { .. })
        )),
        "the route named the transport the operator meant to name: {error}"
    );

    let mut duplicate = document(directory.path());
    duplicate["transports"] = json!([
        { "name": "dev", "kind": "fauxlack", "server": "acme", "bot": "udekopon" },
        { "name": "dev", "kind": "fauxlack", "server": "acme", "bot": "upeer" }
    ]);
    duplicate["routes"]["/fauxlack/typo/channel"] = json!({"agent":"reviewer"});
    let error = load(directory.path(), &duplicate)
        .await
        .expect_err("a duplicate transport name and an unknown one are two problems");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::DuplicateTransport { .. }
    )));
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::Folder(crate::FolderProblem::UnknownConnection { .. })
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

    let directory = catalog_root();
    let slack = std::net::TcpListener::bind("127.0.0.1:0").expect("loopback Slack stand-in");
    let telegram = std::net::TcpListener::bind("127.0.0.1:0").expect("loopback Telegram stand-in");
    for listener in [&slack, &telegram] {
        listener
            .set_nonblocking(true)
            .expect("the listener is polled, never waited on");
    }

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
    document["routes"] = json!({"/slack/support-slack/dm": document["routes"]["/fauxlack/dev/dm"]});
    let path = write_config(directory.path(), &document);

    let error = crate::run(&path, futures_util::stream::pending(), Duration::ZERO, 32)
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
    write_source(
        directory.join("dekopon.yaml"),
        catalog_text(true, Some("reasoning")),
    );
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
    let name = transports[0]["name"].as_str().unwrap();
    let service = if transports[0]["kind"] == "fauxlack" {
        "fauxlack"
    } else {
        "slack"
    };
    document["routes"] =
        json!({(format!("/{service}/{name}/dm")): document["routes"]["/fauxlack/dev/dm"]});
    document["transports"] = transports;
    (write_config(directory, &document), observed)
}

fn refusing_slack(name: &str) -> (HttpMock, Value) {
    let http = spawn_http_mock(|_, _| json!({"ok": false, "error": "invalid_auth"}));
    let transport = json!({
        "name": name, "kind": "slackSocketMode", "endpoint": http.base,
        "appTokenEnv": "PATH", "botTokenEnv": "PATH"
    });
    (http, transport)
}

#[tokio::test]
async fn a_permanent_failure_of_the_only_transport_stops_the_gateway_and_preserves_its_cause() {
    let directory = temporary();
    let (http, only) = refusing_slack("only");
    let (path, mut observed) = bootable_with(directory.path(), json!([only])).await;
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        crate::run(&path, futures_util::stream::pending(), Duration::ZERO, 32),
    )
    .await
    .expect("startup is bounded")
    .expect_err("a refused login refuses transport startup");
    let crate::GatewaydError::TransportConnect { problems } = &error else {
        panic!("expected a terminal transport refusal: {error:?}");
    };
    let [problem] = problems.as_slice() else {
        panic!("expected one refusal: {problems:?}");
    };
    assert!(matches!(&problem.source, TransportError::Service { code } if code == "invalid_auth"));
    let rendered = error.to_string();
    assert!(rendered.contains("chat transport only failed"));
    assert!(
        rendered.contains(&problem.source.to_string()),
        "cause is rendered: {rendered}"
    );
    assert_eq!(http.calls().len(), 1, "a refused login is not retried");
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
    let (_http, refused) = refusing_slack("refused");
    let (path, _observed) = bootable_with(
        directory.path(),
        json!([
            { "name": "healthy", "kind": "fauxlack", "server": "acme", "bot": "udekopon" },
            refused
        ]),
    )
    .await;
    let unseen = |event, transport| {
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("message", event), ("transport", transport)],
            )
            .is_empty()
    };
    let settled = async {
        while unseen("gateway.transport.down", "refused")
            || unseen("gateway.transport.connected", "healthy")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        crate::run(
            &path,
            futures_util::stream::once(settled),
            Duration::ZERO,
            32,
        ),
    )
    .await
    .expect("the healthy transport connects and the refused one is reported")
    .expect("the gateway ends only when it is asked to");
}
