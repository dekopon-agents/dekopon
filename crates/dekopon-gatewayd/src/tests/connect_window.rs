use dekopon_broker_protocol::ClientError;

use super::*;

async fn broker_with(directory: &Path, bounds: Value) -> ResolvedBroker {
    let mut document = document(directory);
    document["broker"]["serverUid"] = json!(crate::current_uid());
    for (key, value) in bounds.as_object().expect("bounds are an object") {
        document["broker"][key] = value.clone();
    }
    resolved(directory, &document).await.broker
}

async fn wait_for_an_absent_broker(bounds: Value) -> Duration {
    let directory = temporary();
    let client = broker_with(directory.path(), bounds)
        .await
        .leg_client()
        .expect("client bounds are valid");
    let started = tokio::time::Instant::now();
    let error = client
        .capabilities()
        .await
        .expect_err("no broker ever appears");
    assert!(
        matches!(&error, ClientError::SocketMetadata { source }
            if source.kind() == std::io::ErrorKind::NotFound),
        "{error:?}"
    );
    started.elapsed()
}

#[tokio::test(start_paused = true)]
async fn an_absent_broker_is_given_up_at_the_connect_window_not_the_io_timeout() {
    let waited =
        wait_for_an_absent_broker(json!({"ioTimeoutMs": 60_000, "connectWindowMs": 200})).await;
    assert!(
        (Duration::from_millis(200)..Duration::from_secs(1)).contains(&waited),
        "{waited:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_unset_connect_window_is_thirty_seconds_whatever_the_io_timeout() {
    for bounds in [
        json!({}),
        json!({"ioTimeoutMs": 1000}),
        json!({"ioTimeoutMs": 1_740_000}),
    ] {
        let waited = wait_for_an_absent_broker(bounds.clone()).await;
        assert!(
            (Duration::from_secs(30)..Duration::from_secs(31)).contains(&waited),
            "{bounds}: {waited:?}"
        );
    }
}

#[tokio::test]
async fn a_reached_broker_may_answer_after_the_connect_window() {
    let directory = temporary();
    let broker = broker_with(
        directory.path(),
        json!({"ioTimeoutMs": 60_000, "connectWindowMs": 200}),
    )
    .await;
    let listener = UnixListener::bind(&broker.socket_path).expect("bind broker fixture");
    fs::set_permissions(&broker.socket_path, fs::Permissions::from_mode(0o600))
        .expect("secure broker fixture");
    let answer = async {
        let (stream, _) = listener.accept().await.expect("the client connects");
        let mut stream = DescriptorStream::new(stream);
        stream
            .read_frame::<RequestEnvelope>(broker.frame)
            .await
            .expect("the client asks");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let [listing] = listings(1, &["cli-probe.upper"])
            .try_into()
            .expect("one listing");
        stream
            .write_frame(&listing, &[], broker.frame)
            .await
            .expect("the client still waits");
    };
    let client = broker.leg_client().expect("client bounds are valid");
    let (listed, ()) = tokio::join!(client.capabilities(), answer);
    assert_eq!(listed.expect("the late answer is used").len(), 1);
}

#[tokio::test]
async fn check_refuses_a_zero_connect_window_by_name_beside_a_zero_io_timeout() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["broker"]["ioTimeoutMs"] = json!(0);
    document["broker"]["connectWindowMs"] = json!(0);

    let report = crate::check(&write_config(directory.path(), &document), None, None).await;

    let rendered: String = report
        .problems
        .iter()
        .map(|problem| dekopon_core::error_chain(problem))
        .collect();
    assert!(
        rendered.contains("broker.connectWindowMs must be greater than zero"),
        "{rendered}"
    );
    assert!(
        rendered.contains("broker frame bounds are invalid"),
        "{rendered}"
    );
}
