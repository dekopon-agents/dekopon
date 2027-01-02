use super::*;

async fn socket_removed(broker: &ManagedBroker) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while broker.socket().exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("admission close removes the socket pathname");
}

#[tokio::test]
async fn a_changed_lock_keeps_serving_new_calls_until_no_call_is_open() {
    use tracing_subscriber::prelude::*;

    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let held = connect(&broker).await;
    answered(connect(&broker).await).await;

    broker.publish_lock('2');
    logged(&capture, "broker.provider.lock.changed").await;
    let waiting = std::time::Duration::from_millis(200);
    tokio::time::sleep(waiting).await;
    answered(connect(&broker).await).await;
    assert!(!task.is_finished(), "the held call keeps the broker up");

    answered(held).await;
    stopped_within(task)
        .await
        .expect("an idle broker stops successfully after a lock change");
    assert!(!broker.socket().exists());
    let stop = logged(&capture, "broker.provider.lock.stop").await;
    assert_eq!(stop.field("idle"), Some("true"));
    let waited: u128 = stop.field("waited_ms").unwrap().parse().unwrap();
    assert!(waited >= waiting.as_millis(), "waited {waited} ms");
}

#[tokio::test]
async fn a_changed_lock_stops_a_broker_that_is_never_idle_at_the_shutdown_grace() {
    use tracing_subscriber::prelude::*;

    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let broker = ManagedBroker::new();
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["serverLimits"] = json!({"shutdownGraceMs": 1100, "ioTimeoutMs": 500});
    document["hostLimits"] = json!({"maxTimeoutMs": 100});
    for capabilities in document["capabilities"]
        .as_object_mut()
        .unwrap()
        .values_mut()
    {
        capabilities["constraints"]["timeoutMs"] = json!(100);
    }
    write_config(&broker.config(), &document);
    broker.publish_lock('1');
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let mut open = connect(&broker).await;

    broker.publish_lock('2');
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while let Ok(next) = tokio::net::UnixStream::connect(broker.socket()).await {
            answered(std::mem::replace(&mut open, next)).await;
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the broker stops admitting calls at the bound");
    let stop = logged(&capture, "broker.provider.lock.stop").await;
    assert_eq!(stop.field("idle"), Some("false"));
    let waited: u64 = stop.field("waited_ms").unwrap().parse().unwrap();
    assert!(waited >= 1100, "waited {waited} ms");

    answered(open).await;
    stopped_within(task)
        .await
        .expect("the call open at the bound still finishes");
}

#[tokio::test]
async fn a_stop_signal_closes_admission_at_once_and_a_connected_call_still_finishes() {
    use tracing_subscriber::prelude::*;

    for lock_changed_first in [false, true] {
        let capture = dekopon_test_support::CaptureLayer::new();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let broker = ManagedBroker::new();
        broker.publish_lock('1');
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let task = broker.serve(async {
            drop(stopped.await);
        });
        broker.ready(&task).await;
        let connected = connect(&broker).await;
        if lock_changed_first {
            broker.publish_lock('2');
            logged(&capture, "broker.provider.lock.changed").await;
            answered(connect(&broker).await).await;
        }

        stop.send(()).expect("broker still serving");
        socket_removed(&broker).await;
        assert!(
            !task.is_finished(),
            "the connected call holds the drain open"
        );
        answered(connected).await;
        stopped_within(task).await.expect("signal shutdown");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_distinct_lock_change_drains_once_an_identical_rewrite_never_and_a_lost_lock_fails_closed()
 {
    let broker = ManagedBroker::new();
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["storage"] =
        serde_json::to_value(dekopon_storage_host::StorageLimits::default()).unwrap();
    document["storage"]["rootPath"] = json!("storage");
    write_config(&broker.config(), &document);
    let directory = broker.directory.path().canonicalize().unwrap();
    let storage = directory.join("storage");
    drop(dekopon_storage_host::StorageHost::open(&storage, Default::default()).unwrap());
    let pool = storage.join("workspace/pools/example/channel/shared/local/local/channel");
    fs::create_dir_all(pool.join("tree")).unwrap();
    fs::write(pool.join("tree/file"), b"stored").unwrap();
    let counts = pool.join("stage/counts");
    broker.publish_lock('1');
    for next in ['2', '3'] {
        let task = broker.serve(std::future::pending());
        broker.ready(&task).await;
        assert!(!counts.exists());
        broker.publish_lock(next);
        stopped_within(task)
            .await
            .expect("each distinct change gives one clean drain and exit");
        assert!(counts.is_file());
        assert!(!broker.socket().exists());
    }

    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = broker.serve(async {
        drop(stopped.await);
    });
    broker.ready(&task).await;
    broker.publish_lock('3');
    tokio::time::sleep(LOCK_POLL * 10).await;
    assert!(
        !task.is_finished(),
        "identical bytes never restart the broker"
    );
    assert!(broker.socket().exists());
    stop.send(()).expect("broker still serving");
    stopped_within(task).await.expect("signal shutdown");

    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let connected = connect(&broker).await;
    fs::remove_file(broker.lock()).expect("remove lock");
    socket_removed(&broker).await;
    answered(connected).await;
    assert!(matches!(
        stopped_within(task).await,
        Err(crate::BrokerdError::ProviderLockUnsettled)
    ));
    assert!(!counts.exists());
}
