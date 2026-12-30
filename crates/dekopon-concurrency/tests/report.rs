#![cfg(test)]

use std::{future::ready, pin::pin, time::Duration};

use dekopon_concurrency::{FileLock, Pool, offload, report, wait};
use dekopon_test_support::{CaptureLayer, Record};
use tokio::time::timeout;
use tracing_subscriber::prelude::*;

async fn free_takes() -> [u32; 3] {
    let file = tempfile::tempfile().expect("file");
    let lock = FileLock::new("test.free", Duration::ZERO, FileLock::HOLD_THRESHOLD);
    let pool_line = line!() + 1;
    offload(|| ()).await.expect("idle pool");
    let lock_line = line!() + 1;
    drop(lock.acquire(file, None).await.expect("free lock"));
    let wait_line = line!() + 1;
    wait("test.free", ready(())).await;
    [pool_line, lock_line, wait_line]
}

#[expect(
    clippy::disallowed_methods,
    reason = "owner: test harness; bound: one paused runtime until the test returns"
)]
#[tokio::test(start_paused = true)]
async fn only_takes_after_report_appear_once_per_active_hour_at_the_callers_line() {
    let capture = CaptureLayer::new();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    Pool::install("test.free", 1);
    free_takes().await;
    assert!(capture.records().is_empty());
    drop(report());
    let lines = free_takes().await;
    assert!(capture.records().is_empty());
    let mut reporting = pin!(report());
    let mut run = async |seconds| {
        assert!(
            timeout(Duration::from_secs(seconds), &mut reporting)
                .await
                .is_err()
        );
    };
    run(3599).await;
    assert!(capture.records().is_empty());
    run(2).await;
    if tracing::level_filters::STATIC_MAX_LEVEL != tracing::level_filters::LevelFilter::TRACE {
        assert!(capture.records().is_empty());
        return;
    }
    assert_free_takes(&capture, lines);
    capture.clear();
    run(3600).await;
    assert!(capture.records().is_empty());
    free_takes().await;
    run(3600).await;
    assert_free_takes(&capture, lines);

    capture.clear();
    for name in
        "a b c d e f g h i j k l m n o p q r s t u v w x y z 0 1 2 3 4 5 6 7 8 9".split_whitespace()
    {
        wait(name, ready(())).await;
    }
    run(3600).await;
    assert!((1..=32).contains(&capture.events().len()));
    run(1).await;
    assert_eq!(capture.events().len(), 36);
}

fn assert_free_takes(capture: &CaptureLayer, lines: [u32; 3]) {
    let records = capture.records();
    assert_eq!(records.len(), 3);
    for (kind, line) in ["pool", "file_lock", "wait"].into_iter().zip(lines) {
        let row = records
            .iter()
            .find(|r| r.field("sync.kind") == Some(kind))
            .expect("site for each primitive");
        assert!(matches!(row, Record::Event { target, level: "TRACE", .. } if target == "sync"));
        let site = format!("{}:{line}", file!());
        for (key, value) in [
            ("message", "sync.site"),
            ("sync.name", "test.free"),
            ("sync.site", site.as_str()),
            ("sync.acquired", "1"),
            ("sync.contended", "0"),
            ("sync.refused", "0"),
            ("sync.wait_us", "0"),
            ("sync.wait_max_us", "0"),
        ] {
            assert_eq!(row.field(key), Some(value), "{key}");
        }
    }
}
