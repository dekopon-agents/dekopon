use std::{cell::Cell, sync::atomic::AtomicU64, task::Poll, time::Duration};

use super::*;
use crate::{ShutdownDeadline, refresh_scheduler, secrets::ScheduledCatalog};

mod integrate_tests;
mod login_expiry;

#[tokio::test]
async fn a_check_passes_only_a_login_its_next_use_could_mint() {
    let dir = tempfile::tempdir().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let private = |name: &str, contents: String| {
        let path = dir.path().join(name);
        fs::write(&path, contents).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        path
    };
    let spent = "spent-seed-private-sentinel";
    let digest = super::super::hex_sha256(spent.as_bytes());
    let sealed = private(
        "sealed.json",
        json!({"version":2,"state":"sealed","since":10,"cause":"reauthorization-required","adoptedSeedSha256":digest})
            .to_string(),
    );
    let live = dir.path().join("live.json");
    write_record(&live, 1);
    let malformed = private("malformed.json", "{}".to_owned());
    let absent = dir.path().join("absent.json");
    let spent = private("spent.seed", spent.to_owned());
    let fresh = private("fresh.seed", "fresh-seed-private-sentinel".to_owned());
    for (record, seed, reason) in [
        (&live, None, None),
        (&sealed, Some(&fresh), None),
        (&absent, Some(&fresh), None),
        (
            &sealed,
            Some(&spent),
            Some("source requires reauthorization"),
        ),
        (&sealed, None, Some("source requires reauthorization")),
        (&malformed, None, Some("source response is malformed")),
        (
            &absent,
            None,
            Some("neither the record nor a seed file exists"),
        ),
        (
            &absent,
            Some(&absent),
            Some("neither the record nor a seed file exists"),
        ),
    ] {
        let mut value = source_value(record, "https://login.example.test/token");
        if let Some(seed) = seed {
            value["seedPath"] = json!(seed);
        }
        let source = serde_json::from_value(value).unwrap();
        let checked = super::super::check_material(drn("one"), source, uid)
            .await
            .map_err(|error| error.to_string());
        assert_eq!(
            checked,
            reason.map_or(Ok(()), |reason| Err(format!(
                "{} recordPath {}: {reason}",
                drn("one"),
                record.display()
            )))
        );
    }
}

#[test]
fn boot_inspection_reports_each_sealed_drn_and_malformed_record_without_values() {
    let dir = tempfile::tempdir().unwrap();
    let capture = CaptureLayer::new();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let sentinel = "sensitive-invalid-record-sentinel";
    tracing::subscriber::with_default(subscriber, || {
        for name in ["one", "two"] {
            let path = dir.path().join(format!("{name}.json"));
            fs::write(
                &path,
                json!({"version":2,"state":"sealed","since":10,"cause":"reauthorization-required"})
                    .to_string(),
            )
            .unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
            super::super::oauth2::inspect_boot(
                &path,
                None,
                rustix::process::geteuid().as_raw(),
                &drn(name),
            );
        }
        let malformed = dir.path().join("malformed.json");
        fs::write(&malformed, format!("{{\"state\":{sentinel}}}")).unwrap();
        fs::set_permissions(&malformed, fs::Permissions::from_mode(0o600)).unwrap();
        super::super::oauth2::inspect_boot(
            &malformed,
            None,
            rustix::process::geteuid().as_raw(),
            &drn("malformed"),
        );
    });
    for name in ["one", "two"] {
        assert_eq!(
            capture
                .events_where(
                    "dekopon_brokerd::audit",
                    &[
                        ("audit.event", "broker.credential.sealed"),
                        ("credential", drn(name).as_str())
                    ]
                )
                .len(),
            1
        );
    }
    assert_eq!(
        capture
            .events_where(
                "dekopon_brokerd::secrets::oauth2",
                &[
                    ("message", "broker.credential.record.invalid"),
                    ("instruction", "delete the record and provide a new seed")
                ]
            )
            .len(),
        1
    );
    assert!(!capture.text().contains(sentinel));
}

#[tokio::test]
async fn scheduled_refresh_forces_at_hour_22_with_long_lived_access() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    write_record(&path, 100_000);
    let api = TokenApi::serving(|_| {
        (
            "200 OK",
            json!({"access_token":NEW_ACCESS,"refresh_token":NEW_REFRESH,"expires_in": 200_000})
                .to_string(),
        )
    });
    let now = Arc::new(AtomicU64::new(22 * 3600));
    let mut entry = resolver(&path, &api.endpoint, &["one"]);
    let mut source = source_value(&path, &api.endpoint);
    source["refresh"] = json!("scheduled");
    entry.entries.get_mut(&drn("one")).unwrap().source = serde_json::from_value(source).unwrap();
    let scheduled = ScheduledCatalog {
        resolver: Some(Arc::new(entry)),
    };
    let capture = CaptureLayer::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let result = scheduled
        .refresh(
            &drn("one"),
            Arc::new({
                let now = Arc::clone(&now);
                move || now.load(Ordering::SeqCst)
            }),
        )
        .with_subscriber(subscriber)
        .await;
    assert!(result.is_ok());
    assert_eq!(api.requests().len(), 1);
    let record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(record["expiresAt"], 22 * 3600 + 200_000);
    assert_eq!(
        capture
            .records()
            .iter()
            .filter(|record| matches!(
                record,
                Record::Span {
                    name: "broker.credential.refresh",
                    ..
                }
            ) && record.field("trigger") == Some("scheduled"))
            .count(),
        1
    );
}

#[test]
fn a_one_hour_token_is_not_due_again_on_the_next_tick() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    for (expires_at, due) in [(13_600, 11_800), (17_200, 13_600), (17_501, 13_751)] {
        fs::write(
            &path,
            json!({"version":2, "state":"live", "access":"old-access-private-sentinel", "refresh":OLD_REFRESH, "expiresAt":expires_at, "lastRefresh":10_000}).to_string(),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            super::super::oauth2::due_at(&path, rustix::process::geteuid().as_raw()).unwrap(),
            Some(due),
            "expiresAt {expires_at}"
        );
        assert!(due > 10_300 && due < expires_at);
    }
}

#[tokio::test]
async fn scheduled_and_authorized_use_share_the_record_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    write_record(&path, 22 * 3600 + 30);
    let api = TokenApi::serving(|_| {
        (
            "200 OK",
            json!({"access_token":NEW_ACCESS,"refresh_token":NEW_REFRESH,"expires_in":86400})
                .to_string(),
        )
    });
    let mut entry = resolver(&path, &api.endpoint, &["one"]);
    let mut source = source_value(&path, &api.endpoint);
    source["refresh"] = json!("scheduled");
    entry.entries.get_mut(&drn("one")).unwrap().source = serde_json::from_value(source).unwrap();
    let scheduled = ScheduledCatalog {
        resolver: Some(Arc::new(entry)),
    };
    let now: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(|| 22 * 3600);
    let key = drn("one");
    let due = scheduled.refresh(&key, Arc::clone(&now));
    let use_attempt = super::super::oauth2::resolve_with_clock(
        super::super::oauth2::RefreshInputs {
            credential: Some(drn("one")),
            path: path.clone(),
            seed_path: None,
            endpoint: api.endpoint.clone(),
            client_id: "public-client-id".to_owned(),
            timeout: Duration::from_secs(5),
            uid: rustix::process::geteuid().as_raw(),
            client: reqwest::Client::new(),
            clock: now,
            scheduled: false,
        },
        None,
    );
    let (scheduled_result, use_result) = tokio::join!(due, use_attempt);
    assert!(scheduled_result.is_ok());
    assert_eq!(use_result.unwrap(), NEW_ACCESS.as_bytes());
    assert_eq!(api.requests().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_record_that_becomes_unreadable_mid_run_is_reported_once_and_never_refreshed() {
    async fn tick(inspections: &AtomicU64, number: u64) {
        if number > 1 {
            tokio::time::advance(Duration::from_secs(5 * 60)).await;
        }
        tokio::time::timeout(Duration::from_secs(20), async {
            while inspections.load(Ordering::SeqCst) < number * 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first record inspected before the second clock read");
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let witness = dir.path().join("witness.json");
    write_record(&path, 100_000);
    write_record(&witness, 100_000);
    let api = TokenApi::serving(|_| ("500 Internal Server Error", "{}".to_owned()));
    let mut entry = resolver(&path, &api.endpoint, &["one", "two"]);
    for (name, record) in [("one", &path), ("two", &witness)] {
        let mut source = source_value(record, &api.endpoint);
        source["refresh"] = json!("scheduled");
        entry.entries.get_mut(&drn(name)).unwrap().source = serde_json::from_value(source).unwrap();
    }
    let scheduled = ScheduledCatalog {
        resolver: Some(Arc::new(entry)),
    };
    let inspections = Arc::new(AtomicU64::new(0));
    let capture = CaptureLayer::new();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(
        refresh_scheduler::serve_with_clock(
            async {
                stopped.await.expect("shutdown");
                Ok(())
            },
            move || scheduled.clone(),
            ShutdownDeadline::default(),
            Arc::new({
                let inspections = Arc::clone(&inspections);
                move || {
                    inspections.fetch_add(1, Ordering::SeqCst);
                    1
                }
            }),
        )
        .with_subscriber(tracing_subscriber::registry().with(capture.clone())),
    );
    tick(&inspections, 1).await;
    assert!(api.requests().is_empty());
    let sentinel = "sensitive-mid-run-record-sentinel";
    let malformed = format!("{{\"state\":{sentinel}}}");
    fs::write(&path, &malformed).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    for number in 2..=4 {
        tick(&inspections, number).await;
    }
    let invalid = || {
        capture.events_where(
            "dekopon_brokerd::refresh_scheduler",
            &[("message", "broker.credential.record.invalid")],
        )
    };
    assert_eq!(invalid().len(), 1);
    assert_eq!(invalid()[0].field("credential"), Some(drn("one").as_str()));
    assert_eq!(
        invalid()[0].field("instruction"),
        Some("delete the record and provide a new seed")
    );
    write_record(&path, 100_000);
    tick(&inspections, 5).await;
    fs::write(&path, malformed).unwrap();
    tick(&inspections, 6).await;
    stop.send(()).expect("stop receiver");
    task.await.unwrap().unwrap();
    assert_eq!(invalid().len(), 2);
    assert!(api.requests().is_empty());
    assert!(!capture.text().contains(sentinel));
    assert!(!capture.text().contains(path.to_str().unwrap()));
}

// Yields and never sleeps: an idle runtime moves the paused clock past the request's own timeout.
async fn refresh_saved(path: &Path, at: u64) {
    let bound = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let record: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        if record["lastRefresh"] == at {
            break;
        }
        assert!(std::time::Instant::now() < bound, "not saved: {record}");
        tokio::task::yield_now().await;
    }
}

fn scheduled_seed_entry(path: &Path, seed: &Path, api: &TokenApi) -> MapResolver {
    let mut entry = resolver(path, &api.endpoint, &["one"]);
    let mut source = source_value(path, &api.endpoint);
    source["refresh"] = json!("scheduled");
    source["seedPath"] = json!(seed);
    entry.entries.get_mut(&drn("one")).unwrap().source = serde_json::from_value(source).unwrap();
    entry
}

fn scheduled_seed(path: &Path, seed: &Path, api: &TokenApi) -> ScheduledCatalog {
    ScheduledCatalog {
        resolver: Some(Arc::new(scheduled_seed_entry(path, seed, api))),
    }
}

async fn drive_ticks(
    times: impl Iterator<Item = u64>,
    catalog: impl Fn(usize) -> ScheduledCatalog,
    mut after_tick: impl FnMut(usize),
) -> CaptureLayer {
    drive_ticks_async(times, catalog, async |index| after_tick(index)).await
}

async fn drive_ticks_async(
    times: impl Iterator<Item = u64>,
    catalog: impl Fn(usize) -> ScheduledCatalog,
    mut after_tick: impl AsyncFnMut(usize),
) -> CaptureLayer {
    let capture = CaptureLayer::new();
    let current = Cell::new(None);
    let ready = Cell::new(false);
    let now = Arc::new(AtomicU64::new(0));
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let scheduler = refresh_scheduler::serve_with_ticks(
        async {
            stopped.await.expect("stop");
            Ok(())
        },
        || catalog(current.get().expect("active tick")),
        ShutdownDeadline::default(),
        Arc::new({
            let now = Arc::clone(&now);
            move || now.load(Ordering::SeqCst)
        }),
        |_| {
            if ready.take() {
                Poll::Ready(())
            } else {
                current.set(None);
                Poll::Pending
            }
        },
    )
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()));
    tokio::pin!(scheduler);
    let bound = std::time::Instant::now() + Duration::from_secs(20);
    for (index, time) in times.enumerate() {
        current.set(Some(index));
        now.store(time, Ordering::SeqCst);
        ready.set(true);
        while current.get().is_some() {
            assert!(futures_util::poll!(&mut scheduler).is_pending());
            assert!(
                std::time::Instant::now() < bound,
                "waiting for tick {index}"
            );
            tokio::task::yield_now().await;
        }
        after_tick(index).await;
    }
    stop.send(()).expect("stop receiver");
    scheduler.await.unwrap();
    capture
}

async fn run_ticks(api: &TokenApi, ticks: &[(u64, &ScheduledCatalog, usize)], failures: &[&str]) {
    let capture = drive_ticks(
        ticks.iter().map(|tick| tick.0),
        |index| ticks[index].1.clone(),
        |index| {
            let (time, _, expected) = ticks[index];
            assert_eq!(api.requests().len(), expected, "after tick at {time}");
        },
    )
    .await;
    assert!(
        !capture
            .records()
            .iter()
            .any(|record| record.field("outcome") == Some("not-due"))
    );
    let errors = capture.events_where(
        "dekopon_brokerd::refresh_scheduler",
        &[("message", "broker.credential.scheduled.failed")],
    );
    assert_eq!(
        errors
            .iter()
            .map(|event| event.field("error.type").unwrap())
            .collect::<Vec<_>>(),
        failures
    );
}

fn busy_record(
    path: &Path,
    seed: &Path,
    api: &TokenApi,
) -> (ScheduledCatalog, dekopon_concurrency::FileLockGuard) {
    let mut entry = scheduled_seed_entry(path, seed, api);
    let SecretSource::OAuth2Refresh { timeout_ms, .. } =
        &mut entry.entries.get_mut(&drn("one")).unwrap().source
    else {
        panic!("expected OAuth refresh");
    };
    *timeout_ms = 100;
    let (file, _) = dekopon_core::private_file::open_lock_file(path).unwrap();
    let holder = dekopon_concurrency::FileLock::new("test.holder", Duration::ZERO, None)
        .try_acquire(file, None)
        .unwrap();
    (
        ScheduledCatalog {
            resolver: Some(Arc::new(entry)),
        },
        holder,
    )
}

#[tokio::test(start_paused = true)]
async fn scheduled_seed_retries_a_busy_record_without_traffic() {
    for sealed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("record.json");
        let seed = dir.path().join("seed");
        if sealed {
            let record = json!({
                "version": 2, "state": "sealed", "since": 1,
                "cause": "reauthorization-required",
                "adoptedSeedSha256": super::super::hex_sha256(b"seed-one"),
            });
            dekopon_core::private_file::replace_private_file(&path, record.to_string().as_bytes())
                .unwrap();
        }
        write_seed(&seed, "seed-two");
        let api = TokenApi::serving(|_| success());
        let (catalog, holder) = busy_record(&path, &seed, &api);
        let mut holder = Some(holder);
        let ticks = [(100, 0), (399, 0), (400, 1), (700, 1), (2199, 1), (2200, 2)];
        let capture = drive_ticks(
            ticks.iter().map(|tick| tick.0),
            |_| catalog.clone(),
            |index| {
                let (time, expected) = ticks[index];
                assert_eq!(api.requests().len(), expected, "at {time}, sealed={sealed}");
                drop(holder.take());
            },
        )
        .await;
        assert_io_cause(
            &capture,
            std::any::type_name::<dekopon_concurrency::Refused>(),
        );
        let requests = api.requests();
        assert!(content(&requests[0]).contains("refresh_token=seed-two"));
        assert!(content(&requests[1]).contains(NEW_REFRESH));
    }
}

#[tokio::test]
async fn scheduled_seed_rechecks_a_busy_record_after_another_caller_adopts_or_seals() {
    for (seal, outcome) in [(false, "not-due"), (true, "reauth-required")] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("record.json");
        let seed = dir.path().join("seed");
        write_seed(&seed, "seed-one");
        let api = TokenApi::serving(move |_| {
            if seal {
                (
                    "400 Bad Request",
                    json!({"error":"invalid_grant"}).to_string(),
                )
            } else {
                success()
            }
        });
        let (catalog, holder) = busy_record(&path, &seed, &api);
        let mut holder = Some(holder);
        let caller = seeded_resolver(&path, &seed, &api.endpoint);
        let start = super::super::oauth2::now_seconds();
        let capture = drive_ticks_async(
            [0, 299, 300, 600]
                .into_iter()
                .map(|elapsed| start + elapsed),
            |_| catalog.clone(),
            async |index| {
                if index == 0 {
                    assert!(api.requests().is_empty());
                    drop(holder.take());
                    let result = caller.resolve(&drn("one")).await;
                    if seal {
                        assert_eq!(result.unwrap_err().category, "reauthorization-required");
                    } else {
                        assert!(result.is_ok());
                    }
                }
                assert_eq!(api.requests().len(), 1);
            },
        )
        .await;
        assert_eq!(
            capture
                .records()
                .iter()
                .filter_map(|record| record.field("outcome"))
                .collect::<Vec<_>>(),
            ["failed", outcome]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn scheduled_seed_does_not_retry_a_lock_file_io_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let seed = dir.path().join("seed");
    write_seed(&seed, "seed-one");
    let lock = dekopon_core::private_file::lock_path(&path).unwrap();
    fs::create_dir(&lock).unwrap();
    let api = TokenApi::serving(|_| success());
    let catalog = scheduled_seed(&path, &seed, &api);
    let capture = drive_ticks(
        [100, 400, 700].into_iter(),
        |_| catalog.clone(),
        |index| {
            if index == 0 {
                fs::remove_dir(&lock).unwrap();
            }
            assert!(api.requests().is_empty());
        },
    )
    .await;
    assert_io_cause(&capture, "io");
}

fn assert_io_cause(capture: &CaptureLayer, cause: &str) {
    let events = capture.events_where(
        "dekopon_brokerd::secrets",
        &[
            ("message", "secret.source.cause.classified"),
            ("category", "io"),
        ],
    );
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("cause_type"), Some(cause));
}

#[tokio::test(start_paused = true)]
async fn scheduled_seed_retries_without_traffic_then_waits_until_due() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let seed = dir.path().join("seed");
    write_seed(&seed, "seed-one");
    let api = TokenApi::serving(|count| match count {
        1 => ("503 Service Unavailable", "{}".to_owned()),
        _ => success(),
    });
    let catalog = scheduled_seed(&path, &seed, &api);
    run_ticks(
        &api,
        &[
            (100, &catalog, 1),
            (399, &catalog, 1),
            (400, &catalog, 2),
            (700, &catalog, 2),
            (2199, &catalog, 2),
            (2200, &catalog, 3),
        ],
        &["transport"],
    )
    .await;
    let record: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(record["lastRefresh"], 2200);
    let requests = api.requests();
    assert!(
        requests[..2]
            .iter()
            .all(|request| content(request).contains("refresh_token=seed-one"))
    );
    assert!(content(&requests[2]).contains(NEW_REFRESH));
}

#[tokio::test(start_paused = true)]
async fn scheduled_seed_retries_only_temporary_refusals() {
    for (status, code, expected) in [
        ("429 Too Many Requests", None, 2),
        ("408 Request Timeout", None, 2),
        ("400 Bad Request", Some("temporarily_unavailable"), 2),
        ("400 Bad Request", Some("server_error"), 2),
        ("400 Bad Request", Some("rate_limited"), 2),
        ("400 Bad Request", Some("rate_limit_exceeded"), 2),
        ("400 Bad Request", Some("too_many_requests"), 2),
        ("401 Unauthorized", Some("invalid_client"), 1),
        ("400 Bad Request", Some("unknown_error"), 1),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("record.json");
        let seed = dir.path().join("seed");
        write_seed(&seed, "seed-one");
        let api = TokenApi::serving(move |count| match count {
            1 => (
                status,
                code.map_or_else(String::new, |code| json!({"error":code}).to_string()),
            ),
            _ => success(),
        });
        let catalog = scheduled_seed(&path, &seed, &api);
        run_ticks(
            &api,
            &[
                (100, &catalog, 1),
                (399, &catalog, 1),
                (400, &catalog, expected),
                (700, &catalog, expected),
            ],
            &["rejected"],
        )
        .await;
        if expected == 2 {
            let record: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
            assert_eq!(record["lastRefresh"], 400);
        } else {
            assert!(!path.try_exists().unwrap());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn scheduled_seed_stays_sealed_until_a_changed_seed_retries_successfully() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let seed = dir.path().join("seed");
    write_seed(&seed, "seed-one");
    let api = TokenApi::serving(|count| match count {
        1 | 3 | 4 => ("503 Service Unavailable", "{}".to_owned()),
        2 => (
            "400 Bad Request",
            json!({"error":"invalid_grant"}).to_string(),
        ),
        _ => success(),
    });
    let catalog = scheduled_seed(&path, &seed, &api);
    let restart = scheduled_seed(&path, &seed, &api);
    run_ticks(
        &api,
        &[
            (100, &catalog, 1),
            (400, &catalog, 2),
            (700, &catalog, 2),
            (1000, &restart, 2),
            (1300, &restart, 2),
        ],
        &[
            "transport",
            "reauthorization-required",
            "reauthorization-required",
        ],
    )
    .await;
    let sealed: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(sealed["state"], "sealed");
    assert_eq!(sealed["cause"], "reauthorization-required");

    write_seed(&seed, "seed-two");
    run_ticks(
        &api,
        &[
            (1600, &catalog, 3),
            (1900, &catalog, 4),
            (2200, &catalog, 5),
            (2500, &catalog, 5),
        ],
        &["transport", "transport"],
    )
    .await;
    let live: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(live["state"], "live");
    assert_eq!(live["lastRefresh"], 2200);
    assert!(
        api.requests()[2..]
            .iter()
            .all(|request| content(request).contains("refresh_token=seed-two"))
    );
}

#[tokio::test(start_paused = true)]
async fn scheduled_seed_retry_belongs_to_the_current_generation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let seed = dir.path().join("seed");
    write_seed(&seed, "seed-one");
    let old = TokenApi::serving(|_| ("503 Service Unavailable", "{}".to_owned()));
    let new = TokenApi::serving(|count| match count {
        1 => ("503 Service Unavailable", "{}".to_owned()),
        _ => success(),
    });
    let first = scheduled_seed(&path, &seed, &old);
    let replacement = scheduled_seed(&path, &seed, &new);
    run_ticks(
        &new,
        &[
            (100, &first, 0),
            (200, &replacement, 1),
            (400, &replacement, 1),
            (500, &replacement, 2),
        ],
        &["transport", "transport"],
    )
    .await;
    assert_eq!(old.requests().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn transient_due_attempt_retries_after_five_minutes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    write_record(&path, 100_000);
    let api = TokenApi::serving(|count| {
        if count == 1 {
            ("503 Service Unavailable", "{}".to_owned())
        } else {
            (
                "200 OK",
                json!({"access_token":NEW_ACCESS,"refresh_token":NEW_REFRESH,"expires_in":86400})
                    .to_string(),
            )
        }
    });
    let now = Arc::new(AtomicU64::new(22 * 3600));
    let mut entry = resolver(&path, &api.endpoint, &["one"]);
    let mut source = source_value(&path, &api.endpoint);
    source["refresh"] = json!("scheduled");
    entry.entries.get_mut(&drn("one")).unwrap().source = serde_json::from_value(source).unwrap();
    let scheduled = ScheduledCatalog {
        resolver: Some(Arc::new(entry)),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(refresh_scheduler::serve_with_clock(
        async {
            stopped.await.expect("shutdown");
            Ok(())
        },
        move || scheduled.clone(),
        ShutdownDeadline::default(),
        Arc::new({
            let now = Arc::clone(&now);
            move || now.load(Ordering::SeqCst)
        }),
    ));
    tokio::time::timeout(Duration::from_secs(20), async {
        while api.requests().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first due request");
    tokio::time::advance(Duration::from_secs(5 * 60)).await;
    now.store(22 * 3600 + 5 * 60, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(20), async {
        while api.requests().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retry due request");
    refresh_saved(&path, 22 * 3600 + 5 * 60).await;
    stop.send(()).expect("stop receiver");
    task.await.unwrap().unwrap();
    let record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(record["lastRefresh"], 22 * 3600 + 5 * 60);
    assert_eq!(api.requests().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn reboot_recomputes_a_failed_due_attempt_from_the_record() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    write_record(&path, 100_000);
    let api = TokenApi::serving(|count| {
        if count == 1 {
            ("503 Service Unavailable", "{}".to_owned())
        } else {
            (
                "200 OK",
                json!({"access_token":NEW_ACCESS,"refresh_token":NEW_REFRESH,"expires_in":86400})
                    .to_string(),
            )
        }
    });
    let mut entry = resolver(&path, &api.endpoint, &["one"]);
    let mut source = source_value(&path, &api.endpoint);
    source["refresh"] = json!("scheduled");
    entry.entries.get_mut(&drn("one")).unwrap().source = serde_json::from_value(source).unwrap();
    let scheduled = ScheduledCatalog {
        resolver: Some(Arc::new(entry)),
    };
    for expected in [1, 2] {
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let current = scheduled.clone();
        let task = tokio::spawn(refresh_scheduler::serve_with_clock(
            async {
                stopped.await.expect("stop");
                Ok(())
            },
            move || current.clone(),
            ShutdownDeadline::default(),
            Arc::new(|| 22 * 3600),
        ));
        tokio::time::timeout(Duration::from_secs(20), async {
            while api.requests().len() < expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("boot due request");
        if expected == 2 {
            refresh_saved(&path, 22 * 3600).await;
        }
        stop.send(()).expect("stop receiver");
        task.await.unwrap().unwrap();
    }
    assert_eq!(api.requests().len(), 2);
}

#[tokio::test]
async fn shutdown_drains_an_in_flight_scheduled_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    write_record(&path, 100_000);
    let (release, parked) = std::sync::mpsc::channel::<()>();
    let (entered, ready) = std::sync::mpsc::channel::<()>();
    let api = TokenApi::serving(move |_| {
        entered.send(()).expect("notify endpoint arrival");
        parked.recv().expect("release endpoint");
        (
            "200 OK",
            json!({"access_token":NEW_ACCESS,"refresh_token":NEW_REFRESH,"expires_in":86400})
                .to_string(),
        )
    });
    let mut entry = resolver(&path, &api.endpoint, &["one"]);
    let mut source = source_value(&path, &api.endpoint);
    source["refresh"] = json!("scheduled");
    entry.entries.get_mut(&drn("one")).unwrap().source = serde_json::from_value(source).unwrap();
    let scheduled = ScheduledCatalog {
        resolver: Some(Arc::new(entry)),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(refresh_scheduler::serve_with_clock(
        async {
            stopped.await.expect("stop");
            Ok(())
        },
        move || scheduled.clone(),
        ShutdownDeadline::default(),
        Arc::new(|| 22 * 3600),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while ready.try_recv().is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("endpoint received due attempt");
    stop.send(()).expect("stop receiver");
    tokio::task::yield_now().await;
    let still_draining = !task.is_finished();
    release.send(()).expect("release parked endpoint");
    assert!(still_draining);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("drained before deadline")
        .unwrap()
        .unwrap();
    let record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(record["lastRefresh"], 22 * 3600);
}

#[tokio::test(start_paused = true)]
async fn idle_scheduler_rotates_without_provider_traffic_and_stops_with_server() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    write_record(&path, 100_000);
    let api = TokenApi::serving(|count| {
        ("200 OK", json!({"access_token":format!("access-{count}"),"refresh_token":format!("refresh-{count}"),"expires_in": 86400}).to_string())
    });
    let now = Arc::new(AtomicU64::new(1));
    let mut entry = resolver(&path, &api.endpoint, &["one"]);
    let mut source = source_value(&path, &api.endpoint);
    source["refresh"] = json!("scheduled");
    entry.entries.get_mut(&drn("one")).unwrap().source = serde_json::from_value(source).unwrap();
    let scheduled = ScheduledCatalog {
        resolver: Some(Arc::new(entry)),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(refresh_scheduler::serve_with_clock(
        async {
            stopped.await.expect("stop sent");
            Ok(())
        },
        move || scheduled.clone(),
        ShutdownDeadline::default(),
        Arc::new({
            let now = Arc::clone(&now);
            move || now.load(Ordering::SeqCst)
        }),
    ));
    tokio::task::yield_now().await;
    for hour in [22, 44, 66] {
        now.store(hour * 3600, Ordering::SeqCst);
        tokio::time::advance(Duration::from_secs(22 * 3600)).await;
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
                if record["lastRefresh"] == hour * 3600
                    && api.requests().len() == (hour / 22) as usize
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("scheduled HTTP request");
    }
    now.store(72 * 3600, Ordering::SeqCst);
    tokio::time::advance(Duration::from_secs(6 * 3600)).await;
    stop.send(()).expect("stop receiver");
    task.await.unwrap().unwrap();
    let record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(record["lastRefresh"], 66 * 3600);
    assert_eq!(record["expiresAt"], 90 * 3600);
    let access = super::super::oauth2::resolve_with_clock(
        super::super::oauth2::RefreshInputs {
            credential: Some(drn("one")),
            path: path.clone(),
            seed_path: None,
            endpoint: api.endpoint.clone(),
            client_id: "public-client-id".to_owned(),
            timeout: Duration::from_secs(5),
            uid: rustix::process::geteuid().as_raw(),
            client: reqwest::Client::new(),
            clock: Arc::new({
                let now = Arc::clone(&now);
                move || now.load(Ordering::SeqCst)
            }),
            scheduled: false,
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(access, b"access-3");
    assert_eq!(api.requests().len(), 3);
}
