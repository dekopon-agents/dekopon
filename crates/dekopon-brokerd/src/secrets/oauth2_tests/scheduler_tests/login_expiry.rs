use super::*;
use crate::secrets::DocumentFormat;
use dekopon_core::{Redacted, private_file::replace_private_file};
use dekopon_model_auth::claude::setup_token;
use time::OffsetDateTime;

const TOKEN: &str = "sk-ant-oat01-private-login-sentinel";
const HOUR: u64 = 3600;
const EXPIRY: u64 = 1_767_225_600;
const WINDOW: u64 = 30 * 24 * HOUR;

fn mint(path: &Path, suffix: &str, expires: u64) {
    let issued = OffsetDateTime::from_unix_timestamp(expires.try_into().unwrap()).unwrap()
        - time::Duration::days(365);
    setup_token::store(path, &Redacted::new(format!("{TOKEN}-{suffix}")), issued).unwrap();
}

fn plain_projections() -> [Projection; 2] {
    [DocumentFormat::Raw, DocumentFormat::Utf8].map(|format| Projection {
        format,
        ..Projection::default()
    })
}

fn logins(dir: &Path, names: &[&str], projection: &Projection) -> ScheduledCatalog {
    let mut map = resolver(dir, "https://login.example.test/token", names);
    for name in names {
        let entry = map.entries.get_mut(&drn(name)).unwrap();
        entry.source = SecretSource::SecureFile {
            path: dir.join(name),
        };
        entry.projection.clone_from(projection);
    }
    ScheduledCatalog {
        resolver: Some(Arc::new(map)),
    }
}

fn warnings(capture: &CaptureLayer) -> Vec<Record> {
    capture.events_where("dekopon_brokerd", &[("message", "credential.expiring")])
}

#[tokio::test]
async fn a_pasted_login_warns_on_day_340() {
    let dir = tempfile::tempdir().unwrap();
    for projection in plain_projections() {
        let path = dir.path().join("one");
        let (placed, _) = projection.save_key(&path, TOKEN.as_bytes()).unwrap();
        assert!(matches!(placed, dekopon_core::private_file::Placed::Synced));
        let catalog = logins(dir.path(), &["one"], &projection);
        let day_340 = OffsetDateTime::now_utc() + time::Duration::days(340);
        let ticks = std::iter::once(day_340.unix_timestamp().try_into().unwrap());
        let capture = drive_ticks(ticks, |_| catalog.clone(), |_| {}).await;
        let alerts = warnings(&capture);
        assert_eq!(alerts.len(), 1);
        assert!(matches!(alerts[0], Record::Event { level: "WARN", .. }));
        assert_eq!(alerts[0].field("credential"), Some(drn("one").as_str()));
        assert!(!capture.text().contains("private-login-sentinel"));
    }
}

#[tokio::test]
async fn the_first_hour_inside_thirty_days_warns_once_across_reload_without_oauth() {
    let dir = tempfile::tempdir().unwrap();
    mint(&dir.path().join("one"), "initial", EXPIRY);
    mint(&dir.path().join("two"), "second", EXPIRY);
    for projection in plain_projections() {
        check_expiry(dir.path(), &projection).await;
    }
}

async fn check_expiry(dir: &Path, projection: &Projection) {
    let initial = logins(dir, &["one"], projection);
    let reloaded = logins(dir, &["one", "two"], projection);
    let capture = drive_ticks(
        [0, 300, HOUR, HOUR + 300, 3 * HOUR]
            .map(|elapsed| EXPIRY - WINDOW + elapsed)
            .into_iter(),
        |i| {
            if i < 3 {
                initial.clone()
            } else {
                reloaded.clone()
            }
        },
        |_| {},
    )
    .await;
    let boot = capture.events_where("dekopon_brokerd", &[("message", "credential.expiry")]);
    assert_eq!(boot.len(), 2, "{projection:?}");
    assert!(matches!(boot[0], Record::Event { level: "INFO", .. }));
    assert_eq!(boot[0].field("credential"), Some(drn("one").as_str()));
    assert_eq!(boot[0].field("expires_at"), Some("2026-01-01T00:00:00Z"));
    assert_eq!(boot[0].field("remaining_seconds"), Some("2592000"));
    let alerts = warnings(&capture);
    assert_eq!(alerts.len(), 2);
    assert_eq!(alerts[1].field("credential"), Some(drn("two").as_str()));
    assert_eq!(alerts[1].field("remaining_seconds"), Some("2588100"));
    let alert = &alerts[0];
    assert!(matches!(alert, Record::Event { level: "WARN", .. }));
    assert_eq!(alert.field("message"), Some("credential.expiring"));
    assert_eq!(alert.field("credential"), Some(drn("one").as_str()));
    assert_eq!(alert.field("kind"), Some("Claude setup token"));
    assert_eq!(alert.field("expires_at"), Some("2026-01-01T00:00:00Z"));
    assert_eq!(alert.field("remaining_seconds"), Some("2588400"));
    let cause = alert.field("cause").unwrap();
    for detail in [
        drn("one").as_str(),
        "Claude setup token",
        "2026-01-01T00:00:00Z",
        "29days 23h remaining",
        "dekopon-gatewayd auth claude login --token-file",
    ] {
        assert!(cause.contains(detail), "{detail}");
    }
    for hidden in [
        "sk-ant-",
        "private-login-sentinel",
        dir.to_str().unwrap(),
        "sha256",
        "digest",
    ] {
        assert!(!capture.text().contains(hidden));
    }
}

#[tokio::test]
async fn decoded_and_selected_values_do_not_inherit_the_file_expiry() {
    let dir = tempfile::tempdir().unwrap();
    mint(&dir.path().join("one"), "initial", EXPIRY);
    for projection in [
        json!({"format": "raw", "decodeBase64": true}),
        json!({"format": "utf8", "decodeBase64": true}),
        json!({"format": "json", "pointer": "/token"}),
        json!({"format": "yaml"}),
    ] {
        let projection = serde_json::from_value(projection).unwrap();
        let catalog = logins(dir.path(), &["one"], &projection);
        let capture = drive_ticks([EXPIRY - HOUR].into_iter(), |_| catalog.clone(), |_| {}).await;
        for event in [
            "credential.expiry",
            "credential.expiring",
            "credential.expiry.unknown",
        ] {
            assert!(
                capture
                    .events_where("dekopon_brokerd", &[("message", event)])
                    .is_empty(),
                "{projection:?}"
            );
        }
        assert!(!capture.text().contains("private-login-sentinel"));
    }
}

#[tokio::test]
async fn late_start_reports_each_login_and_renewal_gets_a_new_warning() {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("one");
    let second = dir.path().join("two");
    mint(&first, "initial", EXPIRY);
    mint(&second, "other", EXPIRY - 2 * HOUR);
    let catalog = logins(dir.path(), &["one", "two"], &Projection::default());
    let capture = drive_ticks(
        [EXPIRY - HOUR, EXPIRY, EXPIRY + HOUR, EXPIRY + 2 * HOUR].into_iter(),
        |_| catalog.clone(),
        |i| {
            if i == 0 {
                mint(&first, "renewed", EXPIRY + WINDOW);
                fs::remove_file(&second).unwrap();
            }
        },
    )
    .await;
    let alerts = warnings(&capture);
    assert_eq!(alerts.len(), 3);
    for (event, name, left) in [
        (&alerts[0], "one", "3600"),
        (&alerts[1], "two", "-3600"),
        (&alerts[2], "one", "2588400"),
    ] {
        assert_eq!(event.field("credential"), Some(drn(name).as_str()));
        assert_eq!(event.field("remaining_seconds"), Some(left));
    }
    assert!(alerts[1].field("cause").unwrap().contains("overdue"));
    assert_eq!(alerts[2].field("expires_at"), Some("2026-01-31T00:00:00Z"));
}

#[tokio::test]
async fn unknown_expiry_reports_each_change_of_cause_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("one");
    replace_private_file(&path, TOKEN.as_bytes()).unwrap();
    let catalog = logins(dir.path(), &["one"], &Projection::default());
    let capture = drive_ticks(
        (0..7).map(|i| EXPIRY - 6 * HOUR + i * HOUR),
        |_| catalog.clone(),
        |i| match i {
            1 => fs::remove_file(&path).unwrap(),
            3 => replace_private_file(&path, TOKEN.as_bytes()).unwrap(),
            4 => mint(&path, "fresh", EXPIRY),
            _ => {}
        },
    )
    .await;
    let unknown = capture.events_where(
        "dekopon_brokerd",
        &[("message", "credential.expiry.unknown")],
    );
    assert_eq!(unknown.len(), 3);
    for event in &unknown {
        assert_eq!(event.field("credential"), Some(drn("one").as_str()));
    }
    let metadata = unknown[0].field("cause").unwrap();
    assert!(metadata.starts_with("mint metadata unavailable ("));
    assert_eq!(
        unknown[1].field("cause"),
        Some("secureFile unavailable (missing)")
    );
    assert_eq!(unknown[2].field("cause"), Some(metadata));
    let dated = capture.events_where("dekopon_brokerd", &[("message", "credential.expiry")]);
    for events in [dated, warnings(&capture)] {
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].field("credential"), Some(drn("one").as_str()));
        assert_eq!(events[0].field("remaining_seconds"), Some("3600"));
    }
    assert!(!capture.text().contains("private-login-sentinel"));
    assert!(!capture.text().contains(dir.path().to_str().unwrap()));
}

#[tokio::test]
async fn replacements_and_removal_cannot_inherit_the_previous_deadline() {
    for projection in plain_projections() {
        check_replacements(&projection).await;
    }
}

async fn check_replacements(projection: &Projection) {
    let dir = tempfile::tempdir().unwrap();
    let path = |name| dir.path().join(name);
    let names = ["edited", "replaced", "removed", "api", "undated"];
    for name in ["edited", "replaced", "removed", "api"] {
        mint(&path(name), name, EXPIRY);
    }
    replace_private_file(&path("undated"), TOKEN.as_bytes()).unwrap();
    let catalog = logins(dir.path(), &names, projection);
    let capture = drive_ticks(
        [EXPIRY - WINDOW, EXPIRY - WINDOW + HOUR, EXPIRY].into_iter(),
        |_| catalog.clone(),
        |i| {
            if i == 0 {
                fs::write(path("edited"), format!("{TOKEN}-changed")).unwrap();
                replace_private_file(&path("replaced"), TOKEN.as_bytes()).unwrap();
                fs::remove_file(path("removed")).unwrap();
                fs::write(path("api"), "sk-ant-api03-private-login-sentinel").unwrap();
            } else if i == 1 {
                mint(&path("undated"), "fresh", EXPIRY + HOUR);
            }
        },
    )
    .await;
    let alerts = warnings(&capture);
    assert_eq!(alerts.len(), 1);
    assert_eq!(alerts[0].field("credential"), Some(drn("undated").as_str()));
    assert_eq!(alerts[0].field("remaining_seconds"), Some("3600"));
    let unknown = capture.events_where(
        "dekopon_brokerd",
        &[("message", "credential.expiry.unknown")],
    );
    assert_eq!(unknown.len(), 4);
    for name in ["edited", "replaced", "removed", "undated"] {
        assert!(
            unknown
                .iter()
                .any(|e| e.field("credential") == Some(drn(name).as_str()))
        );
    }
    for name in ["edited", "replaced", "api"] {
        catalog
            .resolver
            .as_ref()
            .unwrap()
            .resolve(&drn(name))
            .await
            .unwrap();
    }
    assert!(!capture.text().contains("private-login-sentinel"));
    assert!(!capture.text().contains(dir.path().to_str().unwrap()));
}

#[tokio::test(start_paused = true)]
async fn a_renewable_access_expiry_only_triggers_the_refresh_failure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("oauth");
    write_record(&path, 800);
    let api = TokenApi::serving(|_| ("503 Service Unavailable", "{}".to_owned()));
    let mut map = resolver(&path, &api.endpoint, &["oauth", "login", "projection"]);
    let mut source = source_value(&path, &api.endpoint);
    source["refresh"] = json!("scheduled");
    map.entries.get_mut(&drn("oauth")).unwrap().source = serde_json::from_value(source).unwrap();
    let login = dir.path().join("login");
    mint(&login, "near", 1000);
    map.entries.get_mut(&drn("projection")).unwrap().source = SecretSource::KubernetesProjection {
        root: dir.path().to_owned(),
        key: "login".to_owned(),
        declared_origin: crate::secrets::KubernetesProjectionOrigin::Secret,
        acknowledge_non_secret_source: false,
    };
    map.entries.get_mut(&drn("login")).unwrap().source = SecretSource::SecureFile { path: login };
    let catalog = ScheduledCatalog {
        resolver: Some(Arc::new(map)),
    };
    let capture = drive_ticks([400, 700].into_iter(), |_| catalog.clone(), |_| {}).await;
    assert_eq!(api.requests().len(), 2);
    let failed = capture.events_where(
        "dekopon_brokerd",
        &[("message", "broker.credential.scheduled.failed")],
    );
    assert_eq!(failed.len(), 2);
    assert!(
        failed
            .iter()
            .all(|e| e.field("credential") == Some(drn("oauth").as_str()))
    );
    let alerts = warnings(&capture);
    assert_eq!(alerts.len(), 1);
    assert_eq!(alerts[0].field("credential"), Some(drn("login").as_str()));
}
