use std::{fs, os::unix::fs::PermissionsExt as _, sync::Arc, time::Duration};

use dekopon_broker_host::CallAllowance;
use dekopon_core::TaskOutcome;
use tokio::{sync::watch, task::JoinSet};

use crate::{
    BrokerdError, ShutdownDeadline,
    self_reload::{self, BrokerStop},
};

async fn panics() -> BrokerStop {
    panic!("reload task panicked")
}

#[tokio::test]
async fn a_crashed_reload_task_ends_the_broker_with_its_cause_even_when_only_the_drain_sees_it() {
    let mut reload = JoinSet::new();
    reload.spawn(panics());
    let (_connections, open_connections) = watch::channel(0);
    assert!(matches!(
        self_reload::reload_ended(
            &mut reload,
            open_connections,
            Duration::ZERO,
            &CallAllowance::default(),
        )
        .await,
        Err(BrokerdError::ReloadTask(TaskOutcome::Panicked))
    ));

    let crashed = reload.spawn(panics());
    while !crashed.is_finished() {
        tokio::task::yield_now().await;
    }
    let drained =
        self_reload::drain_bounded(&ShutdownDeadline::default(), Duration::ZERO, &mut reload).await;
    assert!(matches!(
        drained,
        self_reload::Drained::Failed(BrokerdError::ReloadTask(TaskOutcome::Panicked))
    ));
}

#[tokio::test]
async fn the_broker_reload_task_is_joined_at_shutdown() {
    let held = Arc::new(());
    let guard = Arc::clone(&held);
    let mut reload = JoinSet::new();
    reload.spawn(async move {
        let _guard = guard;
        std::future::pending::<BrokerStop>().await
    });
    tokio::task::yield_now().await;

    let drained = self_reload::drain_bounded(
        &ShutdownDeadline::default(),
        Duration::from_secs(5),
        &mut reload,
    )
    .await;

    assert!(matches!(drained, self_reload::Drained::Clean));
    assert_eq!(Arc::strong_count(&held), 1);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn the_broker_reload_drain_gets_no_fresh_grace() {
    let grace = Duration::from_secs(5);
    let deadline = ShutdownDeadline::default();
    deadline.start(grace);
    tokio::time::advance(grace).await;
    let mut reload = JoinSet::new();
    reload.spawn(std::future::pending::<BrokerStop>());
    let drained_at = tokio::time::Instant::now();

    let drained = self_reload::drain_bounded(&deadline, grace, &mut reload).await;

    assert!(matches!(drained, self_reload::Drained::Elapsed));
    assert_eq!(tokio::time::Instant::now(), drained_at);
}

async fn fragment_broker() -> (crate::tests::ManagedBroker, crate::Coordination) {
    use crate::tests::{ManagedBroker, candidate_or_refusal, write_config};

    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let root = broker.directory.path();
    let directory = root.join("broker.d");
    fs::create_dir(&directory).unwrap();
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    fs::rename(
        root.join("policies.cedar"),
        directory.join("policies.cedar"),
    )
    .unwrap();
    let mut host: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    host.as_object_mut().unwrap().remove("policiesPath");
    host["providerSet"] =
        serde_json::json!({"lockPath": "../providers.lock.yaml", "storePath": "../store"});
    write_config(&directory.join("host.yaml"), &host);
    let (active, report) = candidate_or_refusal(&directory, crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    (broker, crate::Coordination::new(directory, active.unwrap()))
}

#[tokio::test]
async fn fragment_permissions_and_yaml_are_reported_once_per_edit_and_repaired_together() {
    use tracing_subscriber::prelude::*;

    use crate::tests::{Reload, reloaded, write_owner_only};

    let (_broker, owner) = fragment_broker().await;
    let active = owner.active().digest.clone();
    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let refused =
        || capture.events_where("dekopon_brokerd", &[("message", "broker.reload.refused")]);
    let [a, b, c] = ["a.yaml", "b.yaml", "c.yaml"].map(|name| owner.config_path.join(name));
    write_owner_only(&c, b"value: sentinel-charlie\nitems: [\n");
    write_owner_only(&b, b"{}");
    fs::set_permissions(&b, fs::Permissions::from_mode(0o664)).unwrap();
    write_owner_only(&a, b"value: sentinel-alpha\nitems: [\n");
    for _ in 0..2 {
        assert_eq!(reloaded(&owner).await, (active.clone(), Reload::Refused));
    }
    let events = refused();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("problems"), Some("3"));
    assert_eq!(events[0].field("applied"), Some("false"));
    assert_eq!(
        events[0].field("active_generation.digest"),
        Some(active.as_str())
    );
    let error = events[0].field("error").unwrap();
    let entries: Vec<_> = error.split("; ").collect();
    assert_eq!(entries.len(), 3);
    assert!(entries[0].contains("a.yaml, line 3, column 1"), "{error}");
    assert!(entries[1].contains("b.yaml"), "{error}");
    assert!(entries[2].contains("c.yaml, line 3, column 1"), "{error}");
    assert!(
        entries
            .iter()
            .all(|entry| entry.len() <= dekopon_core::MAX_PROBLEM_BYTES)
    );

    fs::set_permissions(&b, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(reloaded(&owner).await, (active.clone(), Reload::Refused));
    let after_chmod = refused();
    assert_eq!(after_chmod.len(), 2);
    assert_eq!(after_chmod[1].field("problems"), Some("2"));
    assert_eq!(
        after_chmod[1].field("error").unwrap(),
        [entries[0], entries[2]].join("; ")
    );

    write_owner_only(
        &a,
        b"principals: {alice: {subjects: ['drn:slack:user:t0123abc:u0alice']}}",
    );
    assert_eq!(reloaded(&owner).await, (active.clone(), Reload::Refused));
    let events = refused();
    assert_eq!(events.len(), 3);
    assert_eq!(events[2].field("problems"), Some("1"));
    assert_eq!(events[2].field("error"), Some(entries[2]));

    write_owner_only(
        &c,
        b"principals: {bob: {subjects: ['drn:slack:user:t0123abc:u0bob']}}",
    );
    let (next, outcome) = reloaded(&owner).await;
    assert_eq!(outcome, Reload::Applied);
    assert_ne!(next, active);
    let people = owner.observed().people;
    for name in ["alice", "bob"] {
        assert!(people.iter().any(|person| person.as_str() == name));
    }
    let recovered =
        capture.events_where("dekopon_brokerd", &[("message", "broker.reload.recovered")]);
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].field("generation.digest"), Some(next.as_str()));
    assert!(!capture.events_text().contains("sentinel-"));
}

#[tokio::test]
async fn a_fragment_read_failure_among_yaml_errors_selects_monitor_failed() {
    use tracing_subscriber::prelude::*;

    use crate::tests::{Reload, reloaded, write_owner_only};

    let (_broker, owner) = fragment_broker().await;
    let active = owner.active().digest.clone();
    let unreadable = owner.config_path.join("b.yaml");
    write_owner_only(&owner.config_path.join("a.yaml"), b"items: [");
    write_owner_only(&unreadable, b"{}");
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000)).unwrap();
    write_owner_only(&owner.config_path.join("c.yaml"), b"items: [");

    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    assert_eq!(reloaded(&owner).await, (active, Reload::Refused));
    let events = capture.events_where(
        "dekopon_brokerd",
        &[("message", "broker.reload.monitor.failed")],
    );
    assert_eq!(events.len(), 1);
    let error = events[0].field("error").unwrap();
    for name in ["a.yaml", "b.yaml", "c.yaml"] {
        assert!(error.contains(name), "{error}");
    }
}

#[tokio::test]
async fn reload_counts_malformed_fragments_beyond_the_rendered_limit() {
    use dekopon_core::MAX_RENDERED_PROBLEMS;
    use tracing_subscriber::prelude::*;

    use crate::tests::write_owner_only;

    let (_broker, owner) = fragment_broker().await;
    let count = MAX_RENDERED_PROBLEMS + 2;
    for index in 0..count {
        write_owner_only(
            &owner.config_path.join(format!("{index:02}.yaml")),
            b"items: [",
        );
    }
    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    owner.reload().await;
    let events = capture.events_where("dekopon_brokerd", &[("message", "broker.reload.refused")]);
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0].field("problems"),
        Some(count.to_string().as_str())
    );
    let error = events[0].field("error").unwrap();
    assert_eq!(error.matches(".yaml").count(), MAX_RENDERED_PROBLEMS);
    assert!(error.ends_with("and 2 more"), "{error}");
}
