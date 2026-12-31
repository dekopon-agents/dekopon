use super::*;

const MONITOR: &str = "broker.reload.monitor.failed";
const REFUSED: &str = "broker.reload.refused";
const APPLIED: &str = "broker.reload.applied";
const RECOVERED: &str = "broker.reload.recovered";

async fn poll_with_log(
    owner: &crate::Coordination,
    outcome: Reload,
    expected: &[&str],
) -> Vec<dekopon_test_support::Record> {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let capture = dekopon_test_support::CaptureLayer::new();
    let (_, actual) = reloaded(owner)
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert_eq!(actual, outcome);
    let events: Vec<_> = capture
        .events_where("dekopon_brokerd", &[])
        .into_iter()
        .filter(|event| {
            event
                .field("message")
                .is_some_and(|name| name.starts_with("broker.reload."))
        })
        .collect();
    assert_eq!(
        events
            .iter()
            .filter_map(|event| event.field("message"))
            .collect::<Vec<_>>(),
        expected
    );
    events
}

#[tokio::test]
async fn unreadable_reload_recovers_once_without_replacing_the_active_generation() {
    let fixture = ResidentFixture::boot().await;
    let owner = crate::Coordination::new(fixture.path.clone(), fixture.active);
    let active = owner.active();
    for _ in 0..2 {
        fs::remove_file(&fixture.path).unwrap();
        let failures = poll_with_log(&owner, Reload::Refused, &[MONITOR]).await;
        poll_with_log(&owner, Reload::Refused, &[]).await;
        let failed = &failures[0];
        assert_eq!(failed.field("applied"), Some("false"));
        assert_eq!(
            failed.field("active_generation.digest"),
            Some(active.digest.as_str())
        );
        let rejected = failed.field("rejected_generation.digest").unwrap();
        assert_eq!(rejected.len(), 64);
        assert!(rejected.bytes().all(|byte| byte.is_ascii_hexdigit()));
        let reason = failed.field("error").expect("sanitized monitor diagnostic");
        assert!(reason.contains("broker configuration"), "{reason}");
        assert!(
            reason.contains(&fixture.path.display().to_string()),
            "{reason}"
        );

        write_config(&fixture.path, &fixture.document);
        let recovery = poll_with_log(&owner, Reload::Unchanged, &[RECOVERED]).await;
        assert_eq!(
            recovery[0].field("rejected_generation.digest"),
            Some(rejected)
        );
        assert_eq!(
            recovery[0].field("generation.digest"),
            Some(active.digest.as_str())
        );
        poll_with_log(&owner, Reload::Unchanged, &[]).await;
        assert!(std::sync::Arc::ptr_eq(&owner.active(), &active));
    }
}

#[tokio::test]
async fn unreadable_reload_recovers_on_apply_with_the_last_failed_digest() {
    for invalid_first in [false, true] {
        let fixture = ResidentFixture::boot().await;
        let owner = crate::Coordination::new(fixture.path.clone(), fixture.active);
        let old = owner.active();
        fs::remove_file(&fixture.path).unwrap();
        let mut failure = poll_with_log(&owner, Reload::Refused, &[MONITOR]).await;
        write_config(&fixture.path, &fixture.document);
        if invalid_first {
            write_owner_only(&fixture.cedar, b"permit(principal, action, resource);");
            let refusal = poll_with_log(&owner, Reload::Refused, &[REFUSED]).await;
            assert_ne!(
                refusal[0].field("rejected_generation.digest"),
                failure[0].field("rejected_generation.digest")
            );
            failure = refusal;
        }
        assert!(std::sync::Arc::ptr_eq(&owner.active(), &old));
        write_owner_only(
            &fixture.cedar,
            format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
        );
        let events = poll_with_log(&owner, Reload::Applied, &[APPLIED, RECOVERED]).await;
        let active = owner.active();
        assert_ne!(active.digest, old.digest);
        for event in &events {
            assert_eq!(
                event.field("generation.digest"),
                Some(active.digest.as_str())
            );
        }
        let rejected = failure[0].field("rejected_generation.digest").unwrap();
        assert_eq!(
            events[1].field("rejected_generation.digest"),
            Some(rejected)
        );
        poll_with_log(&owner, Reload::Unchanged, &[]).await;
    }
}

#[test]
fn broker_reload_diagnostics_do_not_walk_untrusted_source_errors() {
    let problem = crate::BrokerdError::Config(config::ConfigError::Read {
        path: "broker.yaml".into(),
        source: std::io::Error::other("private-source-sentinel"),
    });
    let entries = crate::reload_entries(&problem);
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0],
        "broker configuration is invalid: could not read broker configuration at broker.yaml"
    );
    assert!(!entries[0].contains("private-source-sentinel"));
}

#[test]
fn private_map_and_capability_aggregates_flatten_before_the_record_bound() {
    let secrets = crate::BrokerdError::Secrets(crate::SecretMapError::Validation {
        problems: (0..12).map(|index| format!("conflict #{index}")).collect(),
    });
    let entries = crate::reload_entries(&secrets);
    assert_eq!(entries.len(), 12);
    assert!(dekopon_core::bounded_problems(entries.into_iter()).ends_with("and 4 more"));

    let capabilities = crate::BrokerdError::Capabilities {
        problems: (0..12)
            .map(|_| crate::capabilities::CapabilityProblem::MissingField {
                capability: "test-capability".parse().unwrap(),
                field: "scope",
            })
            .collect(),
    };
    let entries = crate::reload_entries(&capabilities);
    assert_eq!(entries.len(), 12);
    assert!(dekopon_core::bounded_problems(entries.into_iter()).ends_with("and 4 more"));
}

#[tokio::test]
async fn broker_refusal_repeats_only_after_a_distinct_edit_or_repair() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let fixture = ResidentFixture::boot().await;
    let old = fixture.active.digest.clone();
    let owner = crate::Coordination::new(fixture.path.clone(), fixture.active);
    let capture = dekopon_test_support::CaptureLayer::new();
    let invalid = format!("{POLICIES}\n@id(\"broken\") permit(principal, action, resource\n");
    write_owner_only(&fixture.cedar, invalid.as_bytes());
    async {
        for _ in 0..3 {
            assert_eq!(reloaded(&owner).await, (old.clone(), Reload::Refused));
        }
        let refused =
            || capture.events_where("dekopon_brokerd", &[("message", "broker.reload.refused")]);
        assert_eq!(refused().len(), 1);
        write_owner_only(&fixture.cedar, format!("{invalid}\n").as_bytes());
        assert_eq!(reloaded(&owner).await, (old.clone(), Reload::Refused));
        assert_eq!(refused().len(), 2);
        write_owner_only(&fixture.cedar, POLICIES.as_bytes());
        assert_eq!(reloaded(&owner).await, (old.clone(), Reload::Unchanged));
        write_owner_only(&fixture.cedar, format!("{invalid}\n").as_bytes());
        assert_eq!(reloaded(&owner).await, (old.clone(), Reload::Refused));
        assert_eq!(refused().len(), 3);
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    assert_eq!(owner.active().digest, old);
}
