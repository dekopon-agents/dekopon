use super::*;

#[tokio::test]
async fn unreadable_reload_source_reports_monitor_failure_not_activation() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let fixture = ResidentFixture::boot().await;
    let old_digest = fixture.active.digest.clone();
    let owner = crate::Coordination::new(fixture.path.clone(), fixture.active);
    fs::remove_file(&fixture.path).unwrap();
    let capture = dekopon_test_support::CaptureLayer::new();
    async {
        assert_eq!(
            reloaded(&owner).await,
            (old_digest.clone(), Reload::Refused)
        );
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    assert_eq!(owner.active().digest, old_digest);
    let failed = capture.events_where(
        "dekopon_brokerd",
        &[("message", "broker.reload.monitor.failed")],
    );
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].field("applied"), Some("false"));
    assert_eq!(
        failed[0].field("active_generation.digest"),
        Some(old_digest.as_str())
    );
    let rejected = failed[0].field("rejected_generation.digest").unwrap();
    assert_eq!(rejected.len(), 64);
    assert!(rejected.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let reason = failed[0]
        .field("error")
        .expect("sanitized monitor diagnostic");
    assert!(reason.contains("broker configuration"), "{reason}");
    assert!(
        reason.contains(&fixture.path.display().to_string()),
        "{reason}"
    );
    assert!(
        capture
            .events_where("dekopon_brokerd", &[("message", "broker.reload.applied")])
            .is_empty()
    );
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
