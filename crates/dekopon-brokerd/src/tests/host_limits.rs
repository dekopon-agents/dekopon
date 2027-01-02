use super::*;

fn host_limits_document(max_total_memory_bytes: Option<u64>) -> serde_json::Value {
    let defaults = dekopon_broker_host::BrokerHostLimits::default();
    let mut limits = json!({
        "maxMemoryBytes": defaults.max_memory_bytes,
        "maxTableElements": defaults.max_table_elements,
        "maxInstances": defaults.max_instances,
        "maxTables": defaults.max_tables,
        "maxMemories": defaults.max_memories,
        "maxInputBytes": defaults.max_input_bytes,
        "maxOutputBytes": defaults.max_output_bytes,
        "maxHttpRequests": defaults.max_http_requests,
        "maxHttpRequestBytes": defaults.max_http_request_bytes,
        "maxHttpResponseBytes": defaults.max_http_response_bytes,
        "maxHttpHeaders": defaults.max_http_headers,
        "maxHttpHeaderBytes": defaults.max_http_header_bytes,
        "fuel": defaults.fuel,
        "maxTimeoutMs": u64::try_from(defaults.max_timeout.as_millis()).unwrap_or(u64::MAX),
    });
    if let Some(maximum) = max_total_memory_bytes {
        limits["maxTotalMemoryBytes"] = json!(maximum);
    }
    limits
}

#[tokio::test]
async fn aggregate_memory_defaults_and_partial_limits_are_resolved_and_validated() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let policies = directory.path().join("policies.cedar");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(&policies, POLICIES.as_bytes());

    let mut document = attested_document(uid);
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("an absent host-limits block loads");
    assert_eq!(
        resolved.host_options.max_total_memory_bytes,
        Some(dekopon_broker_host::DEFAULT_MAX_TOTAL_MEMORY_BYTES)
    );
    assert_eq!(
        dekopon_broker_host::DEFAULT_MAX_TOTAL_MEMORY_BYTES,
        256 * 1024 * 1024,
        "the documented default and the constant are one fact"
    );

    document["hostLimits"] = host_limits_document(None);
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("a complete block without the aggregate ceiling loads");
    assert_eq!(
        resolved.host_options.max_total_memory_bytes,
        Some(dekopon_broker_host::DEFAULT_MAX_TOTAL_MEMORY_BYTES)
    );

    document["hostLimits"] = json!({ "maxTotalMemoryBytes": serde_json::Value::Null });
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("an explicitly null aggregate ceiling loads");
    assert_eq!(resolved.host_options.max_total_memory_bytes, None);

    let mut document = attested_document(uid);
    document["compileOnLoad"] = json!(true);
    document["hostLimits"] = host_limits_document(Some(256 * 1024 * 1024));
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("an aggregate ceiling above one store loads");
    assert_eq!(resolved.host_options.cwasm_dir, None);
    assert_eq!(
        resolved.host_options.max_total_memory_bytes,
        Some(256 * 1024 * 1024)
    );

    document["hostLimits"] = json!({
        "maxMemoryBytes": 67_108_864,
        "maxTotalMemoryBytes": 67_108_864,
    });
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("an aggregate ceiling equal to one store loads");
    assert_eq!(
        resolved.host_options.max_total_memory_bytes,
        Some(67_108_864)
    );

    let defaults = dekopon_broker_host::BrokerHostLimits::default();
    let mut document = attested_document(uid);
    document["hostLimits"] = json!({"maxTotalMemoryBytes": 256 * 1024 * 1024});
    document["brokerLimits"] = json!({"maxConstraintSets": 2_048});
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("a partial limits block loads on the absent-block defaults");
    assert_eq!(resolved.host_limits, defaults);
    assert_eq!(
        resolved.host_options.max_total_memory_bytes,
        Some(256 * 1024 * 1024)
    );
    assert_eq!(resolved.broker_limits.max_constraint_sets, 2_048);

    let memory_error = "hostLimits.maxTotalMemoryBytes must be at least hostLimits.maxMemoryBytes";
    for (limits, reason) in [
        (json!({"maxMemoryBytes": 536_870_912}), memory_error),
        (json!({"maxTotalMemoryBytes": 67_108_863}), memory_error),
        (json!({"maxTimeoutMs": 0}), "host timeout must be positive"),
    ] {
        document["hostLimits"] = limits;
        write_config(&path, &document);
        let report = crate::check(&path, None, None).await;
        let [problem @ crate::BrokerdError::Config(_)] = report.problems.as_slice() else {
            panic!("{report:?}");
        };
        let expected = format!("broker configuration is invalid: {reason}");
        assert_eq!(dekopon_core::error_chain(problem), expected);
        assert_eq!(crate::reload_entries(problem), [expected]);
    }

    document["hostLimits"] = json!({"maxTotalMemoryBytes": 256 * 1024 * 1024, "typo": 1});
    write_config(&path, &document);
    let error = config::load(&path, uid)
        .await
        .expect_err("an unknown host-limit field is still refused");
    assert!(
        matches!(error, config::ConfigError::Decode { .. }),
        "{error:?}"
    );

    let mut document = attested_document(uid);
    document["serverLimits"] = json!({"shutdownGraceMs": 420_000});
    write_config(&path, &document);
    let resolved = config::load(&path, uid).await.expect("config resolves");
    assert_eq!(
        resolved.server_limits.max_connections,
        config::DEFAULT_MAX_CONNECTIONS
    );
    assert_eq!(resolved.server_limits.shutdown_grace_ms, 420_000);

    document["serverLimits"] = json!({"shutdownGraceMs": 420_000, "typo": 1});
    write_config(&path, &document);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::Decode {
            line: Some(1),
            column: Some(_),
            ..
        })
    ));
}

#[test]
fn host_limits_deserialize_positive_exact_capability_fuel_overrides() {
    let default = config::HostLimitsConfig::default().runtime();
    assert!(default.fuel_by_capability.is_empty());
    let limits: config::HostLimitsConfig = serde_yaml::from_str(
        "fuel: 24000000000\nfuelByCapability:\n  picture.convert: 100000000000\n",
    )
    .expect("an exact capability may have a separate fuel budget");
    let limits = limits.runtime();
    assert_eq!(limits.fuel, 24_000_000_000);
    assert_eq!(
        limits.fuel_for_capability(&"picture.convert".parse().unwrap()),
        100_000_000_000,
    );
    assert_eq!(
        limits.fuel_for_capability(&"picture.inspect".parse().unwrap()),
        limits.fuel,
    );
    for invalid in [
        "fuelByCapability: { picture.convert: 0 }",
        "fuelByCapability: { 'picture.*': 50000 }",
    ] {
        assert!(
            serde_yaml::from_str::<config::HostLimitsConfig>(invalid).is_err(),
            "{invalid}"
        );
    }
}

#[tokio::test]
async fn an_unset_frame_ceiling_fits_the_largest_configured_request_or_response() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    let mut document = attested_document(uid);
    document["hostLimits"] = json!({"maxInputBytes": 12_582_912, "maxOutputBytes": 4_194_304});
    write_config(&path, &document);
    let resolved = config::load(&path, uid).await.expect("config resolves");
    assert_eq!(
        resolved.server_limits.max_frame_bytes,
        Some(12_582_912 + config::MINIMUM_RESPONSE_OVERHEAD_BYTES)
    );
}

#[tokio::test]
async fn boot_and_check_report_each_bad_file_limit_even_when_overridden() {
    let fixture = WorkflowFixture::new();
    let mut document = attested_document(current_uid());
    document["identities"].as_array_mut().unwrap().truncate(1);
    write_owner_only(
        &fixture._root.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    let path = &fixture.config;
    document["capabilities"]["cli-probe"]["constraints"]["asset"] =
        json!({"attach": true, "maxFileBytes": 41943040});
    write_config(path, &document);
    let (active, report) = candidate_or_refusal(path, crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.unwrap();
    let provider = &mut document["capabilities"]["cli-probe"];
    provider["constraints"]["asset"] = json!({"attach": true, "maxFileBytes": 0});
    provider["capabilities"]["cli-probe.reverse"]["constraints"]["asset"] =
        json!({"attach": true, "maxFileBytes": -1});
    provider["capabilities"]["cli-probe.upper"]["constraints"]["asset"] =
        json!({"attach": true, "maxFileBytes": 41943041});
    write_config(path, &document);
    let (candidate, reload) = candidate_or_refusal(path, crate::Mode::Reload(&active)).await;
    assert!(candidate.is_none());
    let (candidate, boot) = candidate_or_refusal(path, crate::Mode::Boot).await;
    assert!(candidate.is_none());
    for report in [boot, reload, crate::check(path, None, None).await] {
        let [crate::BrokerdError::Capabilities { problems }] = report.problems.as_slice() else {
            panic!("{report:?}");
        };
        let invalid = [
            ("cli-probe", 0_i128),
            ("cli-probe.reverse", -1),
            ("cli-probe.upper", 41943041),
        ];
        assert_eq!(problems.len(), invalid.len());
        for (problem, (name, value)) in problems.iter().zip(invalid) {
            assert!(
                matches!(problem, crate::capabilities::CapabilityProblem::InvalidFileBytes { source, .. }
                if *source == dekopon_capability::FileBytes::try_from(value).unwrap_err())
            );
            assert_eq!(
                problem.to_string(),
                format!(
                    "{name}: maxFileBytes takes 1 to 41943040, the most one call may write; got {value}"
                )
            );
        }
    }
}
