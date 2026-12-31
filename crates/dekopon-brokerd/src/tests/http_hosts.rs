use super::*;

#[tokio::test]
async fn a_refused_non_public_https_entry_is_named() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let mut listed = provider_config(uid, json!(["cli-probe.wasm"]));
    listed["policiesPath"] = json!("policies.cedar");
    listed["capabilities"] = probe_capabilities();
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );

    listed["http"] =
        json!({"nonPublicHttps": ["mail.internal.example:443", "mail.internal.example:8443"]});
    write_config(&path, &listed);
    let resolved = config::load(&path, uid)
        .await
        .expect("one host may be listed on two ports, 443 among them");
    assert_eq!(resolved.host_options.non_public_https.len(), 2);

    for (entry, label) in [
        ("files.internal.example", "`files.internal.example`"),
        (
            "files.internal.example:https",
            "`files.internal.example:https`",
        ),
        ("10.43.0.1:443", "`10.43.0.1:443`"),
        (
            "https://files.internal.example:443",
            "number 2, for host `files.internal.example`,",
        ),
        (
            "alice:hunter2@files.internal.example:443",
            "number 2, for host `files.internal.example`,",
        ),
        (
            "https://alice:hunter2@files.internal.example:443/",
            "number 2, for host `files.internal.example`,",
        ),
        (
            "files.internal.example:443/hunter2?token=hunter2#hunter2",
            "number 2, for host `files.internal.example`,",
        ),
        ("hunter2/x@files.internal.example:443", "number 2"),
        ("alice:hunter2/x@files.internal.example:443", "number 2"),
        ("alice:hunter2%40files.internal.example:443", "number 2"),
    ] {
        listed["http"]["nonPublicHttps"][1] = json!(entry);
        write_config(&path, &listed);
        let error = config::load(&path, uid)
            .await
            .expect_err("a malformed entry must refuse startup");
        let reason = dekopon_broker_host::NonPublicHttpsAuthority::new(entry)
            .expect_err("the entry is malformed");
        assert_eq!(
            error.to_string(),
            format!("http.nonPublicHttps entry {label} is invalid: {reason}")
        );
        assert!(!format!("{error:?}").contains("hunter2"), "{error:?}");
    }

    listed["http"]["nonPublicHttps"][1] = json!("MAIL.internal.example:443");
    write_config(&path, &listed);
    let error = config::load(&path, uid)
        .await
        .expect_err("a repeated entry must refuse startup");
    assert!(
        matches!(&error, config::ConfigError::DuplicateNonPublicHttps { entry }
            if entry == "MAIL.internal.example:443"),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .ends_with("`MAIL.internal.example:443` is a duplicate"),
        "{error}"
    );

    listed["http"]["nonPublicHttps"] = (1..=9)
        .map(|port| json!(format!("mail.internal.example:{port}")))
        .collect();
    write_config(&path, &listed);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::TooManyNonPublicHttps { maximum: 8 })
    ));
}

#[tokio::test]
async fn plaintext_hosts_are_validated_at_startup() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let mut document = provider_config(uid, json!(["cli-probe.wasm"]));
    document["policiesPath"] = json!("policies.cedar");
    document["capabilities"] = probe_capabilities();
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );

    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("a config without an http section loads");
    assert!(resolved.plaintext_hosts.is_empty());
    assert!(resolved.host_options.plaintext_hosts.is_empty());

    let mut allowed = document.clone();
    allowed["http"] = json!({"plaintextHosts": ["RPi.LAN", "openobserve.openobserve.svc"]});
    write_config(&path, &allowed);
    let resolved = config::load(&path, uid)
        .await
        .expect("a config naming plaintext hosts loads");
    assert_eq!(
        resolved.plaintext_hosts.iter().collect::<Vec<_>>(),
        ["openobserve.openobserve.svc", "rpi.lan"]
    );
    assert!(resolved.host_options.plaintext_hosts.contains("rpi.lan"));

    let ca_file = directory.path().join("root.pem");
    fs::write(
        &ca_file,
        include_bytes!("../../../dekopon-http-host/tests/fixtures/private-root.pem"),
    )
    .expect("write public test root");
    let mut private = document.clone();
    private["http"] = json!({
        "extraCABundles": [ca_file],
        "nonPublicHttps": ["openobserve-tls.openobserve.svc.cluster.local:5443"]
    });
    write_config(&path, &private);
    let resolved = config::load(&path, uid)
        .await
        .expect("valid independent HTTPS trust and egress settings");
    assert_eq!(resolved.host_options.extra_ca_bundles.len(), 1);
    assert_eq!(resolved.host_options.non_public_https.len(), 1);
    private["providerSettings"] = json!({"openobserve": {
        "url": "https://openobserve-tls.openobserve.svc.cluster.local:5443/openobserve",
        "org": "default", "stream": "dekopon"
    }});
    write_config(&path, &private);
    let resolved = config::load(&path, uid)
        .await
        .expect("owner provider settings");
    assert_eq!(resolved.host_options.provider_settings.len(), 1);
    assert!(
        resolved
            .host_options
            .provider_settings
            .values()
            .next()
            .unwrap()
            .contains("dekopon")
    );
    private["providerSettings"]["openobserve"] = json!("invalid scalar");
    write_config(&path, &private);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::InvalidProviderSettings)
    ));
    private["providerSettings"]["openobserve"] = json!({"url": "https://openobserve-tls.openobserve.svc.cluster.local:5443/openobserve", "org": "default", "stream": "dekopon"});
    fs::write(&ca_file, b"not pem").expect("replace public test root");
    write_config(&path, &private);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::InvalidHttpsConfiguration { .. })
    ));

    for entry in [
        "http://rpi.lan",
        "rpi.lan:5080",
        "rpi.lan/ingest",
        "*.lan",
        "",
    ] {
        let mut invalid = document.clone();
        invalid["http"] = json!({"plaintextHosts": [entry]});
        write_config(&path, &invalid);
        let error = config::load(&path, uid)
            .await
            .expect_err("an entry that is not a bare hostname must refuse startup");
        assert!(
            matches!(error, config::ConfigError::InvalidPlaintextHost { .. }),
            "{entry}: {error}"
        );
        assert!(
            error.to_string().contains("http.plaintextHosts"),
            "the refusal names the field: {error}"
        );
    }

    let mut typo = document;
    typo["http"] = json!({"plainTextHosts": ["rpi.lan"]});
    write_config(&path, &typo);
    let error = config::load(&path, uid)
        .await
        .expect_err("a misspelled field inside http is unknown");
    assert!(
        matches!(
            &error,
            config::ConfigError::Decode {
                line: Some(1),
                column: Some(_),
                ..
            }
        ),
        "unexpected error: {error}"
    );
}
