use super::{
    SecretMapError, load,
    test_support::{minted_map, uid, write},
};

#[tokio::test]
async fn fine_grained_pat_bound_to_checks_warns_at_preflight_and_boot() {
    let directory = tempfile::tempdir().expect("tempdir");
    let secret = directory.path().join("secret");
    write(&secret, b"github_pat_fixturevalue").await;
    let map = directory.path().join("map.yaml");
    let document = format!(
        "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:github/pat\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [api.github.com]\n    bindings:\n      - id: gh\n        capabilities: [gh.pull-request.status]\n        sink: httpBearer\n        allowedHosts: [api.github.com]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: segmentPrefix, path: / }}]\n",
        secret.display()
    );
    write(&map, document.as_bytes()).await;
    let mut quiet = Vec::new();
    super::load_shapes(&map, uid(), None, &mut quiet)
        .await
        .expect("shapes");
    assert!(quiet.is_empty());
    let mut preflight = Vec::new();
    super::load_shapes(&map, uid(), Some(&mut Vec::new()), &mut preflight)
        .await
        .expect("materialized shapes");
    let boot = super::load_with_bytes(&map, uid())
        .await
        .expect("boot")
        .lints;
    assert_eq!(preflight, boot);
    assert_eq!(
        boot,
        [
            "drn:secret:github/pat is a fine-grained PAT; gh.pull-request.status needs Checks: Read (GitHub App only), expect 403s"
        ]
    );
}

#[tokio::test]
async fn a_shared_secret_is_named_once_for_what_its_projection_yields() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().expect("tempdir");
    let root = directory.path().join("mounted");
    std::fs::create_dir_all(root.join("..gen")).expect("projection");
    symlink("..gen", root.join("..data")).expect("data link");
    let good = "made-up-fixture-key";
    std::fs::write(
        root.join("..gen/document"),
        format!(r#"{{"key": "{good}"}}"#),
    )
    .expect("document");
    std::fs::write(root.join("..gen/short"), "made-up").expect("short key");
    let binding = |id: &str, sink: &str| {
        serde_json::json!({
            "id": id,
            "capabilities": ["http-probe.fetch"],
            "sink": sink,
            "allowedHosts": ["api.example.test"],
            "allowedMethods": ["GET"],
            "allowedPaths": [{"match": "exact", "path": "/v1/thing"}]
        })
    };
    let entry = |key: &str, projection: serde_json::Value| {
        serde_json::json!({
            "drn": format!("drn:secret:mounted/{key}"),
            "source": {
                "kind": "kubernetesProjection",
                "root": root,
                "key": key,
                "declaredOrigin": "secret"
            },
            "projection": projection,
            "destinations": ["api.example.test"],
            "bindings": [
                binding(&format!("{key}-bearer"), "httpBearer"),
                binding(&format!("{key}-bot"), "httpBot")
            ]
        })
    };
    let map = directory.path().join("map.yaml");
    let document = serde_json::json!({
        "apiVersion": "dekopon.dev/secret-map/v1alpha1",
        "mapRevision": "test",
        "secrets": [
            entry("document", serde_json::json!({"format": "json", "pointer": "/key"})),
            entry("short", serde_json::json!({})),
            entry("absent", serde_json::json!({}))
        ]
    });
    write(&map, document.to_string().as_bytes()).await;

    let mut problems = Vec::new();
    let mut warnings = Vec::new();
    super::load_shapes(&map, uid(), Some(&mut problems), &mut warnings)
        .await
        .expect("materialized shapes");
    assert!(warnings.is_empty(), "{warnings:?}");
    let problems: Vec<_> = problems.iter().map(ToString::to_string).collect();
    let path = |key| root.join(key).display().to_string();
    assert_eq!(
        problems,
        [
            format!(
                "drn:secret:mounted/short kubernetesProjection {}: bound credential is invalid: token secret is shorter than the 16-byte minimum",
                path("short")
            ),
            format!(
                "drn:secret:mounted/absent kubernetesProjection {}: source value is missing",
                path("absent")
            ),
        ]
    );
    let booted = super::load_with_bytes(&map, uid()).await.expect("boot");
    assert_eq!(booted.lints, problems);
}

#[tokio::test]
async fn the_example_mail_bindings_pass_check_and_name_the_gateways_operations_and_routes() {
    use dekopon_broker_protocol::gateway_control as gateway;

    let bindings: Vec<super::Binding> = serde_yaml::from_str(include_str!(
        "../../../../examples/providers/gateway-control/mail-bindings.yaml"
    ))
    .expect("the example decodes");
    let signed: Vec<_> = bindings
        .iter()
        .map(|binding| {
            (
                binding.operation.as_deref(),
                binding.allowed_paths[0].path(),
            )
        })
        .collect();
    assert_eq!(
        signed,
        [
            (Some(gateway::MAIL_LIST_OPERATION), gateway::MAIL_PATH),
            (Some(gateway::MAIL_READ_OPERATION), gateway::MAIL_READ_PATH),
            (Some(gateway::MAIL_WHO_OPERATION), gateway::MAIL_WHO_PATH),
            (Some(gateway::MAIL_SEND_OPERATION), gateway::MAIL_SEND_PATH),
            (
                Some(gateway::MAIL_SEND_ACROSS_OPERATION),
                gateway::MAIL_SEND_ACROSS_PATH
            ),
        ]
    );

    let document: serde_json::Value = serde_yaml::from_str(include_str!(
        "../../../../examples/providers/gateway-control/mail-bindings.yaml"
    ))
    .expect("the example is YAML");
    let directory = tempfile::tempdir().expect("tempdir");
    let map = directory.path().join("map.yaml");
    let entry = serde_json::json!({
        "apiVersion": "dekopon.dev/secret-map/v1alpha1",
        "mapRevision": "test",
        "secrets": [{
            "drn": "drn:secret:control/assertion",
            "source": {
                "kind": "signedJwt",
                "privateKey": "/absent/control.pem",
                "iss": "https://issuer.example",
                "jwksUri": "/absent/jwks.json"
            },
            "destinations": ["gateway.example"],
            "bindings": document
        }]
    });
    write(&map, &serde_json::to_vec(&entry).expect("map serializes")).await;
    super::load_shapes(&map, uid(), None, &mut Vec::new())
        .await
        .expect("the example bindings pass check");
}

#[tokio::test]
async fn check_refuses_the_binding_shapes_serve_refuses_under_a_templated_source() {
    let directory = tempfile::tempdir().expect("tempdir");
    let map = directory.path().join("map.yaml");
    let binding = |id: &str, capabilities: &[&str], sink: &str, method: &str| {
        serde_json::json!({
            "id": id,
            "capabilities": capabilities,
            "sink": sink,
            "allowedHosts": ["api.example.test"],
            "allowedMethods": [method],
            "allowedPaths": [{"match": "segmentPrefix", "path": "/v1"}]
        })
    };
    let document = |persona: serde_json::Value, extra: Option<serde_json::Value>| {
        let mut secrets = vec![
            serde_json::json!({
                "drn": "drn:secret:example/login",
                "source": {
                    "kind": "signedJwt",
                    "privateKey": "/absent/persona.pem",
                    "ttl": "{{ .ttl }}"
                },
                "destinations": ["api.example.test"],
                "bindings": [persona]
            }),
            serde_json::json!({
                "drn": "drn:secret:example/runner",
                "source": {"kind": "secureFile", "path": "/absent/runner"},
                "destinations": ["api.example.test"],
                "bindings": [binding("runner", &["http-probe.fetch"], "httpBearer", "POST")]
            }),
        ];
        secrets.extend(extra);
        serde_json::to_vec(&serde_json::json!({
            "apiVersion": "dekopon.dev/secret-map/v1alpha1",
            "mapRevision": "test",
            "secrets": secrets
        }))
        .expect("map serializes")
    };
    let fetch = binding("login", &["http-probe.fetch"], "vmPrecondition", "POST");
    write(&map, &document(fetch.clone(), None)).await;
    super::load_shapes(&map, uid(), None, &mut Vec::new())
        .await
        .expect("a valid persona and runner pass check");

    let refused = async |persona| {
        write(&map, &document(persona, None)).await;
        match super::load_shapes(&map, uid(), None, &mut Vec::new()).await {
            Err(SecretMapError::SignedJwtValidation { jwt_problems, .. }) => jwt_problems,
            other => panic!("check accepts a persona serve refuses: {other:?}"),
        }
    };
    let get = binding("login", &["http-probe.fetch"], "vmPrecondition", "GET");
    assert!(matches!(
        refused(get).await.as_slice(),
        [super::SignedJwtProblem {
            source: super::SignedJwtConfigError::SinkBinding,
            ..
        }]
    ));

    write(
        &map,
        &document(
            fetch,
            Some(serde_json::json!({
                "drn": "drn:secret:example/spare",
                "source": {"kind": "secureFile", "path": "/absent/spare"},
                "destinations": ["api.example.test"],
                "bindings": []
            })),
        ),
    )
    .await;
    assert!(matches!(
        super::load_shapes(&map, uid(), None, &mut Vec::new()).await,
        Err(SecretMapError::Validation { problems })
            if problems == ["drn:secret:example/spare has an invalid binding count"]
    ));
}

#[tokio::test]
async fn an_entry_that_sends_nothing_takes_no_source_and_every_other_entry_needs_one() {
    let directory = tempfile::tempdir().expect("tempdir");
    let map = directory.path().join("map.yaml");
    let binding = |id: &str, sink: &str| {
        serde_json::json!({
            "id": id, "capabilities": ["http-probe.fetch"], "sink": sink,
            "allowedHosts": ["api.example.test"], "allowedMethods": ["GET"],
            "allowedPaths": [{"match": "segmentPrefix", "path": "/"}]
        })
    };
    let source = serde_json::json!({"kind": "secureFile", "path": "/run/token"});
    for (source, projection, bindings, problem) in [
        (None, None, vec![binding("a", "none")], None),
        (
            Some(&source),
            None,
            vec![binding("a", "none")],
            Some("sends nothing, so it takes no source and no projection"),
        ),
        (
            None,
            Some(serde_json::json!({"format": "json", "pointer": "/token"})),
            vec![binding("a", "none")],
            Some("sends nothing, so it takes no source and no projection"),
        ),
        (
            None,
            None,
            vec![binding("a", "httpBearer")],
            Some("needs a source"),
        ),
        (
            Some(&source),
            None,
            vec![binding("a", "none"), binding("b", "httpBearer")],
            Some("has a `sink: none` binding, so it takes no other sink"),
        ),
    ] {
        let mut entry = serde_json::json!({
            "drn": "drn:secret:example/entry",
            "destinations": ["api.example.test"],
            "bindings": bindings
        });
        if let Some(source) = source {
            entry["source"] = source.clone();
        }
        if let Some(projection) = projection {
            entry["projection"] = projection;
        }
        write(
            &map,
            &serde_json::to_vec(&serde_json::json!({
                "apiVersion": "dekopon.dev/secret-map/v1alpha1",
                "mapRevision": "test",
                "secrets": [entry]
            }))
            .expect("map serializes"),
        )
        .await;
        let checked = super::load_shapes(&map, uid(), None, &mut Vec::new())
            .await
            .map(drop);
        let served = super::load_with_bytes(&map, uid()).await.map(drop);
        for loaded in [checked, served] {
            match (loaded, problem) {
                (Ok(()), None) => {}
                (Err(SecretMapError::Validation { problems }), Some(problem)) => {
                    assert_eq!(problems, [format!("drn:secret:example/entry {problem}")]);
                }
                (loaded, problem) => panic!("expected {problem:?}: {loaded:?}"),
            }
        }
    }
}

#[tokio::test]
async fn check_and_boot_name_invalid_destinations_and_starred_bearer_bindings() {
    let directory = tempfile::tempdir().unwrap();
    let map = directory.path().join("map.yaml");
    let document = br#"apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: test
secrets:
  - drn: drn:secret:example/key
    source: {kind: secureFile, path: /run/key}
    destinations: ["*.example.com"]
    bindings:
      - id: login
        capabilities: [http-probe.fetch]
        sink: httpBearer
        allowedHosts: ["*.example.com"]
        allowedMethods: [GET]
        allowedPaths: [{match: exact, path: /}]
  - drn: drn:secret:example/files
    destinations: ["*", "a.*.com", "*example.com", "*.example.com:8443", "*.example.com"]
    bindings:
      - id: files
        capabilities: [http-probe.fetch]
        sink: none
        allowedHosts: ["a.example.com", "*.example.com:8443"]
        allowedMethods: [GET]
        allowedPaths: [{match: exact, path: /}]
"#;
    write(&map, document).await;
    for loaded in [
        super::load_shapes(&map, uid(), None, &mut Vec::new())
            .await
            .map(drop),
        super::load_with_bytes(&map, uid()).await.map(drop),
    ] {
        let Err(SecretMapError::Validation { problems }) = loaded else {
            panic!("expected invalid host scopes: {loaded:?}");
        };
        let expected = [
            ("key invalid destination", "*.example.com"),
            ("key binding #1 is invalid", "*.example.com"),
            ("files invalid destination", "*"),
            ("files invalid destination", "a.*.com"),
            ("files invalid destination", "*example.com"),
            ("files invalid destination", "*.example.com:8443"),
            ("files binding #1 allows host", "a.example.com"),
            ("files binding #1 is invalid", "*.example.com:8443"),
        ];
        assert_eq!(problems.len(), expected.len(), "{problems:?}");
        for (problem, (cause, host)) in problems.iter().zip(expected) {
            assert!(
                problem.contains(cause) && problem.contains(&format!("{host:?}")),
                "{problem}"
            );
        }
    }
}

#[tokio::test]
async fn an_entry_needs_destinations_that_cover_every_binding_host() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let map = directory.path().join("map.yaml");
    for (entry, expected) in [
        (
            "  - drn: drn:secret:chatgpt/image\n    source: { kind: secureFile, path: /run/token }\n",
            "destinations must be a nonempty list",
        ),
        (
            "  - drn: drn:secret:chatgpt/image\n    destinations: [api.openai.com]\n    source: { kind: secureFile, path: /run/token }\n",
            "allows host \"chatgpt.com\" outside the entry's destinations",
        ),
    ] {
        write(&map, minted_map(entry).as_bytes()).await;
        let Err(SecretMapError::Validation { problems }) = load(&map, uid()).await else {
            panic!("an unpinned entry must be refused");
        };
        assert!(
            problems.iter().any(|problem| problem.contains(expected)),
            "{problems:?}"
        );
    }
}

#[tokio::test]
async fn an_http_bot_binding_loads_without_a_username_and_refuses_one() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let map = directory.path().join("map.yaml");
    let entry = |username: &str| {
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:discord/dekopon\n    destinations: [discord.com]\n    source: {{ kind: secureFile, path: /run/discord-token }}\n    bindings:\n      - id: discord-bot\n        capabilities: [http-probe.fetch]\n        sink: httpBot\n{username}        allowedHosts: [discord.com]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: segmentPrefix, path: /api }}]\n"
        )
    };
    write(&map, entry("").as_bytes()).await;
    load(&map, uid())
        .await
        .expect("a Bot binding takes no username");
    write(&map, entry("        basicUsername: bot\n").as_bytes()).await;
    let Err(SecretMapError::Validation { problems }) = load(&map, uid()).await else {
        panic!("a Bot binding with a username must be refused");
    };
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("binding #1 is invalid")),
        "{problems:?}"
    );
}

#[tokio::test]
async fn check_and_boot_name_the_binding_of_every_refused_header() {
    const MISSING: &str = "is invalid: an httpHeader binding needs `header`, the request header that carries the secret";
    const MALFORMED: &str = "is invalid: `header` is not an HTTP header name";
    let rows = [
        ("httpHeader", Some("X-Subscription-Token"), None),
        ("httpHeader", None, Some(MISSING)),
        ("httpHeader", Some(""), Some(MALFORMED)),
        ("httpHeader", Some("X Api Key"), Some(MALFORMED)),
        (
            "httpBearer",
            Some("X-Api-Key"),
            Some("is invalid: only an httpHeader binding takes `header`"),
        ),
        (
            "httpHeader",
            Some("Authorization"),
            Some("header authorization is reserved; name the service's own key header"),
        ),
        (
            "httpHeader",
            Some("COOKIE"),
            Some("header cookie is reserved; name the service's own key header"),
        ),
        (
            "httpHeader",
            Some("host"),
            Some("header host is reserved; name the service's own key header"),
        ),
    ];
    let bindings = rows
        .iter()
        .enumerate()
        .map(|(index, (sink, header, _))| {
            serde_json::json!({
                "id": format!("key-{index}"), "capabilities": [format!("http-probe.c{index}")],
                "sink": sink, "header": header,
                "allowedHosts": ["api.example.test"], "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "exact", "path": "/v1/search"}]
            })
        })
        .collect::<Vec<_>>();
    let expected = rows
        .iter()
        .enumerate()
        .filter_map(|(index, (_, _, problem))| {
            problem.map(|problem| format!("drn:secret:search/key binding #{} {problem}", index + 1))
        })
        .collect::<Vec<_>>();
    let directory = tempfile::tempdir().expect("temporary directory");
    let map = directory.path().join("map.yaml");
    write(
        &map,
        &serde_json::to_vec(&serde_json::json!({
            "apiVersion": "dekopon.dev/secret-map/v1alpha1",
            "mapRevision": "test",
            "secrets": [{
                "drn": "drn:secret:search/key",
                "source": {"kind": "secureFile", "path": "/run/search-key"},
                "destinations": ["api.example.test"],
                "bindings": bindings
            }]
        }))
        .expect("map serializes"),
    )
    .await;

    let checked = super::load_shapes(&map, uid(), None, &mut Vec::new())
        .await
        .map(|_| ());
    let booted = load(&map, uid()).await.map(|_| ());
    for refused in [checked, booted] {
        let Err(SecretMapError::Validation { problems }) = refused else {
            panic!("refused header names must not load: {refused:?}");
        };
        assert_eq!(problems, expected);
    }
}
