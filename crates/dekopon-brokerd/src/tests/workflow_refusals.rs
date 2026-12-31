use super::*;

impl WorkflowFixture {
    fn log_in(&self, credentials: &serde_json::Value, bound_to: &str, policy: &str) {
        let root = self._root.path();
        let mut document: serde_json::Value =
            serde_json::from_slice(&fs::read(&self.config).expect("read fixture config"))
                .expect("fixture config is JSON");
        document["secretMapPath"] = json!("secret-map.yaml");
        document["agents"] = json!({"chat-agent": {"credentials": {"http-probe": credentials}}});
        document["capabilities"]["http-probe"]["capabilities"]["http-probe.conditional-write"] =
            json!({});
        write_config(&self.config, &document);
        write_config(
            &root.join("secret-map.yaml"),
            &json!({
                "apiVersion": crate::SECRET_MAP_API_VERSION,
                "mapRevision": "fixture",
                "secrets": [{
                    "drn": WORKFLOW_LOGIN,
                    "source": {"kind": "secureFile", "path": root.join("token")},
                    "destinations": ["example.test"],
                    "bindings": [{
                        "id": "login", "capabilities": [bound_to], "sink": "httpBearer",
                        "allowedHosts": ["example.test"], "allowedMethods": ["GET"],
                        "allowedPaths": [{"match": "segmentPrefix", "path": "/"}]
                    }]
                }]
            }),
        );
        write_owner_only(
            &root.join("policies.cedar"),
            format!("{POLICIES}{WORKFLOW_POLICIES}{policy}").as_bytes(),
        );
    }

    fn add_login(&self, secret: &str, bound_to: &str, host: &str) {
        let root = self._root.path();
        let edit = |file: &Path, change: &dyn Fn(&mut serde_json::Value)| {
            let mut document = serde_json::from_slice(&fs::read(file).expect("read fixture file"))
                .expect("fixture file is JSON");
            change(&mut document);
            write_config(file, &document);
        };
        edit(&root.join("secret-map.yaml"), &|map| {
            let mut entry = map["secrets"][0].clone();
            entry["drn"] = json!(secret);
            entry["destinations"] = json!([host]);
            entry["bindings"][0]["id"] = json!("added");
            entry["bindings"][0]["capabilities"] = json!([bound_to]);
            entry["bindings"][0]["allowedHosts"] = json!([host]);
            map["secrets"].as_array_mut().expect("secrets").push(entry);
        });
        edit(&self.config, &|config| {
            config["capabilities"]["http-probe"]["constraints"]["http"]["allowedHosts"]
                .as_array_mut()
                .expect("hosts")
                .push(json!(host));
        });
    }

    async fn assert_login_refused(&self, told: &str, matched: &str) {
        use crate::workflows::{GrantRefusal, Refused};

        let refusals = self.refusals().await;
        let [refusal] = refusals.as_slice() else {
            panic!("expected one refusal: {refusals:?}");
        };
        assert!(
            matches!(
                &refusal.refused,
                Refused::Grant(GrantRefusal::Login { logins, reason: "secret-denied", .. })
                    if logins.as_slice() == [WORKFLOW_LOGIN.parse().expect("DRN")]
            ),
            "{refusal:?}"
        );
        assert_eq!(
            refusal.to_string(),
            format!(
                "approve: fetch: grant: secret-denied: login {WORKFLOW_LOGIN}{told}; the secret map must \
                 bind it to this call, and the agent's credentials and the policies must allow it \
                 (policies that matched: {matched})"
            )
        );
    }

    fn write(&self, subject: &str, steps: &str) {
        let file = format!(
            "apiVersion: dekopon.dev/workflow/v1alpha1\nkind: EssentialWorkflows\nagent: chat-agent\nsubject: {subject}\nvia: gateway\nscope: {{transport: nestedset, transportKind: slack, conversation: directMessage}}\nworkflows:\n  approve:\n{steps}"
        );
        write_owner_only(&self.workflows.join("chat-agent.yaml"), file.as_bytes());
    }

    async fn refusals(&self) -> Vec<crate::workflows::StepRefusal> {
        let report = crate::check(&self.config, None, Some(&self.workflows)).await;
        report
            .problems
            .into_iter()
            .map(|problem| {
                if let crate::BrokerdError::Workflow(refusal) = problem {
                    refusal
                } else {
                    panic!(
                        "unexpected problem: {}",
                        dekopon_core::error_chain(&problem)
                    )
                }
            })
            .collect()
    }
}

#[tokio::test]
async fn strict_check_rejects_workflow_arguments_that_propose_the_wrong_capability() {
    use crate::workflows::{ParseFailure, Refused};

    let fixture = WorkflowFixture::new();
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: wrong, argv: [probe, upper, --text, hi], capability: http-probe.fetch}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Parse(parse) if matches!(
                &parse.failure,
                ParseFailure::Proposed { capability } if capability.as_str() == "cli-probe.upper"
            )
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn relaxed_check_skips_workflow_loading_and_leaves_the_store_unopened() {
    let fixture = WorkflowFixture::new();
    let mut document = attested_document(current_uid());
    document.as_object_mut().unwrap().remove("providers");
    document["providerSet"] = json!({"lockPath": "providers.lock.yaml", "storePath": "store"});
    write_config(&fixture.config, &document);
    let store = fixture._root.path().join("store");
    let missing_set = fixture._root.path().join("providers.yaml");
    let report = crate::check(
        &fixture.config,
        Some(crate::CheckProviders {
            provider_set: missing_set,
            store: store.clone(),
            download_concurrency: crate::DEFAULT_DOWNLOAD_CONCURRENCY,
            verification: crate::ProviderVerification::Relaxed,
        }),
        Some(&fixture.workflows.join("missing")),
    )
    .await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [crate::BrokerdError::ProviderSet(_)]
        ),
        "{report:?}"
    );
    assert!(
        matches!(
            report.warnings.as_slice(),
            [
                crate::StartupWarning::RelaxedVerification {
                    stage: crate::Stage::Providers
                },
                crate::StartupWarning::RelaxedVerification {
                    stage: crate::Stage::Workflows
                },
                ..
            ]
        ),
        "{report:?}"
    );
    assert!(!store.exists());
}

const MAPPED_SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";

#[tokio::test]
async fn a_step_whose_argv_renders_a_usage_error_is_refused_as_parse() {
    use crate::workflows::{ParseFailure, ParseRefusal, Refused};

    let fixture = WorkflowFixture::new();
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper}\n    - {step: bogus, argv: [probe, bogus], capability: cli-probe.upper}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].workflow, "approve");
    assert_eq!(refusals[0].step, "bogus");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Parse(parse) if matches!(
                &**parse,
                ParseRefusal {
                    failure: ParseFailure::Rendered { status: 2, .. },
                    provider: Some(_),
                    ..
                }
            )
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn a_step_for_an_unmapped_subject_is_refused_as_grant() {
    use crate::workflows::{GrantRefusal, Refused};

    let fixture = WorkflowFixture::new();
    let step =
        "    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper}\n";
    fixture.write(MAPPED_SUBJECT, step);
    assert!(fixture.refusals().await.is_empty());

    fixture.write("drn:slack:user:t0123abc:u0other", step);
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Grant(GrantRefusal::Refused {
                reason: "unmapped-subject",
                ..
            })
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn a_step_is_checked_against_the_memory_its_command_names() {
    use crate::workflows::{GrantRefusal, Refused};

    let fixture = WorkflowFixture::new();
    let root = fixture._root.path();
    let mut document = attested_document(current_uid());
    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default()).unwrap();
    storage["rootPath"] = json!("provider-storage");
    document["storage"] = storage;
    document["memories"] = json!({"house": {"about": "how the house runs"}});
    serve_notes(root, &mut document);
    write_config(&fixture.config, &document);
    write_owner_only(
        &root.join("policies.cedar"),
        br#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
            @id("house") permit(principal, action == Dekopon::Action::"storage-probe.read-note", resource == Dekopon::Memory::"house");"#,
    );
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: open, argv: [storageprobe, note, --memory, house], capability: storage-probe.read-note}\n    - {step: closed, argv: [storageprobe, note, --memory, hose], capability: storage-probe.read-note}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].step, "closed");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Grant(GrantRefusal::Refused {
                reason: "memory-denied",
                ..
            })
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn a_step_declaring_more_requests_than_its_capability_allows_is_refused_as_budget() {
    use crate::workflows::Refused;

    let fixture = WorkflowFixture::new();
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: two, argv: [httpprobe, fetch, --uri, \"https://example.test/\"], capability: http-probe.fetch, requests: 2}\n    - {step: three, argv: [httpprobe, fetch, --uri, \"https://example.test/\"], capability: http-probe.fetch, requests: 3}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].step, "three");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Budget { declared, maximum: 2 } if declared.get() == 3
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn a_workflow_file_with_an_unknown_key_is_refused() {
    let fixture = WorkflowFixture::new();
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper, expectedHeadSha: abc}\n",
    );
    let report = crate::check(&fixture.config, None, Some(&fixture.workflows)).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [crate::BrokerdError::WorkflowFile(
                crate::workflows::WorkflowFileError::Decode { .. }
            )]
        ),
        "{report:?}"
    );
}

#[tokio::test]
async fn a_repeated_workflow_name_is_refused_rather_than_replacing_its_steps() {
    let fixture = WorkflowFixture::new();
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: bogus, argv: [probe, bogus], capability: cli-probe.upper}\n  approve:\n    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper}\n",
    );
    let report = crate::check(&fixture.config, None, Some(&fixture.workflows)).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [crate::BrokerdError::WorkflowFile(
                crate::workflows::WorkflowFileError::Decode { .. }
            )]
        ),
        "{report:?}"
    );
}

#[tokio::test]
async fn a_step_whose_capability_the_policy_does_not_permit_is_refused_as_grant() {
    use crate::workflows::{GrantRefusal, Refused};

    let fixture = WorkflowFixture::new();
    write_owner_only(
        &fixture
            .config
            .parent()
            .expect("fixture root")
            .join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper}\n    - {step: fetch, argv: [httpprobe, fetch, --uri, \"https://example.test/\"], capability: http-probe.fetch}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].step, "fetch");
    assert_eq!(
        refusals[0].to_string(),
        "approve: fetch: grant: policy-denied: no permit matched"
    );
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Grant(GrantRefusal::Refused {
                reason: "policy-denied",
                ..
            })
        ),
        "{refusals:?}"
    );
}

const WORKFLOW_LOGIN: &str = "drn:secret:example/login";
const LOGIN_FORBIDDEN: &str = r#"
@id("no-login")
forbid(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:example/login");
"#;
const LOGIN_UNUSABLE: &str = ": drn:secret:example/login can't be used here";
const LOGIN_CLOSED_HERE: &str = ": this login isn't open to the person asking";
const FETCH_WITH_LOGIN: &str = "    - {step: fetch, argv: [httpprobe, fetch, --uri, \"https://example.test/\", --bearer, \"drn:secret:example/login\"], capability: http-probe.fetch}\n";
const FETCH: &str = "    - {step: fetch, argv: [httpprobe, fetch, --uri, \"https://example.test/\"], capability: http-probe.fetch}\n";

#[tokio::test]
async fn a_step_naming_a_login_the_secret_map_does_not_bind_to_its_call_is_refused() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, FETCH_WITH_LOGIN);
    fixture.log_in(&json!([WORKFLOW_LOGIN]), "http-probe.conditional-write", "");
    fixture
        .assert_login_refused(LOGIN_UNUSABLE, "fetch-for-chat-agent")
        .await;

    fixture.log_in(&json!([WORKFLOW_LOGIN]), "http-probe.fetch", "");
    assert!(fixture.refusals().await.is_empty());
}

#[tokio::test]
async fn a_step_naming_a_login_the_policy_forbids_its_person_is_refused() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, FETCH_WITH_LOGIN);
    let pick = json!([WORKFLOW_LOGIN]);
    fixture.log_in(&pick, "http-probe.fetch", LOGIN_FORBIDDEN);
    fixture
        .assert_login_refused(
            &format!("{LOGIN_UNUSABLE}: forbid no-login"),
            "fetch-for-chat-agent, no-login",
        )
        .await;

    fixture.log_in(&pick, "http-probe.fetch", "");
    assert!(fixture.refusals().await.is_empty());
}

#[tokio::test]
async fn a_step_naming_no_login_is_refused_when_the_policy_forbids_its_default() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, FETCH);
    let default = json!({"default": [WORKFLOW_LOGIN]});
    fixture.log_in(&default, "http-probe.fetch", LOGIN_FORBIDDEN);
    fixture
        .assert_login_refused(
            &format!("{LOGIN_CLOSED_HERE}: forbid no-login"),
            "fetch-for-chat-agent, no-login",
        )
        .await;

    fixture.log_in(&default, "http-probe.fetch", "");
    assert!(fixture.refusals().await.is_empty());
}

#[tokio::test]
async fn a_step_that_uses_no_login_passes_whatever_the_policy_says_of_logins() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, FETCH);
    fixture.log_in(&json!([]), "http-probe.conditional-write", LOGIN_FORBIDDEN);
    let report = crate::check(&fixture.config, None, Some(&fixture.workflows)).await;
    assert!(
        !report
            .problems
            .iter()
            .any(|problem| matches!(problem, crate::BrokerdError::Workflow(_))),
        "{report:?}"
    );
}

#[tokio::test]
async fn a_step_is_refused_when_its_command_has_no_login_or_only_one_to_name() {
    for (credentials, bound_to, told) in [
        (
            json!([WORKFLOW_LOGIN]),
            "http-probe.conditional-write",
            "this command's login isn't set up here",
        ),
        (
            json!({"pick": [WORKFLOW_LOGIN]}),
            "http-probe.fetch",
            "name a login with --secret",
        ),
    ] {
        let fixture = WorkflowFixture::new();
        fixture.write(MAPPED_SUBJECT, FETCH);
        fixture.log_in(&credentials, bound_to, "");
        let refusals = fixture.refusals().await;
        let [refusal] = refusals.as_slice() else {
            panic!("expected one refusal: {refusals:?}");
        };
        assert!(
            refusal.to_string().starts_with(&format!(
                "approve: fetch: grant: secret-unbound: login {WORKFLOW_LOGIN}: {told}; "
            )),
            "{refusal}"
        );
    }
}

#[tokio::test]
async fn a_step_naming_no_login_passes_with_the_one_pick_open_to_its_person() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, FETCH);
    let permit = LOGIN_FORBIDDEN
        .replace("no-login", "own-login")
        .replace("forbid", "permit");
    fixture.log_in(
        &json!({"pick": [WORKFLOW_LOGIN]}),
        "http-probe.fetch",
        &permit,
    );
    assert!(fixture.refusals().await.is_empty());
}

#[tokio::test]
async fn a_step_with_a_default_for_each_host_passes_while_one_of_them_is_open() {
    const OTHER: &str = "drn:secret:example/other";
    let defaults = json!({"default": [WORKFLOW_LOGIN, OTHER]});
    let forbid_other = LOGIN_FORBIDDEN
        .replace("no-login", "no-other")
        .replace(WORKFLOW_LOGIN, OTHER);
    for (policy, passes) in [
        (String::new(), true),
        (LOGIN_FORBIDDEN.to_owned(), true),
        (forbid_other.clone(), true),
        (format!("{LOGIN_FORBIDDEN}{forbid_other}"), false),
    ] {
        let fixture = WorkflowFixture::new();
        fixture.write(MAPPED_SUBJECT, FETCH);
        fixture.log_in(&defaults, "http-probe.fetch", &policy);
        fixture.add_login(OTHER, "http-probe.fetch", "other.test");
        let refusals = fixture.refusals().await;
        if passes {
            assert!(refusals.is_empty(), "{policy}: {refusals:?}");
            continue;
        }
        let [refusal] = refusals.as_slice() else {
            panic!("expected one refusal: {refusals:?}");
        };
        let told = refusal.to_string();
        assert!(
            told.starts_with(&format!(
                "approve: fetch: grant: secret-denied: login {WORKFLOW_LOGIN}, \
                 {OTHER}{LOGIN_CLOSED_HERE}: forbid no-login, no-other; "
            )) && told
                .ends_with("(policies that matched: fetch-for-chat-agent, no-login, no-other)"),
            "{told}"
        );
    }
}

#[test]
fn a_refused_vm_login_prints_which_one_failed() {
    use crate::workflows::{GrantRefusal, Refused};

    let refused = Refused::Grant(GrantRefusal::Login {
        denial: None,
        logins: vec![WORKFLOW_LOGIN.parse().expect("DRN")],
        reason: "secret-denied",
        policy_ids: Box::new(["fetch-for-chat-agent".to_owned()]),
        detail: Some(Box::new(dekopon_core::ProviderFailureDetail::new(
            "vm-precondition-failed",
            "runner bearer: secret-denied",
        ))),
    });
    assert!(refused.to_string().starts_with(&format!(
        "secret-denied: login {WORKFLOW_LOGIN}: vm-precondition-failed: runner bearer: secret-denied;"
    )));
}

#[tokio::test]
async fn an_unreadable_secret_map_leaves_step_logins_unchecked_and_says_so_once() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, &format!("{FETCH_WITH_LOGIN}{FETCH}"));
    for credentials in [json!([WORKFLOW_LOGIN]), json!([])] {
        fixture.log_in(&credentials, "http-probe.fetch", LOGIN_FORBIDDEN);
        fs::remove_file(fixture._root.path().join("secret-map.yaml")).expect("remove map");
        let report = crate::check(&fixture.config, None, Some(&fixture.workflows)).await;
        assert!(report.problems.is_empty(), "{report:?}");
        assert_eq!(
            report
                .warnings
                .iter()
                .filter(|warning| matches!(warning, crate::StartupWarning::CredentialsUnchecked))
                .count(),
            1,
            "{report:?}"
        );
    }
}

#[tokio::test]
async fn a_via_principal_that_two_identities_share_is_refused_as_grant() {
    use crate::workflows::{GrantRefusal, Refused};

    let fixture = WorkflowFixture::new();
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(&fixture.config).expect("read fixture config"))
            .expect("fixture config is JSON");
    document["identities"]
        .as_array_mut()
        .expect("identities list")
        .push(json!({
            "uid": current_uid() + 3,
            "principal": "gateway",
            "actor": {"type": "service", "principal": "gateway"},
            "attestor": {"namespaces": ["drn:slack:*:t0other:*"]}
        }));
    write_config(&fixture.config, &document);
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Grant(GrantRefusal::AmbiguousVia { via, identities: 2 })
                if via.as_str() == "gateway"
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn an_oversized_workflow_file_is_refused_as_a_workflow_file() {
    let fixture = WorkflowFixture::new();
    write_owner_only(
        &fixture.workflows.join("chat-agent.yaml"),
        &vec![b'#'; config::HARD_MAX_CONFIG_BYTES + 1],
    );
    let report = crate::check(&fixture.config, None, Some(&fixture.workflows)).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [crate::BrokerdError::WorkflowFile(
                crate::workflows::WorkflowFileError::Read(
                    dekopon_core::FileHygieneError::TooLarge { .. }
                )
            )]
        ),
        "{report:?}"
    );
}
