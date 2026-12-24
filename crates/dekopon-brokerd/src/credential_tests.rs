use std::{fs, os::unix::fs::PermissionsExt as _, path::PathBuf};

use dekopon_broker::{
    AssetInvocationResult, Attestation, CredentialProblem, CredentialRole, CredentialWarning,
};
use dekopon_broker_host::{Streams, asset::AssetInputs};
use dekopon_capability::InvocationOutcome;
use dekopon_core::{AttestedSubject, SecretUseProposal, error_chain};
use dekopon_policy::PolicyBuildError;
use dekopon_test_support::{CaptureLayer, LoopbackServer, provider_fixture};
use serde_json::{Value, json};
use tracing_subscriber::prelude::*;

use crate::{
    BrokerdError, CONTROL_RELOAD_HTTPS_PIN, Candidate, CheckReport, ConfigError, Coordination,
    Mode,
    test_tls::{TestTls, TokenApi, response},
    tests::{candidate_or_refusal, generation_invocation, write_config, write_owner_only},
};

const APP_A: &str = "drn:secret:example/app-a";
const APP_B: &str = "drn:secret:example/app-b";
const LOGIN: &str = "drn:secret:example/login";
const TOKEN: &str = "made-up-app-a-token";
const FETCH: &str = "/capabilities/http-probe/capabilities/http-probe.fetch";
const POLICIES: &str = r#"
@id("prompt")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"reader")
when { context.via == "gateway" };

@id("fetch")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"http-probe.fetch",
       resource == Dekopon::Provider::"http-probe")
when { context.via == "gateway" && context.agent == "reader" };
"#;

struct Deployment {
    root: tempfile::TempDir,
    authority: String,
    document: Value,
    secrets: Vec<Value>,
    policies: String,
}

impl Deployment {
    fn new(authority: &str) -> Self {
        let root = tempfile::tempdir().expect("deployment root");
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).expect("private root");
        write_owner_only(
            &root.path().join("http-probe.wasm"),
            &fs::read(provider_fixture("http-probe-provider.wasm")).expect("provider fixture"),
        );
        write_owner_only(&root.path().join("app-a"), TOKEN.as_bytes());
        let document = json!({
            "apiVersion": crate::config::CONFIG_API_VERSION,
            "socketPath": "broker.sock",
            "policiesPath": "policies.cedar",
            "secretMapPath": "secret-map.yaml",
            "providers": ["http-probe.wasm"],
            "identities": [{
                "uid": crate::current_uid(),
                "principal": "gateway",
                "actor": {"type": "service", "principal": "gateway"},
                "attestor": {"namespaces": ["drn:slack:*:t0123abc:*"]}
            }],
            "principals": {"alice": {"subjects": ["drn:slack:user:t0123abc:u0123abc"]}},
            "agents": {"reader": {"credentials": {"http-probe": [APP_A]}}},
            "capabilities": {"http-probe": {
                "constraints": {"timeoutMs": 5_000, "http": {
                    "allowedHosts": [authority], "allowedMethods": ["GET"], "maxRequests": 1,
                    "maxRequestBytes": 4096, "maxResponseBytes": 4096,
                    "allowPlaintextLoopback": true
                }},
                "capabilities": {"http-probe.fetch": {}}
            }}
        });
        let mut deployment = Self {
            root,
            authority: authority.to_owned(),
            document,
            secrets: Vec::new(),
            policies: POLICIES.to_owned(),
        };
        deployment.bind(APP_A, &[("app-a", "httpBearer", None)]);
        deployment.write();
        deployment
    }

    fn config(&self) -> PathBuf {
        self.root.path().join("broker.yaml")
    }

    fn bind(&mut self, secret: &str, bindings: &[(&str, &str, Option<&str>)]) {
        self.secrets.push(json!({
            "drn": secret,
            "source": {"kind": "secureFile", "path": self.root.path().join("app-a")},
            "destinations": [self.authority],
            "bindings": bindings.iter().map(|(id, sink, username)| json!({
                "id": id, "capabilities": ["http-probe.fetch"], "sink": sink,
                "basicUsername": username,
                "allowedHosts": [self.authority], "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "exact", "path": "/private"}]
            })).collect::<Vec<_>>()
        }));
    }

    fn list(&mut self, agent: &str, credentials: Value) {
        self.document["agents"][agent] = json!({ "credentials": credentials });
    }

    fn write(&self) {
        write_owner_only(
            &self.root.path().join("secret-map.yaml"),
            &serde_json::to_vec(&json!({
                "apiVersion": crate::SECRET_MAP_API_VERSION,
                "mapRevision": "fixture",
                "secrets": self.secrets
            }))
            .expect("secret map serializes"),
        );
        write_owner_only(
            &self.root.path().join("policies.cedar"),
            self.policies.as_bytes(),
        );
        write_config(&self.config(), &self.document);
    }

    async fn booted(&self) -> Candidate {
        let (candidate, report) = candidate_or_refusal(&self.config(), Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        candidate.expect("a clean boot has a broker")
    }
}

async fn refusals(edit: impl FnOnce(&mut Deployment)) -> (Deployment, [CheckReport; 2]) {
    let mut deployment = Deployment::new("127.0.0.1:9");
    let active = deployment.booted().await;
    edit(&mut deployment);
    deployment.write();
    let path = deployment.config();
    let mut reports = Vec::new();
    for mode in [Mode::Boot, Mode::Reload(&active)] {
        let (candidate, report) = candidate_or_refusal(&path, mode).await;
        assert!(candidate.is_none(), "a refused configuration has no broker");
        reports.push(report);
    }
    (deployment, reports.try_into().expect("boot and reload"))
}

async fn assert_retired_key(edit: impl FnOnce(&mut Deployment), key: &str, setting: &str) {
    let (deployment, reports) = refusals(edit).await;
    for report in reports {
        let [problem @ BrokerdError::Config(ConfigError::RetiredKeys { keys, .. })] =
            report.problems.as_slice()
        else {
            panic!("expected one retired-key refusal: {report:?}");
        };
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].file, deployment.config());
        assert_eq!(keys[0].key, key);
        let message = error_chain(problem);
        for part in [
            deployment.config().to_str().expect("UTF-8 path"),
            setting,
            "move it to `agents.<id>.credentials`",
        ] {
            assert!(message.contains(part), "{part}: {message}");
        }
        assert!(!message.contains(key), "{message}");
    }
}

async fn assert_list_problem(
    edit: impl FnOnce(&mut Deployment),
    expected: CredentialProblem,
    key: &str,
) {
    let (deployment, reports) = refusals(edit).await;
    for report in reports {
        let [problem @ BrokerdError::Credentials { problems }] = report.problems.as_slice() else {
            panic!("expected one credential-list refusal: {report:?}");
        };
        assert_eq!(problems.len(), 1);
        assert_eq!(problems[0].problem, expected);
        assert_eq!(problems[0].file, deployment.config());
        let message = error_chain(problem);
        assert!(
            message.starts_with(&format!("{}: {key}", deployment.config().display())),
            "{message}"
        );
    }
}

fn default_secret() -> Value {
    json!({"drn": APP_A, "sink": "httpBearer"})
}

#[tokio::test]
async fn a_capability_naming_a_default_credential_is_refused_at_boot_and_reload() {
    assert_retired_key(
        |deployment| {
            deployment.document.pointer_mut(FETCH).expect("capability")["defaultSecretUse"] =
                default_secret();
        },
        "capabilities.http-probe.capabilities.http-probe.fetch.defaultSecretUse",
        "capabilities.<provider>.capabilities.<capability>.defaultSecretUse",
    )
    .await;
}

#[tokio::test]
async fn a_provider_block_naming_a_default_credential_is_refused_at_boot_and_reload() {
    assert_retired_key(
        |deployment| {
            deployment.document["capabilities"]["http-probe"]["defaultSecretUse"] =
                default_secret();
        },
        "capabilities.http-probe.defaultSecretUse",
        "capabilities.<provider>.defaultSecretUse",
    )
    .await;
}

#[tokio::test]
async fn an_agent_swapping_credentials_is_refused_at_boot_and_reload() {
    assert_retired_key(
        |deployment| {
            deployment.document["agents"]["reader"]["secrets"] = json!({ APP_A: APP_B });
        },
        "agents.reader.secrets",
        "agents.<id>.secrets",
    )
    .await;
}

#[tokio::test]
async fn an_egress_profile_naming_agents_is_refused_at_boot_and_reload() {
    assert_retired_key(
        |deployment| {
            deployment.document.pointer_mut(FETCH).expect("capability")["egressProfile"] =
                json!({"drn": LOGIN, "agents": ["reader"]});
        },
        "capabilities.http-probe.capabilities.http-probe.fetch.egressProfile.agents",
        "capabilities.<provider>.capabilities.<capability>.egressProfile.agents",
    )
    .await;
}

#[tokio::test]
async fn overlapping_defaults_are_refused_at_boot_and_reload() {
    assert_list_problem(
        |deployment| {
            deployment.bind(APP_B, &[("app-b", "httpBearer", None)]);
            deployment.list("reader", json!({"http-probe": {"default": [APP_A, APP_B]}}));
        },
        CredentialProblem::OverlappingDefaults {
            agent: "reader".parse().expect("agent"),
            provider: "http-probe".parse().expect("provider"),
            secrets: [APP_A, APP_B]
                .map(|secret| secret.parse().expect("DRN"))
                .to_vec(),
            capabilities: vec!["http-probe.fetch".parse().expect("capability")],
        },
        "agents.reader.credentials.http-probe.default",
    )
    .await;
}

fn list_an_ambiguous_entry(deployment: &mut Deployment) {
    deployment.bind(
        APP_B,
        &[
            ("app-b-x", "httpBasic", Some("x")),
            ("app-b-y", "httpBasic", Some("y")),
        ],
    );
    deployment.list("reader", json!({"http-probe": [APP_A, APP_B]}));
}

#[tokio::test]
async fn an_entry_bound_twice_for_one_capability_is_refused_at_boot_and_reload() {
    assert_list_problem(
        list_an_ambiguous_entry,
        CredentialProblem::AmbiguousCredential {
            agent: "reader".parse().expect("agent"),
            provider: "http-probe".parse().expect("provider"),
            secret: APP_B.parse().expect("DRN"),
            capabilities: vec!["http-probe.fetch".parse().expect("capability")],
        },
        "agents.reader.credentials.http-probe",
    )
    .await;
}

#[tokio::test]
async fn an_egress_profile_no_agent_lists_is_refused_at_boot_and_reload() {
    assert_list_problem(
        |deployment| {
            deployment.document.pointer_mut(FETCH).expect("capability")["egressProfile"] =
                json!({"drn": LOGIN});
        },
        CredentialProblem::UnlistedEgressProfile {
            provider: "http-probe".parse().expect("provider"),
            capability: "http-probe.fetch".parse().expect("capability"),
            secret: LOGIN.parse().expect("DRN"),
        },
        "capabilities.http-probe.capabilities.http-probe.fetch.egressProfile",
    )
    .await;
}

#[tokio::test]
async fn an_unknown_provider_with_an_empty_list_is_refused_at_boot_and_reload() {
    assert_list_problem(
        |deployment| {
            deployment.document["agents"]["reader"]["credentials"]["absent"] = json!([]);
        },
        CredentialProblem::UnknownProvider {
            agent: "reader".parse().expect("agent"),
            provider: "absent".parse().expect("provider"),
        },
        "agents.reader.credentials.absent",
    )
    .await;
}

#[tokio::test]
async fn every_retired_key_is_named_with_the_fragment_that_holds_it() {
    let deployment = Deployment::new("127.0.0.1:9");
    let root = deployment.root.path();
    let directory = root.join("broker.d");
    fs::create_dir(&directory).expect("fragment directory");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).expect("private directory");
    let mut base = deployment.document.clone();
    let keys = base.as_object_mut().expect("document");
    let mut agents = keys.remove("agents").expect("agents");
    let mut capabilities = keys.remove("capabilities").expect("capabilities");
    agents["reader"] = json!({"secrets": { APP_A: APP_B }});
    capabilities["http-probe"]["defaultSecretUse"] = default_secret();
    write_config(&directory.join("10-base.yaml"), &base);
    write_config(
        &directory.join("20-agents.yaml"),
        &json!({"agents": agents}),
    );
    write_config(
        &directory.join("30-capabilities.yaml"),
        &json!({"capabilities": capabilities}),
    );

    let (_, report) = candidate_or_refusal(&directory, Mode::Boot).await;

    let [BrokerdError::Config(ConfigError::RetiredKeys { keys, .. })] = report.problems.as_slice()
    else {
        panic!("expected one refusal naming both keys: {report:?}");
    };
    assert_eq!(
        keys.iter()
            .map(|key| (key.file.clone(), key.key.as_str()))
            .collect::<Vec<_>>(),
        [
            (directory.join("20-agents.yaml"), "agents.reader.secrets"),
            (
                directory.join("30-capabilities.yaml"),
                "capabilities.http-probe.defaultSecretUse"
            ),
        ]
    );
}

#[tokio::test]
async fn a_list_problem_names_the_fragment_that_holds_the_list() {
    let mut deployment = Deployment::new("127.0.0.1:9");
    let root = deployment.root.path().to_path_buf();
    let directory = root.join("broker.d");
    fs::create_dir(&directory).expect("fragment directory");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).expect("private directory");
    deployment.document["agents"]["reader"]["credentials"]["absent"] = json!([]);
    for (key, path) in [
        ("secretMapPath", "secret-map.yaml"),
        ("socketPath", "broker.sock"),
    ] {
        deployment.document[key] = json!(root.join(path));
    }
    deployment.document["providers"] = json!([root.join("http-probe.wasm")]);
    let keys = deployment.document.as_object_mut().expect("document");
    keys.remove("policiesPath");
    let agents = keys.remove("agents").expect("agents");
    write_config(&directory.join("10-base.yaml"), &deployment.document);
    write_owner_only(&directory.join("policies.cedar"), POLICIES.as_bytes());
    write_config(
        &directory.join("20-agents.yaml"),
        &json!({"agents": agents}),
    );

    let (_, report) = candidate_or_refusal(&directory, Mode::Boot).await;

    let [BrokerdError::Credentials { problems }] = report.problems.as_slice() else {
        panic!("expected one credential-list refusal: {report:?}");
    };
    assert_eq!(problems[0].file, directory.join("20-agents.yaml"));
}

async fn fetch(
    candidate: &Candidate,
    authority: &str,
    id: &str,
    secret: Option<&str>,
) -> AssetInvocationResult {
    let input = json!({"uri": format!("http://{authority}/private")});
    fetch_input(candidate, id, input, secret).await
}

async fn fetch_input(
    candidate: &Candidate,
    id: &str,
    input: Value,
    secret: Option<&str>,
) -> AssetInvocationResult {
    let peer = &candidate.ready.identities[&crate::current_uid()];
    let mut request = generation_invocation(id, false);
    request.capability = "http-probe.fetch".parse().expect("capability");
    request.input = input;
    request.secret_use = secret.map(|secret| SecretUseProposal::HttpBearer {
        secret: secret.parse().expect("DRN"),
    });
    let claim = Attestation::for_subject(
        AttestedSubject::one("drn:slack:user:t0123abc:u0123abc".parse().expect("subject"))
            .expect("one-form subject"),
        "reader".parse().expect("agent"),
    )
    .bound_to(request.id.clone());
    let (stdout, _reader) = std::os::unix::net::UnixStream::pair().expect("stdout pair");
    let assets = AssetInputs {
        streams: Some(Streams {
            stdin: None,
            stdout: stdout.into(),
        }),
        ..Default::default()
    };
    candidate
        .ready
        .broker
        .invoke(
            &peer.context,
            peer.attestor.as_ref(),
            Some(&claim),
            request,
            assets,
        )
        .await
        .expect("the broker answers")
}

async fn assert_refused_reload_keeps_the_old_lists(edit: impl FnOnce(&mut Deployment)) {
    let upstream = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
    );
    let authority = upstream.authority().to_owned();
    let mut deployment = Deployment::new(&authority);
    let owner = Coordination::new(deployment.config(), deployment.booted().await);
    let digest = owner.active().digest.clone();
    edit(&mut deployment);
    deployment.write();

    assert_eq!(
        crate::tests::reloaded(&owner).await,
        (digest.clone(), crate::tests::Reload::Refused)
    );

    assert_eq!(owner.active().digest, digest);
    let served = fetch(&owner.active(), &authority, "after-refused-reload", None).await;
    assert_eq!(served.result.outcome, InvocationOutcome::Succeeded);
    assert!(
        upstream
            .request_text()
            .contains(&format!("authorization: Bearer {TOKEN}"))
    );
    upstream.join();
}

#[tokio::test]
async fn a_reload_adding_an_ambiguous_entry_is_refused_and_the_old_lists_still_apply() {
    assert_refused_reload_keeps_the_old_lists(list_an_ambiguous_entry).await;
}

#[tokio::test]
async fn a_reload_adding_an_overlapping_default_is_refused_and_the_old_lists_still_apply() {
    assert_refused_reload_keeps_the_old_lists(|deployment| {
        deployment.bind(APP_B, &[("app-b", "httpBearer", None)]);
        deployment.list("reader", json!({"http-probe": {"default": [APP_A, APP_B]}}));
    })
    .await;
}

#[tokio::test]
async fn unlisted_unbound_and_unknown_agent_warn_at_boot_and_reload_and_fail_check() {
    let mut deployment = Deployment::new("127.0.0.1:9");
    let active = deployment.booted().await;
    deployment.bind(APP_B, &[("app-b", "httpBearer", None)]);
    deployment.list(
        "reader",
        json!({"http-probe": [APP_A, "drn:secret:example/not-yet"]}),
    );
    deployment.list("ghost", json!({"http-probe": []}));
    deployment.write();
    let expected = [
        CredentialWarning::Unbound {
            agent: "reader".parse().expect("agent"),
            provider: "http-probe".parse().expect("provider"),
            role: CredentialRole::Pick,
            secret: "drn:secret:example/not-yet".parse().expect("DRN"),
        },
        CredentialWarning::UnknownAgent {
            agent: "ghost".parse().expect("agent"),
        },
        CredentialWarning::Unlisted {
            secret: APP_B.parse().expect("DRN"),
        },
    ];

    for mode in [Mode::Boot, Mode::Reload(&active)] {
        let (candidate, report) = candidate_or_refusal(&deployment.config(), mode).await;
        assert!(report.problems.is_empty(), "{report:?}");
        let candidate = candidate.expect("warnings still serve");
        let captured = CaptureLayer::new();
        tracing::subscriber::with_default(
            tracing_subscriber::registry().with(captured.clone()),
            || candidate.ready.policy_loaded(),
        );
        let warned = captured.events_where(
            "dekopon_brokerd::audit",
            &[("audit.event", "config.startup.warning")],
        );
        assert_eq!(
            warned
                .iter()
                .map(|record| record.field("reason").expect("a reason"))
                .collect::<Vec<_>>(),
            ["unbound-credential", "unknown-agent", "unlisted-credential"]
        );
        assert_eq!(
            captured
                .events_where(
                    "dekopon_broker::audit",
                    &[("audit.event", "broker.credential.access.row")]
                )
                .len(),
            4,
            "three credentials, and the one agent with a capability and no default: {}",
            captured.events_text()
        );
    }

    let checked = crate::check(deployment.config(), None, None).await;
    let problems = checked
        .problems
        .iter()
        .map(|problem| {
            let BrokerdError::CredentialAccess(warning) = problem else {
                panic!("only credential warnings: {problem:?}");
            };
            warning.clone()
        })
        .collect::<Vec<_>>();
    assert_eq!(problems, expected);
}

#[tokio::test]
async fn check_still_reports_an_unknown_agent_when_the_secret_map_cannot_be_read() {
    let mut deployment = Deployment::new("127.0.0.1:9");
    deployment.list("typo", json!({"http-probe": [APP_A]}));
    deployment.document["secretMapPath"] = json!("absent.yaml");
    deployment.write();

    let checked = crate::check(deployment.config(), None, None).await;

    assert!(
        checked.problems.iter().any(|problem| matches!(
            problem,
            BrokerdError::CredentialAccess(CredentialWarning::UnknownAgent { agent })
                if agent.as_str() == "typo"
        )),
        "{:?}",
        checked.problems
    );
}

#[tokio::test]
async fn a_listed_credential_awaiting_its_binding_may_be_named_in_policy_but_not_used() {
    const PENDING: &str = "drn:secret:example/not-yet";
    let permit = |secret: &str| {
        format!(
            r#"{POLICIES}
@id("pending")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"{secret}");"#
        )
    };
    let mut deployment = Deployment::new("127.0.0.1:9");
    let active = deployment.booted().await;
    deployment.list("reader", json!({"http-probe": [APP_A, PENDING]}));
    deployment.policies = permit(PENDING);
    deployment.write();
    for mode in [Mode::Boot, Mode::Reload(&active)] {
        let (candidate, report) = candidate_or_refusal(&deployment.config(), mode).await;
        assert!(report.problems.is_empty(), "{report:?}");
        let candidate = candidate.expect("a pending binding serves");
        let access = candidate.ready.credential_access.as_ref().expect("a table");
        assert!(
            matches!(
                access.warnings.as_slice(),
                [CredentialWarning::Unbound { secret, .. }] if secret.as_str() == PENDING
            ),
            "{access}"
        );
        let refused = fetch(&candidate, "127.0.0.1:9", "pending", Some(PENDING)).await;
        assert_eq!(refused.result.outcome, InvocationOutcome::Denied);
        assert_eq!(refused.result.error.as_deref(), Some("secret-denied"));
    }

    deployment.policies = permit("drn:secret:example/nowhere");
    deployment.write();
    for mode in [Mode::Boot, Mode::Reload(&active)] {
        let (candidate, report) = candidate_or_refusal(&deployment.config(), mode).await;
        assert!(candidate.is_none());
        assert!(
            matches!(
                report.problems.as_slice(),
                [BrokerdError::Policy {
                    source: PolicyBuildError::UnknownSecret { secret, .. },
                    ..
                }] if secret == "drn:secret:example/nowhere"
            ),
            "{report:?}"
        );
    }
}

#[tokio::test]
async fn a_header_secret_reaches_only_its_bound_host_under_the_operators_name() {
    let tls = TestTls::new();
    let api = TokenApi::serving(
        &tls,
        vec![response("200 OK", "{}"), response("200 OK", "{}")],
    );
    let address: std::net::SocketAddr = api
        .endpoint
        .strip_prefix("https://")
        .expect("TLS endpoint")
        .parse()
        .expect("address");
    let authority = format!("localhost:{}", address.port());
    let pin =
        dekopon_http_host::LoopbackHttpsPin::new(&authority, address, tls.ca_pem.into_bytes())
            .expect("pin");
    let outside = LoopbackServer::stalled();
    let mut deployment = Deployment::new(&authority);
    deployment.document["capabilities"]["http-probe"]["constraints"]["http"]["allowedHosts"] =
        json!([authority, outside.authority()]);
    let binding = &mut deployment.secrets[0]["bindings"][0];
    binding["sink"] = json!("httpHeader");
    binding["header"] = json!("X-Subscription-Token");
    deployment.policies.push_str(
        r#"
@id("only-header-secrets")
forbid(principal, action == Dekopon::Action::"secret.use", resource)
unless { context.sink == "httpHeader" };
"#,
    );
    deployment.write();
    let candidate = CONTROL_RELOAD_HTTPS_PIN
        .scope(pin, deployment.booted())
        .await;
    let access = candidate.ready.credential_access.as_ref().expect("a table");
    assert!(
        access
            .to_string()
            .contains("\n  capability\thttp-probe.fetch\thttpHeader x-subscription-token\n"),
        "{access}"
    );
    let captured = CaptureLayer::new();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let uri = format!("https://{authority}/private");

    let served = fetch_input(&candidate, "header-served", json!({"uri": uri}), None).await;
    let forged = fetch_input(
        &candidate,
        "header-forged",
        json!({"uri": uri, "headers": [{"name": "X-SUBSCRIPTION-TOKEN", "value": "forged"}]}),
        None,
    )
    .await;
    let strayed = fetch(&candidate, outside.authority(), "header-strayed", None).await;

    assert_eq!(served.result.outcome, InvocationOutcome::Succeeded);
    let request = api
        .requests
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("one request");
    let request = String::from_utf8(request).expect("UTF-8 request");
    assert!(
        request.contains(&format!("\r\nx-subscription-token: {TOKEN}\r\n")),
        "{request}"
    );
    assert!(
        !request.to_ascii_lowercase().contains("authorization"),
        "{request}"
    );
    for refused in [&forged, &strayed] {
        assert_ne!(
            refused.result.outcome,
            InvocationOutcome::Succeeded,
            "{refused:?}"
        );
    }
    assert!(api.requests.try_recv().is_err(), "a forged header was sent");
    assert!(outside.recorded().is_empty());
    let telemetry = captured.text();
    assert!(telemetry.contains(&uri), "{telemetry}");
    assert!(!telemetry.contains(TOKEN), "{telemetry}");
    let results = format!("{served:?}{forged:?}{strayed:?}");
    assert!(!results.contains(TOKEN), "{results}");
}
