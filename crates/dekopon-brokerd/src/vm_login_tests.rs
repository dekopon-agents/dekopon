use std::{fs, os::unix::fs::PermissionsExt as _, path::PathBuf};

use dekopon_broker::{AssetInvocationResult, Attestation};
use dekopon_broker_host::{Streams, asset::AssetInputs};
use dekopon_broker_protocol::GenerationOutcome;
use dekopon_capability::InvocationOutcome;
use dekopon_core::{
    AttestedSubject, SecretDrn, SecretUseProposal,
    base64::{Engine as _, URL_SAFE_NO_PAD},
    error_chain,
};
use dekopon_test_support::{CaptureLayer, LoopbackServer, provider_fixture};
use serde_json::{Value, json};
use tokio::io::AsyncReadExt as _;
use tracing_subscriber::prelude::*;

use crate::{
    Candidate, CheckConfig, Mode,
    tests::{candidate_or_refusal, generation_invocation, write_config, write_owner_only},
};

const RUNNER: &str = "drn:secret:vm/runner";
const CLAUDE: &str = "drn:secret:anthropic/claude";
const TOKEN: &str = "sk-ant-oat01-made-up-token-do-not-use";
const RUNNER_TOKEN: &str = "made-up-runner-token";
const OPERATOR: &str = "This login needs the operator. Trying again won't help.";
const PUSH: &str = "x-dekopon-egress-push: ";
const EXACT_PATHS: &str = "        allowedPaths:
          - { match: exact, path: /v1/messages }
          - { match: exact, path: /v1/messages/count_tokens }
";

// The checked-in http-probe component stands in for the VM provider, which lives in its own
// repository; everything else is the documented example.
struct VmLogin {
    root: tempfile::TempDir,
}

impl VmLogin {
    fn new(runner: &str) -> Self {
        let login = Self {
            root: tempfile::tempdir().expect("configuration fixture"),
        };
        fs::set_permissions(login.root.path(), fs::Permissions::from_mode(0o700))
            .expect("private directory");
        let mut broker: Value = serde_yaml::from_str(
            &example("broker.yaml")
                .replace(" vm:", " http-probe:")
                .replace("runner.example.internal", runner),
        )
        .expect("the example decodes");
        broker["identities"][0]["uid"] = json!(crate::current_uid());
        broker["socketPath"] = json!("broker.sock");
        broker["providers"] =
            json!([
                fs::canonicalize(provider_fixture("http-probe-provider.wasm")).expect("component")
            ]);
        broker["capabilities"]["http-probe"]["capabilities"]["http-probe.fetch"]["constraints"]["http"]
            ["allowPlaintextLoopback"] = json!(true);
        write_config(&login.path("broker.yaml"), &broker);
        login.write("policies.cedar", &example("policies.cedar"));
        login.write("vm-runner", &format!("{RUNNER_TOKEN}\n"));
        login.write("claude", &format!("{TOKEN}\n"));
        let map = example("secret-map.yaml.example")
            .replace("runner.example.internal", runner)
            .replace(
                "/home/you/.config/dekopon",
                login.root.path().to_str().expect("UTF-8 path"),
            );
        login.write("secret-map.yaml", &map);
        login
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn write(&self, name: &str, contents: &str) {
        write_owner_only(&self.path(name), contents.as_bytes());
    }

    fn edit(&self, name: &str, from: &str, to: &str) {
        let before = fs::read_to_string(self.path(name)).expect("fixture reads");
        assert!(before.contains(from), "{name} has no {from:?}");
        self.write(name, &before.replace(from, to));
    }

    async fn boot(&self) -> Candidate {
        let (candidate, report) = candidate_or_refusal(&self.path("broker.yaml"), Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        candidate.expect("a clean boot has a broker")
    }

    async fn refusals(&self) -> [String; 2] {
        let path = self.path("broker.yaml");
        let checked = crate::check(CheckConfig::Materialized(&path), None, None).await;
        let (_, booted) = candidate_or_refusal(&path, Mode::Boot).await;
        [checked, booted].map(|report| {
            report
                .problems
                .iter()
                .map(|problem| error_chain(problem))
                .collect::<Vec<_>>()
                .join("\n")
        })
    }
}

fn example(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/vm-login")
        .join(name);
    fs::read_to_string(&path)
        .expect("example file")
        .replace("vm.exec", "http-probe.fetch")
        .replace(r#"Provider::"vm""#, r#"Provider::"http-probe""#)
}

fn response(body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

async fn exec(
    candidate: &Candidate,
    runner: &str,
    agent: &str,
    id: &str,
    secret_use: Option<SecretUseProposal>,
) -> (AssetInvocationResult, String) {
    let peer = &candidate.ready.identities[&crate::current_uid()];
    let mut request = generation_invocation(id, false);
    request.capability = "http-probe.fetch".parse().expect("capability");
    request.input = json!({
        "uri": format!("http://{runner}/v1/sessions/s-1/exec"),
        "method": "POST",
        "body": "{\"argv\":[\"claude\"],\"deadlineMs\":1000}",
    });
    request.secret_use = secret_use;
    let subject = "drn:slack:user:t0123abc:u0123abc".parse().expect("subject");
    let claim = Attestation::for_subject(
        AttestedSubject::one(subject).expect("one-form subject"),
        agent.parse().expect("agent"),
    )
    .bound_to(request.id.clone());
    let (stdout, mut reader) = tokio::net::UnixStream::pair().expect("stdout pair");
    let assets = AssetInputs {
        streams: Some(Streams {
            stdin: None,
            stdout: stdout.into_std().expect("std stream").into(),
        }),
        ..Default::default()
    };
    let mut output = String::new();
    let (result, read) = tokio::join!(
        candidate.ready.broker.invoke(
            &peer.context,
            peer.attestor.as_ref(),
            Some(&claim),
            request,
            assets
        ),
        reader.read_to_string(&mut output)
    );
    read.expect("provider output");
    (result.expect("the broker answers"), output)
}

fn push(request: &str) -> Option<Value> {
    let value = request.lines().find_map(|line| line.strip_prefix(PUSH))?;
    let encoded = value.strip_prefix("v1.").expect("versioned push");
    let json = URL_SAFE_NO_PAD.decode(encoded).expect("base64url push");
    Some(serde_json::from_slice(&json).expect("JSON push"))
}

#[tokio::test]
async fn one_agents_vm_commands_carry_the_documented_claude_login_and_anothers_do_not() {
    let runner = LoopbackServer::sequence([
        response("{}"),
        response("{}"),
        response("{}"),
        response(&json!({ "stdout": TOKEN }).to_string()),
    ]);
    let authority = runner.authority().to_owned();
    let login = VmLogin::new(&authority);
    let captured = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let broker = login.boot().await;
    let mut seen = String::new();

    let (result, output) = exec(&broker, &authority, "builder", "login-first", None).await;
    assert_eq!(result.result.outcome, InvocationOutcome::Succeeded);
    let request = runner.request_text();
    assert!(request.starts_with("POST /v1/sessions/s-1/exec HTTP/1.1\r\n"));
    assert!(request.contains(&format!("authorization: Bearer {RUNNER_TOKEN}")));
    let expected = |token: &str| {
        json!({
            "profile": CLAUDE,
            "cookies": [],
            "tokens": [{"token": token, "on": [{
                "form": "bearer",
                "host": "api.anthropic.com",
                "paths": ["/v1/messages", "/v1/messages/count_tokens"],
            }]}],
        })
    };
    assert_eq!(push(&request), Some(expected(TOKEN)));
    let header = request
        .lines()
        .find_map(|line| line.strip_prefix(PUSH))
        .expect("the push header")
        .to_owned();
    seen.push_str(&format!("{result:?}{output}"));

    let (result, output) = exec(&broker, &authority, "reviewer", "login-none", None).await;
    assert_eq!(result.result.outcome, InvocationOutcome::Succeeded);
    let request = runner.request_text();
    assert!(request.contains(&format!("authorization: Bearer {RUNNER_TOKEN}")));
    assert!(!request.contains("x-dekopon-egress-push"), "{request}");
    seen.push_str(&format!("{result:?}{output}"));

    let replaced = "sk-ant-oat01-made-up-replacement-token";
    login.write("claude", replaced);
    let (result, output) = exec(&broker, &authority, "builder", "login-replaced", None).await;
    assert_eq!(result.result.outcome, InvocationOutcome::Succeeded);
    assert_eq!(push(&runner.request_text()), Some(expected(replaced)));
    seen.push_str(&format!("{result:?}{output}"));

    login.write("claude", TOKEN);
    let (result, output) = exec(&broker, &authority, "builder", "login-echoed", None).await;
    assert_eq!(push(&runner.request_text()), Some(expected(TOKEN)));
    assert_eq!(result.result.outcome, InvocationOutcome::Denied);
    let detail = result.result.detail.as_ref().expect("echo denial");
    assert_eq!(
        detail.message.lines().next(),
        Some("POST /v1/sessions/s-1/exec: credentialed response echoed the credential")
    );
    seen.push_str(&format!("{result:?}{output}"));

    login.write("claude", &format!("{TOKEN} second-word"));
    let (result, output) = exec(&broker, &authority, "builder", "login-malformed", None).await;
    assert_eq!(result.result.outcome, InvocationOutcome::Failed);
    assert_eq!(result.result.error.as_deref(), Some("egress-invalid-token"));
    let detail = result.result.detail.as_ref().expect("a sentence");
    assert_eq!(detail.message, OPERATOR);
    let named = [("event", "broker_egress_push_failed"), ("profile", CLAUDE)];
    assert_eq!(captured.events_where("dekopon_broker", &named).len(), 1);
    seen.push_str(&format!("{result:?}{output}"));

    assert!(runner.recorded().is_empty(), "a refusal sends nothing");
    runner.join();
    seen.push_str(&captured.text());
    assert!(seen.contains("login-first"), "the capture saw the calls");
    for secret in [TOKEN, replaced, header.as_str()] {
        assert!(!seen.contains(secret), "{seen}");
    }
}

#[tokio::test]
async fn a_failed_vm_login_names_the_secret_that_failed_and_not_the_one_beside_it() {
    let runner = LoopbackServer::stalled();
    let authority = runner.authority().to_owned();
    let login = VmLogin::new(&authority);
    let captured = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let broker = login.boot().await;
    for (id, file, contents, event, blamed) in [
        (
            "profile-missing",
            "claude",
            None,
            "broker_secret_resolution_failed",
            CLAUDE,
        ),
        (
            "runner-short",
            "vm-runner",
            Some("made-up"),
            "broker_secret_credential_failed",
            RUNNER,
        ),
    ] {
        let before = fs::read_to_string(login.path(file)).expect("a good login");
        match contents {
            Some(contents) => login.write(file, contents),
            None => fs::remove_file(login.path(file)).expect("remove the login"),
        }
        let (result, _) = exec(&broker, &authority, "builder", id, None).await;
        assert_eq!(result.result.outcome, InvocationOutcome::Failed);
        assert_eq!(result.result.detail.expect("a sentence").message, OPERATOR);
        let events = captured.events_where("dekopon_broker", &[("event", event)]);
        assert_eq!(events.len(), 1, "{id}: {}", captured.text());
        assert_eq!(events[0].field("secret"), Some(blamed));
        login.write(file, &before);
    }
    assert!(runner.recorded().is_empty());
}

#[tokio::test]
async fn a_short_vm_login_is_good_and_a_two_word_one_is_named_by_check_and_boot() {
    let login = VmLogin::new("127.0.0.1:9");
    let path = login.path("broker.yaml");
    login.write("claude", "short");
    let checked = crate::check(CheckConfig::Materialized(&path), None, None).await;
    assert!(checked.problems.is_empty(), "{checked:?}");
    login.write("claude", &format!("{TOKEN} second-word"));
    let checked = crate::check(CheckConfig::Materialized(&path), None, None).await;
    let [problem] = checked.problems.as_slice() else {
        panic!("one bad login: {checked:?}");
    };
    let (candidate, booted) = candidate_or_refusal(&path, Mode::Boot).await;
    assert!(candidate.is_some(), "a bad login still serves: {booted:?}");
    let [crate::StartupWarning::SecretLint(warning)] = booted.warnings.as_slice() else {
        panic!("one bad login: {booted:?}");
    };
    for text in [&error_chain(problem), warning] {
        assert!(text.contains(CLAUDE), "{text}");
        assert!(text.contains("one printable ASCII token"), "{text}");
        assert!(!text.contains(TOKEN), "{text}");
    }
}

#[tokio::test]
async fn a_reload_names_a_login_that_went_bad_once_and_still_serves() {
    let login = VmLogin::new("127.0.0.1:9");
    let owner = crate::Coordination::new(login.path("broker.yaml"), login.boot().await);
    let digest = owner.active().digest.clone();
    login.write("claude", &format!("{TOKEN} second-word"));
    login.edit(
        "secret-map.yaml",
        "mapRevision: vm-login",
        "mapRevision: next",
    );
    let captured = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let (next, outcome) =
        crate::tests::digest_outcome(owner.prepare(&digest, crate::current_uid()).await);
    assert_eq!(outcome, GenerationOutcome::Prepared);
    let applied = owner.commit(&next, crate::current_uid()).outcome;
    assert_eq!(applied, GenerationOutcome::Applied);
    let polled = crate::tests::digest_outcome(owner.prepare(&next, crate::current_uid()).await);
    assert_eq!(polled, (next, GenerationOutcome::Active));
    let warnings = captured.events_where("dekopon_brokerd::audit", &[("reason", "secret-lint")]);
    assert_eq!(warnings.len(), 1, "{}", captured.text());
    assert!(captured.text().contains(CLAUDE));
    assert!(!captured.text().contains(TOKEN));
}

#[tokio::test]
async fn cedar_still_decides_whether_the_agent_gets_its_login() {
    let runner = LoopbackServer::once(&response("{}"));
    let authority = runner.authority().to_owned();
    let login = VmLogin::new(&authority);
    login.edit(
        "policies.cedar",
        r#"context.selection == "egress""#,
        r#"context.selection == "default""#,
    );
    let broker = login.boot().await;

    let (result, _) = exec(&broker, &authority, "builder", "login-forbidden", None).await;
    assert_eq!(result.result.outcome, InvocationOutcome::Failed);
    assert_eq!(result.result.error.as_deref(), Some("egress-denied"));
    assert!(runner.recorded().is_empty());

    let (result, _) = exec(&broker, &authority, "reviewer", "login-unruled", None).await;
    assert_eq!(result.result.outcome, InvocationOutcome::Succeeded);
    assert!(!runner.request_text().contains("x-dekopon-egress-push"));
    runner.join();
}

#[tokio::test]
async fn an_agent_that_names_the_vm_login_itself_is_refused() {
    let runner = LoopbackServer::stalled();
    let authority = runner.authority().to_owned();
    let login = VmLogin::new(&authority);
    login.edit(
        "policies.cedar",
        r#"@id("alice-pushes-the-claude-login")"#,
        r#"@id("alice-may-name-any-secret")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"secret.use",
       resource);

@id("alice-pushes-the-claude-login")"#,
    );
    let broker = login.boot().await;
    let secret: SecretDrn = CLAUDE.parse().expect("DRN");
    for (index, proposal) in [
        SecretUseProposal::VmPreconditions {
            secret: secret.clone(),
            preconditions: vec![dekopon_core::VmPrecondition {
                name: "site".into(),
                secret: secret.clone(),
            }],
        },
        SecretUseProposal::HttpBearer {
            secret: secret.clone(),
        },
        SecretUseProposal::HttpBot {
            secret: secret.clone(),
        },
        SecretUseProposal::HttpHeader {
            secret: secret.clone(),
        },
        SecretUseProposal::HttpBasic {
            secret,
            username: "claude".to_owned(),
        },
    ]
    .into_iter()
    .enumerate()
    {
        for agent in ["builder", "reviewer"] {
            let id = format!("login-named-{agent}-{index}");
            let (result, _) = exec(&broker, &authority, agent, &id, Some(proposal.clone())).await;
            assert_eq!(result.result.outcome, InvocationOutcome::Denied, "{id}");
        }
    }
    assert!(runner.recorded().is_empty());
}

#[tokio::test]
async fn check_boot_and_reload_suggest_the_correct_runner_prefix() {
    let login = VmLogin::new("127.0.0.1:1");
    let path = login.path("broker.yaml");
    let active = login.boot().await;
    login.edit("secret-map.yaml", "/v1/sessions", "/v1/sessions/");
    login.edit("secret-map.yaml", "/v1/messages", "/v1//messages");

    for report in [
        crate::check(&path, None, None).await,
        candidate_or_refusal(&path, Mode::Boot).await.1,
        candidate_or_refusal(&path, Mode::Reload(&active)).await.1,
    ] {
        let [crate::BrokerdError::Secrets(crate::SecretMapError::Validation { problems })] =
            report.problems.as_slice()
        else {
            panic!("expected secret map conflicts: {report:?}");
        };
        assert_eq!(
            problems,
            &[
                r#"drn:secret:vm/runner binding #1 is invalid: segmentPrefix "/v1/sessions/" ends in a slash. Use "/v1/sessions" instead."#,
                "drn:secret:anthropic/claude binding #1 is invalid: secret path is not canonical",
            ]
        );
    }
}

#[tokio::test]
async fn the_config_check_names_a_vm_login_that_is_not_held_to_exact_paths() {
    let binding = "drn:secret:anthropic/claude binding #1 is invalid";
    for (paths, problem) in [
        ("", binding),
        ("        allowedPaths: []\n", binding),
        (
            "        allowedPaths: [{ match: segmentPrefix, path: / }]\n",
            binding,
        ),
        (
            "        allowedPaths:\n          - { match: exact, path: /v1/messages }\n          - { match: segmentPrefix, path: /v1 }\n",
            binding,
        ),
        (
            "        allowedPaths: [{ match: exact, path: /v1/messages }]\n      - id: claude-elsewhere\n        capabilities: [http-probe.fetch]\n        sink: httpBearer\n        allowedHosts: [api.anthropic.com]\n        allowedMethods: [POST]\n        allowedPaths: [{ match: exact, path: /v1/messages }]\n",
            "drn:secret:anthropic/claude has a vmEgressProfile binding",
        ),
    ] {
        let login = VmLogin::new("127.0.0.1:1");
        assert_eq!(login.refusals().await, ["", ""], "the example is clean");
        login.edit("secret-map.yaml", EXACT_PATHS, paths);
        for refusal in login.refusals().await {
            assert!(refusal.contains(problem), "{paths:?}: {refusal}");
            assert!(!refusal.contains("drn:secret:vm/runner"), "{refusal}");
            assert!(!refusal.contains(TOKEN));
        }
    }
}

#[tokio::test]
async fn boot_and_reload_name_every_removed_vm_login_setting() {
    use crate::token_issuer::SignedJwtConfigError;

    let login = VmLogin::new("127.0.0.1:9");
    let active = login.boot().await;
    let config = login.path("broker.yaml");
    login.write(
        "secret-map.yaml",
        r#"apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: obsolete
secrets:
  - drn: drn:secret:example/site
    source:
      kind: signedJwt
      runnerSecret: drn:secret:vm/runner
      helper: {}
    bindings:
      - sink: vmExecStdin
"#,
    );
    for mode in [Mode::Boot, Mode::Reload(&active)] {
        let (candidate, report) = candidate_or_refusal(&config, mode).await;
        assert!(candidate.is_none());
        assert!(report.problems.iter().any(|error| matches!(error,
            crate::BrokerdError::Secrets(crate::secrets::SecretMapError::SignedJwtValidation { jwt_problems, .. })
            if matches!(jwt_problems.iter()
                .filter_map(|problem| std::error::Error::source(problem)?.downcast_ref::<SignedJwtConfigError>())
                .collect::<Vec<_>>().as_slice(),
                [SignedJwtConfigError::RunnerRemoved, SignedJwtConfigError::HelperRemoved, SignedJwtConfigError::StdinRemoved])
        )), "{report:?}");
    }
}
