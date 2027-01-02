use std::{collections::BTreeMap, sync::Arc};

use dekopon_broker_host::BrokerHostError;
use dekopon_broker_host::BrokerHostLimits;
use dekopon_capability::{
    ChatSlot, ExecutionConstraints, HttpConstraints, RequestTemplate, StorageAccess,
    StorageConstraints, StorageInterface, StorageScope,
};
use dekopon_core::{
    Actor, CapabilityId, InvocationId, PrincipalId, ProviderFailureDetail, ProviderId, SpanOutcome,
};

use super::{
    AuthenticatedContext, Broker, BrokerLimits, ConstraintCatalog, ConstraintSet, ContextError,
    IdentityDirectory, PolicyEngine, PolicyWorld, provider_exit_status, provider_failure_detail,
    public_host_error, render_chat_slots,
};

#[test]
fn only_wake_actions_consume_a_complete_pull_request_target() {
    use serde_json::json;

    let take = |action: &CapabilityId, input: &mut serde_json::Value| {
        super::take_wake_event(action, input).map_err(|refusal| refusal.reason)
    };
    let target = dekopon_core::github::WakeEvent::Numbered("acme/widget#42".parse().unwrap());
    let mut input = json!(target);
    let watch = "gateway-actions.watch".parse().unwrap();
    assert_eq!(take(&watch, &mut input).unwrap(), None);
    assert_eq!(input, json!(target));
    for action in [
        "gateway-actions.subscribe",
        "gateway-actions.follow-comments",
        "gateway-actions.follow",
        "gateway-actions.deliver-wake",
    ] {
        let capability = action.parse().unwrap();
        let mut input = json!(target);
        assert_eq!(
            take(&capability, &mut input).unwrap().as_ref(),
            Some(&target)
        );
        assert_eq!(input, json!({}));
        if action == "gateway-actions.follow-comments" {
            assert_eq!(
                take(&capability, &mut input).unwrap_err(),
                "invalid-wake-target"
            );
        } else {
            assert_eq!(take(&capability, &mut input).unwrap(), None);
        }
        let mut run = json!({"repository":"acme/widget"});
        if matches!(
            action,
            "gateway-actions.subscribe" | "gateway-actions.follow-comments"
        ) {
            assert_eq!(
                take(&capability, &mut run).unwrap_err(),
                "invalid-wake-target"
            );
        } else {
            assert_eq!(
                take(&capability, &mut run).unwrap(),
                Some(dekopon_core::github::WakeEvent::Repository {
                    repository: dekopon_core::github::RepoFullName::new("acme/widget").unwrap()
                })
            );
        }
        for mut invalid in [
            json!({"repository":"acme/widget","number":null}),
            json!({"repository":"acme/widget", "number":42, "repo":"other"}),
            json!({"repository":"acme/widget", "number":0}),
            json!(["acme/widget", 42]),
        ] {
            assert_eq!(
                take(&capability, &mut invalid).unwrap_err(),
                "invalid-wake-target"
            );
        }
    }
}

#[tokio::test]
async fn desired_pin_without_a_loaded_artifact_is_not_an_execution_digest() {
    use dekopon_broker_host::{BrokerProviderRegistry, LockedProviderSource};
    use dekopon_capability::InvocationOutcome;
    use dekopon_test_support::{CaptureLayer, provider_fixture};
    use sha2::{Digest, Sha256};
    use tracing_subscriber::prelude::*;

    let fixture = provider_fixture("cli-probe-provider.wasm");
    let bytes = std::fs::read(&fixture).expect("real component bytes");
    let pin = LockedProviderSource::new(
        fixture,
        bytes.len() as u64,
        Sha256::digest(&bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
        "cli-probe".parse().expect("provider"),
    )
    .expect("valid desired pin for the real component");
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("a different real component loads");
    let artifact = registry.artifact_sha256(pin.provider_id());
    assert!(
        artifact.is_none(),
        "a desired pin does not load an artifact"
    );

    let captured = CaptureLayer::workspace();
    let _subscriber = tracing_subscriber::registry()
        .with(captured.clone())
        .set_default();
    let broker: PrincipalId = "broker".parse().expect("principal");
    let context = AuthenticatedContext::new(
        broker.clone(),
        Actor::Service {
            principal: broker.clone(),
        },
    )
    .expect("authenticated service");
    let capability = "cli-probe.upper".parse().expect("capability");
    let world = PolicyWorld::new([broker.clone()], []).expect("world");
    let policy = PolicyEngine::new("", &world).expect("policy");
    let set = ConstraintSet {
        egress_profile: None,
        provider: pin.provider_id().clone(),
        constraints: ExecutionConstraints::default(),
    };
    super::emit_audit_event(&super::execution_event(
        &context,
        &"invoke-unloaded".parse().expect("invocation"),
        &capability,
        "decision-unloaded",
        &[],
        policy.digest(),
        artifact,
        &broker,
        &set,
        InvocationOutcome::Failed,
        None,
        0,
        None,
        None,
        Vec::new(),
        None,
        None,
    ));
    let records = captured.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.execution"),
            ("invocation.id", "invoke-unloaded"),
        ],
    );
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].field("provider.artifact_sha256"),
        None,
        "a desired pin {} is not serving evidence",
        pin.artifact_sha256()
    );
}

#[tokio::test]
async fn smoke_digest_is_boot_via_subject_and_agent_bound() {
    async fn broker() -> Broker {
        let registry = dekopon_broker_host::BrokerProviderRegistry::load(
            [dekopon_test_support::provider_fixture(
                "cli-probe-provider.wasm",
            )],
            BrokerHostLimits::default(),
        )
        .await
        .expect("fixture");
        let world = PolicyWorld::new(
            ["peer".parse().expect("principal")],
            registry
                .capabilities()
                .map(|(provider, capability)| (capability.id.clone(), provider.clone())),
        )
        .expect("world");
        Broker::new(
            registry,
            "broker".parse().expect("principal"),
            PolicyEngine::new("", &world).expect("policy"),
            ConstraintCatalog::new([]).expect("constraints"),
            IdentityDirectory::empty(),
            BrokerLimits::default(),
        )
        .expect("broker")
    }
    let first = broker().await;
    let second = broker().await;
    let via = "peer".parse().expect("via");
    let subject = "drn:slack:user:t0123abc:u9xyz".parse().expect("subject");
    let agent = "reviewer".parse().expect("agent");
    let digest = first.console_smoke_conversation(&via, &subject, &agent);
    assert!(digest.starts_with("smoke-") && digest.len() == 70);
    assert_eq!(
        digest,
        first.console_smoke_conversation(&via, &subject, &agent)
    );
    assert_ne!(
        digest,
        second.console_smoke_conversation(&via, &subject, &agent)
    );
    assert_ne!(
        digest,
        first.console_smoke_conversation(&"other".parse().expect("via"), &subject, &agent)
    );
    assert_ne!(
        digest,
        first.console_smoke_conversation(
            &via,
            &"drn:slack:user:t0123abc:uother".parse().expect("subject"),
            &agent,
        )
    );
    assert_ne!(
        digest,
        first.console_smoke_conversation(&via, &subject, &"other".parse().expect("agent"))
    );
}

#[test]
fn console_scope_refusal_audits_a_token_and_sends_only_the_wire_sentence() {
    let refusal = super::console_real_scope_refusal();
    assert_eq!(refusal.reason, "console-real-scope-denied");
    assert_eq!(refusal.wire, super::CONSOLE_REAL_SCOPE_REFUSAL);
    assert!(refusal.wire.starts_with("dekopon sandbox:"));
    assert!(refusal.wire.contains("use `dekopon-console run`"));
}

#[test]
fn pre_execution_storage_failures_keep_their_public_category() {
    for (source, expected) in [
        (
            dekopon_storage_host::StorageHostError::QuotaExceeded,
            "storage-quota",
        ),
        (dekopon_storage_host::StorageHostError::Busy, "storage-busy"),
        (
            dekopon_storage_host::StorageHostError::Timeout,
            "storage-timeout",
        ),
        (
            dekopon_storage_host::StorageHostError::corrupt("test"),
            "storage-corrupt",
        ),
        (dekopon_storage_host::StorageHostError::Io, "storage-io"),
    ] {
        let error = super::BrokerError::Storage { source };
        assert_eq!(error.storage_failure_code(), Some(expected));
        assert!(!error.storage_namespace_reset(), "{expected}");
    }

    let reset = super::BrokerError::Storage {
        source: dekopon_storage_host::StorageHostError::Corrupt {
            scope: "authority-pointer",
            site: Some(Box::new(dekopon_storage_host::CorruptionSite {
                reset: Some("fresh".to_owned()),
                ..dekopon_storage_host::CorruptionSite::default()
            })),
        },
    };
    assert_eq!(reset.storage_failure_code(), Some("storage-corrupt"));
    assert!(reset.storage_namespace_reset());
}

#[tokio::test]
async fn a_panicking_storage_materialization_keeps_only_its_class_and_public_category() {
    let source = tokio::task::spawn_blocking(|| panic!("namespace generation pointer is missing"))
        .await
        .expect_err("the blocking task panics");
    let error = super::BrokerError::StorageTask {
        source: dekopon_core::TaskOutcome::from_join_error(source),
    };

    assert_eq!(error.storage_failure_code(), Some("storage-io"));
    let cause = std::error::Error::source(&error).expect("the task failure is the cause");
    assert_eq!(cause.to_string(), "task panicked");
}

#[test]
fn authenticated_human_identity_must_match_transport_principal() {
    let error = AuthenticatedContext::new(
        "alice"
            .parse::<PrincipalId>()
            .expect("valid principal fixture"),
        Actor::Human {
            principal: "mallory"
                .parse::<PrincipalId>()
                .expect("valid principal fixture"),
        },
    )
    .expect_err("payload identity cannot override transport identity");
    assert_eq!(error, ContextError::PrincipalMismatch);
}

#[test]
fn policy_http_scope_values_are_bounded() {
    let id = "cli-probe.upper".parse().expect("fixture capability");
    fn constrain(http: dekopon_capability::HttpConstraints) -> ConstraintSet {
        ConstraintSet {
            egress_profile: None,
            provider: "cli-probe".parse().expect("provider"),
            constraints: ExecutionConstraints {
                http: Some(http),
                ..ExecutionConstraints::default()
            },
        }
    }

    let valid = dekopon_capability::HttpConstraints {
        allowed_hosts: vec!["api.github.com".to_owned(), "127.0.0.1:8080".to_owned()],
        allowed_methods: vec!["GET".to_owned(), "POST".to_owned(), "PATCH".to_owned()],
        max_requests: 1,
        max_request_bytes: 1,
        max_response_bytes: 1,
        allow_plaintext_loopback: false,
        propagate_trace: false,
        request_templates: Vec::new(),
        signed_download: None,
    };
    assert!(super::validate_set_constraints(&id, &constrain(valid.clone())).is_ok());

    let rejected_hosts = [
        String::new(),
        " ".to_owned(),
        " api.github.com".to_owned(),
        "api.github.com ".to_owned(),
        "*".to_owned(),
        "a/b".to_owned(),
        "user@host".to_owned(),
        "host?query".to_owned(),
        "host#fragment".to_owned(),
        "host\tname".to_owned(),
        "h".repeat(513),
    ];
    for host in rejected_hosts {
        let set = constrain(dekopon_capability::HttpConstraints {
            allowed_hosts: vec![host.clone()],
            ..valid.clone()
        });
        assert!(
            super::validate_set_constraints(&id, &set).is_err(),
            "host {host:?} must not start this broker"
        );
    }

    let rejected_methods = [
        String::new(),
        "GET POST".to_owned(),
        "GE\tT".to_owned(),
        "G/T".to_owned(),
        "M".repeat(65),
    ];
    for method in rejected_methods {
        let set = constrain(dekopon_capability::HttpConstraints {
            allowed_methods: vec![method.clone()],
            ..valid.clone()
        });
        assert!(
            super::validate_set_constraints(&id, &set).is_err(),
            "method {method:?} must not start this broker"
        );
    }

    let unbounded: &[fn(&mut HttpConstraints)] = &[
        |v| v.allowed_hosts.clear(),
        |v| v.allowed_methods.clear(),
        |v| v.allowed_hosts = (0..65).map(|index| format!("h{index}.test")).collect(),
        |v| v.allowed_methods = (0..65).map(|index| format!("M{index}")).collect(),
        |v| v.max_requests = 0,
        |v| v.max_request_bytes = 0,
        |v| v.max_response_bytes = 0,
    ];
    for mutate in unbounded {
        let mut http = valid.clone();
        mutate(&mut http);
        assert!(
            super::validate_set_constraints(&id, &constrain(http.clone())).is_err(),
            "{http:?} must not start this broker"
        );
    }
}

#[test]
fn the_short_list_is_one_default_and_then_picks() {
    let decode =
        |value: serde_json::Value| serde_json::from_value::<super::ProviderCredentials>(value);
    let long = decode(serde_json::json!({
        "default": ["drn:secret:example/app-a"],
        "pick": ["drn:secret:example/app-b", "drn:secret:example/app-c"],
    }))
    .expect("the long form decodes");
    assert_eq!(
        decode(serde_json::json!([
            "drn:secret:example/app-a",
            "drn:secret:example/app-b",
            "drn:secret:example/app-c",
        ]))
        .expect("the short form decodes"),
        long
    );
    assert_eq!(
        decode(serde_json::json!([])).expect("an empty list decodes"),
        super::ProviderCredentials::default()
    );
    decode(serde_json::json!({ "defaults": [] })).expect_err("an unknown role is refused");
}

#[test]
fn a_constraint_set_naming_a_credential_does_not_decode() {
    let set = serde_json::to_value(http_probe_set()).expect("constraint set serializes");
    serde_json::from_value::<ConstraintSet>(set.clone()).expect("a plain set decodes");
    for (key, value) in [
        ("credential", serde_json::json!("example")),
        (
            "defaultSecretUse",
            serde_json::json!({"drn": "drn:secret:example/app-a", "sink": "httpBearer"}),
        ),
    ] {
        let mut named = set.clone();
        named[key] = value;
        serde_json::from_value::<ConstraintSet>(named).expect_err(key);
    }
}

#[tokio::test]
async fn a_provider_exit_keeps_its_classification_and_carries_its_status_and_stderr() {
    use dekopon_capability::InvocationOutcome;

    for (offset, status, outcome, code) in [
        (16, 0, InvocationOutcome::Succeeded, "provider-stderr"),
        (18, 3, InvocationOutcome::Failed, "provider-exit"),
    ] {
        let invoke = format!("i32.const 8192 i32.const 5000 call $stderr i32.const {offset}");
        let result = invoke_stdio_probe(&invoke, BrokerHostLimits::default()).await;
        assert_eq!(result.outcome, outcome);
        assert_eq!(
            result.error.as_deref(),
            (status != 0).then_some("provider-failure")
        );
        assert_eq!(result.exit_status, std::num::NonZeroU8::new(status));
        let detail = result.detail.unwrap();
        assert_eq!(detail.code, code);
        assert_eq!(
            detail.message,
            format!(
                "first line\n{}…[truncated]{}the reason",
                "m".repeat(501),
                "m".repeat(502)
            )
        );
    }
}

fn hex(data: &[u8]) -> String {
    data.iter().map(|byte| format!("\\{byte:02x}")).collect()
}

fn stdio_probe_manifest() -> String {
    serde_json::to_string(&serde_json::json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": "stdio-probe",
        "description": "Inline standard-stream probe",
        "commandWords": ["stdioprobe"],
        "capabilities": [{
            "id": "stdio-probe.run",
            "description": "Runs the inline body",
            "inputSchema": {"type": "object"}
        }]
    }))
    .unwrap()
}

fn manifest_descriptor(offset: u32, length: usize) -> String {
    hex(&[
        offset.to_le_bytes(),
        u32::try_from(length).unwrap().to_le_bytes(),
    ]
    .concat())
}

fn stdout_provider_exiting_eight() -> tempfile::NamedTempFile {
    let manifest = stdio_probe_manifest();
    let wat = format!(
        r#"(component
        (import "dekopon:stdio/streams@0.1.0" (instance $streams
            (type $error (enum "closed"))
            (export "write-error" (type $write-error (eq $error)))
            (export "writer" (type $writer (sub resource)))
            (export "[method]writer.write" (func (param "self" (borrow $writer)) (param "bytes" (list u8)) (result (result (error $write-error)))))
            (export "stdout" (func (result (own $writer))))))
        (core module $memory
            (memory (export "memory") 1)
            (func (export "realloc") (param i32 i32 i32 i32) (result i32) i32.const 4096))
        (core instance $memory (instantiate $memory))
        (alias core export $memory "memory" (core memory $mem))
        (core func $write (canon lower (func $streams "[method]writer.write") (memory $mem)))
        (core func $stdout (canon lower (func $streams "stdout")))
        (core module $provider
            (import "memory" "memory" (memory 1))
            (import "streams" "write" (func $write (param i32 i32 i32 i32)))
            (import "streams" "stdout" (func $stdout (result i32)))
            (data (i32.const 0) "{descriptor}")
            (data (i32.const 64) "{manifest}")
            (data (i32.const 2048) "boom\0a")
            (data (i32.const 16) "\01\08")
            (func (export "describe") (result i32) i32.const 0)
            (func (export "command") (param i32 i32 i32) (result i32) i32.const 0)
            (func (export "invoke") (param i32 i32 i32 i32) (result i32)
                call $stdout i32.const 2048 i32.const 5 i32.const 32 call $write
                i32.const 16))
        (core instance $provider (instantiate $provider
            (with "memory" (instance $memory))
            (with "streams" (instance (export "write" (func $write)) (export "stdout" (func $stdout))))))
        (func (export "describe") (result string) (canon lift (core func $provider "describe") (memory $mem)))
        (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
            (canon lift (core func $provider "invoke") (memory $mem) (realloc (core func $memory "realloc"))))
        (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
            (canon lift (core func $provider "command") (memory $mem) (realloc (core func $memory "realloc")))))"#,
        descriptor = manifest_descriptor(64, manifest.len()),
        manifest = hex(manifest.as_bytes()),
    );
    let mut provider = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(
        &mut provider,
        &wat::parse_str(wat).expect("valid inline component"),
    )
    .unwrap();
    provider
}

fn inline_provider_declaring(manifest: &str, invoke: &str) -> tempfile::NamedTempFile {
    let wat = format!(
        r#"(component
        (import "dekopon:stdio/streams@0.1.0" (instance $streams
            (export "write-stderr" (func (param "text" string)))))
        (core module $memory
            (memory (export "memory") 1)
            (func (export "realloc") (param i32 i32 i32 i32) (result i32) i32.const 4096))
        (core instance $memory (instantiate $memory))
        (alias core export $memory "memory" (core memory $mem))
        (core func $stderr (canon lower (func $streams "write-stderr") (memory $mem)))
        (core module $provider
            (import "memory" "memory" (memory 1))
            (import "streams" "stderr" (func $stderr (param i32 i32)))
            (data (i32.const 0) "{descriptor}")
            (data (i32.const 64) "{manifest}")
            (func $init i32.const 3000 i32.const 1 i32.store)
            (start $init)
            (data (i32.const 2048) "warn\0astep 2 of 5")
            (data (i32.const 8192) "first line\0a{padding}the reason")
            (data (i32.const 16) "\00\00\01\03")
            (func (export "describe") (result i32) i32.const 0)
            (func (export "command") (param i32 i32 i32) (result i32) i32.const 0)
            (func (export "invoke") (param i32 i32 i32 i32) (result i32)
                {invoke}))
        (core instance $provider (instantiate $provider
            (with "memory" (instance $memory))
            (with "streams" (instance (export "stderr" (func $stderr))))))
        (func (export "describe") (result string) (canon lift (core func $provider "describe") (memory $mem)))
        (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
            (canon lift (core func $provider "invoke") (memory $mem) (realloc (core func $memory "realloc"))))
        (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
            (canon lift (core func $provider "command") (memory $mem) (realloc (core func $memory "realloc")))))"#,
        descriptor = manifest_descriptor(64, manifest.len()),
        manifest = hex(manifest.as_bytes()),
        padding = "m".repeat(4979),
    );
    let mut provider = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(
        &mut provider,
        &wat::parse_str(wat).expect("valid inline component"),
    )
    .unwrap();
    provider
}

#[tokio::test]
async fn a_provider_exit_status_is_recorded_on_the_execution_record() {
    use dekopon_broker_host::{BrokerProviderRegistry, Streams, asset::AssetInputs};
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::prelude::*;

    let provider = stdout_provider_exiting_eight();
    let registry = BrokerProviderRegistry::load([provider.path()], BrokerHostLimits::default())
        .await
        .expect("stdout-writing provider loads");
    let principal: PrincipalId = "caller".parse().unwrap();
    let capability: CapabilityId = "stdio-probe.run".parse().unwrap();
    let provider_id: ProviderId = "stdio-probe".parse().unwrap();
    let world = PolicyWorld::new(
        [principal.clone()],
        [(capability.clone(), provider_id.clone())],
    )
    .unwrap();
    let broker = Broker::new(
        registry,
        "broker".parse().unwrap(),
        PolicyEngine::new(
            r#"@id("exit-status") permit(principal, action, resource);"#,
            &world,
        )
        .unwrap(),
        ConstraintCatalog::new([(
            capability.clone(),
            ConstraintSet {
                egress_profile: None,
                provider: provider_id,
                constraints: ExecutionConstraints::default(),
            },
        )])
        .unwrap(),
        IdentityDirectory::empty(),
        BrokerLimits::default(),
    )
    .unwrap();
    let captured = CaptureLayer::workspace();
    let json = tempfile::NamedTempFile::new().unwrap();
    let _subscriber = tracing_subscriber::registry()
        .with(captured.clone())
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(std::sync::Mutex::new(json.reopen().unwrap())),
        )
        .set_default();
    let context = AuthenticatedContext::attested(
        principal,
        Actor::Agent {
            agent: "provider-test".parse().unwrap(),
        },
        "gateway".parse().unwrap(),
        "drn:slack:user:team:user".parse().unwrap(),
    )
    .unwrap();
    let (host, mut stdout) = std::os::unix::net::UnixStream::pair().unwrap();
    let _result = broker
        .invoke(
            &context,
            None,
            None,
            super::InvocationRequest {
                id: "invoke-exit".parse().unwrap(),
                capability,
                trace_parent: "00-0000000000000000000000000000f1c7-00000000000000f1-01"
                    .parse()
                    .unwrap(),
                input: serde_json::json!({}),
                memory: None,
                secret_use: None,
            },
            AssetInputs {
                streams: Some(Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut output = String::new();
    std::io::Read::read_to_string(&mut stdout, &mut output).unwrap();
    assert_eq!(output, "boom\n", "{_result:?} {}", captured.events_text());
    let records = captured.events_where(
        "dekopon_broker::audit",
        &[("audit.event", "broker.execution")],
    );
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].field("outcome"), Some("Failed"));
    let json = std::fs::read(json.path()).unwrap();
    let records: Vec<serde_json::Value> = json
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .filter(|record: &serde_json::Value| record["fields"]["audit.event"] == "broker.execution")
        .collect();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["fields"]["process.exit.code"].as_u64(), Some(8));
}

fn sent(
    method: &str,
    authority: &str,
    status: Option<u16>,
) -> dekopon_broker_host::HttpCallEvidence {
    dekopon_broker_host::HttpCallEvidence {
        method: method.to_owned(),
        authority: authority.to_owned(),
        status,
        request_bytes: 0,
        response_bytes: 0,
        upstream_request_id: None,
        vm_session: None,
        credential_injected: false,
        usage: None,
    }
}

#[test]
fn only_the_last_request_explains_an_ordinary_provider_exit() {
    let error = |status, last_http| BrokerHostError::ProviderFailure {
        provider: "probe".parse().unwrap(),
        capability: "probe.fetch".parse().unwrap(),
        status,
        last_http,
        stderr: String::new(),
    };
    for (code, last, expected) in [
        (1, None, SpanOutcome::ExitedNonzero),
        (1, Some(SpanOutcome::Succeeded), SpanOutcome::ExitedNonzero),
        (1, Some(SpanOutcome::NotFound), SpanOutcome::NotFound),
        (1, Some(SpanOutcome::Failed), SpanOutcome::Failed),
        (
            124,
            Some(SpanOutcome::RefusedByService),
            SpanOutcome::TimedOut,
        ),
    ] {
        assert_eq!(error(code, last).span_outcome(), expected);
    }
}

#[test]
fn a_call_the_broker_ended_names_the_pending_write_only_on_timeout() {
    let timeout = BrokerHostError::Timeout {
        operation: "invoke http-probe.fetch".to_owned(),
        timeout_ms: 30_000,
    };
    let memory = BrokerHostError::MemoryBudgetExhausted {
        requested: 2,
        maximum: 1,
    };
    let get = |status| sent("GET", "api.example.com:443", status);
    let head = |status| sent("HEAD", "api.example.com:443", status);
    let post = |status| sent("POST", "api.example.com:443", status);
    let put = || sent("PUT", "files.example.com:8443", Some(201));
    let delete = sent("DELETE", "files.example.com:8443", None);
    let ok = Some(200);
    let one = "The POST to api.example.com was sent and answered, so it may have gone through. \
               Check before trying again.";
    let two = "These were sent and answered, so they may have gone through. Check before trying \
               again: POST to api.example.com, PUT to files.example.com:8443.";
    let pending = "The POST to api.example.com got no answer in time, so it may have gone through. \
                   Check before trying again.";
    let both = format!(
        "The DELETE to files.example.com:8443 got no answer in time, so it may have gone through. \
         Check before trying again. {two}"
    );
    let stderr = format!("{}the reason", "m".repeat(4990));
    let detail = provider_failure_detail(&timeout, &[post(None)], &stderr).unwrap();
    assert_eq!(
        detail.message,
        format!(
            "{pending}\n{}…[truncated]{}the reason",
            "m".repeat(511 - pending.len()),
            "m".repeat(502)
        )
    );
    assert_eq!(
        provider_failure_detail(&memory, &[], "step 2 of 5"),
        Some(ProviderFailureDetail::new(
            "host-memory-budget",
            "The broker ran out of memory for this call. This command sent no request itself.\nstep 2 of 5"
        ))
    );
    let read = "The command ran out of time. Its own web requests only read.";
    let mixed = format!("{pending} {one}");
    assert_eq!(timeout.span_outcome(), dekopon_core::SpanOutcome::TimedOut);
    assert_eq!(super::provider_execution_exit_status(&timeout), None);
    for (calls, timed_out, writes, timeout_code, memory_code) in [
        (vec![], read, None, 124, 75),
        (vec![get(ok), head(ok)], read, None, 124, 75),
        (vec![post(None)], pending, None, 5, 5),
        (vec![get(None)], read, None, 124, 75),
        (vec![post(None), head(ok)], pending, None, 5, 5),
        (vec![get(ok), post(ok)], one, Some(one), 5, 5),
        (
            vec![post(None), post(Some(502))],
            mixed.as_str(),
            Some(one),
            5,
            5,
        ),
        (vec![post(ok), get(ok), put()], two, Some(two), 5, 5),
        (
            vec![post(ok), put(), delete],
            both.as_str(),
            Some(two),
            5,
            5,
        ),
    ] {
        let ran_out = "The broker ran out of memory for this call.";
        let memory_message = if calls.is_empty() {
            format!("{ran_out} This command sent no request itself.")
        } else {
            writes.map_or(ran_out.to_owned(), |writes| format!("{ran_out} {writes}"))
        };
        for (error, code, message, status) in [
            (&timeout, "provider-timeout", timed_out, timeout_code),
            (
                &memory,
                "host-memory-budget",
                memory_message.as_str(),
                memory_code,
            ),
        ] {
            assert_eq!(
                provider_exit_status(error, &calls).map(std::num::NonZeroU8::get),
                Some(status)
            );
            assert_eq!(
                provider_failure_detail(error, &calls, ""),
                Some(ProviderFailureDetail::new(code, message))
            );
        }
    }
}

#[test]
fn each_storage_limit_names_the_remedy_and_keeps_prior_writes() {
    use dekopon_broker_host::StorageRejection;
    use dekopon_storage_host::{StorageHostError, StorageLimit};
    let full = "This command's storage is full: its limit is 12 bytes. Remove what isn't needed, or ask the operator to raise the limit.";
    for (limit, message, status) in [
        (StorageLimit::FileBytes(12), full, 1),
        (StorageLimit::NamespaceBytes(12), full, 1),
        (
            StorageLimit::RootBytes,
            "The storage all commands share is full. An operator has to make room.",
            1,
        ),
        (
            StorageLimit::ReadBytes(4),
            "This call tried to read more than 4 bytes in one storage operation. Smaller parts fit.",
            1,
        ),
        (
            StorageLimit::WriteBytes(6),
            "This call tried to write more than 6 bytes in one storage operation. Smaller parts fit.",
            1,
        ),
        (
            StorageLimit::OpenFiles,
            "Too many stored files are open right now. It may work in a moment.",
            75,
        ),
    ] {
        let direct = BrokerHostError::Storage {
            source: StorageHostError::Limit(limit),
        };
        let rejected = |saved| BrokerHostError::StorageCallRejected {
            provider: "storage-probe".parse().unwrap(),
            capability: "storage-probe.run".parse().unwrap(),
            reason: StorageRejection::Limit { limit, saved },
        };
        let saved = format!("{message} What it saved before this stays saved.");
        for (error, expected) in [
            (direct, message),
            (rejected(false), message),
            (rejected(true), saved.as_str()),
        ] {
            assert_eq!(
                provider_exit_status(&error, &[]).map_or(1, std::num::NonZeroU8::get),
                status
            );
            assert_eq!(
                provider_failure_detail(&error, &[], "guest explanation"),
                Some(ProviderFailureDetail::new("storage-quota", expected))
            );
        }
    }
}

#[test]
fn a_host_failure_no_provider_reported_carries_no_detail() {
    for failure in [
        BrokerHostError::Storage {
            source: dekopon_storage_host::StorageHostError::QuotaExceeded,
        },
        BrokerHostError::StorageDisabled,
    ] {
        assert_eq!(provider_failure_detail(&failure, &[], ""), None);
        assert_eq!(provider_exit_status(&failure, &[]), None);
    }
}

#[test]
fn storage_retention_policy_rejects_conflicts_for_one_resource_family() {
    use super::{BrokerBuildError, ConstraintCatalog};
    use dekopon_capability::StorageRetention;
    let make = |retention| ConstraintSet {
        egress_profile: None,
        provider: "storage-probe".parse().unwrap(),
        constraints: ExecutionConstraints {
            storage: Some(StorageConstraints {
                isolation: Default::default(),
                interface: StorageInterface::DurableFiles,
                access: StorageAccess::ReadOnly,
                scope: StorageScope::Agent,
                retention,
                namespace: None,
            }),
            ..Default::default()
        },
    };
    let keep = make(StorageRetention::Keep);
    let ttl = make(StorageRetention::IdleTtl(std::time::Duration::from_secs(
        20,
    )));
    let catalog = ConstraintCatalog::new([
        ("probe.vfs".parse().unwrap(), keep),
        ("probe.jsonl".parse().unwrap(), ttl),
    ])
    .unwrap();
    assert!(matches!(
        catalog.retention_policies(),
        Err(BrokerBuildError::ConflictingStorageRetention { .. })
    ));
    let zero = ConstraintCatalog::new([(
        "probe.vfs".parse().unwrap(),
        make(StorageRetention::IdleTtl(std::time::Duration::ZERO)),
    )])
    .unwrap();
    assert!(matches!(
        zero.retention_policies(),
        Err(BrokerBuildError::InvalidStorageRetention)
    ));
}

#[test]
fn chat_slots_render_the_attested_scope_in_each_transport_s_api_form() {
    use dekopon_broker_protocol::{
        ChatScopeClaim, ChatTransportKind, Conversation, ConversationKind, Trigger,
    };

    let scope =
        |kind, conversation_kind, container: Option<&str>, id: &str, thread: Option<&str>| {
            ChatScopeClaim {
                level: None,
                participant: None,
                github: None,
                transport: "family-chat".parse().expect("transport"),
                kind,
                conversation: Conversation {
                    kind: conversation_kind,
                    container: container.map(str::to_owned),
                    id: id.to_owned(),
                    thread: thread.map(str::to_owned),
                },
                delivery: None,
                trigger: Trigger::Message,
            }
        };
    let every_slot = HttpConstraints {
        allowed_hosts: vec!["chat.example:443".to_owned()],
        allowed_methods: vec!["GET".to_owned()],
        max_requests: 1,
        max_request_bytes: 1024,
        max_response_bytes: 1024,
        allow_plaintext_loopback: false,
        propagate_trace: false,
        signed_download: None,
        request_templates: vec![
            serde_json::from_value::<RequestTemplate>(serde_json::json!({
                "method": "GET",
                "path": "/{transport}/{conversation.apiChannel}",
                "query": {"pinned": {"c": "conversation.id", "t": "conversation.thread"}}
            }))
            .expect("template fixture"),
        ],
    };

    let discord_thread = scope(
        ChatTransportKind::Discord,
        ConversationKind::Thread,
        Some("111"),
        "222",
        Some("333"),
    );
    let values = render_chat_slots(Some(&every_slot), Some(&discord_thread)).expect("renders");
    assert_eq!(values.get(ChatSlot::ConversationApiChannel), Some("333"));
    assert_eq!(values.get(ChatSlot::ConversationId), Some("222"));
    assert_eq!(values.get(ChatSlot::ConversationThread), Some("333"));
    assert_eq!(values.get(ChatSlot::Transport), Some("family-chat"));

    let slack_thread = scope(
        ChatTransportKind::Slack,
        ConversationKind::Thread,
        Some("t0123abc"),
        "c0123abc",
        Some("1712345678.000100"),
    );
    let values = render_chat_slots(Some(&every_slot), Some(&slack_thread)).expect("renders");
    assert_eq!(
        values.get(ChatSlot::ConversationApiChannel),
        Some("C0123ABC")
    );
    assert_eq!(values.get(ChatSlot::ConversationId), Some("C0123ABC"));
    assert_eq!(
        values.get(ChatSlot::ConversationThread),
        Some("1712345678.000100")
    );

    let discord_channel = scope(
        ChatTransportKind::Discord,
        ConversationKind::Channel,
        Some("111"),
        "222",
        None,
    );
    assert_eq!(
        render_chat_slots(Some(&every_slot), Some(&discord_channel)),
        Err("request-template-slot-absent")
    );
    assert_eq!(
        render_chat_slots(Some(&every_slot), None),
        Err("chat-scope-required")
    );
    let untemplated = HttpConstraints {
        request_templates: Vec::new(),
        signed_download: None,
        ..every_slot
    };
    assert_eq!(
        render_chat_slots(Some(&untemplated), None),
        Ok(dekopon_capability::ChatSlotValues::default())
    );
}

fn storage_set(
    provider: &str,
    interface: StorageInterface,
    access: StorageAccess,
    scope: StorageScope,
    retention: dekopon_capability::StorageRetention,
    namespace: Option<&str>,
) -> ConstraintSet {
    ConstraintSet {
        egress_profile: None,
        provider: provider.parse().unwrap(),
        constraints: ExecutionConstraints {
            storage: Some(StorageConstraints {
                isolation: Default::default(),
                interface,
                access,
                scope,
                retention,
                namespace: namespace.map(|name| name.parse().unwrap()),
            }),
            ..Default::default()
        },
    }
}

#[test]
fn a_shared_namespace_keys_retention_and_conflicting_retention_fails() {
    use super::{BrokerBuildError, ConstraintCatalog};
    use dekopon_capability::StorageRetention;
    let ttl = StorageRetention::IdleTtl(std::time::Duration::from_secs(20));
    let catalog = |python_retention| {
        ConstraintCatalog::new([
            (
                "turso.exec".parse().unwrap(),
                storage_set(
                    "turso",
                    StorageInterface::DurableFiles,
                    StorageAccess::ReadWrite,
                    StorageScope::Agent,
                    StorageRetention::Keep,
                    None,
                ),
            ),
            (
                "python.eval".parse().unwrap(),
                storage_set(
                    "python",
                    StorageInterface::DurableFiles,
                    StorageAccess::ReadOnly,
                    StorageScope::Agent,
                    python_retention,
                    Some("turso"),
                ),
            ),
        ])
        .unwrap()
    };
    let shared = catalog(StorageRetention::Keep);
    assert!(shared.validate_storage_namespaces().is_ok());
    assert_eq!(
        shared.retention_policies().unwrap(),
        dekopon_storage_host::RetentionPolicies::from([(
            ("turso".parse().unwrap(), StorageScope::Agent),
            StorageRetention::Keep
        )])
    );
    assert!(matches!(
        catalog(ttl).retention_policies(),
        Err(BrokerBuildError::ConflictingStorageRetention { namespace, scope: StorageScope::Agent })
            if namespace.as_str() == "turso"
    ));
}

#[test]
fn invalid_and_mismatched_namespace_scopes_are_refused_together() {
    use super::{BrokerBuildError, ConstraintCatalog, NamespaceConflict};
    let keep = dekopon_capability::StorageRetention::Keep;
    let set = |provider, scope, namespace| {
        storage_set(
            provider,
            StorageInterface::DurableFiles,
            StorageAccess::ReadOnly,
            scope,
            keep,
            namespace,
        )
    };
    let unchanged = ConstraintCatalog::new([
        (
            "turso.exec".parse().unwrap(),
            set("turso", StorageScope::Agent, None),
        ),
        (
            "turso.log".parse().unwrap(),
            set("turso", StorageScope::Instance, None),
        ),
    ])
    .unwrap();
    assert!(
        unchanged.validate_storage_namespaces().is_ok(),
        "configs that name no namespace keep today's checks"
    );

    let conflicting = ConstraintCatalog::new([
        (
            "turso.exec".parse().unwrap(),
            set("turso", StorageScope::Agent, None),
        ),
        (
            "python.eval".parse().unwrap(),
            set("python", StorageScope::Agent, Some("turso")),
        ),
        (
            "python.sqlite-eval".parse().unwrap(),
            set("python", StorageScope::Instance, Some("turso")),
        ),
        (
            "memory.recent".parse().unwrap(),
            set("memory", StorageScope::Space, Some("chat")),
        ),
        (
            "chat.read".parse().unwrap(),
            set("chat", StorageScope::Agent, None),
        ),
    ])
    .unwrap();
    let Err(BrokerBuildError::ConflictingStorageNamespaces { conflicts }) =
        conflicting.validate_storage_namespaces()
    else {
        panic!("expected every namespace conflict");
    };
    assert_eq!(
        conflicts,
        vec![
            NamespaceConflict::UnsupportedScope {
                capability: "memory.recent".parse().unwrap(),
                namespace: "chat".parse().unwrap(),
                scope: StorageScope::Space,
            },
            NamespaceConflict::ScopeMismatch {
                namespace: "turso".parse().unwrap(),
                capabilities: vec![
                    ("python.eval".parse().unwrap(), StorageScope::Agent),
                    (
                        "python.sqlite-eval".parse().unwrap(),
                        StorageScope::Instance
                    ),
                    ("turso.exec".parse().unwrap(), StorageScope::Agent),
                ],
            },
        ]
    );
}

#[test]
fn naming_a_namespace_leaves_its_owners_conversation_scoped_sets_alone() {
    use super::ConstraintCatalog;
    let keep = dekopon_capability::StorageRetention::Keep;
    let catalog = ConstraintCatalog::new([
        (
            "turso.exec".parse().unwrap(),
            storage_set(
                "turso",
                StorageInterface::DurableFiles,
                StorageAccess::ReadWrite,
                StorageScope::Agent,
                keep,
                None,
            ),
        ),
        (
            "turso.notes".parse().unwrap(),
            storage_set(
                "turso",
                StorageInterface::DurableFiles,
                StorageAccess::ReadWrite,
                StorageScope::SharedConversation,
                keep,
                None,
            ),
        ),
        (
            "python.eval".parse().unwrap(),
            storage_set(
                "python",
                StorageInterface::DurableFiles,
                StorageAccess::ReadOnly,
                StorageScope::Agent,
                keep,
                Some("turso"),
            ),
        ),
    ])
    .unwrap();
    assert!(catalog.validate_storage_namespaces().is_ok());
}

#[test]
fn instance_capabilities_can_share_an_explicit_namespace() {
    use super::ConstraintCatalog;
    use dekopon_capability::StorageRetention;

    let catalog = ConstraintCatalog::new([
        (
            "turso.exec".parse().unwrap(),
            storage_set(
                "turso",
                StorageInterface::DurableFiles,
                StorageAccess::ReadWrite,
                StorageScope::Instance,
                StorageRetention::Keep,
                None,
            ),
        ),
        (
            "python.sqlite-eval".parse().unwrap(),
            storage_set(
                "python",
                StorageInterface::DurableFiles,
                StorageAccess::ReadOnly,
                StorageScope::Instance,
                StorageRetention::Keep,
                Some("turso"),
            ),
        ),
    ])
    .unwrap();
    assert!(catalog.validate_storage_namespaces().is_ok());
    assert_eq!(
        catalog.retention_policies().unwrap(),
        dekopon_storage_host::RetentionPolicies::from([(
            ("turso".parse().unwrap(), StorageScope::Instance),
            StorageRetention::Keep
        ),])
    );
}

#[test]
fn a_host_redirect_refusal_records_no_provider_exit_code() {
    use dekopon_capability::InvocationOutcome;
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::prelude::*;

    let failure = BrokerHostError::HostCallRejected {
        provider: "gh".parse().unwrap(),
        capability: "gh.actions.logs.read".parse().unwrap(),
        reason: dekopon_broker_host::HostCallRejection::Http(
            dekopon_broker_host::PolicyViolation::RedirectRefused,
        ),
    };
    let principal: PrincipalId = "caller".parse().unwrap();
    let context = AuthenticatedContext::new(
        principal.clone(),
        Actor::Service {
            principal: principal.clone(),
        },
    )
    .unwrap();
    let set = ConstraintSet {
        egress_profile: None,
        provider: "gh".parse().unwrap(),
        constraints: ExecutionConstraints::default(),
    };
    let captured = CaptureLayer::workspace();
    let _subscriber = tracing_subscriber::registry()
        .with(captured.clone())
        .set_default();
    super::emit_audit_event(&super::execution_event(
        &context,
        &"invoke-redirect-refused".parse().unwrap(),
        &"gh.actions.logs.read".parse().unwrap(),
        "decision-redirect-refused",
        &[],
        "policy-digest",
        None,
        &principal,
        &set,
        InvocationOutcome::Failed,
        Some(&failure),
        0,
        Some(public_host_error(&failure).to_owned()),
        provider_failure_detail(&failure, &[], ""),
        Vec::new(),
        None,
        None,
    ));
    let records = captured.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.execution"),
            ("invocation.id", "invoke-redirect-refused"),
        ],
    );
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].field("process.exit.code"), None);
}

#[test]
fn a_refused_workspace_queue_names_the_path_and_condition() {
    use dekopon_storage_host::{Failure, StorageHostError, WorkspaceError};
    for (failure, code, path) in [
        (Failure::Changed, "changed", "/out"),
        (
            Failure::NotEmpty,
            "not-empty",
            &format!("/{}", "x".repeat(2048)),
        ),
    ] {
        let error = BrokerHostError::Storage {
            source: StorageHostError::QueueRefused(WorkspaceError::at(path, failure)),
        };
        assert_eq!(
            provider_failure_detail(&error, &[], ""),
            Some(ProviderFailureDetail::new(code, path))
        );
    }
}

#[test]
fn asset_storage_exhaustion_and_oversized_inputs_have_distinct_remedies() {
    let disk = BrokerHostError::AssetOverBudget;
    assert_eq!(public_host_error(&disk), "over-budget");
    assert_eq!(
        provider_failure_detail(&disk, &[], ""),
        Some(ProviderFailureDetail::new(
            "asset-storage",
            "The broker ran out of asset storage or byte budget. Try a smaller output or ask the operator to free space."
        ))
    );
    let limit = dekopon_broker_protocol::MAX_DECODED_INPUT_BYTES as u64;
    let size = limit + 1;
    let input = BrokerHostError::AssetInput {
        source: dekopon_broker_host::asset::AssetAdmissionError::TooLarge { size },
    };
    assert_eq!(public_host_error(&input), "invalid-input");
    assert_eq!(
        provider_failure_detail(&input, &[], ""),
        Some(ProviderFailureDetail::new(
            "asset-input",
            &format!(
                "asset input totals {size} decoded bytes, over the {limit} byte invocation limit. Pass fewer files at a time."
            )
        ))
    );
}

#[test]
fn only_a_known_http_request_limit_offers_a_smaller_request() {
    let failure = |max_requests| BrokerHostError::HostCallRejected {
        provider: "http-probe".parse().unwrap(),
        capability: "http-probe.fetch".parse().unwrap(),
        reason: dekopon_broker_host::HostCallRejection::Http(
            dekopon_broker_host::PolicyViolation::HostCallLimit { max_requests },
        ),
    };
    assert_eq!(
        super::invocation_error(&failure(Some(7))),
        "the grant allows 7 HTTP requests in one call and this needed more. A smaller request may fit. If it doesn't, an operator has to raise the limit."
    );
    assert_eq!(super::invocation_error(&failure(None)), "host-call-limit");
}

#[test]
fn terminal_redirect_refusal_keeps_its_safe_label_detail_and_exit_three() {
    let failure = BrokerHostError::HostCallRejected {
        provider: "gh".parse().unwrap(),
        capability: "gh.actions.logs.read".parse().unwrap(),
        reason: dekopon_broker_host::HostCallRejection::Http(
            dekopon_broker_host::PolicyViolation::RedirectRefused,
        ),
    };
    assert_eq!(public_host_error(&failure), "redirect-refused");
    assert_eq!(
        provider_exit_status(&failure, &[]).map(std::num::NonZeroU8::get),
        Some(3)
    );
    assert_eq!(
        provider_failure_detail(&failure, &[], "guest explanation"),
        Some(ProviderFailureDetail::new(
            "redirect-refused",
            "signed download redirect refused"
        ))
    );
}

fn two_probe_sets() -> ConstraintCatalog {
    use dekopon_capability::StorageRetention;

    let set = |namespace: Option<&str>| {
        storage_set(
            "storage-probe",
            StorageInterface::DurableFiles,
            StorageAccess::ReadOnly,
            StorageScope::Agent,
            StorageRetention::Keep,
            namespace,
        )
    };
    ConstraintCatalog::new([
        ("probe.one".parse().unwrap(), set(None)),
        ("probe.two".parse().unwrap(), set(None)),
    ])
    .unwrap()
}

#[test]
fn a_constraint_catalog_reports_its_length() {
    let catalog = two_probe_sets();
    assert_eq!(catalog.len(), 2);
    assert!(!catalog.is_empty());
    assert_eq!(ConstraintCatalog::empty().len(), 0);
    assert!(ConstraintCatalog::empty().is_empty());
}

#[tokio::test]
async fn a_catalog_over_the_constraint_set_ceiling_is_refused() {
    use super::BrokerBuildError;

    let registry = dekopon_broker_host::BrokerProviderRegistry::load(
        [dekopon_test_support::provider_fixture(
            "cli-probe-provider.wasm",
        )],
        BrokerHostLimits::default(),
    )
    .await
    .expect("a real component loads");
    let error = two_probe_sets()
        .validate(&registry, 1)
        .expect_err("two sets exceed a ceiling of one");
    assert!(matches!(
        error,
        BrokerBuildError::TooManyConstraintSets {
            count: 2,
            maximum: 1
        }
    ));
}

#[test]
fn an_idle_ttl_beyond_u64_millis_is_refused() {
    use super::BrokerBuildError;
    use dekopon_capability::StorageRetention;

    let catalog = ConstraintCatalog::new([(
        "probe.vfs".parse().unwrap(),
        storage_set(
            "storage-probe",
            StorageInterface::DurableFiles,
            StorageAccess::ReadOnly,
            StorageScope::Agent,
            StorageRetention::IdleTtl(std::time::Duration::MAX),
            None,
        ),
    )])
    .unwrap();
    assert!(matches!(
        catalog.retention_policies(),
        Err(BrokerBuildError::InvalidStorageRetention)
    ));
}

fn chat_scope(
    kind: dekopon_broker_protocol::ChatTransportKind,
    conversation_kind: dekopon_broker_protocol::ConversationKind,
    trigger: dekopon_broker_protocol::Trigger,
) -> dekopon_broker_protocol::ChatScopeClaim {
    dekopon_broker_protocol::ChatScopeClaim {
        level: None,
        participant: None,
        github: None,
        transport: "scientist-slack".parse().expect("transport"),
        kind,
        conversation: dekopon_broker_protocol::Conversation {
            kind: conversation_kind,
            container: Some("t0123abc".to_owned()),
            id: "c0123abc".to_owned(),
            thread: None,
        },
        delivery: None,
        trigger,
    }
}

fn attested_agent_context(
    subject: &str,
    scope: dekopon_broker_protocol::ChatScopeClaim,
) -> AuthenticatedContext {
    AuthenticatedContext::attested_chat(
        "maintainer".parse().expect("principal"),
        Actor::Agent {
            agent: "reviewer".parse().expect("agent"),
        },
        "gateway".parse().expect("via"),
        subject.parse().expect("subject"),
        scope,
    )
    .expect("attested context")
}

fn member_context() -> AuthenticatedContext {
    use dekopon_broker_protocol::{ChatTransportKind, ConversationKind, Trigger};

    attested_agent_context(
        "drn:slack:user:t0123abc:u9xyz",
        chat_scope(
            ChatTransportKind::Slack,
            ConversationKind::Channel,
            Trigger::Message,
        ),
    )
}

#[test]
fn a_secret_map_revision_must_be_nonempty_unpadded_control_free_and_bounded() {
    use super::{BrokerBuildError, SecretCatalog};

    let overlong = "r".repeat(1_000);
    for revision in [
        "",
        overlong.as_str(),
        " padded",
        "padded ",
        "bell\u{7}inside",
        "tab\tinside",
    ] {
        assert!(
            matches!(
                SecretCatalog::empty().with_authority_revision(revision.to_owned()),
                Err(BrokerBuildError::InvalidSecretMapRevision)
            ),
            "{revision:?}"
        );
    }
    let longest_accepted = "r".repeat(128);
    for revision in ["rev-1", longest_accepted.as_str()] {
        let catalog = SecretCatalog::empty()
            .with_authority_revision(revision.to_owned())
            .unwrap_or_else(|error| panic!("{revision:?}: {error}"));
        assert_eq!(catalog.authority_revision.as_deref(), Some(revision));
    }
}

#[test]
fn an_attestor_grant_is_bounded() {
    use super::{AttestorGrant, BrokerBuildError};

    let scope: dekopon_core::SubjectScope = "drn:slack:*:t0123abc:*".parse().unwrap();
    let too_many = AttestorGrant {
        namespaces: Some(vec![scope.clone(); super::MAX_POLICY_SCOPE_ENTRIES + 5]),
    };
    assert!(matches!(
        too_many.validate(),
        Err(BrokerBuildError::InvalidAttestorScope { .. })
    ));
    AttestorGrant {
        namespaces: Some(vec![scope]),
    }
    .validate()
    .expect("one scope is within bounds");
}

#[test]
fn each_storage_host_error_maps_to_its_public_category() {
    use dekopon_storage_host::StorageHostError;

    for (source, expected) in [
        (StorageHostError::QuotaExceeded, "storage-quota"),
        (StorageHostError::Busy, "storage-busy"),
        (StorageHostError::Timeout, "storage-timeout"),
        (StorageHostError::corrupt("test"), "storage-corrupt"),
        (
            StorageHostError::CorruptLayout {
                path: "layout".into(),
            },
            "storage-corrupt",
        ),
        (StorageHostError::Io, "storage-io"),
    ] {
        assert_eq!(
            public_host_error(&BrokerHostError::Storage { source }),
            expected
        );
    }
}

#[test]
fn each_storage_rejection_maps_to_its_public_category() {
    use dekopon_broker_host::StorageRejection;
    use dekopon_storage_host::StorageFailureClass;

    for (reason, expected) in [
        (
            StorageRejection::Class(StorageFailureClass::Quota),
            "storage-quota",
        ),
        (
            StorageRejection::Class(StorageFailureClass::Timeout),
            "storage-timeout",
        ),
        (
            StorageRejection::Class(StorageFailureClass::Corrupt),
            "storage-corrupt",
        ),
        (
            StorageRejection::Class(StorageFailureClass::Denied),
            "storage-io",
        ),
        (
            StorageRejection::Class(StorageFailureClass::Io),
            "storage-io",
        ),
        (StorageRejection::Disabled, "storage-io"),
        (StorageRejection::Interface, "storage-io"),
    ] {
        let error = BrokerHostError::StorageCallRejected {
            provider: "storage-probe".parse().expect("provider"),
            capability: "storage-probe.run".parse().expect("capability"),
            reason,
        };
        assert_eq!(public_host_error(&error), expected);
        assert_eq!(
            provider_failure_detail(&error, &[], "guest explanation"),
            None
        );
    }
}

#[test]
fn a_rendered_evidence_value_is_absent_when_it_is_an_empty_list_or_null() {
    assert_eq!(super::rendered(&Vec::<String>::new()), None);
    assert_eq!(super::rendered(&None::<u8>), None);
}

fn permit(principal: &str, action: &str, kind: &str, resource: &str) -> String {
    format!(
        r#"@id("{principal}-{action}") permit(principal == Dekopon::Principal::"{principal}",
            action == Dekopon::Action::"{action}", resource == Dekopon::{kind}::"{resource}");"#
    )
}

const SECRET_DRN: &str = "drn:secret:http-probe/token";

fn capability_policy(permitted: &[(&str, &str)]) -> String {
    permitted
        .iter()
        .map(|(capability, provider)| permit("maintainer", capability, "Provider", provider))
        .collect()
}

fn http_probe_set() -> ConstraintSet {
    ConstraintSet {
        egress_profile: None,
        provider: "http-probe".parse().expect("provider"),
        constraints: ExecutionConstraints {
            http: Some(HttpConstraints {
                allowed_hosts: vec!["127.0.0.1:1".to_owned()],
                allowed_methods: vec!["GET".to_owned()],
                max_requests: 1,
                max_request_bytes: 4_096,
                max_response_bytes: 4_096,
                allow_plaintext_loopback: true,
                propagate_trace: false,
                request_templates: Vec::new(),
                signed_download: None,
            }),
            ..ExecutionConstraints::default()
        },
    }
}

fn cli_probe_set() -> ConstraintSet {
    ConstraintSet {
        egress_profile: None,
        provider: "cli-probe".parse().expect("provider"),
        constraints: ExecutionConstraints::default(),
    }
}

fn http_probe_binding() -> super::SecretUseBinding {
    super::SecretUseBinding {
        binding_id: "http-probe-token".to_owned(),
        secret: SECRET_DRN.parse().expect("secret"),
        capabilities: ["http-probe.fetch".parse().expect("capability")].into(),
        sink: dekopon_core::SecretSinkKind::HttpBearer,
        basic_username: None,
        header: None,
        allowed_hosts: vec!["127.0.0.1:1".to_owned()],
        allowed_methods: vec!["GET".to_owned()],
        allowed_paths: vec![dekopon_capability::HttpPathRule::Exact {
            path: "/api/v1/thing".to_owned(),
        }],
        allow_query: false,
        max_injections: 1,
    }
}

struct SurfaceBroker<'a> {
    root: &'a std::path::Path,
    policy: String,
    constraints: Vec<(CapabilityId, ConstraintSet)>,
    secret_binding: Option<Option<&'a str>>,
    identities: Vec<(&'a str, &'a str)>,
    storage: bool,
    binding: super::SecretUseBinding,
    credentials: serde_json::Value,
    storage_limits: dekopon_storage_host::StorageLimits,
}

impl<'a> SurfaceBroker<'a> {
    fn new(root: &'a std::path::Path, permitted: &[(&str, &str)]) -> Self {
        Self {
            root,
            policy: capability_policy(permitted),
            constraints: vec![
                (
                    "cli-probe.upper".parse().expect("capability"),
                    cli_probe_set(),
                ),
                (
                    "cli-probe.count".parse().expect("capability"),
                    cli_probe_set(),
                ),
                (
                    "http-probe.fetch".parse().expect("capability"),
                    http_probe_set(),
                ),
                (
                    "storage-probe.run".parse().expect("capability"),
                    ConstraintSet {
                        egress_profile: None,
                        ..storage_set(
                            "storage-probe",
                            StorageInterface::DurableFiles,
                            StorageAccess::ReadWrite,
                            StorageScope::SharedConversation,
                            Default::default(),
                            None,
                        )
                    },
                ),
            ],
            secret_binding: None,
            identities: Vec::new(),
            storage: true,
            binding: http_probe_binding(),
            credentials: serde_json::json!({}),
            storage_limits: dekopon_storage_host::StorageLimits::default(),
        }
    }

    fn with_credentials(mut self, credentials: serde_json::Value) -> Self {
        self.credentials = credentials;
        self
    }

    fn with_policy(mut self, policy: &str) -> Self {
        self.policy.push_str(policy);
        self
    }

    fn with_binding(mut self, binding: super::SecretUseBinding) -> Self {
        self.binding = binding;
        self
    }

    fn with_identities(mut self, identities: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        self.identities = identities.into_iter().collect();
        self
    }

    fn with_secret(mut self, permitted: bool, revision: Option<&'a str>) -> Self {
        if permitted {
            self.policy
                .push_str(&permit("maintainer", "secret.use", "Secret", SECRET_DRN));
        }
        self.secret_binding = Some(revision);
        self.with_credentials(serde_json::json!({
            "reviewer": { "http-probe": { "pick": [SECRET_DRN] } }
        }))
    }

    async fn build(self) -> Broker {
        self.try_build().await.expect("broker")
    }

    async fn try_build(self) -> Result<Broker, super::BrokerBuildError> {
        let _memoization = dekopon_broker_host::enable_test_component_memoization();
        let storage = self.storage.then(|| {
            dekopon_storage_host::StorageHost::open(
                self.root
                    .canonicalize()
                    .expect("canonical tempdir")
                    .join("storage"),
                self.storage_limits,
            )
            .expect("storage")
        });
        let registry = dekopon_broker_host::BrokerProviderRegistry::load_with_storage(
            [
                dekopon_test_support::provider_fixture("cli-probe-provider.wasm"),
                dekopon_test_support::provider_fixture("http-probe-provider.wasm"),
                dekopon_test_support::provider_fixture("storage-probe-provider.wasm"),
            ],
            BrokerHostLimits::default(),
            storage,
        )
        .await
        .expect("fixtures load");
        let world = PolicyWorld::new(
            std::iter::once("maintainer")
                .chain(self.identities.iter().map(|(_, principal)| *principal))
                .map(|principal| principal.parse().expect("principal")),
            registry
                .capabilities()
                .map(|(provider, capability)| (capability.id.clone(), provider.clone())),
        )
        .expect("world")
        .with_secrets([SECRET_DRN.parse().expect("secret")]);
        let mut broker = Broker::new(
            registry,
            "broker".parse().expect("principal"),
            PolicyEngine::new(&self.policy, &world).expect("policy"),
            ConstraintCatalog::new(self.constraints)
                .expect("constraints")
                .with_agent_credentials(
                    serde_json::from_value(self.credentials).expect("credentials"),
                ),
            IdentityDirectory::new(self.identities.iter().map(|(subject, principal)| {
                (
                    subject.parse().expect("subject"),
                    principal.parse().expect("principal"),
                )
            }))
            .expect("identities"),
            BrokerLimits::default(),
        )?;
        if let Some(revision) = self.secret_binding {
            let mut secrets =
                super::SecretCatalog::new(vec![self.binding], Arc::new(super::EmptySecretResolver))
                    .expect("binding");
            if let Some(revision) = revision {
                secrets = secrets
                    .with_authority_revision(revision.to_owned())
                    .expect("revision");
            }
            broker = broker.with_secret_catalog(secrets)?;
        }
        Ok(broker)
    }
}

const EGRESS_PERMIT: &str = r#"@id("egress")
    permit(principal, action == Dekopon::Action::"secret.use", resource)
    when { context.selection == "egress" };"#;

#[tokio::test]
async fn an_egress_profile_is_allowed_only_when_the_agent_lists_it_and_cedar_permits_it() {
    let context = member_context();
    let fetch: CapabilityId = "http-probe.fetch".parse().expect("capability");
    let listed = serde_json::json!({ "reviewer": { "http-probe": { "egress": [SECRET_DRN] } } });
    for (credentials, policy, expected) in [
        (listed.clone(), EGRESS_PERMIT, Some(true)),
        (listed, "", Some(false)),
        (
            serde_json::json!({ "builder": { "http-probe": { "egress": [SECRET_DRN] } } }),
            EGRESS_PERMIT,
            None,
        ),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut broker = SurfaceBroker::new(dir.path(), &[("http-probe.fetch", "http-probe")])
            .with_policy(policy)
            .with_binding(super::SecretUseBinding {
                binding_id: "http-probe-login".to_owned(),
                sink: dekopon_core::SecretSinkKind::VmEgressProfile,
                ..http_probe_binding()
            })
            .with_credentials(credentials.clone());
        broker.secret_binding = Some(None);
        for (capability, set) in &mut broker.constraints {
            if *capability == fetch {
                set.egress_profile = Some(super::EgressProfile {
                    drn: SECRET_DRN.parse().expect("secret"),
                });
            }
        }
        let broker = broker.build().await;
        let set = broker.constraints.get(&fetch).expect("constrained");
        assert_eq!(
            broker
                .egress_decision(&context, &fetch, set)
                .map(|egress| egress.decision.allowed),
            expected,
            "{credentials} {policy}"
        );
    }
}

#[test]
fn a_secret_binding_with_an_invalid_grant_is_refused_by_its_own_validation() {
    use dekopon_capability::SecretUseGrantError;

    http_probe_binding()
        .validate()
        .expect("the baseline binding is valid");
    let empty_scope = super::SecretUseBinding {
        allowed_hosts: Vec::new(),
        ..http_probe_binding()
    };
    assert_eq!(empty_scope.validate(), Err(SecretUseGrantError::EmptyScope));
}

#[test]
fn a_secret_catalog_lists_the_secrets_its_bindings_name() {
    let catalog = super::SecretCatalog::new(
        vec![http_probe_binding()],
        Arc::new(super::EmptySecretResolver),
    )
    .expect("catalog");
    assert_eq!(
        catalog.drns().map(|drn| drn.as_str()).collect::<Vec<_>>(),
        [SECRET_DRN]
    );
}

#[test]
fn secret_catalog_refuses_each_binding_that_exceeds_its_capability_http_constraint() {
    use super::{BrokerBuildError, SecretCatalog, SecretUseBinding};

    fn broker_error(binding: SecretUseBinding) -> Option<BrokerBuildError> {
        let constraints = ConstraintCatalog::new([
            (
                "http-probe.fetch".parse().expect("capability"),
                http_probe_set(),
            ),
            (
                "cli-probe.upper".parse().expect("capability"),
                cli_probe_set(),
            ),
        ])
        .expect("constraints");
        SecretCatalog::new(vec![binding], Arc::new(super::EmptySecretResolver))
            .expect("a well-formed binding builds")
            .validate(&constraints)
            .err()
    }

    assert!(broker_error(http_probe_binding()).is_none());
    assert!(matches!(
        broker_error(SecretUseBinding {
            capabilities: ["missing.capability".parse().expect("capability")].into(),
            ..http_probe_binding()
        }),
        Some(BrokerBuildError::SecretBindingUnknownCapability { .. })
    ));
    assert!(matches!(
        broker_error(SecretUseBinding {
            capabilities: ["cli-probe.upper".parse().expect("capability")].into(),
            ..http_probe_binding()
        }),
        Some(BrokerBuildError::SecretBindingWithoutHttp { .. })
    ));
    for (name, binding) in [
        (
            "more injections than the capability may send requests",
            SecretUseBinding {
                max_injections: 2,
                ..http_probe_binding()
            },
        ),
        (
            "a host the capability does not allow",
            SecretUseBinding {
                allowed_hosts: vec!["127.0.0.1:2".to_owned()],
                ..http_probe_binding()
            },
        ),
        (
            "a method the capability does not allow",
            SecretUseBinding {
                allowed_methods: vec!["POST".to_owned()],
                ..http_probe_binding()
            },
        ),
    ] {
        assert!(
            matches!(
                broker_error(binding),
                Some(BrokerBuildError::SecretBindingExceedsCapability { .. })
            ),
            "{name}"
        );
    }
}

#[test]
fn validate_set_constraints_refuses_each_inconsistent_constraint_set() {
    use super::{BrokerBuildError, validate_set_constraints};
    use dekopon_capability::{AssetConstraints, SecretUseGrant};

    let id = "cli-probe.upper".parse().expect("fixture capability");
    let valid = |set: &ConstraintSet| validate_set_constraints(&id, set);
    let with = |constraints: ExecutionConstraints| ConstraintSet {
        egress_profile: None,
        constraints,
        ..cli_probe_set()
    };
    let storage = |access| StorageConstraints {
        isolation: Default::default(),
        interface: StorageInterface::DurableFiles,
        access,
        scope: StorageScope::SharedConversation,
        retention: Default::default(),
        namespace: None,
    };
    let asset = |attach, remove, send| {
        Some(AssetConstraints {
            attach,
            remove,
            send,
            ..Default::default()
        })
    };
    let secret_use = SecretUseGrant {
        secret: SECRET_DRN.parse().expect("secret"),
        sink: dekopon_core::SecretSinkKind::HttpBearer,
        basic_username: None,
        header: None,
        allowed_hosts: vec!["127.0.0.1:1".to_owned()],
        allowed_methods: vec!["GET".to_owned()],
        allowed_paths: vec![dekopon_capability::HttpPathRule::Exact {
            path: "/".to_owned(),
        }],
        allow_query: false,
        max_injections: 1,
        binding_id: "binding".to_owned(),
        map_revision: None,
    };

    valid(&with(ExecutionConstraints {
        storage: Some(storage(StorageAccess::ReadWrite)),
        asset: asset(true, false, false),
        ..ExecutionConstraints::default()
    }))
    .expect("a consistent set is valid");

    let storage_and_http = ExecutionConstraints {
        storage: Some(storage(StorageAccess::ReadOnly)),
        ..http_probe_set().constraints
    };
    valid(&with(storage_and_http)).expect("http beside storage is valid");
    let rows = [
        (
            super::PolicyConstraintProblem::ZeroTimeout,
            with(ExecutionConstraints {
                timeout_ms: 0,
                ..ExecutionConstraints::default()
            }),
        ),
        (
            super::PolicyConstraintProblem::SecretUse,
            with(ExecutionConstraints {
                secret_use: Some(secret_use),
                ..ExecutionConstraints::default()
            }),
        ),
    ];
    for (expected, set) in rows {
        assert!(
            matches!(valid(&set), Err(BrokerBuildError::InvalidPolicyConstraints { capability, problem })
            if capability == id && problem == expected)
        );
    }
}

fn invocation_with_input(input: serde_json::Value) -> dekopon_broker_protocol::InvocationRequest {
    dekopon_broker_protocol::InvocationRequest {
        id: "invoke-input".parse().expect("invocation"),
        capability: "cli-probe.upper".parse().expect("capability"),
        trace_parent: "00-0000000000000000000000000000f1c7-00000000000000f1-00"
            .parse()
            .expect("traceparent"),
        input,
        memory: None,
        secret_use: None,
    }
}

#[test]
fn merge_space_decision_ands_each_verdict_and_unions_policy_ids() {
    use super::{DenyingPrincipal, SpaceDecision, merge_space_decision};

    let decision = |asker: bool, space: bool, ids: &[&str]| SpaceDecision {
        id: "space".parse().expect("principal"),
        asker_allowed: Some(asker),
        allowed: Some(space),
        policy_ids: ids.iter().map(|id| (*id).to_owned()).collect(),
        denied_by: None,
    };
    for (previous, next, asker, space, denied_by) in [
        ((true, true), (true, true), true, true, None),
        (
            (true, true),
            (false, true),
            false,
            true,
            Some(DenyingPrincipal::Asker),
        ),
        (
            (true, true),
            (true, false),
            true,
            false,
            Some(DenyingPrincipal::Space),
        ),
        (
            (false, true),
            (true, true),
            false,
            true,
            Some(DenyingPrincipal::Asker),
        ),
        (
            (true, false),
            (true, true),
            true,
            false,
            Some(DenyingPrincipal::Space),
        ),
        (
            (false, false),
            (true, true),
            false,
            false,
            Some(DenyingPrincipal::Both),
        ),
    ] {
        let mut merged = Some(decision(previous.0, previous.1, &["b", "a"]));
        merge_space_decision(&mut merged, Some(decision(next.0, next.1, &["c", "a"])));
        let merged = merged.expect("a decision");
        assert_eq!(
            (merged.asker_allowed, merged.allowed, merged.denied_by),
            (Some(asker), Some(space), denied_by),
            "{previous:?} then {next:?}"
        );
        assert_eq!(merged.policy_ids, ["a", "b", "c"]);
    }

    let mut kept = Some(decision(true, true, &["a"]));
    merge_space_decision(&mut kept, None);
    assert_eq!(kept, Some(decision(true, true, &["a"])));
}

#[tokio::test]
async fn a_display_principal_is_the_one_the_identities_map_or_none() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = SurfaceBroker::new(root.path(), &[])
        .with_identities([("drn:slack:user:t0123abc:u1", "ann")])
        .build()
        .await;
    for (subject, expected) in [
        ("drn:slack:user:t0123abc:u1", Some("ann")),
        ("drn:slack:user:t0123abc:u2", None),
    ] {
        let subject = dekopon_core::AttestedSubject::one(subject.parse().expect("subject"))
            .expect("one form");
        assert_eq!(
            broker.display_principal(&subject),
            expected.map(|id| id.parse().expect("principal"))
        );
    }
}

thread_local! {
    pub(super) static CAPABILITY_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

async fn command_broker(
    sets: &[(&str, ConstraintSet)],
    policy: &str,
    storage: Option<dekopon_storage_host::StorageHost>,
) -> Broker {
    let providers = sets
        .iter()
        .map(|(_, set)| &set.provider)
        .collect::<std::collections::BTreeSet<_>>();
    let registry = dekopon_broker_host::BrokerProviderRegistry::load_with_storage(
        providers
            .into_iter()
            .map(|id| dekopon_test_support::provider_fixture(&format!("{id}-provider.wasm"))),
        BrokerHostLimits::default(),
        storage,
    )
    .await
    .expect("command fixtures");
    broker_with_commands(registry, sets, policy)
}

fn broker_with_commands(
    registry: dekopon_broker_host::BrokerProviderRegistry,
    sets: &[(&str, ConstraintSet)],
    policy: &str,
) -> Broker {
    let world = PolicyWorld::new(
        ["maintainer", "reader"].map(|id| id.parse().unwrap()),
        registry
            .capabilities()
            .map(|(provider, cap)| (cap.id.clone(), provider.clone())),
    )
    .expect("world");
    Broker::new(
        registry,
        "broker".parse().unwrap(),
        PolicyEngine::new(policy, &world).expect("policy"),
        ConstraintCatalog::new(
            sets.iter()
                .map(|(id, set)| (id.parse().unwrap(), set.clone())),
        )
        .unwrap(),
        IdentityDirectory::empty(),
        BrokerLimits::default(),
    )
    .expect("broker")
}

#[tokio::test]
async fn running_a_word_matches_the_full_vocabulary_for_each_principal_agent_and_scope() {
    use dekopon_broker_host::CommandRunOutcome;
    use dekopon_broker_protocol::{ChatTransportKind, ConversationKind, Trigger};

    let plain = cli_probe_set();
    let storage = storage_set(
        "cli-probe",
        StorageInterface::DurableFiles,
        StorageAccess::ReadOnly,
        StorageScope::Space,
        Default::default(),
        None,
    );
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap().join("storage");
    let host = dekopon_storage_host::StorageHost::open(root, Default::default()).unwrap();
    let broker = command_broker(
        &[
            ("cli-probe.upper", plain.clone()),
            ("cli-probe.count", plain),
            ("cli-probe.reverse", storage),
            ("http-probe.fetch", http_probe_set()),
        ],
        r#"
        @id("review-upper")
        permit(principal == Dekopon::Principal::"maintainer", action == Dekopon::Action::"cli-probe.upper",
               resource == Dekopon::Provider::"cli-probe") when { context.agent == "reviewer" };
        @id("help-count")
        permit(principal == Dekopon::Principal::"reader", action == Dekopon::Action::"cli-probe.count",
               resource == Dekopon::Provider::"cli-probe") when { context.agent == "helper" };
        @id("read-http")
        permit(principal == Dekopon::Principal::"reader", action == Dekopon::Action::"http-probe.fetch",
               resource == Dekopon::Provider::"http-probe");
        @id("space-only")
        permit(principal == Dekopon::Principal::"reader", action == Dekopon::Action::"cli-probe.reverse",
               resource == Dekopon::Provider::"cli-probe");
        "#,
        Some(host),
    )
    .await;
    let scope = chat_scope(
        ChatTransportKind::Slack,
        ConversationKind::Channel,
        Trigger::Message,
    );
    let argv = ["--help".to_owned()];
    for principal in ["maintainer", "reader"] {
        for agent in ["reviewer", "helper"] {
            for chat in [None, Some(scope.clone())] {
                let context = AuthenticatedContext::build(
                    principal.parse().unwrap(),
                    Actor::Agent {
                        agent: agent.parse().unwrap(),
                    },
                    Some("gateway".parse().unwrap()),
                    Some("drn:slack:user:t0123abc:u9xyz".parse().unwrap()),
                    chat,
                )
                .unwrap();
                let words = broker.command_words(&context);
                for word in ["probe", "httpprobe"] {
                    CAPABILITY_CHECKS.set(0);
                    let outcome = broker
                        .run_command(&context, None, None, word, &argv, false)
                        .await
                        .unwrap();
                    if word == "probe" && context.chat_scope().is_none() {
                        assert_eq!(CAPABILITY_CHECKS.get(), 0);
                    }
                    let expected = if words.iter().any(|candidate| candidate == word) {
                        CommandRunOutcome::Rendered {
                            stdout: broker.command_word_help(&context)[word].clone(),
                            stderr: String::new(),
                            status: 0,
                        }
                    } else {
                        CommandRunOutcome::Rendered {
                            stdout: String::new(),
                            stderr: format!(
                                "dekopon-shell: {word}: nothing in {word} is granted in this chat. `cap --list` shows what is.\n"
                            ),
                            status: 127,
                        }
                    };
                    assert_eq!(outcome, expected, "{context:?} {word}");
                }
            }
        }
    }
}

async fn wide_broker(granted: &[String], missing: &[String]) -> Broker {
    let manifest = serde_json::json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": "wide",
        "description": "Many actions",
        "commandWords": ["wide"],
        "capabilities": granted.iter().chain(missing).rev().map(|id| serde_json::json!({
            "id": id,
            "description": "one",
            "inputSchema": {"type": "object"},
        })).collect::<Vec<_>>(),
    });
    let provider = command_provider(
        &manifest.to_string(),
        r#"{"outcome":"rendered","stdout":"Wide help\n","stderr":"","status":0}"#,
    );
    let registry = dekopon_broker_host::BrokerProviderRegistry::load(
        [provider.path()],
        BrokerHostLimits::default(),
    )
    .await
    .expect("wide provider");
    let set = ConstraintSet {
        provider: "wide".parse().unwrap(),
        ..cli_probe_set()
    };
    let sets = granted
        .iter()
        .map(|id| (id.as_str(), set.clone()))
        .collect::<Vec<_>>();
    broker_with_commands(
        registry,
        &sets,
        r#"@id("all") permit(principal, action, resource);"#,
    )
}

fn action_names(count: usize) -> Vec<String> {
    (0..count)
        .map(|index| format!("wide.action-{index:03}"))
        .collect()
}

fn boundary_actions(bytes: usize) -> Vec<String> {
    let mut names = action_names(90);
    let padding = bytes - names.join(", ").len();
    names[0].push_str(&"x".repeat(padding));
    assert_eq!(names.join(", ").len(), bytes);
    names
}

#[tokio::test]
async fn chat_help_counts_missing_actions_only_above_1536_bytes() {
    use dekopon_broker_host::CommandRunOutcome;

    let granted = ["wide.get", "wide.list", "wide.show"].map(str::to_owned);
    let listed = |names: &[String]| {
        format!(
            "Wide help\nIn this plugin but not granted in this chat: {}.\n",
            names.join(", ")
        )
    };
    let counted = |missing: usize, total: usize| {
        format!(
            "Wide help\n{missing} of this plugin's {total} actions aren't granted in this chat. `cap --list` shows what is.\n"
        )
    };
    let sixty = action_names(60);
    let at_limit = boundary_actions(1536);
    for (missing, expected) in [
        (&action_names(197), counted(197, 200)),
        (&sixty, listed(&sixty)),
        (&at_limit, listed(&at_limit)),
        (&boundary_actions(1537), counted(90, 93)),
    ] {
        let broker = wide_broker(&granted, missing).await;
        let context = member_context();
        let (_, _, pages) = broker.capability_view(&context);
        assert_eq!(pages["wide"], expected);
        assert_eq!(
            broker
                .run_command(&context, None, None, "wide", &["--help".to_owned()], false)
                .await
                .unwrap(),
            CommandRunOutcome::Rendered {
                stdout: expected,
                stderr: String::new(),
                status: 0,
            }
        );
    }
}

#[tokio::test]
async fn proposal_refusal_counts_granted_actions_only_above_1536_bytes() {
    let denied = "wide.write".parse().unwrap();
    let at_limit = boundary_actions(1536);
    for (granted, others) in [
        (
            &action_names(131),
            "131 other actions are: `cap --list` shows them.".to_owned(),
        ),
        (
            &action_names(3),
            "Granted here: wide.action-000, wide.action-001, wide.action-002.".to_owned(),
        ),
        (&at_limit, format!("Granted here: {}.", at_limit.join(", "))),
        (
            &boundary_actions(1537),
            "90 other actions are: `cap --list` shows them.".to_owned(),
        ),
    ] {
        let broker = wide_broker(granted, &["wide.write".to_owned()]).await;
        let refusal = broker
            .proposal_refusal(&member_context(), None, None, "wide", &denied)
            .unwrap();
        if granted.len() == 131 {
            assert!(refusal.len() < 400);
        }
        assert_eq!(
            refusal,
            format!(
                "dekopon-shell: wide: wide.write isn't granted in this chat. {others} `wide --help` shows command syntax.\n"
            )
        );
    }
}

#[tokio::test]
async fn help_names_forbidden_and_unconfigured_capabilities_in_order() {
    use dekopon_broker_host::CommandRunOutcome;

    let set = cli_probe_set();
    let broker = command_broker(
        &[("cli-probe.upper", set.clone()), ("cli-probe.reverse", set)],
        r#"@id("all") permit(principal, action, resource);
           @id("no-upper") forbid(principal, action == Dekopon::Action::"cli-probe.upper", resource);"#,
        None,
    ).await;
    let context = member_context();
    let line = "In this plugin but not granted in this chat: cli-probe.count, cli-probe.upper.";
    CAPABILITY_CHECKS.set(0);
    let (_, _, pages) = broker.capability_view(&context);
    assert_eq!(CAPABILITY_CHECKS.get(), 2);
    assert_eq!(pages["probe"].lines().last(), Some(line));
    assert_eq!(broker.command_word_help(&context), pages);
    for args in ["--help", "upper --help", "-h", "help", "help upper"] {
        let argv = args
            .split_whitespace()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        CAPABILITY_CHECKS.set(0);
        let outcome = broker
            .run_command(&context, None, None, "probe", &argv, false)
            .await
            .unwrap();
        let CommandRunOutcome::Rendered {
            stdout,
            stderr,
            status: 0,
        } = outcome
        else {
            panic!("{args}: {outcome:?}");
        };
        assert_eq!(CAPABILITY_CHECKS.get(), 2);
        assert!(stderr.is_empty());
        assert_eq!(stdout.lines().last(), Some(line), "{args}");
        if args == "--help" {
            assert_eq!(stdout, pages["probe"]);
        }
    }
}

#[tokio::test]
async fn running_a_granted_word_checks_only_the_first_grant_even_with_other_providers() {
    use dekopon_broker_protocol::{ChatTransportKind, ConversationKind, Trigger};

    let context = attested_agent_context(
        "drn:slack:user:t0123abc:u9xyz",
        chat_scope(
            ChatTransportKind::Slack,
            ConversationKind::Channel,
            Trigger::Message,
        ),
    );
    let plain = cli_probe_set();
    let sets = [
        ("cli-probe.upper", plain.clone()),
        ("cli-probe.count", plain),
        ("http-probe.fetch", http_probe_set()),
    ];
    let policy = capability_policy(&[
        ("cli-probe.upper", "cli-probe"),
        ("cli-probe.count", "cli-probe"),
    ]);
    for entries in [&sets[..2], &sets[..]] {
        let broker = command_broker(entries, &policy, None).await;
        CAPABILITY_CHECKS.set(0);
        assert_eq!(broker.command_words(&context), ["probe"]);
        assert_eq!(CAPABILITY_CHECKS.get(), entries.len());
        for args in ["upper --text help", "bogus", "--version"] {
            let argv = args
                .split_whitespace()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            CAPABILITY_CHECKS.set(0);
            let result = broker
                .run_command(&context, None, None, "probe", &argv, false)
                .await
                .unwrap();
            assert_eq!(CAPABILITY_CHECKS.get(), 1);
            assert_eq!(
                result,
                broker
                    .registry
                    .run_command("probe", &argv, false)
                    .await
                    .unwrap()
            );
        }
    }
}

fn aliased_fs_provider() -> tempfile::NamedTempFile {
    let capability = |id: &str| {
        serde_json::json!({
            "id": id,
            "description": "Alias fixture",
            "inputSchema": {"type": "object"}
        })
    };
    let manifest = serde_json::json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": "fs",
        "description": "Alias probe",
        "commandWords": ["fs"],
        "aliases": [{"name": "ls", "word": "fs", "args": ["ls"]}],
        "capabilities": [capability("fs.list"), capability("fs.write")]
    })
    .to_string();
    let proposed = r#"{"outcome":"proposed","capability":"fs.list","input":{}}"#;
    command_provider(&manifest, proposed)
}

fn command_provider(manifest: &str, outcome: &str) -> tempfile::NamedTempFile {
    let wat = format!(
        r#"(component
            (core module $m
                (memory (export "memory") 1)
                (data (i32.const 0) "{manifest_at}")
                (data (i32.const 8) "{outcome_at}")
                (data (i32.const 64) "{manifest}")
                (data (i32.const 32768) "{outcome}")
                (func (export "realloc") (param i32 i32 i32 i32) (result i32) i32.const 36864)
                (func (export "describe") (result i32) i32.const 0)
                (func (export "invoke") (param i32 i32 i32 i32) (result i32) i32.const 16)
                (func (export "command") (param i32 i32 i32) (result i32) i32.const 8))
            (core instance $i (instantiate $m))
            (func (export "describe") (result string)
                (canon lift (core func $i "describe") (memory (core memory $i "memory"))))
            (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
                (canon lift (core func $i "invoke") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
            (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
                (canon lift (core func $i "command") (memory (core memory $i "memory")) (realloc (core func $i "realloc")))))"#,
        manifest_at = manifest_descriptor(64, manifest.len()),
        outcome_at = manifest_descriptor(32768, outcome.len()),
        manifest = hex(manifest.as_bytes()),
        outcome = hex(outcome.as_bytes()),
    );
    let mut provider = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(
        &mut provider,
        &wat::parse_str(wat).expect("valid inline component"),
    )
    .unwrap();
    provider
}

#[tokio::test]
async fn an_alias_is_offered_and_run_exactly_where_its_command_is_granted() {
    use dekopon_broker_host::{BrokerProviderRegistry, CommandRunOutcome};
    use dekopon_broker_protocol::{ChatTransportKind, ConversationKind, Trigger};

    let provider = aliased_fs_provider();
    let context = attested_agent_context(
        "drn:slack:user:t0123abc:u9xyz",
        chat_scope(
            ChatTransportKind::Slack,
            ConversationKind::Channel,
            Trigger::Message,
        ),
    );
    let set = ConstraintSet {
        provider: "fs".parse().unwrap(),
        ..cli_probe_set()
    };
    for granted in [true, false] {
        let registry = BrokerProviderRegistry::load([provider.path()], BrokerHostLimits::default())
            .await
            .expect("the aliased provider loads");
        let world = PolicyWorld::new(
            ["maintainer", "reader"].map(|id| id.parse().unwrap()),
            registry
                .capabilities()
                .map(|(provider, cap)| (cap.id.clone(), provider.clone())),
        )
        .expect("world");
        let policy = if granted {
            capability_policy(&[("fs.list", "fs")])
        } else {
            String::new()
        };
        let broker = Broker::new(
            registry,
            "broker".parse().unwrap(),
            PolicyEngine::new(&policy, &world).expect("policy"),
            ConstraintCatalog::new([("fs.list".parse().unwrap(), set.clone())]).unwrap(),
            IdentityDirectory::empty(),
            BrokerLimits::default(),
        )
        .expect("broker");

        let words = broker.command_words(&context);
        let mut outcomes = Vec::new();
        for (word, argv) in [("ls", vec!["-l"]), ("fs", vec!["ls", "-l"])] {
            let argv = argv.into_iter().map(str::to_owned).collect::<Vec<_>>();
            outcomes.push(
                broker
                    .run_command(&context, None, None, word, &argv, false)
                    .await
                    .expect("the word is known"),
            );
        }
        assert_eq!(outcomes[0], outcomes[1], "granted: {granted}");
        if granted {
            assert_eq!(words, ["fs", "ls"]);
            let (_, _, pages) = broker.capability_view(&context);
            assert_eq!(
                pages["ls"].lines().last(),
                Some("In this plugin but not granted in this chat: fs.write.")
            );
            assert!(pages["ls"].starts_with("`ls` runs `fs ls`."), "{pages:?}");
            assert!(
                matches!(&outcomes[0], CommandRunOutcome::Proposed { capability, .. } if capability.as_str() == "fs.list"),
                "{:?}",
                outcomes[0]
            );
        } else {
            assert!(words.is_empty(), "{words:?}");
            assert_eq!(
                outcomes[0],
                CommandRunOutcome::Rendered {
                    stdout: String::new(),
                    stderr: "dekopon-shell: fs: nothing in fs is granted in this chat. `cap --list` shows what is.\n".to_owned(),
                    status: 127,
                }
            );
        }
    }
}

const SESSION_MEMBER: &str = "drn:slack:user:t0123abc:u9xyz";

fn session_broker(root: &std::path::Path) -> SurfaceBroker<'_> {
    let mut broker = SurfaceBroker::new(
        root,
        &[
            ("cli-probe.upper", "cli-probe"),
            ("cli-probe.count", "cli-probe"),
            ("storage-probe.run", "storage-probe"),
        ],
    )
    .with_identities([
        (SESSION_MEMBER, "maintainer"),
        ("drn:slack:channel:t0123abc:c0123abc", "team-channel"),
    ]);
    for principal in ["maintainer", "team-channel"] {
        for agent in ["reviewer", "helper"] {
            broker = broker.with_policy(&format!(
                r#"@id("{principal}-prompts-{agent}")
                permit(principal == Dekopon::Principal::"{principal}",
                    action == Dekopon::Action::"agent.prompt",
                    resource == Dekopon::Agent::"{agent}");"#
            ));
        }
    }
    for (capability, provider) in [
        ("cli-probe.upper", "cli-probe"),
        ("storage-probe.run", "storage-probe"),
    ] {
        broker = broker.with_policy(&permit("team-channel", capability, "Provider", provider));
    }
    broker
        .constraints
        .iter_mut()
        .find(|(capability, _)| capability.as_str() == "storage-probe.run")
        .and_then(|(_, set)| set.constraints.storage.as_mut())
        .expect("storage route")
        .scope = StorageScope::Space;
    broker
}

fn session_claim(
    conversation: dekopon_broker_protocol::ConversationKind,
    agent: &str,
) -> dekopon_broker_protocol::Attestation {
    let mut scope = chat_scope(
        dekopon_broker_protocol::ChatTransportKind::Slack,
        conversation,
        dekopon_broker_protocol::Trigger::Message,
    );
    if conversation == dekopon_broker_protocol::ConversationKind::DirectMessage {
        scope.conversation.id = "d0123abc".to_owned();
    } else {
        scope.conversation.thread = Some("1712345678.000100".to_owned());
    }
    dekopon_broker_protocol::Attestation::for_chat(
        dekopon_core::AttestedSubject::one(SESSION_MEMBER.parse().expect("subject"))
            .expect("subject"),
        agent.parse().expect("agent"),
        scope,
    )
}

#[tokio::test]
async fn comment_authority_requires_both_attestations_and_the_same_numeric_person_on_every_leg() {
    use dekopon_broker_protocol::{CommentOrigin, ConversationKind, Trigger, WriterResolution};
    use dekopon_core::AttestedSubject;
    let root = tempfile::tempdir().unwrap();
    let broker = session_broker(root.path())
        .with_identities([
            (SESSION_MEMBER, "maintainer"),
            ("drn:slack:channel:t0123abc:c0123abc", "team-channel"),
            ("drn:github:user-id::42", "maintainer"),
            ("drn:github:user::oldname", "maintainer"),
            ("drn:github:user::other", "reader"),
            ("drn:github:user-id::43", "reader"),
        ])
        .build()
        .await;
    let grant = super::AttestorGrant { namespaces: None };
    let gateway = gateway_peer();
    let writer = |login, id| AttestedSubject::github_user(login, id).unwrap();
    let resolve = |login, id| broker.resolve_writer(Some(&grant), &writer(login, id));
    assert_eq!(resolve("oldname", 55), WriterResolution::Refused);
    assert_eq!(resolve("visitor", 55), WriterResolution::Unmapped);
    assert_eq!(resolve("other", 42), WriterResolution::Refused);
    assert_eq!(resolve("ghost", 42), WriterResolution::Refused);
    assert!(
        matches!(resolve("renamed",42),WriterResolution::Mapped { principal } if principal.as_str() == "maintainer")
    );
    let mut claim = session_claim(ConversationKind::Thread, "reviewer");
    claim.comment = Some(Box::new(CommentOrigin {
        destination: std::mem::replace(&mut claim.subjects, writer("renamed", 42)),
        target: "acme/widget#780".parse().unwrap(),
        principal: "maintainer".parse().unwrap(),
    }));
    let accepted = |claim: &_, grant: &super::AttestorGrant| {
        broker
            .resolve_context(&gateway, Some(grant), claim)
            .1
            .is_none()
    };
    assert!(!accepted(&claim, &grant));
    for trigger in [Trigger::Wake, Trigger::Job] {
        claim.scope.as_mut().unwrap().trigger = trigger;
        assert!(accepted(&claim, &grant));
        let (context, _) = broker.resolve_context(&gateway, Some(&grant), &claim);
        assert_eq!(context.principal().as_str(), "maintainer");
        assert_eq!(context.space.as_ref().unwrap().as_str(), "team-channel");
        assert_eq!(
            super::policy_context(&context).comment.unwrap().number,
            780_u64.try_into().unwrap()
        );
        for scopes in [
            vec!["drn:github:user::*", "drn:github:user-id::*"],
            vec!["drn:slack:*:*:*", "drn:github:user::*"],
        ] {
            let partial = super::AttestorGrant {
                namespaces: Some(scopes.into_iter().map(|s| s.parse().unwrap()).collect()),
            };
            assert!(!accepted(&claim, &partial));
        }
    }
    claim.subjects = writer("renamed", 43);
    assert!(!accepted(&claim, &grant));
    claim.subjects = writer("oldname", 55);
    assert!(!accepted(&claim, &grant));
    claim.subjects = writer("renamed", 42);
    claim.comment = None;
    assert!(!accepted(&claim, &grant));
}

#[tokio::test]
async fn comment_invocations_intersect_the_writer_and_room_without_the_setters_write() {
    use dekopon_broker_protocol::{CommentOrigin, ConversationKind, Trigger};
    use dekopon_capability::InvocationOutcome;
    let root = tempfile::tempdir().unwrap();
    let mut claim = session_claim(ConversationKind::Thread, "reviewer");
    claim.scope.as_mut().unwrap().trigger = Trigger::Wake;
    claim.comment = Some(Box::new(CommentOrigin {
        destination: std::mem::replace(
            &mut claim.subjects,
            dekopon_core::AttestedSubject::github_user("writer", 42).unwrap(),
        ),
        target: "acme/widget#780".parse().unwrap(),
        principal: "maintainer".parse().unwrap(),
    }));
    for shared_write in [false, true] {
        let mut builder = SurfaceBroker::new(
            root.path(),
            &[
                ("storage-probe.run", "storage-probe"),
                ("cli-probe.upper", "cli-probe"),
            ],
        )
        .with_identities([
            (SESSION_MEMBER, "setter"),
            ("drn:slack:channel:t0123abc:c0123abc", "room"),
            ("drn:github:user-id::42", "maintainer"),
        ])
        .with_policy(&permit("maintainer", "agent.prompt", "Agent", "reviewer"))
        .with_policy(&permit("room", "agent.prompt", "Agent", "reviewer"))
        .with_policy(&permit("room", "cli-probe.upper", "Provider", "cli-probe"))
        .with_policy(&permit(
            "setter",
            "http-probe.conditional-write",
            "Provider",
            "http-probe",
        ))
        .with_policy(&permit(
            "room",
            "http-probe.conditional-write",
            "Provider",
            "http-probe",
        ));
        if shared_write {
            builder = builder.with_policy(&permit(
                "room",
                "storage-probe.run",
                "Provider",
                "storage-probe",
            ));
        }
        builder.constraints.push((
            "http-probe.conditional-write".parse().unwrap(),
            ConstraintSet { ..http_probe_set() },
        ));
        let broker = builder.build().await;
        for (capability, input, permitted) in [
            ("cli-probe.upper", serde_json::json!({"text":"test"}), true),
            (
                "http-probe.conditional-write",
                serde_json::json!({"uri":"http://127.0.0.1:1/api/v1/thing"}),
                false,
            ),
            (
                "storage-probe.run",
                serde_json::json!({"mode":"success"}),
                shared_write,
            ),
        ] {
            let request = dekopon_broker_protocol::InvocationRequest {
                input,
                ..invocation_with_capability("comment-invocation", capability.parse().unwrap())
            };
            let (assets, stdout) = stdout_assets();
            let invoked = broker
                .invoke(
                    &gateway_peer(),
                    Some(&super::AttestorGrant { namespaces: None }),
                    Some(&claim.bound_to(request.id.clone())),
                    request,
                    assets,
                )
                .await
                .unwrap();
            stdout.join().unwrap();
            let expected = if permitted {
                InvocationOutcome::Succeeded
            } else {
                InvocationOutcome::Denied
            };
            assert_eq!(
                invoked.result.outcome, expected,
                "{capability}: {:?}",
                invoked.result.error
            );
        }
    }
}

fn gateway_peer() -> AuthenticatedContext {
    AuthenticatedContext::new(
        "gateway".parse().expect("principal"),
        Actor::Service {
            principal: "gateway".parse().expect("principal"),
        },
    )
    .expect("gateway")
}

#[tokio::test]
async fn a_proposal_is_granted_exactly_when_the_session_surface_lists_it() {
    use dekopon_broker_protocol::ConversationKind;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = session_broker(root.path()).build().await;
    let gateway = gateway_peer();
    let grant = super::AttestorGrant { namespaces: None };
    let member = attested_agent_context(
        SESSION_MEMBER,
        chat_scope(
            dekopon_broker_protocol::ChatTransportKind::Slack,
            ConversationKind::Channel,
            dekopon_broker_protocol::Trigger::Message,
        ),
    );
    let capabilities = broker
        .constraints
        .iter()
        .map(|(capability, _)| capability.clone())
        .chain(["cli-probe.reverse"
            .parse()
            .expect("unconfigured capability")])
        .collect::<Vec<CapabilityId>>();
    let sessions = [
        (
            "channel",
            &gateway,
            Some(session_claim(ConversationKind::Channel, "reviewer")),
        ),
        (
            "direct",
            &gateway,
            Some(session_claim(ConversationKind::DirectMessage, "reviewer")),
        ),
        (
            "refused",
            &gateway,
            Some(session_claim(ConversationKind::Channel, "stranger")),
        ),
        ("unattested", &member, None),
    ];
    let mut surfaces = BTreeMap::new();
    for (name, peer, claim) in &sessions {
        let listed = broker
            .session_surface(peer, Some(&grant), claim.as_ref())
            .ok()
            .map(|(available, ..)| {
                available
                    .into_iter()
                    .map(|available| available.capability.id.to_string())
                    .collect::<std::collections::BTreeSet<_>>()
            })
            .unwrap_or_default();
        for capability in &capabilities {
            assert_eq!(
                broker
                    .proposal_refusal(peer, Some(&grant), claim.as_ref(), "probe", capability)
                    .is_none(),
                listed.contains(capability.as_str()),
                "{name}: {capability}"
            );
        }
        surfaces.insert(*name, listed);
    }
    let listed = |session: &str| {
        surfaces[session]
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        listed("channel"),
        ["cli-probe.upper", "storage-probe.run"],
        "the space principal narrows the asker and alone opens space storage"
    );
    assert_eq!(listed("direct"), ["cli-probe.count", "cli-probe.upper"]);
    assert!(listed("refused").is_empty());
    assert_eq!(listed("unattested"), ["cli-probe.count", "cli-probe.upper"]);
}

#[tokio::test]
async fn a_granted_proposal_costs_the_same_policy_checks_however_many_capabilities_exist() {
    let gateway = gateway_peer();
    let grant = super::AttestorGrant { namespaces: None };
    let claim = session_claim(
        dekopon_broker_protocol::ConversationKind::DirectMessage,
        "reviewer",
    );
    let mut checks = Vec::new();
    for padding in [0, 256] {
        let root = tempfile::tempdir().expect("tempdir");
        let mut broker = session_broker(root.path()).build().await;
        let template = broker
            .constraints
            .get(&"cli-probe.count".parse().expect("capability"))
            .expect("configured")
            .clone();
        for index in 0..padding {
            broker.constraints.sets.insert(
                format!("cli-probe.padding-{index}")
                    .parse()
                    .expect("capability"),
                template.clone(),
            );
        }
        CAPABILITY_CHECKS.set(0);
        let proposed = broker
            .run_command(
                &gateway,
                Some(&grant),
                Some(&claim),
                "probe",
                &["count".to_owned(), "-".to_owned()],
                true,
            )
            .await
            .expect("the word runs");
        let dekopon_broker_host::CommandRunOutcome::Proposed { capability, .. } = proposed else {
            panic!("a piped count proposes, got {proposed:?}");
        };
        assert!(
            broker
                .proposal_refusal(&gateway, Some(&grant), Some(&claim), "probe", &capability)
                .is_none()
        );
        checks.push(CAPABILITY_CHECKS.get());

        CAPABILITY_CHECKS.set(0);
        let surface = broker
            .session_surface(&gateway, Some(&grant), Some(&claim))
            .ok();
        assert!(surface.is_some());
        assert!(
            CAPABILITY_CHECKS.get() > padding,
            "the session surface checks every configured capability"
        );
    }
    assert_eq!(checks[0], checks[1], "{checks:?}");
}

#[tokio::test]
async fn agent_and_workspace_storage_open_at_their_recorded_paths() {
    use dekopon_broker_protocol::{ChatTransportKind, ConversationKind, Trigger};

    let mut scope = chat_scope(
        ChatTransportKind::Slack,
        ConversationKind::Thread,
        Trigger::Message,
    );
    scope.conversation.thread = Some("1712345678.000100".to_owned());
    let context = attested_agent_context(SESSION_MEMBER, scope);
    let workspace = StorageConstraints {
        isolation: Default::default(),
        interface: StorageInterface::Workspace,
        access: StorageAccess::ReadWrite,
        scope: StorageScope::SharedConversation,
        retention: Default::default(),
        namespace: None,
    };
    let agent = StorageConstraints {
        interface: StorageInterface::DurableFiles,
        scope: StorageScope::Agent,
        ..workspace.clone()
    };
    let agent_namespace = "cc83e482e44a040d8587c546ff7851febd5be1f64d814cb943a8d20d230b0f8a";
    for (storage, expected, opened) in [
        (
            workspace,
            [
                "5f33bc5fd5e2e9ae72ef4d2bee8a2d3860722f1485aff7d700bfd3e8cc241a9c",
                "sha256:4b9e80c3f6cfed3901a0054480030f890c8e59319eaec7facc0f05f70b7b6c48",
            ],
            "workspace/pools/reviewer/thread/shared/slack/scientist-slack/c0123abc/\
             1712345678.000100"
                .to_owned(),
        ),
        (
            agent,
            [
                agent_namespace,
                "sha256:63c2530920dd881a29b5452cf5039f019c7784ca01b5f2c982e47c56b5cfdaa1",
            ],
            format!(
                "namespaces/{agent_namespace}/\
                 5ac127a10ae48f226bc62a4e385fbef1a28794d9cbbf2041325c8094e626a1a0"
            ),
        ),
    ] {
        let root = tempfile::tempdir().expect("tempdir");
        let mut builder =
            SurfaceBroker::new(root.path(), &[("storage-probe.run", "storage-probe")]);
        builder
            .constraints
            .iter_mut()
            .find(|(capability, _)| capability.as_str() == "storage-probe.run")
            .expect("storage route")
            .1
            .constraints
            .storage = Some(storage.clone());
        let broker = builder.build().await;
        let request = invocation_with_capability(
            "invoke-storage-grant",
            "storage-probe.run".parse().expect("capability"),
        );
        let set = broker
            .constraints
            .get(&request.capability)
            .expect("constrained")
            .clone();
        let preparation = broker
            .prepare_storage_grant(&context, &request, &set)
            .expect("prepared")
            .expect("a storage capability prepares a grant");
        let recorded = [
            preparation.namespace().to_owned(),
            preparation.scope_commitment().as_str().to_owned(),
        ];
        assert_eq!(recorded, expected.map(str::to_owned), "{storage:?}");
        drop(preparation.materialize().expect("materialized"));
        let generations = dekopon_test_support::snapshot_tree(
            &root.path().canonicalize().expect("root").join("storage"),
        )
        .into_iter()
        .filter(|entry| entry.relative.ends_with("data") || entry.relative.ends_with("tree"))
        .filter_map(|entry| Some(entry.relative.parent()?.display().to_string()))
        .collect::<Vec<_>>();
        assert_eq!(generations, [opened], "{storage:?}");
    }
}

async fn invoke_storage_probe(
    broker: &Broker,
    context: &AuthenticatedContext,
    id: &str,
) -> Result<super::AssetInvocationResult, super::BrokerError> {
    let request = dekopon_broker_protocol::InvocationRequest {
        input: serde_json::json!({"mode": "success"}),
        ..invocation_with_capability(id, "storage-probe.run".parse().expect("capability"))
    };
    let (assets, stdout) = stdout_assets();
    let result = broker.invoke(context, None, None, request, assets).await;
    stdout.join().expect("stdout reader");
    result
}

#[tokio::test]
async fn storage_materialization_and_credentials_stay_under_execution() {
    use dekopon_test_support::{CaptureLayer, Record};
    use tracing_subscriber::prelude::*;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = SurfaceBroker::new(root.path(), &[("storage-probe.run", "storage-probe")])
        .build()
        .await;
    let captured = CaptureLayer::workspace();
    let _subscriber = tracing_subscriber::registry()
        .with(captured.clone())
        .set_default();
    let invoked = invoke_storage_probe(&broker, &member_context(), "invoke-named-steps")
        .await
        .expect("the invocation is accounted");
    assert_eq!(
        invoked.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded,
        "{:?}",
        invoked.result.error
    );
    let executions = captured.events_where(
        "dekopon_broker::audit",
        &[("audit.event", "broker.execution")],
    );
    assert_eq!(executions.len(), 1);
    assert_eq!(executions[0].field("outcome"), Some("Succeeded"));
    let spans = captured
        .records()
        .into_iter()
        .filter_map(|record| match record {
            Record::Span { name, parent, .. } => Some((name, parent)),
            Record::Event { .. } => None,
        })
        .collect::<Vec<_>>();
    for name in [
        "broker.storage_materialize",
        "broker.credential",
        "provider.invoke",
    ] {
        assert!(
            spans.contains(&(name, Some("broker.execute".to_owned()))),
            "{name}: {spans:?}"
        );
    }
    for removed in ["broker.storage_grant", "broker.admit"] {
        assert!(!spans.iter().any(|(name, _)| *name == removed), "{spans:?}");
    }
}

#[tokio::test]
async fn a_storage_reset_records_one_failed_execution_for_the_allow() {
    use std::{fs, os::unix::fs::PermissionsExt};

    use dekopon_test_support::snapshot_tree;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = SurfaceBroker::new(root.path(), &[("storage-probe.run", "storage-probe")])
        .build()
        .await;
    let context = member_context();
    let opened = invoke_storage_probe(&broker, &context, "open-storage")
        .await
        .unwrap();
    assert_eq!(
        opened.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded
    );
    let namespaces = root.path().join("storage/namespaces");
    let data = snapshot_tree(&namespaces)
        .into_iter()
        .find(|entry| entry.relative.ends_with("data"))
        .expect("the probe opened a generation");
    let stray = namespaces.join(data.relative).join("stray");
    fs::write(&stray, b"stray").unwrap();
    fs::set_permissions(&stray, fs::Permissions::from_mode(0o600)).unwrap();

    let error = failed_storage_open(&broker, &context, "reset-storage", "storage-corrupt").await;
    assert!(error.storage_namespace_reset());
}

#[tokio::test]
async fn a_cancelled_storage_task_records_one_failed_execution_for_the_allow() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = SurfaceBroker::new(root.path(), &[("storage-probe.run", "storage-probe")])
        .build()
        .await;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let stopped = runtime.handle().clone();
    runtime.shutdown_background();
    let _guard = stopped.enter();
    let error =
        failed_storage_open(&broker, &member_context(), "cancel-storage", "storage-io").await;
    assert!(matches!(
        error,
        super::BrokerError::StorageTask {
            source: dekopon_core::TaskOutcome::Cancelled
        }
    ));
}

async fn failed_storage_open(
    broker: &Broker,
    context: &AuthenticatedContext,
    id: &str,
    code: &str,
) -> super::BrokerError {
    use dekopon_test_support::{CaptureLayer, Record};
    use tracing_subscriber::prelude::*;

    let captured = CaptureLayer::workspace();
    let _subscriber = tracing_subscriber::registry()
        .with(captured.clone())
        .set_default();
    let error = invoke_storage_probe(broker, context, id).await.unwrap_err();
    assert_eq!(error.storage_failure_code(), Some(code));
    let records = captured.records();
    let executed = |field, value| {
        records.iter().any(|record| match record {
            Record::Span {
                name: "broker.execute",
                fields,
                ..
            } => fields.get(field) == Some(value),
            Record::Span { .. } | Record::Event { .. } => false,
        })
    };
    assert!(executed("outcome", "failed"));
    assert_eq!(
        executed("storage.reset", "true"),
        error.storage_namespace_reset()
    );
    assert!(
        !captured
            .spans()
            .iter()
            .any(|(name, _)| *name == "provider.invoke")
    );

    let audit = |event| {
        captured.events_where(
            "dekopon_broker::audit",
            &[("audit.event", event), ("invocation.id", id)],
        )
    };
    let decisions = audit("broker.decision");
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].field("decision.allowed"), Some("true"));
    let decision = decisions[0].field("decision.id").expect("allow id");
    let executions = audit("broker.execution");
    assert_eq!(executions.len(), 1);
    let execution = &executions[0];
    assert_eq!(execution.field("decision.id"), Some(decision));
    assert_eq!(execution.field("outcome"), Some("Failed"));
    assert_eq!(execution.field("error"), error.storage_failure_code());
    let artifact = broker
        .registry
        .artifact_sha256(&"storage-probe".parse().unwrap())
        .expect("loaded storage probe");
    assert_eq!(execution.field("provider.artifact_sha256"), Some(artifact));
    error
}

#[tokio::test]
async fn a_storage_preparation_error_ends_execution_before_materialization() {
    let root = tempfile::tempdir().expect("tempdir");
    let mut broker = SurfaceBroker::new(root.path(), &[("storage-probe.run", "storage-probe")])
        .build()
        .await;
    let request =
        invocation_with_capability("invalid-storage", "storage-probe.run".parse().unwrap());
    let set = broker
        .constraints
        .sets
        .get_mut(&request.capability)
        .unwrap();
    set.constraints.storage.as_mut().unwrap().isolation =
        dekopon_capability::StorageIsolation::Provider;
    let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
    let result = broker
        .invoke(&member_context(), None, None, request, Default::default())
        .await;
    let Err(
        error @ super::BrokerError::Storage {
            source: dekopon_storage_host::StorageHostError::InvalidArgument,
        },
    ) = result
    else {
        panic!("expected invalid storage isolation");
    };
    spans.assert_outcome("broker.execute", "failed");
    let cause = dekopon_core::error_chain(&error);
    assert!(spans.find("broker.execute", &[("error", &cause)]).is_some());
    for name in [
        "broker.storage_grant",
        "broker.storage_materialize",
        "provider.invoke",
    ] {
        assert!(spans.statuses(name).is_empty(), "{name}");
    }
}

#[tokio::test]
async fn reachable_providers_hides_storage_providers_outside_a_chat_scope() {
    use dekopon_broker_protocol::{ChatTransportKind, ConversationKind, Trigger};

    let root = tempfile::tempdir().expect("tempdir");
    let broker = SurfaceBroker::new(root.path(), &[]).build().await;
    let authorized = broker.constraints.iter().collect::<Vec<_>>();
    let providers = |context: &AuthenticatedContext| {
        broker
            .reachable_providers(context, &authorized)
            .into_iter()
            .map(|provider| provider.to_string())
            .collect::<Vec<_>>()
    };
    let chat = attested_agent_context(
        "drn:slack:user:t0123abc:u9xyz",
        chat_scope(
            ChatTransportKind::Slack,
            ConversationKind::Channel,
            Trigger::Message,
        ),
    );
    let direct = AuthenticatedContext::new(
        "maintainer".parse().expect("principal"),
        Actor::Service {
            principal: "maintainer".parse().expect("principal"),
        },
    )
    .expect("context");

    assert_eq!(
        providers(&chat),
        ["cli-probe", "http-probe", "storage-probe"]
    );
    assert_eq!(providers(&direct), ["cli-probe", "http-probe"]);
}

fn secret_use() -> super::SecretUse {
    super::SecretUse {
        secret: SECRET_DRN.parse().expect("secret"),
        form: super::SecretUseForm::HttpBearer,
    }
}

#[tokio::test]
async fn a_refusal_from_authorization_carries_its_policy_evaluation() {
    use super::AttestorGrant;
    use dekopon_broker_protocol::Attestation;
    use dekopon_broker_protocol::{ChatTransportKind, ConversationKind, Trigger};

    let dirs = [(); 2].map(|()| tempfile::tempdir().expect("tempdir"));
    let scope = || {
        chat_scope(
            ChatTransportKind::Slack,
            ConversationKind::Channel,
            Trigger::Message,
        )
    };
    let context = attested_agent_context("drn:slack:user:t0123abc:u9xyz", scope());

    let erroring_secret_policy = permit("maintainer", "secret.use", "Secret", SECRET_DRN)
        .replace(");", ") when { 9223372036854775807 + 1 > 0 };");
    let mut secret_broker =
        SurfaceBroker::new(dirs[0].path(), &[("http-probe.fetch", "http-probe")])
            .with_secret(false, None);
    secret_broker.policy.push_str(&erroring_secret_policy);
    let secret_broker = secret_broker.build().await;
    let capability = "http-probe.fetch".parse().expect("capability");
    let mut decision = secret_broker
        .authorize_invocation(&context, &capability, None)
        .ok()
        .expect("the capability is permitted");
    assert!(!decision.errors_present);
    let refusal = secret_broker
        .bind_secret_use(
            &context,
            &capability,
            &mut decision,
            Some(&secret_use()),
            super::LoginNaming::Named,
        )
        .expect_err("the secret policy errors, so the use is denied");
    assert_eq!(refusal.reason, "secret-denied");
    let evaluation = refusal
        .evaluation
        .expect("a secret denial carries its evaluation");
    assert!(evaluation.errors_present);
    assert!(
        decision.errors_present,
        "a secret policy error is remembered on the capability decision"
    );

    let identities = [("drn:slack:user:t0123abc:u9xyz", "maintainer")];
    let agents = SurfaceBroker::new(dirs[1].path(), &[])
        .with_identities(identities)
        .build()
        .await;
    let gateway = AuthenticatedContext::new(
        "gateway".parse().expect("principal"),
        Actor::Service {
            principal: "gateway".parse().expect("principal"),
        },
    )
    .expect("gateway");
    let grant = AttestorGrant { namespaces: None };
    let mut thread_scope = scope();
    thread_scope.conversation.kind = ConversationKind::Thread;
    thread_scope.conversation.thread = Some("1712345678.000100".to_owned());
    let claim = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(
            "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
        )
        .expect("subject"),
        "reviewer".parse().expect("agent"),
        thread_scope,
    );
    let (_, refusal) = agents.resolve_context(&gateway, Some(&grant), &claim);
    let refusal = refusal.expect("no policy lets the maintainer prompt the agent");
    assert_eq!(refusal.reason, "agent-denied");
    assert!(refusal.evaluation.is_some());
}

fn only_cli_probe(mut broker: SurfaceBroker<'_>) -> SurfaceBroker<'_> {
    broker
        .constraints
        .retain(|(capability, _)| capability.as_str().starts_with("cli-probe."));
    broker
}

#[tokio::test]
async fn an_authorized_failure_before_the_provider_names_the_loaded_artifact() {
    use dekopon_capability::InvocationOutcome;
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::prelude::*;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = only_cli_probe(SurfaceBroker::new(
        root.path(),
        &[("cli-probe.upper", "cli-probe")],
    ))
    .build()
    .await;
    let context = attested_agent_context(
        "drn:slack:user:t0123abc:u9xyz",
        chat_scope(
            dekopon_broker_protocol::ChatTransportKind::Slack,
            dekopon_broker_protocol::ConversationKind::Channel,
            dekopon_broker_protocol::Trigger::Message,
        ),
    );
    let provider: ProviderId = "cli-probe".parse().expect("provider");
    let artifact = broker
        .registry
        .loaded_provider_metadata()
        .find(|metadata| metadata.manifest.id == provider)
        .map(|metadata| metadata.artifact_sha256)
        .expect("the cli-probe artifact is loaded");
    let captured = CaptureLayer::workspace();
    let _subscriber = tracing_subscriber::registry()
        .with(captured.clone())
        .set_default();

    let capability: CapabilityId = "cli-probe.upper".parse().expect("capability");
    let set = broker
        .constraints
        .get(&capability)
        .expect("constrained")
        .clone();
    let invocation: InvocationId = "invoke-failed-early".parse().expect("invocation");
    let result = broker.fail_authorized_before_provider(
        &context,
        &invocation,
        &capability,
        "decision-early",
        &set,
        &[],
        "storage-io",
        None,
    );
    assert_eq!(result.outcome, InvocationOutcome::Failed);
    let executions = captured.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.execution"),
            ("invocation.id", "invoke-failed-early"),
        ],
    );
    assert_eq!(executions.len(), 1);
    assert_eq!(
        executions[0].field("outcome"),
        Some(format!("{:?}", InvocationOutcome::Failed).as_str())
    );
    assert_eq!(
        executions[0].field("provider.artifact_sha256"),
        Some(artifact.as_str())
    );
}

async fn invoke_stdio_probe(invoke: &str, limits: BrokerHostLimits) -> super::InvocationResult {
    use dekopon_broker_host::BrokerProviderRegistry;

    let provider = inline_provider_declaring(&stdio_probe_manifest(), invoke);
    let registry = BrokerProviderRegistry::load([provider.path()], limits)
        .await
        .expect("stderr-writing provider loads");
    let principal: PrincipalId = "caller".parse().unwrap();
    let capability: CapabilityId = "stdio-probe.run".parse().unwrap();
    let provider_id: ProviderId = "stdio-probe".parse().unwrap();
    let world = PolicyWorld::new(
        [principal.clone()],
        [(capability.clone(), provider_id.clone())],
    )
    .unwrap();
    let broker = Broker::new(
        registry,
        "broker".parse().unwrap(),
        PolicyEngine::new(
            r#"@id("stderr") permit(principal, action, resource);"#,
            &world,
        )
        .unwrap(),
        ConstraintCatalog::new([(
            capability.clone(),
            ConstraintSet {
                egress_profile: None,
                provider: provider_id,
                constraints: ExecutionConstraints {
                    timeout_ms: 100,
                    ..ExecutionConstraints::default()
                },
            },
        )])
        .unwrap(),
        IdentityDirectory::empty(),
        BrokerLimits::default(),
    )
    .unwrap();
    let context = AuthenticatedContext::attested(
        principal,
        Actor::Agent {
            agent: "provider-test".parse().unwrap(),
        },
        "gateway".parse().unwrap(),
        "drn:slack:user:team:user".parse().unwrap(),
    )
    .unwrap();
    broker
        .invoke(
            &context,
            None,
            None,
            invocation_with_capability("invoke-stderr", capability),
            Default::default(),
        )
        .await
        .unwrap()
        .result
}

#[tokio::test]
async fn interrupted_providers_keep_their_last_progress_below_the_public_error() {
    let spin = "(loop br 0) unreachable";
    for (end, fuel, code, status, message) in [
        ("unreachable", 100_000, "provider-trap", 1, ""),
        (spin, 100_000, "provider-fuel-exhausted", 1, ""),
        (
            spin,
            dekopon_broker_host::DEFAULT_FUEL,
            "provider-timeout",
            124,
            "The command ran out of time. Its own web requests only read.",
        ),
    ] {
        let invoke = format!("i32.const 2053 i32.const 11 call $stderr {end}");
        let result = invoke_stdio_probe(
            &invoke,
            BrokerHostLimits {
                fuel,
                ..BrokerHostLimits::default()
            },
        )
        .await;
        assert_eq!(result.error.as_deref(), Some(code));
        assert_eq!(
            result.exit_status.map_or(1, std::num::NonZeroU8::get),
            status
        );
        assert_eq!(
            result.detail,
            Some(ProviderFailureDetail::new(
                code,
                &format!("{message}\nstep 2 of 5")
            ))
        );
    }
}

#[tokio::test]
async fn a_trap_logs_its_cause_only_on_the_execution_record() {
    use tracing_subscriber::prelude::*;

    let low_fuel = BrokerHostLimits {
        fuel_by_capability: BTreeMap::from([(
            "stdio-probe.run".parse().unwrap(),
            std::num::NonZeroU64::MIN,
        )]),
        ..BrokerHostLimits::default()
    };
    for (limits, public, cause) in [
        (BrokerHostLimits::default(), "provider-trap", "unreachable"),
        (low_fuel, "provider-fuel-exhausted", "fuel"),
    ] {
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(tracing_subscriber::filter::LevelFilter::INFO)
                .with(capture.clone()),
        );
        let result = invoke_stdio_probe("unreachable", limits).await;
        assert_eq!(result.error.as_deref(), Some(public));
        assert!(result.detail.is_none());
        let events = capture.events_where(
            "dekopon_broker::audit",
            &[("audit.event", "broker.execution")],
        );
        assert_eq!(events.len(), 1);
        assert!(
            events[0]
                .field("error.cause")
                .is_some_and(|message| message.contains(cause)),
            "{events:?}"
        );
    }
}

#[tokio::test]
async fn provider_and_execution_spans_classify_exits_without_changing_the_audit_result() {
    use tracing_subscriber::prelude::*;
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let spans = dekopon_test_support::ExportedSpans::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(capture.clone())
            .with(spans.layer()),
    );
    for (code, word) in [
        (Some(0), "succeeded"),
        (Some(1), "exited_nonzero"),
        (Some(5), "outcome_unknown"),
        (Some(75), "over_limit"),
        (Some(124), "timed_out"),
        (Some(126), "refused_by_policy"),
        (Some(130), "cancelled"),
        (None, "failed"),
    ] {
        capture.clear();
        spans.clear();
        let invoke = match code {
            Some(0) => "i32.const 16".to_owned(),
            Some(exit) => format!(
                "i32.const 16 i32.const {} i32.store16 i32.const 16",
                1 + 256 * exit
            ),
            None => "unreachable".to_owned(),
        };
        invoke_stdio_probe(&invoke, BrokerHostLimits::default()).await;
        spans.assert_outcome("broker.execute", word);
        spans.assert_outcome("provider.invoke", word);
        let events = capture.events_where(
            "dekopon_broker::audit",
            &[("audit.event", "broker.execution")],
        );
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].field("outcome"),
            Some(if code == Some(0) {
                "Succeeded"
            } else {
                "Failed"
            })
        );
    }
}

#[tokio::test]
async fn an_exit_code_leaves_the_execution_span_unmarked_and_a_crash_marks_it() {
    use tracing_subscriber::prelude::*;

    for (invoke, error, status) in [
        (
            "i32.const 16 i32.const 257 i32.store16 i32.const 16",
            "provider-failure",
            opentelemetry::trace::Status::Unset,
        ),
        (
            "unreachable",
            "provider-trap",
            opentelemetry::trace::Status::error("provider-trap"),
        ),
    ] {
        let capture = dekopon_test_support::CaptureLayer::workspace();
        let exported = dekopon_test_support::ExportedSpans::default();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(capture.clone())
                .with(exported.layer()),
        );
        let result = invoke_stdio_probe(invoke, BrokerHostLimits::default()).await;
        assert_eq!(result.error.as_deref(), Some(error), "{result:?}");
        let execute = capture
            .records()
            .into_iter()
            .filter(|record| {
                matches!(
                    record,
                    dekopon_test_support::Record::Span {
                        name: "broker.execute",
                        ..
                    }
                )
            })
            .collect::<Vec<_>>();
        assert!(
            execute
                .iter()
                .any(|record| record.field("error") == Some(error)),
            "{execute:?}"
        );
        assert_eq!(exported.statuses("broker.execute"), [status], "{execute:?}");
    }
}

#[tokio::test]
async fn a_successful_provider_that_wrote_stderr_carries_it_as_detail() {
    use dekopon_capability::InvocationOutcome;

    let result = invoke_stdio_probe(
        "i32.const 2048 i32.const 5 call $stderr i32.const 16",
        BrokerHostLimits::default(),
    )
    .await;
    assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
    let detail = result.detail.expect("stderr is kept as detail");
    assert_eq!(detail.code, "provider-stderr");
    assert_eq!(detail.message, "warn\n");
}

fn invocation_with_capability(
    id: &str,
    capability: CapabilityId,
) -> dekopon_broker_protocol::InvocationRequest {
    dekopon_broker_protocol::InvocationRequest {
        id: id.parse().expect("invocation"),
        capability,
        ..invocation_with_input(serde_json::json!({}))
    }
}

fn stdout_assets() -> (
    dekopon_broker_host::asset::AssetInputs,
    std::thread::JoinHandle<Vec<u8>>,
) {
    let (host, mut reader) = std::os::unix::net::UnixStream::pair().expect("socket pair");
    let captured = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut reader, &mut bytes).expect("stdout");
        bytes
    });
    (
        dekopon_broker_host::asset::AssetInputs {
            streams: Some(dekopon_broker_host::Streams {
                stdin: None,
                stdout: host.into(),
            }),
            ..Default::default()
        },
        captured,
    )
}

#[tokio::test]
async fn an_invocation_with_http_and_workspace_authority_runs_in_its_attested_pool() {
    use dekopon_test_support::LoopbackServer;

    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
    );
    let authority = server.authority().to_owned();
    let root = tempfile::tempdir().expect("tempdir");
    let mut builder = SurfaceBroker::new(root.path(), &[("http-probe.fetch", "http-probe")]);
    let set = &mut builder
        .constraints
        .iter_mut()
        .find(|(capability, _)| capability.as_str() == "http-probe.fetch")
        .expect("http route")
        .1;
    set.constraints.http.as_mut().expect("http").allowed_hosts = vec![authority.clone()];
    set.constraints.storage = Some(StorageConstraints {
        isolation: Default::default(),
        interface: StorageInterface::Workspace,
        access: StorageAccess::ReadOnly,
        scope: StorageScope::SharedConversation,
        retention: Default::default(),
        namespace: None,
    });
    let broker = builder.build().await;
    let mut scope = chat_scope(
        dekopon_broker_protocol::ChatTransportKind::Slack,
        dekopon_broker_protocol::ConversationKind::Thread,
        dekopon_broker_protocol::Trigger::Message,
    );
    scope.conversation.thread = Some("1712345678.000100".to_owned());
    scope.level = Some(dekopon_broker_protocol::ConversationLevel::Channel);
    let context = attested_agent_context("drn:slack:user:t0123abc:u9xyz", scope);
    let (assets, captured) = stdout_assets();
    let invoked = broker
        .invoke(
            &context,
            None,
            None,
            dekopon_broker_protocol::InvocationRequest {
                input: serde_json::json!({"uri": format!("http://{authority}/ok"), "method": "GET"}),
                ..invocation_with_capability(
                    "invoke-http-workspace",
                    "http-probe.fetch".parse().expect("capability"),
                )
            },
            assets,
        )
        .await
        .expect("the invocation is accounted");
    captured.join().expect("stdout reader");
    assert_eq!(
        invoked.result.outcome,
        dekopon_capability::InvocationOutcome::Succeeded,
        "{:?}",
        invoked.result.error
    );
    let pools = root
        .path()
        .canonicalize()
        .expect("root")
        .join("storage/workspace/pools/reviewer");
    assert!(
        pools
            .join("channel/shared/slack/scientist-slack/c0123abc/tree")
            .is_dir(),
        "the pool takes the attested channel level"
    );
    assert!(!pools.join("thread").exists());
}

#[test]
fn workspace_storage_takes_a_shared_conversation_scope_and_isolation_only_there() {
    let workspace = StorageConstraints {
        isolation: dekopon_capability::StorageIsolation::Provider,
        interface: StorageInterface::Workspace,
        access: StorageAccess::ReadWrite,
        scope: StorageScope::SharedConversation,
        retention: Default::default(),
        namespace: None,
    };
    let mut cases = vec![(workspace.clone(), true)];
    cases.push((
        StorageConstraints {
            scope: StorageScope::Agent,
            ..workspace.clone()
        },
        false,
    ));
    cases.push((
        StorageConstraints {
            namespace: Some("turso".parse().expect("namespace")),
            ..workspace.clone()
        },
        false,
    ));
    cases.push((
        StorageConstraints {
            interface: StorageInterface::DurableFiles,
            ..workspace
        },
        false,
    ));
    for (storage, valid) in cases {
        let set = ConstraintSet {
            egress_profile: None,
            constraints: ExecutionConstraints {
                storage: Some(storage.clone()),
                ..ExecutionConstraints::default()
            },
            ..cli_probe_set()
        };
        let catalog = super::ConstraintCatalog::new(vec![(
            "cli-probe.upper".parse().expect("capability"),
            set,
        )])
        .expect("catalog");
        assert_eq!(
            catalog.validate_storage_namespaces().is_ok(),
            valid,
            "{storage:?}"
        );
    }
}

#[test]
fn workspace_retention_is_keyed_by_pool_isolation() {
    use super::{BrokerBuildError, ConstraintCatalog};
    use dekopon_capability::{StorageIsolation, StorageRetention};
    use dekopon_storage_host::PoolIsolation;
    let make = |provider: &str, isolation, retention| ConstraintSet {
        egress_profile: None,
        provider: provider.parse().expect("provider"),
        constraints: ExecutionConstraints {
            storage: Some(StorageConstraints {
                isolation,
                interface: StorageInterface::Workspace,
                access: StorageAccess::ReadOnly,
                scope: StorageScope::SharedConversation,
                retention,
                namespace: None,
            }),
            ..Default::default()
        },
    };
    let ttl = StorageRetention::IdleTtl(std::time::Duration::from_secs(60));
    let policies = ConstraintCatalog::new([
        (
            "fs.cat".parse().expect("capability"),
            make("provider-fs", StorageIsolation::Shared, ttl),
        ),
        (
            "git.log".parse().expect("capability"),
            make("provider-git", StorageIsolation::Shared, ttl),
        ),
        (
            "git.index".parse().expect("capability"),
            make(
                "provider-git",
                StorageIsolation::Provider,
                StorageRetention::Keep,
            ),
        ),
    ])
    .expect("catalog")
    .retention_policies()
    .expect("policies");
    assert!(policies.namespaces.is_empty());
    assert_eq!(policies.workspace.get(&PoolIsolation::Shared), Some(&ttl));
    assert_eq!(
        policies.workspace.get(&PoolIsolation::Provider(
            "provider-git".parse().expect("provider")
        )),
        Some(&StorageRetention::Keep)
    );
    let conflict = ConstraintCatalog::new([
        (
            "fs.cat".parse().expect("capability"),
            make("provider-fs", StorageIsolation::Shared, ttl),
        ),
        (
            "git.log".parse().expect("capability"),
            make(
                "provider-git",
                StorageIsolation::Shared,
                StorageRetention::Keep,
            ),
        ),
    ])
    .expect("catalog");
    assert!(matches!(
        conflict.retention_policies(),
        Err(BrokerBuildError::ConflictingWorkspaceRetention { .. })
    ));
}

#[test]
fn only_a_carry_failure_that_can_clear_may_pass() {
    use dekopon_storage_host::Failure;

    let passes = [
        super::CarryError::Failed(Failure::Io),
        super::CarryError::Failed(Failure::Closed),
        super::CarryError::Failed(Failure::AlreadyExists),
        super::CarryError::Task(dekopon_core::TaskOutcome::Cancelled),
    ];
    let settles = [
        super::CarryError::Refused("not a group DM"),
        super::CarryError::Failed(Failure::InvalidPath),
        super::CarryError::Failed(Failure::NameTooLong),
        super::CarryError::Failed(Failure::NotADirectory),
        super::CarryError::Failed(Failure::IsADirectory),
        super::CarryError::Failed(Failure::PermissionDenied),
        super::CarryError::Task(dekopon_core::TaskOutcome::Panicked),
    ];
    assert!(passes.iter().all(super::CarryError::may_pass));
    assert!(!settles.iter().any(super::CarryError::may_pass));
}

#[tokio::test]
async fn only_an_attested_chat_with_shared_workspace_read_can_open_a_pool_by_spooling() {
    use dekopon_broker_protocol::{Attestation, ChatTransportKind, ConversationKind, Trigger};
    use std::io::Write as _;

    let root = tempfile::tempdir().expect("tempdir");
    let mut builder = SurfaceBroker::new(root.path(), &[("storage-probe.run", "storage-probe")])
        .with_identities([(SESSION_MEMBER, "maintainer")])
        .with_policy(&permit("maintainer", "agent.prompt", "Agent", "reviewer"));
    builder
        .constraints
        .iter_mut()
        .find(|(capability, _)| capability.as_str() == "storage-probe.run")
        .expect("storage route")
        .1
        .constraints
        .storage = Some(StorageConstraints {
        isolation: Default::default(),
        interface: StorageInterface::Workspace,
        access: StorageAccess::ReadWrite,
        scope: StorageScope::SharedConversation,
        retention: Default::default(),
        namespace: None,
    });
    builder.storage_limits.fs.per_pool.max_bytes = 102_000;
    builder.storage_limits.fs.per_pool.max_file_bytes = 102_000;
    let mut broker = builder.build().await;
    let read: CapabilityId = "fs.read".parse().unwrap();
    let shared = broker
        .constraints
        .get(&"storage-probe.run".parse().unwrap())
        .unwrap()
        .clone();
    let mut scope = chat_scope(
        ChatTransportKind::Slack,
        ConversationKind::Thread,
        Trigger::Message,
    );
    scope.conversation.thread = Some("1712345678.000100".to_owned());
    let claim = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(SESSION_MEMBER.parse().expect("subject"))
            .expect("subject"),
        "reviewer".parse().expect("agent"),
        scope.clone(),
    );
    let gateway = AuthenticatedContext::new(
        "gateway".parse().expect("principal"),
        Actor::Service {
            principal: "gateway".parse().expect("principal"),
        },
    )
    .expect("gateway");
    let printed = (0..3000)
        .map(|index| format!("{index:033}\n"))
        .collect::<String>();
    let spool = || {
        let mut source = tempfile::tempfile().expect("source");
        source.write_all(printed.as_bytes()).expect("written");
        super::OutputSpool {
            name: "20261216T101530.123Z-call_1.txt".to_owned(),
            source,
            bytes: printed.len() as u64,
        }
    };
    let grant = Some(super::AttestorGrant { namespaces: None });

    let pools = root.path().join("storage/workspace/pools");
    assert!(!pools.exists());
    assert!(matches!(
        broker
            .spool_output(&gateway, grant.as_ref(), &claim, spool())
            .await,
        Err(super::SpoolError::Unreadable)
    ));
    broker.constraints.sets.insert(read.clone(), shared.clone());
    assert!(matches!(
        broker.spool_output(&gateway, None, &claim, spool()).await,
        Err(super::SpoolError::AttestationRefused)
    ));
    let unscoped = Attestation::for_subject(claim.subjects.clone(), claim.agent.clone());
    assert!(matches!(
        broker
            .spool_output(&gateway, grant.as_ref(), &unscoped, spool())
            .await,
        Err(super::SpoolError::NotAnAgentChat)
    ));
    assert!(!pools.exists(), "refusals must precede pool creation");
    let path = broker
        .spool_output(&gateway, grant.as_ref(), &claim, spool())
        .await
        .expect("spooled");

    let request = invocation_with_capability(
        "invoke-storage-grant",
        "storage-probe.run".parse().expect("capability"),
    );
    let set = broker
        .constraints
        .get(&request.capability)
        .expect("constrained")
        .clone();
    let open = |broker: &Broker, member: &str, scope| {
        let grant = broker
            .prepare_storage_grant(&attested_agent_context(member, scope), &request, &set)
            .unwrap()
            .unwrap()
            .materialize()
            .unwrap();
        broker
            .registry
            .storage_host()
            .unwrap()
            .begin_workspace(grant)
            .unwrap()
            .pool()
    };
    let workspace = open(&broker, SESSION_MEMBER, scope.clone());
    assert_eq!(path, "spool/20261216T101530.123Z-call_1.txt");
    let file = workspace.open(&path).expect("the grant's pool holds it");
    assert_eq!(file.read_at(0, 1 << 20).expect("read"), printed.as_bytes());
    let second = "drn:slack:user:t0123abc:u8xyz";
    let other = open(&broker, second, scope.clone());
    assert_eq!(
        other.open(&path).unwrap().read_at(0, 1 << 20).unwrap(),
        printed.as_bytes()
    );
    scope.conversation.id = "other".into();
    assert!(open(&broker, second, scope).stat(&path).unwrap().is_none());

    let mut isolated = shared.clone();
    isolated.constraints.storage.as_mut().unwrap().isolation =
        dekopon_capability::StorageIsolation::Provider;
    broker.constraints.sets.insert(read.clone(), isolated);
    let next = || super::OutputSpool {
        name: "next".to_owned(),
        ..spool()
    };
    let refused = broker
        .spool_output(&gateway, grant.as_ref(), &claim, next())
        .await;
    assert!(matches!(refused, Err(super::SpoolError::Unreadable)));
    assert!(other.stat("spool/next").unwrap().is_none());
    assert!(other.stat(&path).unwrap().is_some());
    broker.constraints.sets.insert(read, shared);
    assert_eq!(
        broker
            .spool_output(&gateway, grant.as_ref(), &claim, next())
            .await
            .unwrap(),
        "spool/next"
    );
    assert!(other.stat(&path).unwrap().is_none());
}
