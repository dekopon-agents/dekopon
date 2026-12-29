#![cfg(test)]
#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
#![allow(clippy::disallowed_methods)]
#![allow(clippy::unwrap_used)]

mod fixture;

use std::{
    path::PathBuf,
    sync::OnceLock,
    time::{SystemTime, UNIX_EPOCH},
};

use dekopon_broker_host::{
    BrokerHostError, BrokerHostLimits, BrokerHostOptions, BrokerProviderRegistry,
    CommandRunOutcome, CompiledCacheMode,
};
use dekopon_capability::{
    AuthorizedInvocation, ExecutionConstraints, ProposedInvocation, broker::AuthorizationGate,
};
use dekopon_core::{Actor, AgentId, CallUsage, CapabilityId, InvocationId, TraceId};
use dekopon_test_support::{CaptureLayer, provider_fixture};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

static SEQUENTIAL: Mutex<()> = Mutex::const_new(());

fn capture() -> CaptureLayer {
    static CAPTURE: OnceLock<CaptureLayer> = OnceLock::new();
    CAPTURE
        .get_or_init(|| {
            let capture = CaptureLayer::workspace();
            tracing_subscriber::registry().with(capture.clone()).init();
            capture
        })
        .clone()
}

fn recordings(capture: &CaptureLayer, name: &str) -> Vec<String> {
    capture
        .spans()
        .into_iter()
        .filter(|(span, _)| *span == name)
        .map(|(_, fields)| fields)
        .collect()
}

fn recorded(capture: &CaptureLayer, name: &str, field: &str) -> Vec<u64> {
    let marker = format!(" {field}=");
    recordings(capture, name)
        .iter()
        .filter_map(|fields| fields.split_once(&marker))
        .map(|(_, rest)| {
            rest.split(' ')
                .next()
                .unwrap_or(rest)
                .parse()
                .expect("a numeric span field")
        })
        .collect()
}

fn recorded_value(capture: &CaptureLayer, name: &str, field: &str, value: &str) -> bool {
    let quoted = format!(" {field}={value:?}");
    let displayed = format!(" {field}={value}");
    recordings(capture, name).iter().any(|fields| {
        fields.contains(&quoted)
            || fields.ends_with(&displayed)
            || fields.contains(&format!("{displayed} "))
    })
}

fn assert_one_store_each(capture: &CaptureLayer, name: &str, count: usize) {
    let rendered = capture.spans_text();
    assert_eq!(
        recorded(capture, name, "stores"),
        vec![1; count],
        "{name} must build one fresh store per operation:\n{rendered}"
    );
    assert_eq!(
        recorded(capture, name, "instantiations"),
        vec![1; count],
        "{name} must instantiate the component exactly once per operation:\n{rendered}"
    );
}

fn authorized(provider: &str, capability: CapabilityId, input: Value) -> AuthorizedInvocation {
    authorized_with(
        provider,
        capability,
        input,
        ExecutionConstraints {
            asset: None,
            timeout_ms: 5_000,
            http: None,
            storage: None,
            secret_use: None,
        },
    )
}

fn authorized_with(
    provider: &str,
    capability: CapabilityId,
    input: Value,
    constraints: ExecutionConstraints,
) -> AuthorizedInvocation {
    let proposal = ProposedInvocation::new(
        "invoke-test"
            .parse::<InvocationId>()
            .expect("valid invocation fixture"),
        capability,
        Actor::Agent {
            agent: "provider-test"
                .parse::<AgentId>()
                .expect("valid agent fixture"),
        },
        "0000000000000000000000000000f1c7"
            .parse::<TraceId>()
            .expect("valid trace fixture"),
        input,
    );
    AuthorizationGate::new()
        .authorize(
            proposal,
            provider.parse().expect("valid provider fixture"),
            constraints,
        )
        .expect("test broker authorizes bounded fixture")
}

fn probe() -> PathBuf {
    provider_fixture("cli-probe-provider.wasm")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cache_miss_refuses_startup_and_names_the_artifact() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    capture.clear();
    let directory = tempfile::tempdir().expect("cache");
    let path = probe();
    let error = BrokerProviderRegistry::load_with_options(
        [path.clone()],
        BrokerHostLimits::default(),
        None,
        &BrokerHostOptions {
            cwasm_dir: Some(directory.path().to_owned()),
            ..BrokerHostOptions::default()
        },
    )
    .await
    .expect_err("missing index refuses startup");
    let BrokerHostError::CompiledArtifactMissing {
        path: missing,
        engine_key,
    } = error
    else {
        panic!("expected typed missing artifact: {error:?}");
    };
    assert_eq!(missing, path);
    assert!(!recorded_value(
        &capture,
        "provider.load_stage",
        "stage",
        "compile"
    ));
    BrokerProviderRegistry::load_with_options(
        [path],
        BrokerHostLimits::default(),
        None,
        &BrokerHostOptions {
            cwasm_dir: Some(directory.path().to_owned()),
            compiled_cache_mode: CompiledCacheMode::Publisher,
            ..BrokerHostOptions::default()
        },
    )
    .await
    .expect("publisher fills the same engine generation");
    assert!(directory.path().join("v1").join(engine_key).is_dir());
}

#[tokio::test(flavor = "multi_thread")]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn compiled_artifact_spans_distinguish_cold_warm_bypass_and_failure() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    capture.clear();
    let directory = tempfile::tempdir().expect("cache");
    let options = BrokerHostOptions {
        cwasm_dir: Some(directory.path().to_owned()),
        ..BrokerHostOptions::default()
    };
    let publisher = BrokerHostOptions {
        compiled_cache_mode: CompiledCacheMode::Publisher,
        ..options.clone()
    };
    let cold = BrokerProviderRegistry::load_with_options(
        [probe()],
        BrokerHostLimits::default(),
        None,
        &publisher,
    )
    .await
    .expect("cold load");
    #[cfg(target_os = "linux")]
    assert!(
        matches!(recorded(&capture, "provider.compile", "peak_rss_bytes").as_slice(), [bytes] if *bytes > 0)
    );
    assert!(recorded_value(
        &capture,
        "provider.compile",
        "cache",
        "miss"
    ));
    for stage in ["compile", "artifact_hash", "publish", "deserialize"] {
        assert!(
            recorded_value(&capture, "provider.load_stage", "stage", stage),
            "missing {stage}: {}",
            capture.spans_text()
        );
    }
    assert!(
        !recorded_value(&capture, "provider.load_stage", "stage", "verify"),
        "a new artifact is hashed once, before publication"
    );
    assert_eq!(
        recorded(&capture, "provider.load_stage", "elapsed_us").len(),
        4
    );
    assert_eq!(
        recorded(&capture, "provider.compile", "source_verify_us").len(),
        1
    );
    assert!(recorded(&capture, "provider.compile", "cwasm_bytes")[0] > 0);
    assert!(recorded_value(
        &capture,
        "provider.registry_load",
        "outcome",
        "succeeded"
    ));
    drop(cold);

    capture.clear();
    let warm = BrokerProviderRegistry::load_with_options(
        [probe()],
        BrokerHostLimits::default(),
        None,
        &options,
    )
    .await
    .expect("warm load");
    assert!(recorded_value(&capture, "provider.compile", "cache", "hit"));
    for stage in ["verify", "deserialize"] {
        assert!(recorded_value(
            &capture,
            "provider.load_stage",
            "stage",
            stage
        ));
    }
    assert!(!recorded_value(
        &capture,
        "provider.load_stage",
        "stage",
        "compile"
    ));
    assert_eq!(
        recorded(&capture, "provider.load_stage", "elapsed_us").len(),
        2
    );
    capture.clear();
    warm.run_command("probe", &["--help".to_owned()], false)
        .await
        .expect("mapped command");
    assert!(recordings(&capture, "provider.compile").is_empty());
    assert!(
        recordings(&capture, "provider.load_stage").is_empty(),
        "no verification on calls"
    );
    drop(warm);

    let object = std::fs::read_dir(directory.path().join("v1/sha256"))
        .expect("objects")
        .next()
        .expect("object")
        .expect("entry")
        .path();
    let mut bytes = std::fs::read(&object).expect("bytes");
    bytes[0] ^= 1;
    std::fs::write(&object, bytes).expect("damage after unmapping");
    capture.clear();
    let error = BrokerProviderRegistry::load_with_options(
        [probe()],
        BrokerHostLimits::default(),
        None,
        &options,
    )
    .await
    .expect_err("refuse corrupt cache");
    assert!(
        dekopon_core::error_chain(&error).contains("SHA-256 mismatch"),
        "{error:?}"
    );
    assert!(recorded_value(
        &capture,
        "provider.load_stage",
        "outcome",
        "failed"
    ));
    assert!(recorded_value(
        &capture,
        "provider.registry_load",
        "outcome",
        "failed"
    ));
    assert!(!recorded_value(
        &capture,
        "provider.load_stage",
        "stage",
        "compile"
    ));
    assert!(!recorded_value(
        &capture,
        "provider.load_stage",
        "stage",
        "deserialize"
    ));

    capture.clear();
    BrokerProviderRegistry::load([probe()], BrokerHostLimits::default())
        .await
        .expect("explicit no-cache path");
    assert!(recorded_value(
        &capture,
        "provider.compile",
        "cache",
        "bypass"
    ));
    assert!(recorded_value(
        &capture,
        "provider.load_stage",
        "stage",
        "compile"
    ));
    assert!(!recorded_value(
        &capture,
        "provider.load_stage",
        "stage",
        "verify"
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_load_describes_once_and_a_run_adds_exactly_one_more() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    capture.clear();

    let registry = BrokerProviderRegistry::load([probe()], BrokerHostLimits::default())
        .await
        .expect("command-word provider loads");
    assert_eq!(registry.command_words(), vec!["probe".to_owned()]);
    assert_one_store_each(&capture, "provider.describe", 1);
    assert_eq!(
        capture
            .events()
            .iter()
            .filter(|(fields, parent)| fields.contains("memory.store")
                && parent.as_deref() == Some("provider.describe"))
            .count(),
        1
    );
    assert!(
        recordings(&capture, "provider.run_command").is_empty(),
        "a load runs no command word:\n{}",
        capture.spans_text()
    );

    let outcome = registry
        .run_command("probe", &["count".to_owned(), "-".to_owned()], true)
        .await
        .expect("the word proposes");
    assert!(
        matches!(outcome, CommandRunOutcome::Proposed { .. }),
        "{outcome:?}"
    );
    assert_one_store_each(&capture, "provider.describe", 1);
    assert_one_store_each(&capture, "provider.run_command", 1);
    assert_eq!(
        capture
            .events()
            .iter()
            .filter(|(fields, parent)| fields.contains("memory.store")
                && parent.as_deref() == Some("provider.run_command"))
            .count(),
        1
    );

    let rendered = capture.spans_text();
    assert!(
        recorded_value(
            &capture,
            "provider.run_command",
            "command.arguments",
            r#"["count","-"]"#
        ),
        "{rendered}"
    );
    assert_eq!(
        recorded(&capture, "provider.run_command", "command.arguments.bytes"),
        vec![13],
        "{rendered}"
    );
    assert!(
        recorded_value(
            &capture,
            "provider.run_command",
            "command.stdin.piped",
            "true"
        ),
        "{rendered}"
    );
    let output = recorded(&capture, "provider.run_command", "command.output.bytes");
    assert_eq!(
        output.len(),
        1,
        "one run records its answer once:\n{rendered}"
    );
    assert!(output[0] > 0, "{rendered}");
    assert!(
        recordings(&capture, "provider.run_command")
            .iter()
            .any(|fields| fields.contains(" command.output=")),
        "{rendered}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn command_input_beyond_the_bound_is_refused_before_a_store_exists() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    capture.clear();

    let registry = BrokerProviderRegistry::load(
        [probe()],
        BrokerHostLimits {
            max_input_bytes: 8,
            ..BrokerHostLimits::default()
        },
    )
    .await
    .expect("command-word provider loads");

    let error = registry
        .run_command(
            "probe",
            &["upper".to_owned(), "more than eight".to_owned()],
            false,
        )
        .await
        .expect_err("argv exceeds the bound");
    assert!(
        matches!(
            error,
            BrokerHostError::CommandInputTooLarge {
                length: 20,
                maximum: 8,
                ..
            }
        ),
        "{error:?}"
    );

    assert_one_store_each(&capture, "provider.describe", 1);
    let refused = recordings(&capture, "provider.run_command");
    assert!(!refused.is_empty(), "the refusal is still a span");
    assert!(
        refused
            .iter()
            .all(|fields| !fields.contains(" stores=") && !fields.contains(" instantiations=")),
        "a word refused on input size reaches no store:\n{refused:?}"
    );
    assert!(
        recorded_value(
            &capture,
            "provider.run_command",
            "command.arguments",
            r#"["upper","more than eight"]"#
        ),
        "{refused:?}"
    );
    assert_eq!(
        recorded(&capture, "provider.run_command", "command.arguments.bytes"),
        vec![27],
        "{refused:?}"
    );
    assert!(
        recorded_value(
            &capture,
            "provider.run_command",
            "command.stdin.piped",
            "false"
        ),
        "{refused:?}"
    );
    assert!(
        recorded(&capture, "provider.run_command", "command.output.bytes").is_empty(),
        "{refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn every_operation_instantiates_the_component_exactly_once() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    capture.clear();

    let registry = BrokerProviderRegistry::load(
        [provider_fixture("cli-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("command-line provider loads");

    registry
        .run_command("probe", &["--help".to_owned()], false)
        .await
        .expect("help renders");
    let capability = "cli-probe.count"
        .parse::<CapabilityId>()
        .expect("capability");
    let outcome = registry
        .run_command("probe", &["count".to_owned(), "-".to_owned()], true)
        .await
        .expect("a piped value proposes");
    assert_eq!(
        outcome,
        CommandRunOutcome::Proposed {
            memory: None,
            secret_use: None,
            capability: capability.clone(),
            input: json!({"text": "", "piped": true}),
        }
    );
    let (output_assets, output_stdout) = fixture::piped_stdout();
    let _output = registry
        .invoke(
            authorized("cli-probe", capability, json!({"text": "héllo"})),
            None,
            output_assets,
        )
        .await
        .expect("the proposed capability runs");
    let output_stdout = output_stdout.json();
    assert_eq!(output_stdout, json!({"characters": 5}));

    assert_one_store_each(&capture, "provider.describe", 1);
    assert_one_store_each(&capture, "provider.run_command", 2);
    assert_one_store_each(&capture, "provider.invoke", 1);

    let rendered = capture.spans_text();
    assert_eq!(
        recorded(&capture, "provider.run_command", "command.arguments.bytes"),
        vec![10, 13],
        "{rendered}"
    );
    assert!(
        recorded_value(
            &capture,
            "provider.run_command",
            "command.arguments",
            r#"["count","-"]"#
        ),
        "{rendered}"
    );
    assert!(
        recorded_value(
            &capture,
            "provider.run_command",
            "command.stdin.piped",
            "true"
        ),
        "{rendered}"
    );
    assert_eq!(
        recorded(&capture, "provider.run_command", "command.output.bytes").len(),
        2,
        "{rendered}"
    );

    let fuel = recorded(&capture, "provider.invoke", "fuel.consumed");
    assert_eq!(fuel.len(), 1, "one invocation reports fuel once: {fuel:?}");
    assert!(fuel[0] > 0, "a real invocation burns fuel: {fuel:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn command_run_attributes_past_the_cap_are_truncated_beside_their_full_length() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    capture.clear();

    let registry = BrokerProviderRegistry::load(
        [provider_fixture("cli-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("command-line provider loads");
    let outcome = registry
        .run_command(
            "probe",
            &["count".to_owned(), "--text".to_owned(), "x".repeat(5_000)],
            false,
        )
        .await
        .expect("an argument inside the fixture's bound proposes");
    assert!(
        matches!(outcome, CommandRunOutcome::Proposed { .. }),
        "{outcome:?}"
    );

    let cap = dekopon_core::MAX_ATTRIBUTE_BYTES;
    let rendered = capture.spans_text();
    assert!(
        recordings(&capture, "provider.run_command")
            .iter()
            .any(|fields| fields.contains(" command.arguments=") && fields.contains("…[truncated]")),
        "the arguments are their first {cap} bytes plus the marker:\n{rendered}"
    );
    assert_eq!(
        recorded(&capture, "provider.run_command", "command.arguments.bytes"),
        vec![5_021],
        "{rendered}"
    );
    let output = recorded(&capture, "provider.run_command", "command.output.bytes");
    assert_eq!(output.len(), 1, "{rendered}");
    assert!(output[0] > 5_000, "{rendered}");
    assert!(
        recordings(&capture, "provider.run_command")
            .iter()
            .any(|fields| fields.contains(" command.output=") && fields.contains("…[truncated]")),
        "{rendered}"
    );
    assert!(
        !rendered.contains(&"x".repeat(cap + 1)),
        "no attribute carries more than the cap"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn invocation_input_past_the_cap_is_truncated_beside_its_full_length() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    capture.clear();

    let registry = BrokerProviderRegistry::load(
        [provider_fixture("cli-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("command-line provider loads");
    let input = json!({ "text": "x".repeat(16_000) });
    let input_bytes = input.to_string().len();
    let (output_assets, output_stdout) = fixture::piped_stdout();
    let _output = registry
        .invoke(
            authorized(
                "cli-probe",
                "cli-probe.count".parse().expect("capability"),
                input,
            ),
            None,
            output_assets,
        )
        .await
        .expect("an input inside the fixture's bound runs");
    let output_stdout = output_stdout.json();
    assert_eq!(output_stdout, json!({"characters": 16_000}));

    let cap = dekopon_core::MAX_ATTRIBUTE_BYTES;
    let rendered = capture.spans_text();
    assert!(
        recorded_value(
            &capture,
            "provider.invoke",
            "input",
            &format!("{{\"text\":\"{}…[truncated]", "x".repeat(cap - 9))
        ),
        "the proposal is its first {cap} bytes plus the marker:\n{rendered}"
    );
    assert_eq!(
        recorded(&capture, "provider.invoke", "input.bytes"),
        vec![input_bytes as u64],
        "{rendered}"
    );
    assert!(
        !rendered.contains(&"x".repeat(cap)),
        "no attribute carries more than the cap:\n{rendered}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_gateway_origin_fails_before_http_without_exposing_the_setting() {
    use dekopon_provider_sdk::{Code, SdkFailure};

    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    capture.clear();
    let origin = "private-invalid-origin";
    let provider = "gateway-control";
    let settings = json!({"origin": origin}).to_string();
    let options = BrokerHostOptions {
        provider_settings: std::sync::Arc::new([(provider.parse().unwrap(), settings)].into()),
        ..Default::default()
    };
    let registry = BrokerProviderRegistry::load_with_options(
        [provider_fixture("gateway-control-provider.wasm")],
        BrokerHostLimits::default(),
        None,
        &options,
    )
    .await
    .expect("gateway-control loads before reading its settings");
    let inspect = "gateway-control.agent.inspect".parse().unwrap();
    let (streams, stdout) = fixture::piped_stdout();
    let failure = registry
        .invoke(authorized(provider, inspect, json!({})), None, streams)
        .await
        .expect_err("inspect requires a valid origin");
    let BrokerHostError::ProviderFailure { status, stderr, .. } = failure.error.as_ref() else {
        panic!("expected a provider failure, got {failure:?}");
    };
    assert_eq!(*status, Code::INVALID_SETTINGS.status().get());
    assert_eq!(stderr, &format!("{}\n", SdkFailure::InvalidSettings));
    assert!(stdout.bytes().is_empty());
    assert!(failure.http_calls.is_empty());
    assert!(recorded_value(
        &capture,
        "provider.invoke",
        "provider",
        provider
    ));
    assert!(recordings(&capture, "http.request").is_empty());
    assert!(!capture.text().contains(origin));
}

fn unix_millis_now() -> u64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the test host's clock reads after 1970");
    u64::try_from(elapsed.as_millis()).expect("milliseconds fit in u64")
}

#[tokio::test(flavor = "multi_thread")]
async fn clock_probe_reads_the_host_clock_inside_the_invoke_window() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    capture.clear();

    let registry = BrokerProviderRegistry::load(
        [provider_fixture("clock-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("clock provider loads");
    let capability = "clock-probe.now"
        .parse::<CapabilityId>()
        .expect("capability");

    let before = unix_millis_now();
    let (output_assets, output_stdout) = fixture::piped_stdout();
    let _output = registry
        .invoke(
            authorized("clock-probe", capability, json!({})),
            None,
            output_assets,
        )
        .await
        .expect("the clock reads inside invoke");
    let output_stdout = output_stdout.json();
    let after = unix_millis_now();

    let unix_millis = output_stdout["unixMillis"]
        .as_u64()
        .expect("unixMillis is a u64");
    assert!(
        before <= unix_millis && unix_millis <= after,
        "the reading must fall inside the invocation: {before} <= {unix_millis} <= {after}"
    );
    let rfc3339 = output_stdout["rfc3339"]
        .as_str()
        .expect("rfc3339 is a string");
    assert_eq!(rfc3339.len(), "1970-01-01T00:00:00Z".len(), "{rfc3339}");
    assert!(rfc3339.ends_with('Z'), "{rfc3339}");

    assert_one_store_each(&capture, "provider.describe", 1);
    assert_one_store_each(&capture, "provider.invoke", 1);
}

fn memory_component(body: &str, failed: bool) -> tempfile::NamedTempFile {
    memory_component_with_command(body, failed, "")
}

fn memory_component_with_command(
    body: &str,
    failed: bool,
    command_body: &str,
) -> tempfile::NamedTempFile {
    use std::io::Write as _;
    let manifest = serde_json::to_string(&json!({
        "apiVersion": dekopon_provider_sdk::ProviderApiVersion::V1Alpha1,
        "id": "memory-probe",
        "description": "Synthetic memory observations",
        "commandWords": ["memprobe"],
        "capabilities": [{
            "id": "memory-probe.run", "description": "Synthetic execution",
            "effect": dekopon_capability::EffectKind::ReadOnly,
            "risk": dekopon_core::RiskLevel::Low, "inputSchema": {"type": "object"}
        }, {
            "id": "memory-probe.other", "description": "Synthetic default execution",
            "effect": dekopon_capability::EffectKind::ReadOnly,
            "risk": dekopon_core::RiskLevel::Low, "inputSchema": {"type": "object"}
        }]
    }))
    .unwrap();
    let response = r#"{"outcome":"succeeded","output":{}}"#;
    let status = if failed { r"\01\01" } else { r"\00\00" };
    let bytes = |data: &[u8]| {
        data.iter()
            .map(|byte| format!("\\{byte:02x}"))
            .collect::<String>()
    };
    let descriptor = |offset: u32, length: usize| {
        bytes(
            &[
                offset.to_le_bytes(),
                u32::try_from(length).unwrap().to_le_bytes(),
            ]
            .concat(),
        )
    };
    let wat = format!(
        r#"(component
        (core module $m
            (memory (export "memory") 1)
            (data (i32.const 0) "{manifest_descriptor}")
            (data (i32.const 8) "{response_descriptor}")
            (data (i32.const 16) "{status}")
            (data (i32.const 64) "{manifest}")
            (data (i32.const 2048) "{response}")
            (func (export "realloc") (param i32 i32 i32 i32) (result i32) i32.const 4096)
            (func (export "describe") (result i32) i32.const 0)
            (func (export "invoke") (param i32 i32 i32 i32) (result i32) (local i32) {body} i32.const 16)
            (func (export "command") (param i32 i32 i32) (result i32) (local i32)
                {command_body} i32.const 8))
        (core instance $i (instantiate $m))
        (func (export "describe") (result string)
            (canon lift (core func $i "describe") (memory (core memory $i "memory"))))
        (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
            (canon lift (core func $i "invoke") (memory (core memory $i "memory"))
                (realloc (core func $i "realloc"))))
        (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
            (canon lift (core func $i "command") (memory (core memory $i "memory"))
                (realloc (core func $i "realloc")))))"#,
        manifest_descriptor = descriptor(64, manifest.len()),
        response_descriptor = descriptor(2048, response.len()),
        manifest = bytes(manifest.as_bytes()),
        response = bytes(response.as_bytes()),
    );
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(wat.as_bytes()).unwrap();
    file
}

#[tokio::test(flavor = "multi_thread")]
async fn capability_fuel_override_only_applies_to_that_capability_store() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    capture.clear();

    let burn = "i32.const 10000 local.set 3
        (loop $burn local.get 3 i32.const 1 i32.sub local.tee 3 br_if $burn)";
    let component = memory_component_with_command(
        burn,
        false,
        &format!("local.get 1 i32.const 2 i32.eq if {burn} end"),
    );
    let capability: CapabilityId = "memory-probe.run".parse().unwrap();
    let base_fuel = 20_000;
    let override_fuel = std::num::NonZeroU64::new(100_000).unwrap();
    let registry = BrokerProviderRegistry::load(
        [component.path()],
        BrokerHostLimits {
            fuel: base_fuel,
            fuel_by_capability: [(capability.clone(), override_fuel)].into(),
            ..BrokerHostLimits::default()
        },
    )
    .await
    .expect("manifest description and command help use the default store");
    registry
        .invoke(
            authorized("memory-probe", capability, json!({})),
            None,
            Default::default(),
        )
        .await
        .expect("the selected capability has enough fuel");
    let error = registry
        .invoke(
            authorized(
                "memory-probe",
                "memory-probe.other".parse().unwrap(),
                json!({}),
            ),
            None,
            Default::default(),
        )
        .await
        .expect_err("another capability on the same component has only the default fuel");
    assert!(error.error.is_fuel_exhausted(), "{error:?}");
    let error = registry
        .run_command("memprobe", &["one".to_owned(), "two".to_owned()], false)
        .await
        .expect_err("command execution also has only the default fuel");
    assert!(matches!(
        error,
        BrokerHostError::RunCommand { source, .. }
            if source.downcast_ref::<wasmtime::Trap>() == Some(&wasmtime::Trap::OutOfFuel)
    ));

    assert_eq!(
        recorded(&capture, "provider.invoke", "fuel.limit"),
        [override_fuel.get(), base_fuel]
    );
    let consumed = recorded(&capture, "provider.invoke", "fuel.consumed");
    assert_eq!(consumed.len(), 2);
    assert!(consumed[0] > base_fuel && consumed[0] < override_fuel.get());
    assert_eq!(consumed[1], base_fuel);
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_store_reports_invocation_fuel_and_high_water_without_payloads() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    for (body, failed, outcome, peak) in [
        ("", false, "succeeded", 65_536),
        ("i32.const 1 memory.grow drop", false, "succeeded", 131_072),
        ("i32.const 4 memory.grow drop", false, "succeeded", 65_536),
        (
            "i32.const 1 memory.grow drop",
            true,
            "provider-error",
            131_072,
        ),
        (
            "i32.const 1 memory.grow drop unreachable",
            false,
            "trap",
            131_072,
        ),
        (
            "i32.const 1 memory.grow drop (loop $spin br $spin)",
            false,
            "fuel-exhausted",
            131_072,
        ),
    ] {
        capture.clear();
        let component = memory_component(body, failed);
        let registry = BrokerProviderRegistry::load(
            [component.path()],
            BrokerHostLimits {
                max_memory_bytes: 3 * 65_536,
                fuel: 80_000,
                fuel_by_capability: [(
                    "memory-probe.run".parse().unwrap(),
                    std::num::NonZeroU64::new(100_000).unwrap(),
                )]
                .into(),
                ..BrokerHostLimits::default()
            },
        )
        .await
        .expect("synthetic provider loads");
        assert!(
            capture.text().contains("memory.store"),
            "describe has a store"
        );
        let result = registry
            .invoke(
                authorized(
                    "memory-probe",
                    "memory-probe.run".parse().unwrap(),
                    json!({"text": "private-input-sentinel"}),
                ),
                None,
                Default::default(),
            )
            .await;
        assert_eq!(result.is_ok(), outcome == "succeeded", "{result:?}");
        let usage = match &result {
            Ok(output) => output.usage,
            Err(failure) => failure.usage,
        };
        let events = capture
            .events()
            .into_iter()
            .filter(|(fields, parent)| {
                fields.contains("memory.store") && parent.as_deref() == Some("provider.invoke")
            })
            .collect::<Vec<_>>();
        assert_eq!(events.len(), 1, "{}", capture.text());
        let (fields, parent) = &events[0];
        assert_eq!(parent.as_deref(), Some("provider.invoke"));
        for expected in [
            "provider=memory-probe".to_owned(),
            "capability=\"memory-probe.run\"".to_owned(),
            format!("outcome=\"{outcome}\""),
            format!("memory.peak.bytes={peak}"),
            "memory.budget.bytes=268435456".to_owned(),
        ] {
            assert!(fields.contains(&expected), "missing {expected}: {fields}");
        }
        assert!(
            !fields.contains("private-"),
            "memory event must not copy any payload"
        );
        let consumed = recorded(&capture, "provider.invoke", "fuel.consumed");
        assert_eq!(consumed.len(), 1);
        assert!(consumed[0] > 0, "the synthetic invocation burns fuel");
        assert_eq!(
            usage,
            Some(CallUsage {
                fuel: consumed[0],
                peak_memory_bytes: peak,
            }),
            "{outcome}"
        );
        assert!(fields.contains("fuel.initial=100000"), "{fields}");
        assert!(
            fields.contains(&format!("fuel.consumed={}", consumed[0])),
            "{fields}"
        );
        assert!(
            fields.contains(&format!("fuel.remaining={}", 100_000 - consumed[0])),
            "{fields}"
        );
        if outcome == "fuel-exhausted" {
            assert_eq!(
                consumed[0], 100_000,
                "exhaustion consumes the entire balance"
            );
            assert!(fields.contains("fuel.remaining=0"), "{fields}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_and_fuel_summary_survives_timeout_and_caller_cancellation() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    let component = memory_component("i32.const 1 memory.grow drop (loop $spin br $spin)", false);
    let registry = BrokerProviderRegistry::load(
        [component.path()],
        BrokerHostLimits {
            fuel: u64::MAX,
            ..BrokerHostLimits::default()
        },
    )
    .await
    .unwrap();
    for cancel in [false, true] {
        capture.clear();
        let mut usage = None;
        let invocation = registry.invoke(
            authorized(
                "memory-probe",
                "memory-probe.run".parse().unwrap(),
                json!({}),
            ),
            None,
            Default::default(),
        );
        if cancel {
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(20), invocation)
                    .await
                    .is_err()
            );
        } else {
            let error = invocation.await.expect_err("guest spins past the deadline");
            assert!(matches!(*error.error, BrokerHostError::Timeout { .. }));
            usage = error.usage;
        }
        let events = capture
            .events()
            .into_iter()
            .filter(|(fields, parent)| {
                fields.contains("memory.store") && parent.as_deref() == Some("provider.invoke")
            })
            .collect::<Vec<_>>();
        assert_eq!(events.len(), 1, "{}", capture.text());
        let (fields, parent) = &events[0];
        assert_eq!(parent.as_deref(), Some("provider.invoke"));
        let outcome = if cancel { "cancelled" } else { "timeout" };
        assert!(
            fields.contains(&format!("outcome=\"{outcome}\"")),
            "{fields}"
        );
        assert!(fields.contains("memory.peak.bytes=131072"), "{fields}");
        assert!(
            fields.contains(&format!("fuel.initial={}", i64::MAX)),
            "{fields}"
        );
        if cancel {
            assert!(!fields.contains("fuel.remaining="), "{fields}");
            assert!(!fields.contains("fuel.consumed="), "{fields}");
        } else {
            let consumed = recorded(&capture, "provider.invoke", "fuel.consumed");
            assert_eq!(consumed.len(), 1);
            assert!(consumed[0] > 0);
            assert_eq!(
                usage,
                Some(CallUsage {
                    fuel: consumed[0],
                    peak_memory_bytes: 131_072,
                })
            );
            assert!(
                fields.contains(&format!("fuel.consumed={}", consumed[0])),
                "{fields}"
            );
            assert!(
                fields.contains(&format!("fuel.remaining={}", i64::MAX)),
                "{fields}"
            );
        }
    }
}

/// Answers the first request after `delay`, then holds the second open without a word until the
/// client goes away.
fn answer_then_stall(delay: std::time::Duration) -> (String, std::thread::JoinHandle<()>) {
    use std::io::{Read as _, Write as _};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        let (mut read, _) = listener.accept().unwrap();
        let mut head = Vec::new();
        let mut byte = [0_u8; 1];
        while !head.ends_with(b"\r\n\r\n") && read.read(&mut byte).unwrap() == 1 {
            head.push(byte[0]);
        }
        std::thread::sleep(delay);
        read.write_all(
            b"HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .unwrap();
        drop(read);
        let (mut write, _) = listener.accept().unwrap();
        let mut sink = [0_u8; 1024];
        while matches!(write.read(&mut sink), Ok(read) if read > 0) {}
    });
    (authority, server)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_the_deadline_abandons_is_marked_and_the_answered_one_is_not() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .unwrap();
    let (authority, server) = answer_then_stall(std::time::Duration::from_millis(250));
    capture.clear();
    let failure = registry
        .invoke(
            authorized_with(
                "http-probe",
                "http-probe.conditional-write".parse().unwrap(),
                json!({"uri": format!("http://{authority}/resource")}),
                ExecutionConstraints {
                    asset: None,
                    timeout_ms: 1_000,
                    http: Some(dekopon_capability::HttpConstraints {
                        allowed_hosts: vec![authority.clone()],
                        allowed_methods: vec!["GET".to_owned(), "POST".to_owned()],
                        max_requests: 2,
                        max_request_bytes: 64 * 1024,
                        max_response_bytes: 64 * 1024,
                        allow_plaintext_loopback: true,
                        propagate_trace: false,
                        request_templates: Vec::new(),
                        web_socket: None,
                        signed_download: None,
                    }),
                    storage: None,
                    secret_use: None,
                },
            ),
            None,
            Default::default(),
        )
        .await
        .expect_err("the write is never answered");
    assert!(
        matches!(*failure.error, BrokerHostError::Timeout { .. }),
        "{:?}",
        failure.error
    );
    server.join().unwrap();
    let requests = capture
        .records()
        .into_iter()
        .filter(|record| {
            matches!(
                record,
                dekopon_test_support::Record::Span {
                    name: "http.request",
                    ..
                }
            )
        })
        .collect::<Vec<_>>();
    assert!(
        requests
            .iter()
            .any(|record| record.field("outcome") == Some("succeeded")),
        "the read was answered: {requests:?}"
    );
    // The answered read records an outcome and no status; only the abandoned write is red.
    assert_eq!(
        requests
            .iter()
            .filter(|record| record.field("otel.status_code") == Some("error"))
            .count(),
        1,
        "{requests:?}"
    );
}

fn aliased_component() -> tempfile::NamedTempFile {
    use std::io::Write as _;

    let manifest = json!({
        "apiVersion": dekopon_provider_sdk::ProviderApiVersion::V1Alpha1,
        "id": "fs",
        "description": "Alias probe",
        "commandWords": ["fs"],
        "aliases": [{"name": "ls", "word": "fs", "args": ["ls"]}],
        "capabilities": [{
            "id": "fs.list",
            "description": "Lists a directory",
            "effect": dekopon_capability::EffectKind::ReadOnly,
            "risk": dekopon_core::RiskLevel::Low,
            "inputSchema": {"type": "object"}
        }]
    })
    .to_string();
    let responses = [
        json!({"outcome": "proposed", "capability": "fs.list", "input": {"long": true}}),
        json!({"outcome": "rendered", "stdout": "", "stderr": "fs: expected `ls -l x`\n", "status": 2}),
        json!({"outcome": "rendered", "stdout": "Usage: fs <COMMAND>\n", "stderr": "", "status": 0}),
        json!({"outcome": "rendered", "stdout": "Usage: fs ls [-l] <PATH>\n", "stderr": "", "status": 0}),
    ]
    .map(|response| response.to_string());
    let bytes = |data: &[u8]| {
        data.iter()
            .map(|byte| format!("\\{byte:02x}"))
            .collect::<String>()
    };
    let descriptor = |offset: u32, length: usize| {
        bytes(
            &[
                offset.to_le_bytes(),
                u32::try_from(length).unwrap().to_le_bytes(),
            ]
            .concat(),
        )
    };
    let [proposed, usage, help, ls_help] = &responses;
    let wat = format!(
        r#"(component
            (core module $m
                (memory (export "memory") 1)
                (global $bump (mut i32) (i32.const 16384))
                (data (i32.const 0) "{manifest_at}")
                (data (i32.const 8) "{proposed_at}")
                (data (i32.const 16) "{usage_at}")
                (data (i32.const 24) "{help_at}")
                (data (i32.const 32) "{ls_help_at}")
                (data (i32.const 48) "ls-lx--help")
                (data (i32.const 1024) "{manifest}")
                (data (i32.const 4096) "{proposed}")
                (data (i32.const 5120) "{usage}")
                (data (i32.const 6144) "{help}")
                (data (i32.const 7168) "{ls_help}")
                (func (export "realloc") (param i32 i32 i32 i32) (result i32) (local $at i32)
                    global.get $bump local.get 2 i32.add i32.const 1 i32.sub
                    i32.const 0 local.get 2 i32.sub i32.and
                    local.tee $at local.get 3 i32.add global.set $bump
                    local.get $at)
                (func $is (param $argv i32) (param $index i32) (param $want i32) (param $len i32) (result i32)
                    (local $entry i32) (local $at i32) (local $k i32)
                    local.get $argv local.get $index i32.const 8 i32.mul i32.add local.set $entry
                    local.get $entry i32.load offset=4 local.get $len i32.ne
                    if i32.const 0 return end
                    local.get $entry i32.load local.set $at
                    block $done
                        loop $next
                            local.get $k local.get $len i32.ge_u br_if $done
                            local.get $at local.get $k i32.add i32.load8_u
                            local.get $want local.get $k i32.add i32.load8_u
                            i32.ne if i32.const 0 return end
                            local.get $k i32.const 1 i32.add local.set $k
                            br $next
                        end
                    end
                    i32.const 1)
                (func (export "describe") (result i32) i32.const 0)
                (func (export "invoke") (param i32 i32 i32 i32) (result i32) i32.const 40)
                (func (export "command") (param $argv i32) (param $count i32) (param i32) (result i32)
                    local.get $count i32.const 1 i32.eq
                    if
                        local.get $argv i32.const 0 i32.const 53 i32.const 6 call $is
                        if i32.const 24 return end
                    end
                    local.get $count i32.const 2 i32.eq
                    if
                        local.get $argv i32.const 0 i32.const 48 i32.const 2 call $is
                        local.get $argv i32.const 1 i32.const 53 i32.const 6 call $is
                        i32.and
                        if i32.const 32 return end
                    end
                    local.get $count i32.const 3 i32.eq
                    if
                        local.get $argv i32.const 0 i32.const 48 i32.const 2 call $is
                        local.get $argv i32.const 1 i32.const 50 i32.const 2 call $is
                        i32.and
                        local.get $argv i32.const 2 i32.const 52 i32.const 1 call $is
                        i32.and
                        if i32.const 8 return end
                    end
                    i32.const 16)
            )
            (core instance $i (instantiate $m))
            (func (export "describe") (result string)
                (canon lift (core func $i "describe") (memory (core memory $i "memory"))))
            (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
                (canon lift (core func $i "invoke") (memory (core memory $i "memory"))
                    (realloc (core func $i "realloc"))))
            (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
                (canon lift (core func $i "command") (memory (core memory $i "memory"))
                    (realloc (core func $i "realloc"))))
        )"#,
        manifest_at = descriptor(1024, manifest.len()),
        proposed_at = descriptor(4096, proposed.len()),
        usage_at = descriptor(5120, usage.len()),
        help_at = descriptor(6144, help.len()),
        ls_help_at = descriptor(7168, ls_help.len()),
        manifest = bytes(manifest.as_bytes()),
        proposed = bytes(proposed.as_bytes()),
        usage = bytes(usage.as_bytes()),
        help = bytes(help.as_bytes()),
        ls_help = bytes(ls_help.as_bytes()),
    );
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(wat.as_bytes()).unwrap();
    file
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alias_runs_its_command_with_the_fixed_arguments_and_records_the_full_command() {
    let _sequential = SEQUENTIAL.lock().await;
    let capture = capture();
    let component = aliased_component();
    let registry = BrokerProviderRegistry::load([component.path()], BrokerHostLimits::default())
        .await
        .expect("an aliased provider loads");
    assert_eq!(registry.command_words(), ["fs", "ls"]);
    let help = registry.command_word_help();
    assert_eq!(help["fs"], "Usage: fs <COMMAND>\n");
    assert_eq!(
        help["ls"],
        "`ls` runs `fs ls`.\n\nUsage: fs ls [-l] <PATH>\n"
    );

    let argv = |words: &[&str]| {
        words
            .iter()
            .map(|word| (*word).to_owned())
            .collect::<Vec<_>>()
    };
    let mut runs = Vec::new();
    for (word, arguments) in [("ls", argv(&["-l", "x"])), ("fs", argv(&["ls", "-l", "x"]))] {
        capture.clear();
        let outcome = registry
            .run_command(word, &arguments, false)
            .await
            .expect("the command runs");
        runs.push((outcome, recordings(&capture, "provider.run_command")));
    }
    let (aliased, aliased_spans) = &runs[0];
    let (full, full_spans) = &runs[1];
    assert!(
        matches!(aliased, CommandRunOutcome::Proposed { capability, .. } if capability.as_str() == "fs.list"),
        "the provider proposes only for exactly `ls -l x`: {aliased:?}"
    );
    assert_eq!(aliased, full);
    assert!(!aliased_spans.is_empty());
    assert_eq!(aliased_spans, full_spans);
    assert!(
        recorded_value(&capture, "provider.run_command", "word", "fs"),
        "{}",
        capture.spans_text()
    );
    assert!(
        recorded_value(
            &capture,
            "provider.run_command",
            "command.arguments",
            r#"["ls","-l","x"]"#
        ),
        "{}",
        capture.spans_text()
    );

    let unprefixed = registry
        .run_command("fs", &argv(&["-l", "x"]), false)
        .await
        .expect("the word runs");
    assert!(
        matches!(unprefixed, CommandRunOutcome::Rendered { status: 2, .. }),
        "{unprefixed:?}"
    );
    for near in ["l", "lsx", "LS"] {
        let error = registry
            .run_command(near, &argv(&["-l", "x"]), false)
            .await
            .expect_err("an alias matches only its whole name");
        assert!(
            matches!(&error, BrokerHostError::UnknownCommandWord { word } if word == near),
            "{error:?}"
        );
    }
}
