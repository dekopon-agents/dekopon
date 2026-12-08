#![allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_types
)]

mod fixture;

use std::io::Write as _;

use dekopon_broker_host::{
    BrokerHostError, BrokerHostLimits, BrokerInvocationFailure, BrokerInvocationOutput,
    BrokerProviderRegistry,
};
use dekopon_broker_protocol::{AssetEncoding, AssetRow, DerivedAsset};
use dekopon_capability::{
    AssetConstraints, AuthorizedInvocation, ExecutionConstraints, broker::AuthorizationGate,
};
use dekopon_core::{Actor, AgentId, InvocationId, PrincipalId, TraceId};
use dekopon_http_host::asset::AssetDirectory;
use serde_json::{Value, json};

const STDOUT: &str = "{\"format\":\"png\"}\n";

fn hex(data: &[u8]) -> String {
    data.iter().map(|byte| format!("\\{byte:02x}")).collect()
}

fn component() -> tempfile::NamedTempFile {
    let manifest = json!({
        "apiVersion": dekopon_provider_sdk::ProviderApiVersion::V1Alpha1,
        "id": "stand-in",
        "description": "Inline conversion stand-in",
        "commandWords": ["standin"],
        "capabilities": [{
            "id": "stand-in.convert",
            "description": "Attaches converted pixels",
            "effect": "local-write",
            "risk": "Low",
            "inputSchema": {"type": "object"},
            "reuse": "derived"
        }, {
            "id": "stand-in.copy",
            "description": "Attaches the same pixels without declaring reuse",
            "effect": "local-write",
            "risk": "Low",
            "inputSchema": {"type": "object"}
        }]
    })
    .to_string();
    let descriptor = hex(&[64_u32.to_le_bytes(), (manifest.len() as u32).to_le_bytes()].concat());
    let wat = format!(
        r#"(component
    (import "dekopon:stdio/streams@0.1.0" (instance $streams
        (type $error (enum "closed"))
        (export "write-error" (type $write-error (eq $error)))
        (export "writer" (type $writer (sub resource)))
        (export "[method]writer.write" (func (param "self" (borrow $writer)) (param "bytes" (list u8)) (result (result (error $write-error)))))
        (export "stdout" (func (result (own $writer))))
        (export "write-stderr" (func (param "text" string)))
    ))
    (import "dekopon:asset/asset@0.1.0" (instance $asset
        (type $enc (enum "identity" "base64"))
        (export "encoding" (type $encoding (eq $enc)))
        (type $code (enum "unknown-reference" "denied" "sends-exhausted" "already-sent" "not-seekable" "invalid-encoding" "too-large" "over-budget" "too-many-assets" "unconfigured" "io" "internal"))
        (export "error-code" (type $error-code (eq $code)))
        (type $err (record (field "code" $error-code) (field "message" string)))
        (export "error" (type $error (eq $err)))
        (export "handle" (type $handle (sub resource)))
        (export "writer" (type $writer (sub resource)))
        (export "[method]writer.write" (func (param "self" (borrow $writer)) (param "bytes" (list u8)) (result (result (error $error)))))
        (export "allocate" (func (param "content-type" string) (param "encoding" $encoding) (result (result (own $writer) (error $error)))))
        (export "attach" (func (param "w" (own $writer)) (result (result (own $handle) (error $error)))))
    ))
    (core module $libc
        (memory (export "memory") 8)
        (func (export "realloc") (param i32 i32 i32 i32) (result i32) i32.const 131072))
    (core instance $libc (instantiate $libc))
    (alias core export $libc "memory" (core memory $mem))
    (alias core export $libc "realloc" (core func $realloc))
    (core func $stdout (canon lower (func $streams "stdout")))
    (core func $stdout-write (canon lower (func $streams "[method]writer.write") (memory $mem)))
    (core func $stderr (canon lower (func $streams "write-stderr") (memory $mem)))
    (core func $allocate (canon lower (func $asset "allocate") (memory $mem) (realloc $realloc)))
    (core func $asset-write (canon lower (func $asset "[method]writer.write") (memory $mem) (realloc $realloc)))
    (core func $attach (canon lower (func $asset "attach") (memory $mem) (realloc $realloc)))
    (core module $m
        (import "libc" "memory" (memory 8))
        (import "host" "stdout" (func $stdout (result i32)))
        (import "host" "stdout-write" (func $stdout-write (param i32 i32 i32 i32)))
        (import "host" "stderr" (func $stderr (param i32 i32)))
        (import "host" "allocate" (func $allocate (param i32 i32 i32 i32)))
        (import "host" "asset-write" (func $asset-write (param i32 i32 i32 i32)))
        (import "host" "attach" (func $attach (param i32 i32)))
        (data (i32.const 0) "{descriptor}")
        (data (i32.const 64) "{manifest}")
        (data (i32.const 2048) "image/png")
        (data (i32.const 2064) "converted pixels")
        (data (i32.const 2096) "{stdout}")
        (data (i32.const 2128) "converting\0a")
        (func $failed (result i32)
            i32.const 16 i32.const 1 i32.store8
            i32.const 17 i32.const 9 i32.store8
            i32.const 16)
        (func (export "describe") (result i32) i32.const 0)
        (func (export "command") (param i32 i32 i32) (result i32) i32.const 0)
        (func (export "invoke") (param i32 i32 i32 i32) (result i32)
            (local $w i32)
            i32.const 2128 i32.const 11 call $stderr
            i32.const 2048 i32.const 9 i32.const 0 i32.const 3000 call $allocate
            i32.const 3000 i32.load8_u if call $failed return end
            i32.const 3004 i32.load local.set $w
            local.get $w i32.const 2064 i32.const 16 i32.const 3000 call $asset-write
            i32.const 3000 i32.load8_u if call $failed return end
            local.get $w i32.const 3000 call $attach
            i32.const 3000 i32.load8_u if call $failed return end
            call $stdout local.set $w
            local.get $w i32.const 2096 i32.const {stdout_len} i32.const 3000 call $stdout-write
            i32.const 16 i32.const 0 i32.store16
            i32.const 16))
    (core instance $i (instantiate $m
        (with "libc" (instance $libc))
        (with "host" (instance
            (export "stdout" (func $stdout))
            (export "stdout-write" (func $stdout-write))
            (export "stderr" (func $stderr))
            (export "allocate" (func $allocate))
            (export "asset-write" (func $asset-write))
            (export "attach" (func $attach))))))
    (func (export "describe") (result string)
        (canon lift (core func $i "describe") (memory $mem)))
    (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
        (canon lift (core func $i "invoke") (memory $mem) (realloc $realloc)))
    (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
        (canon lift (core func $i "command") (memory $mem) (realloc $realloc)))
)"#,
        manifest = hex(manifest.as_bytes()),
        stdout = hex(STDOUT.as_bytes()),
        stdout_len = STDOUT.len(),
    );
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(wat.as_bytes()).unwrap();
    file
}

fn authorized(capability: &str, input: Value) -> AuthorizedInvocation {
    let proposal = dekopon_capability::ProposedInvocation::new(
        "invoke-derivation".parse::<InvocationId>().unwrap(),
        capability.parse().unwrap(),
        Actor::Agent {
            agent: "derivation-test".parse::<AgentId>().unwrap(),
        },
        "0000000000000000000000000000d371"
            .parse::<TraceId>()
            .unwrap(),
        input,
    );
    AuthorizationGate::new()
        .authorize(
            proposal,
            "stand-in".parse().unwrap(),
            "decision-test".to_owned(),
            "broker-test".parse::<PrincipalId>().unwrap(),
            "a".repeat(64),
            ExecutionConstraints {
                asset: Some(AssetConstraints {
                    attach: true,
                    ..AssetConstraints::default()
                }),
                ..ExecutionConstraints::default()
            },
        )
        .unwrap()
}

fn source_inputs(
    mut inputs: dekopon_broker_host::asset::AssetInputs,
    source: u64,
    offered: Vec<DerivedAsset>,
) -> dekopon_broker_host::asset::AssetInputs {
    let file = tempfile::NamedTempFile::new().unwrap();
    file.as_file().write_all(b"source pixels").unwrap();
    inputs.rows = vec![AssetRow {
        id: source,
        content_type: "image/jpeg".to_owned(),
        encoding: AssetEncoding::Identity,
        bytes: Some(13),
        origin: "chat".to_owned(),
        sent: false,
        derived: Some(offered),
    }];
    inputs.descriptors = vec![std::fs::File::open(file.path()).unwrap().into()];
    inputs
}

async fn invoke_into(
    registry: &BrokerProviderRegistry,
    capability: &str,
    source: u64,
    inputs: dekopon_broker_host::asset::AssetInputs,
) -> Result<BrokerInvocationOutput, BrokerInvocationFailure> {
    registry
        .invoke(
            authorized(
                capability,
                json!({"source": format!("chat-asset:{source}")}),
            ),
            None,
            inputs,
        )
        .await
}

async fn invoke(
    registry: &BrokerProviderRegistry,
    capability: &str,
    source: u64,
    offered: Vec<DerivedAsset>,
) -> (BrokerInvocationOutput, Vec<u8>) {
    let (inputs, stdout) = fixture::piped_stdout();
    let inputs = source_inputs(inputs, source, offered);
    let output = invoke_into(registry, capability, source, inputs)
        .await
        .unwrap();
    (output, stdout.bytes())
}

fn closed_stdout() -> dekopon_broker_host::asset::AssetInputs {
    let (host, reader) = std::os::unix::net::UnixStream::pair().unwrap();
    drop(reader);
    dekopon_broker_host::asset::AssetInputs {
        streams: Some(dekopon_broker_host::Streams {
            stdin: None,
            stdout: host.into(),
        }),
        ..Default::default()
    }
}

async fn registry(
    root: &std::path::Path,
    component: &tempfile::NamedTempFile,
) -> BrokerProviderRegistry {
    let mut registry =
        BrokerProviderRegistry::load([component.path()], BrokerHostLimits::default())
            .await
            .unwrap();
    registry.set_assets(AssetDirectory::new(root.to_owned(), 1024));
    registry
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_whose_stdout_reader_went_away_records_no_receipt_to_replay() {
    let root = tempfile::tempdir().unwrap();
    let component = component();
    let registry = registry(root.path(), &component).await;
    let inputs = source_inputs(closed_stdout(), 3, Vec::new());
    let output = invoke_into(&registry, "stand-in.convert", 3, inputs)
        .await
        .unwrap();
    let [converted] = output.assets.attached.as_slice() else {
        panic!("the call still converts: {:?}", output.assets.attached);
    };
    assert_eq!(converted.derivation, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replay_into_a_closed_stdout_exits_as_a_broken_pipe() {
    let root = tempfile::tempdir().unwrap();
    let component = component();
    let registry = registry(root.path(), &component).await;
    let (first, _) = invoke(&registry, "stand-in.convert", 3, Vec::new()).await;
    let derivation = first.assets.attached[0].derivation.clone().unwrap();
    let offered = vec![DerivedAsset { id: 4, derivation }];
    let inputs = source_inputs(closed_stdout(), 3, offered);
    let failure = invoke_into(&registry, "stand-in.convert", 3, inputs)
        .await
        .unwrap_err();
    assert!(
        matches!(
            *failure.error,
            BrokerHostError::ProviderFailure { status: 141, .. }
        ),
        "{failure:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_declared_derivation_runs_once_and_a_repeat_on_the_same_source_replays_without_running() {
    let root = tempfile::tempdir().unwrap();
    let component = component();
    let registry = registry(root.path(), &component).await;

    let (first, stdout) = invoke(&registry, "stand-in.convert", 3, Vec::new()).await;
    assert_eq!(stdout, STDOUT.as_bytes());
    assert_eq!(first.stderr, "converting\n");
    let [converted] = first.assets.attached.as_slice() else {
        panic!("the first call converts: {:?}", first.assets.attached);
    };
    let derivation = converted.derivation.clone().unwrap();
    assert_eq!(derivation.source, 3);
    assert_eq!(derivation.stdout, STDOUT);

    let retained = DerivedAsset {
        id: 4,
        derivation: derivation.clone(),
    };
    let (repeat, stdout) = invoke(&registry, "stand-in.convert", 7, vec![retained.clone()]).await;
    assert_eq!(stdout, STDOUT.as_bytes());
    assert!(repeat.assets.attached.is_empty());
    assert_eq!(
        repeat.stderr,
        "chat-asset:4 reused from an earlier identical call, not sent\n"
    );

    let (undeclared, _) = invoke(&registry, "stand-in.copy", 3, vec![retained]).await;
    assert_eq!(undeclared.stderr, "converting\n");
    let [copied] = undeclared.assets.attached.as_slice() else {
        panic!("an undeclared capability always runs");
    };
    assert_eq!(copied.derivation, None);

    let mut stale = DerivedAsset { id: 4, derivation };
    stale.derivation.key = "0".repeat(64);
    let (rerun, _) = invoke(&registry, "stand-in.convert", 3, vec![stale]).await;
    assert_eq!(rerun.stderr, "converting\n");
    assert_eq!(rerun.assets.attached.len(), 1);
}
