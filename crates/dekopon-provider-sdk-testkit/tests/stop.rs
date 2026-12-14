#![allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_types
)]
use std::{fmt, io::Write as _};

use dekopon_provider_sdk::{
    EffectKind, RiskLevel,
    clap::Parser,
    provider::{
        Capability, Code, Failure, Proposal, Provider, SdkFailure, Stdout, Stop, Usage, WorkPhase,
    },
};
use dekopon_provider_sdk_testkit::{Harness, LeftWork, Native};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Parser)]
#[command(name = "farm")]
struct FarmArgs {}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Job {
    job: String,
}

#[derive(Debug)]
struct Undeclared(SdkFailure);

impl fmt::Display for Undeclared {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl Failure for Undeclared {
    fn code(&self) -> Code {
        Code::new("undeclared")
    }
}

struct Farm;
struct Start;
struct Cancel;

impl Provider for Farm {
    const ID: &'static str = "farm";
    const COMMAND_WORDS: &'static [&'static str] = &["farm"];
    const DESCRIPTION: &'static str = "Runs jobs somewhere else";
    type Args = FarmArgs;
    type Capabilities = (Start, Cancel);
    fn propose(_: FarmArgs, _: bool) -> Result<Proposal<Self>, Usage> {
        Ok(Proposal::to::<Start>(Job {
            job: "a1".to_owned(),
        }))
    }
}

impl Capability for Start {
    type Provider = Farm;
    const NAME: &'static str = "start";
    const DESCRIPTION: &'static str = "Starts a job";
    const EFFECT: EffectKind = EffectKind::ExternalWrite;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = Job;
    type Needs = Stop;
    type Error = Undeclared;
    fn run(job: Job, stop: Stop, _: &mut Stdout) -> Result<(), Undeclared> {
        stop.declare::<Cancel>(WorkPhase::Started, &job)
            .map_err(Undeclared)
    }
}

impl Capability for Cancel {
    type Provider = Farm;
    const NAME: &'static str = "cancel";
    const DESCRIPTION: &'static str = "Cancels a job";
    const EFFECT: EffectKind = EffectKind::ExternalWrite;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = Job;
    type Needs = ();
    type Error = Undeclared;
    fn run(_: Job, (): (), _: &mut Stdout) -> Result<(), Undeclared> {
        Ok(())
    }
}

// Declares its own input as what `farm.cancel` takes, as the typed `Start` does.
fn component() -> tempfile::NamedTempFile {
    let hex = |text: &str| -> String { text.bytes().map(|byte| format!("\\{byte:02x}")).collect() };
    let capability = |name: &str| {
        json!({
            "id": format!("farm.{name}"),
            "description": name,
            "effect": "external-write",
            "risk": "Low",
            "inputSchema": {"type": "object"}
        })
    };
    let manifest = json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": "farm",
        "description": "Runs jobs somewhere else",
        "commandWords": ["farm"],
        "capabilities": [capability("start"), capability("cancel")]
    })
    .to_string();
    let wat = format!(
        r#"(component
    (import "dekopon:stop/work@0.1.0" (instance $stop
        (type $phase-enum (enum "started" "waiting" "ended"))
        (export "phase" (type $phase (eq $phase-enum)))
        (export "declare" (func (param "phase" $phase) (param "capability" string) (param "input-json" string)))
    ))
    (core module $mem (memory (export "memory") 4)
        (global $next (mut i32) (i32.const 65536))
        (func (export "realloc") (param i32 i32 i32 i32) (result i32) (local i32)
            global.get $next local.tee 4 local.get 3 i32.add global.set $next local.get 4))
    (core instance $mem (instantiate $mem))
    (alias core export $mem "memory" (core memory $memory))
    (alias core export $mem "realloc" (core func $realloc))
    (core func $declare (canon lower (func $stop "declare") (memory $memory)))
    (core module $guest
        (import "mem" "memory" (memory 4))
        (import "host" "declare" (func $declare (param i32 i32 i32 i32 i32)))
        (data (i32.const 64) "farm.cancel")
        (data (i32.const 256) "{manifest}")
        (func (export "describe") (result i32)
            i32.const 0 i32.const 256 i32.store
            i32.const 4 i32.const {manifest_len} i32.store
            i32.const 0)
        (func (export "run-command") (param i32 i32 i32) (result i32) unreachable)
        (func (export "invoke") (param i32 i32 i32 i32) (result i32)
            i32.const 0 i32.const 64 i32.const 11 local.get 2 local.get 3 call $declare
            i32.const 16))
    (core instance $guest (instantiate $guest (with "mem" (instance $mem))
        (with "host" (instance (export "declare" (func $declare))))))
    (func (export "describe") (result string) (canon lift (core func $guest "describe") (memory $memory)))
    (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
        (canon lift (core func $guest "run-command") (memory $memory) (realloc $realloc)))
    (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
        (canon lift (core func $guest "invoke") (memory $memory) (realloc $realloc)))
)"#,
        manifest = hex(&manifest),
        manifest_len = manifest.len(),
    );
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(&wat::parse_str(wat).unwrap()).unwrap();
    file
}

#[test]
fn a_declaration_reads_the_same_from_a_native_run_and_a_component() {
    let expected = [LeftWork {
        phase: WorkPhase::Started,
        capability: "farm.cancel".parse().unwrap(),
        input: json!({"job": "a1"}),
    }];
    let native = Native::<Farm>::new();
    let output = native.call("farm.start", r#"{"job":"a1"}"#);
    assert_eq!(output.status, 0, "{}", output.stderr);
    assert_eq!(native.left_work(), expected);

    let file = component();
    let output = Harness::<Farm>::get(file.path())
        .call("farm.start", json!({"job": "a1"}))
        .unwrap();
    assert_eq!(output.status, 0, "{}", output.stderr);
    assert_eq!(output.left_work, expected);
}
