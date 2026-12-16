use clap::{Parser, Subcommand};
use dekopon_provider_sdk::provider::{
    Capability, Code, Failure, Jsonl, Proposal, Provider, Stdout, Storage, Usage,
};
use dekopon_provider_sdk::{EffectKind, RiskLevel};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use std::io::Write;

struct MemoryForgetProbe;
struct Record;
struct Recent;
struct Search;
struct Forget;

#[derive(Parser)]
#[command(name = "memory")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Recent,
    Search { query: String },
    Forget { about: String, ids: Vec<String> },
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct RecordInput {
    operation: String,
    id: String,
    commitment: String,
    user: String,
    assistant: String,
    #[serde(rename = "maxTurnBytes")]
    max_turn_bytes: u64,
    #[serde(rename = "maxLookbackTurns")]
    max_lookback_turns: u64,
    #[serde(rename = "compactionTargetBytes")]
    compaction_target_bytes: u64,
    #[serde(rename = "compactionThresholdBytes")]
    compaction_threshold_bytes: u64,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ReadInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    operation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "maxLookbackTurns"
    )]
    max_lookback_turns: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "maxRecentTurns"
    )]
    max_recent_turns: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "maxResultBytes"
    )]
    max_result_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    query: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "maxSearchResults"
    )]
    max_search_results: Option<u64>,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ForgetInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    operation: Option<String>,
    about: String,
    ids: Vec<String>,
}

#[derive(Debug)]
struct ProbeError;
impl std::fmt::Display for ProbeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("forget probe storage failure")
    }
}
impl Failure for ProbeError {
    fn code(&self) -> Code {
        Code::new("storage-error")
    }
}

fn append_line(storage: &Storage<Jsonl>, value: &impl Serialize) -> Result<(), ProbeError> {
    let encoded = serde_json::to_vec(value).map_err(|_| ProbeError)?;
    let size = storage.size("turns").unwrap_or(0);
    storage
        .append("turns", size, &encoded)
        .map(|_| ())
        .map_err(|_| ProbeError)
}

fn copy_turns(storage: &Storage<Jsonl>, out: &mut Stdout) -> Result<(), ProbeError> {
    let size = storage.size("turns").unwrap_or(0);
    let chunk = storage
        .read_chunk("turns", 0, size.min(65_536) as u32)
        .map_err(|_| ProbeError)?;
    out.write_all(&chunk.bytes).map_err(|_| ProbeError)
}

impl Provider for MemoryForgetProbe {
    const ID: &'static str = "memory";
    const COMMAND_WORDS: &'static [&'static str] = &["memory"];
    const DESCRIPTION: &'static str = "Four-route synthetic memory fixture";
    type Args = Args;
    type Capabilities = (Record, Recent, Search, Forget);
    fn propose(args: Args, _: bool) -> Result<Proposal<Self>, Usage> {
        let read = ReadInput {
            operation: None,
            last: None,
            max_lookback_turns: None,
            max_recent_turns: None,
            max_result_bytes: None,
            query: None,
            max_search_results: None,
        };
        Ok(match args.command {
            Command::Recent => Proposal::to::<Recent>(ReadInput {
                last: Some(1),
                ..read
            }),
            Command::Search { query } => Proposal::to::<Search>(ReadInput {
                query: Some(query),
                ..read
            }),
            Command::Forget { about, ids } => Proposal::to::<Forget>(ForgetInput {
                operation: None,
                about,
                ids,
            }),
        })
    }
}
impl Capability for Record {
    type Provider = MemoryForgetProbe;
    const NAME: &'static str = "chat.record";
    const DESCRIPTION: &'static str = "Append a delivered turn";
    const EFFECT: EffectKind = EffectKind::LocalWrite;
    const RISK: RiskLevel = RiskLevel::Medium;
    type Input = RecordInput;
    type Needs = Storage<Jsonl>;
    type Error = ProbeError;
    fn run(input: RecordInput, storage: Storage<Jsonl>, _: &mut Stdout) -> Result<(), ProbeError> {
        append_line(&storage, &input)
    }
}
impl Capability for Recent {
    type Provider = MemoryForgetProbe;
    const NAME: &'static str = "chat.recent";
    const DESCRIPTION: &'static str = "Print every stored line";
    const EFFECT: EffectKind = EffectKind::ReadOnly;
    const RISK: RiskLevel = RiskLevel::High;
    type Input = ReadInput;
    type Needs = Storage<Jsonl>;
    type Error = ProbeError;
    fn run(_: ReadInput, storage: Storage<Jsonl>, out: &mut Stdout) -> Result<(), ProbeError> {
        copy_turns(&storage, out)
    }
}
impl Capability for Search {
    type Provider = MemoryForgetProbe;
    const NAME: &'static str = "chat.search";
    const DESCRIPTION: &'static str = "Print every stored line";
    const EFFECT: EffectKind = EffectKind::ReadOnly;
    const RISK: RiskLevel = RiskLevel::High;
    type Input = ReadInput;
    type Needs = Storage<Jsonl>;
    type Error = ProbeError;
    fn run(_: ReadInput, storage: Storage<Jsonl>, out: &mut Stdout) -> Result<(), ProbeError> {
        copy_turns(&storage, out)
    }
}
impl Capability for Forget {
    type Provider = MemoryForgetProbe;
    const NAME: &'static str = "chat.forget";
    const DESCRIPTION: &'static str = "Store and print the input it received";
    const EFFECT: EffectKind = EffectKind::LocalWrite;
    const RISK: RiskLevel = RiskLevel::High;
    type Input = ForgetInput;
    type Needs = Storage<Jsonl>;
    type Error = ProbeError;
    fn run(input: ForgetInput, storage: Storage<Jsonl>, out: &mut Stdout) -> Result<(), ProbeError> {
        append_line(&storage, &serde_json::json!({ "forgotten": &input }))?;
        serde_json::to_writer(&mut *out, &input).map_err(|_| ProbeError)
    }
}

dekopon_provider_sdk::export!(MemoryForgetProbe);

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixture_declares_four_memory_routes() {
        let manifest = dekopon_provider_sdk::provider::manifest::<MemoryForgetProbe>()
            .expect("four valid capabilities");
        assert_eq!(manifest.capabilities.len(), 4);
    }
}
