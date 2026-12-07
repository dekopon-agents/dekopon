use dekopon_provider_sdk::{
    EffectKind, RiskLevel,
    clap::Parser,
    provider::{Capability, Proposal, Provider, Stdout, Usage},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

struct GatewayActions;

#[derive(Parser)]
#[command(name = "progress", about = "Send a short note to the current chat")]
struct ProgressArgs {
    text: String,
    #[arg(long, value_parser = dekopon_provider_sdk::clap::value_parser!(u32).range(1..=3600))]
    eta: Option<u32>,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct NoteInput {
    text: String,
    eta: Option<u32>,
}

struct Note;

impl Capability for Note {
    type Provider = GatewayActions;
    const NAME: &'static str = "progress";
    const DESCRIPTION: &'static str = "Send a short progress note to the current chat";
    const EFFECT: EffectKind = EffectKind::LocalWrite;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = NoteInput;
    type Needs = ();
    type Error = std::convert::Infallible;

    fn run(_: NoteInput, (): (), _: &mut Stdout) -> Result<(), Self::Error> {
        // The gateway emits the note only after the broker authorizes this invocation.
        Ok(())
    }
}

impl Provider for GatewayActions {
    const ID: &'static str = "gateway-actions";
    const COMMAND_WORDS: &'static [&'static str] = &["progress"];
    const DESCRIPTION: &'static str = Note::DESCRIPTION;
    type Args = ProgressArgs;
    type Capabilities = (Note,);

    fn propose(args: Self::Args, stdin_piped: bool) -> Result<Proposal<Self>, Usage> {
        if stdin_piped {
            return Err(Usage::new("progress does not read stdin"));
        }
        if args.text.trim().is_empty() || args.text.len() > 2_048 {
            return Err(Usage::new(
                "progress text must be nonempty and at most 2048 bytes",
            ));
        }
        Ok(Proposal::to::<Note>(NoteInput {
            text: args.text,
            eta: args.eta,
        }))
    }
}

#[allow(unsafe_code)]
mod export {
    dekopon_provider_sdk::export!(super::GatewayActions);
}
