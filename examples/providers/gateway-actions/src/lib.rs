use dekopon_provider_sdk::{
    EffectKind, RiskLevel,
    clap::Parser,
    provider::{Capability, Proposal, Provider, Stdout, Usage},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

struct GatewayActions;

#[derive(Parser)]
#[command(
    name = "chat-progress",
    about = "Send a short note to the current chat"
)]
struct ProgressArgs {
    #[arg(required_unless_present = "post")]
    text: Option<String>,
    #[arg(
        long,
        conflicts_with = "eta",
        help = "Post a separate Slack message now with all queued files. Omit TEXT for files alone."
    )]
    post: bool,
    #[arg(long, value_parser = dekopon_provider_sdk::clap::value_parser!(u32).range(1..=3600))]
    eta: Option<u32>,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct NoteInput {
    text: String,
    eta: Option<u32>,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct PostInput {
    text: String,
}

struct Post;

impl Capability for Post {
    type Provider = GatewayActions;
    const NAME: &'static str = "post";
    const DESCRIPTION: &'static str =
        "Post text and queued files to the current Slack conversation";
    const EFFECT: EffectKind = EffectKind::ExternalWrite;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = PostInput;
    type Needs = ();
    type Error = std::convert::Infallible;

    fn run(_: PostInput, (): (), _: &mut Stdout) -> Result<(), Self::Error> {
        Ok(())
    }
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

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct NoInput {}

struct Inspect;

impl Capability for Inspect {
    type Provider = GatewayActions;
    const NAME: &'static str = "inspect-agent-config";
    const DESCRIPTION: &'static str = "Access the current agent's bounded effective configuration";
    const EFFECT: EffectKind = EffectKind::ReadOnly;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = NoInput;
    type Needs = ();
    type Error = std::convert::Infallible;

    fn run(_: NoInput, (): (), _: &mut Stdout) -> Result<(), Self::Error> {
        Ok(())
    }
}

macro_rules! host_action {
    ($type:ident, $name:literal, $description:literal, $effect:ident) => {
        struct $type;

        impl Capability for $type {
            type Provider = GatewayActions;
            const NAME: &'static str = $name;
            const DESCRIPTION: &'static str = $description;
            const EFFECT: EffectKind = EffectKind::$effect;
            const RISK: RiskLevel = RiskLevel::Low;
            type Input = NoInput;
            type Needs = ();
            type Error = std::convert::Infallible;

            fn run(_: NoInput, (): (), _: &mut Stdout) -> Result<(), Self::Error> {
                Ok(())
            }
        }
    };
}

host_action!(
    StartJob,
    "start-job",
    "Start a background job in this chat",
    LocalWrite
);
host_action!(
    StartProbeJob,
    "start-read-only-probe-job",
    "Run a bounded read-only probe in the background",
    ReadOnly
);
host_action!(
    ListJobs,
    "list-jobs",
    "List the caller's background jobs",
    ReadOnly
);
host_action!(
    WaitJobs,
    "wait-jobs",
    "Wait for the caller's background jobs",
    LocalWrite
);
host_action!(
    CancelJob,
    "cancel-job",
    "Cancel the caller's background jobs",
    LocalWrite
);

host_action!(
    ScheduleWake,
    "schedule-wake",
    "Schedule a one-time wake in this conversation",
    LocalWrite
);
host_action!(
    Watch,
    "watch",
    "Schedule a watch in this conversation",
    LocalWrite
);
host_action!(
    Repeat,
    "repeat",
    "Schedule a repeating watch or reminder in this conversation",
    LocalWrite
);
host_action!(
    ScheduleDigest,
    "schedule-digest",
    "Schedule a recurring space digest",
    LocalWrite
);
host_action!(
    ListWakes,
    "list-wakes",
    "List pending wakes in the caller's scope",
    ReadOnly
);
host_action!(
    CancelWake,
    "cancel-wake",
    "Cancel a pending wake in the caller's scope",
    LocalWrite
);
host_action!(
    ListSubscriptions,
    "list-subscriptions",
    "List existing subscriptions in the caller's space",
    ReadOnly
);
host_action!(
    CancelSubscription,
    "cancel-subscription",
    "Cancel an existing subscription in the caller's space",
    LocalWrite
);

host_action!(
    CheckWatch,
    "check-watch",
    "Recheck an already scheduled read-only watch or digest",
    ReadOnly
);
host_action!(
    DeliverWake,
    "deliver-wake",
    "Read a saved wake into a turn for its original conversation",
    ReadOnly
);

impl Provider for GatewayActions {
    const ID: &'static str = "gateway-actions";
    const COMMAND_WORDS: &'static [&'static str] = &["chat-progress"];
    const DESCRIPTION: &'static str = "Explicit actions in the current gateway conversation";
    type Args = ProgressArgs;
    type Capabilities = (
        Note,
        Post,
        Inspect,
        StartJob,
        StartProbeJob,
        ListJobs,
        WaitJobs,
        CancelJob,
        ScheduleWake,
        Watch,
        Repeat,
        ScheduleDigest,
        ListWakes,
        CancelWake,
        ListSubscriptions,
        CancelSubscription,
        CheckWatch,
        DeliverWake,
    );

    fn propose(args: Self::Args, stdin_piped: bool) -> Result<Proposal<Self>, Usage> {
        if stdin_piped {
            return Err(Usage::new("progress does not read stdin"));
        }
        let text = args.text.unwrap_or_default();
        if args.post {
            return Ok(Proposal::to::<Post>(PostInput { text }));
        }
        if text.trim().is_empty() || text.len() > 2_048 {
            return Err(Usage::new(
                "progress text must be nonempty and at most 2048 bytes",
            ));
        }
        Ok(Proposal::to::<Note>(NoteInput {
            text,
            eta: args.eta,
        }))
    }
}

#[allow(unsafe_code)]
mod export {
    dekopon_provider_sdk::export!(super::GatewayActions);
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_provider_sdk::{CommandRunOutcome, provider::command};

    #[test]
    fn only_explicit_posts_propose_an_external_write_without_a_destination() {
        for (args, name, text) in [
            (vec!["note"], "gateway-actions.progress", "note"),
            (vec!["--post", "hello"], "gateway-actions.post", "hello"),
            (vec!["--post"], "gateway-actions.post", ""),
        ] {
            let args = args.into_iter().map(String::from).collect::<Vec<_>>();
            let CommandRunOutcome::Proposed {
                capability,
                input,
                secret_use: None,
            } = command::<GatewayActions>(&args, false)
            else {
                panic!("expected a proposal for {args:?}")
            };
            assert_eq!(capability.as_str(), name);
            assert_eq!(input["text"], text);
            assert!(input.get("channel").is_none() && input.get("thread_ts").is_none());
        }
        assert_eq!(Post::EFFECT, EffectKind::ExternalWrite);
        for flag in ["--channel", "--thread-ts", "--eta"] {
            assert!(matches!(
                command::<GatewayActions>(&["--post".into(), flag.into(), "30".into()], false),
                CommandRunOutcome::Rendered { status: 2, .. }
            ));
        }
    }
}
