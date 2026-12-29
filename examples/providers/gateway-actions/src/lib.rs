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
    about = "Send a short note to the current chat",
    after_help = "Checklist: a note that starts with plan: shows a checklist, so people watching a long task see where it is. A short task doesn't need one.\n  chat-progress 'plan: Read | Compare | Write'  # start the first item, with your own titles\n  chat-progress 'plan: 2'  # the first is finished, start the second\n  chat-progress 'plan: 3'\n  chat-progress 'plan: done'  # only after finishing the last item\nUse a few items, not one per command, and go in order, one number at a time.\nKeep the whole note under 100 characters. A longer one is cut, and its last items are lost.\nGive the full answer separately, never as an item.\nWhere a live card lists your bash calls, they go under the item you are on.\nWhere notes can show but checklists cannot, a plan appears as a plain note. A note that isn't shown says why on stderr and still exits 0. A script can show 8 plain notes and a turn 24. Checklists don't count."
)]
struct ProgressArgs {
    /// What you are doing now, in a few words. People in the chat see it while you work.
    text: String,
    /// Seconds you expect this to take, 1 to 3600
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
    Ask,
    "ask",
    "Ask for a choice in the current chat",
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
    Subscribe,
    "subscribe",
    "Follow a pull request's workflow runs in this conversation",
    LocalWrite
);
host_action!(
    Follow,
    "follow",
    "Follow a GitHub issue or workflow run in this conversation",
    LocalWrite
);
host_action!(
    FollowComments,
    "follow-comments",
    "Let registered GitHub commenters start turns in this conversation",
    LocalWrite
);
host_action!(
    ListSubscriptions,
    "list-subscriptions",
    "List GitHub watches in the caller's scope",
    ReadOnly
);
host_action!(
    CancelSubscription,
    "cancel-subscription",
    "Cancel a GitHub watch or link in the caller's scope",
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
        Inspect,
        Ask,
        ScheduleWake,
        Watch,
        Repeat,
        ScheduleDigest,
        ListWakes,
        CancelWake,
        Subscribe,
        Follow,
        FollowComments,
        ListSubscriptions,
        CancelSubscription,
        CheckWatch,
        DeliverWake,
    );

    fn propose(args: Self::Args, stdin_piped: bool) -> Result<Proposal<Self>, Usage> {
        if stdin_piped {
            return Err(Usage::new("progress does not read stdin"));
        }
        let text = args.text;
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
    fn progress_text_proposes_a_note_and_the_post_flag_is_refused() {
        let CommandRunOutcome::Proposed {
            capability, input, ..
        } = command::<GatewayActions>(&["note".into()], false)
        else {
            panic!("progress text proposes a note")
        };
        assert_eq!(capability.as_str(), "gateway-actions.progress");
        assert_eq!(input["text"], "note");
        assert!(matches!(
            command::<GatewayActions>(&["--post".into(), "hello".into()], false),
            CommandRunOutcome::Rendered { status: 2, .. }
        ));
    }

    #[test]
    fn the_help_page_explains_the_note_the_eta_and_the_checklist_within_its_bound() {
        let CommandRunOutcome::Rendered {
            stdout, status: 0, ..
        } = command::<GatewayActions>(&["--help".into()], false)
        else {
            panic!("help prints a page")
        };
        assert!(stdout.len() < 2_048, "{} bytes", stdout.len());
        for said in [
            "What you are doing now",
            "Seconds you expect this to take, 1 to 3600",
            "people watching a long task see where it is",
            "A short task doesn't need one",
            "chat-progress 'plan: Read | Compare | Write'",
            "chat-progress 'plan: 2'",
            "chat-progress 'plan: done'",
            "under 100 characters",
            "Where notes can show but checklists cannot, a plan appears as a plain note. A note that isn't shown says why on stderr and still exits 0. A script can show 8 plain notes and a turn 24. Checklists don't count.",
        ] {
            assert_eq!(stdout.matches(said).count(), 1, "{said}:\n{stdout}");
        }
    }
}
