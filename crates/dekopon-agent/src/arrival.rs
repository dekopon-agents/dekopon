use dekopon_core::{AgentId, Subject, github::GithubId};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RunsAs {
    pub person: Subject,
    pub agent: AgentId,
    pub cause: Cause,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cause {
    Asked,
    Following { key: String, invitation: u64 },
    Webhook(GithubId),
}

impl Cause {
    pub fn invitation(&self) -> Option<(&str, u64)> {
        match self {
            Self::Following { key, invitation } => Some((key, *invitation)),
            Self::Asked | Self::Webhook(_) => None,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum Lands {
    Interrupt(RunsAs),
    NextStep(RunsAs),
    NextTurn(RunsAs),
    OwnTurn(RunsAs),
    RidesWith(RunsAs),
    Rides,
}

#[derive(Eq, PartialEq)]
pub enum Speaker {
    ParentAgent,
    Person(Subject),
    PreviewOf(Subject),
}

pub enum Words {
    Said { by: Speaker, text: String },
    Returned(String),
    Fact(Fact),
}

impl Speaker {
    pub fn render(&self, text: &str) -> String {
        match self {
            Self::ParentAgent => format!("[message from your parent agent]\n{text}"),
            Self::Person(by) => format!("[message from {}]\n{text}", by.id()),
            Self::PreviewOf(by) => format!("[preview of a message from {}]\n{text}", by.id()),
        }
    }
}

impl Words {
    pub fn at_arrival(self) -> Option<String> {
        match self {
            Self::Said { by, text } => Some(by.render(&text)),
            Self::Returned(text) => Some(text),
            Self::Fact(Fact::Opening(note)) => Some(note.render()),
            Self::Fact(Fact::Joined(capabilities)) => Some(joined(capabilities)),
            // GitHub facts are rendered after coalescing, inside the session span.
            Self::Fact(Fact::GithubBatch) => None,
        }
    }
}

pub enum Fact {
    Opening(Opening),
    GithubBatch,
    Joined(Vec<crate::meta::EffectiveCapabilityView>),
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub enum PreviousTurn {
    TimedOut,
    Stopped { reason: String },
    Refused { rest: bool, said: String },
    Unconfirmed { rest: bool, said: String },
}

impl PreviousTurn {
    fn render(self) -> String {
        let answer = |rest| {
            if rest {
                "The rest of your previous answer"
            } else {
                "Your previous answer"
            }
        };
        let stopped = |reason: &str| {
            format!(
                "[gateway: the previous turn stopped before answering: {reason}. Capability calls already made were not undone.]"
            )
        };
        match self {
            Self::TimedOut => stopped("it reached its time limit"),
            Self::Stopped { reason } => stopped(&reason),
            Self::Refused { rest, said } => format!(
                "[gateway: {} was not delivered ({said}). The person has not seen it.]",
                answer(rest)
            ),
            Self::Unconfirmed { rest, said } => format!(
                "[gateway: {} may not have been delivered ({said}). The person may have seen it.]",
                answer(rest)
            ),
        }
    }
}

pub enum Opening {
    Time(String),
    Resumed {
        hours: i64,
    },
    WorkspaceEmptied {
        at: String,
        provider: Option<dekopon_core::ProviderId>,
        empty: bool,
    },
    Switched(String),
    Previous(PreviousTurn),
    AssetSendFailed,
    Memory(crate::prompt::MemoryNotice),
    Reply(&'static str),
}

impl Arrival for Opening {
    fn lands(&self) -> Lands {
        Lands::Rides
    }

    fn words(self) -> Words {
        Words::Fact(Fact::Opening(self))
    }
}

impl Opening {
    fn render(self) -> String {
        match self {
            Self::Time(utc) => format!("[gateway: time {utc}]"),
            Self::Resumed { hours } => {
                let unit = if hours == 1 { "hour" } else { "hours" };
                format!("[gateway: This thread resumed after about {hours} {unit}. Recheck any live state you're relying on before acting.]")
            }
            Self::WorkspaceEmptied {
                at,
                provider,
                empty,
            } => {
                let owner = provider.map_or_else(String::new, |provider| format!(" for {provider}"));
                let now = if empty {
                    "The workspace works and is empty."
                } else {
                    "The workspace works, and what it holds now was put there since."
                };
                format!("[gateway: this conversation's workspace{owner} was emptied at {at}. Files and checkouts from before then are gone, unpushed changes included. {now}]")
            }
            Self::Switched(change) => format!("[gateway: {change}]"),
            Self::Previous(outcome) => outcome.render(),
            Self::AssetSendFailed => "[gateway: a previous asset send did not complete. Sent flags remain set; no automatic retry was made.]".into(),
            Self::Memory(notice) => notice.into_text(),
            Self::Reply(instruction) => instruction.to_owned(),
        }
    }
}

fn joined(capabilities: Vec<crate::meta::EffectiveCapabilityView>) -> String {
    let mut providers = BTreeMap::<String, BTreeSet<String>>::new();
    for capability in capabilities {
        providers.entry(capability.provider).or_default().insert(
            if capability.effect == "read-only" {
                "read"
            } else {
                "write"
            }
            .to_owned(),
        );
    }
    let grants = providers
        .into_iter()
        .map(|(provider, effects)| {
            format!(
                "{provider}: {}",
                effects.into_iter().collect::<Vec<_>>().join(", ")
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    format!("[gateway: participant joined; channel-downscoped capabilities: {grants}]")
}

pub trait Arrival {
    fn lands(&self) -> Lands;
    fn words(self) -> Words;
}

pub fn companion(input: impl Arrival) -> Option<String> {
    match input.lands() {
        Lands::Rides => input.words().at_arrival().map(Shown::bounded),
        Lands::Interrupt(_)
        | Lands::NextStep(_)
        | Lands::NextTurn(_)
        | Lands::OwnTurn(_)
        | Lands::RidesWith(_) => None,
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[must_use]
pub struct Shown {
    pub(crate) text: String,
}

impl Shown {
    pub const MAX_BYTES: usize = 16 * 1024;

    pub fn new(text: String) -> Self {
        Self {
            text: Self::bounded(text),
        }
    }

    fn bounded(mut text: String) -> String {
        const CUT: &str = "\n[message truncated by the gateway]";
        if text.len() > Self::MAX_BYTES {
            text.truncate(text.floor_char_boundary(Self::MAX_BYTES - CUT.len()));
            text.push_str(CUT);
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_emptied_workspace_is_named_by_its_provider_and_called_empty_only_while_it_is() {
        for (provider, empty, owner, now) in [
            (None, true, "", "The workspace works and is empty."),
            (
                Some("fs"),
                false,
                " for fs",
                "The workspace works, and what it holds now was put there since.",
            ),
        ] {
            assert_eq!(
                companion(Opening::WorkspaceEmptied {
                    at: "2026-12-20 14:03Z".into(),
                    provider: provider.map(|provider| provider.parse().unwrap()),
                    empty,
                })
                .unwrap(),
                format!(
                    "[gateway: this conversation's workspace{owner} was emptied at 2026-12-20 14:03Z. Files and checkouts from before then are gone, unpushed changes included. {now}]"
                )
            );
        }
    }
}
