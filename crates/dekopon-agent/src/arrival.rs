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
            Self::Fact(Fact::Joined(capabilities)) => Some(joined(capabilities)),
            // GitHub facts are rendered after coalescing, inside the session span.
            Self::Fact(Fact::GithubBatch) => None,
        }
    }
}

pub enum Fact {
    GithubBatch,
    Joined(Vec<crate::meta::EffectiveCapabilityView>),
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
