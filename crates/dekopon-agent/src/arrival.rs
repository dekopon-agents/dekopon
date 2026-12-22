use dekopon_core::{
    AgentId, Subject,
    github::{GithubBatch, GithubId},
};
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

pub enum Words {
    Said { by: Subject, text: String },
    Returned(String),
    Fact(Fact),
}

impl Words {
    pub fn render(self) -> String {
        match self {
            Self::Said { by, text } => format!("[message from {}]\n{text}", by.id()),
            Self::Returned(text) | Self::Fact(Fact(text)) => text,
        }
    }
}

pub struct Fact(String);

impl Fact {
    pub fn delivery(batch: &GithubBatch) -> Self {
        Self(batch.note())
    }

    pub fn joined(leg: &crate::BrokerLeg) -> Self {
        let mut providers = BTreeMap::<String, BTreeSet<String>>::new();
        for capability in leg.effective_capabilities() {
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
        Self(format!(
            "[gateway: participant joined; channel-downscoped capabilities: {grants}]"
        ))
    }
}

pub trait Arrival {
    fn lands(&self) -> Lands;
    fn words(self) -> Words;
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[must_use]
pub struct Shown {
    pub(crate) text: String,
    pub(crate) source: Source,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Source {
    Person,
    Notice,
}

impl Shown {
    pub const MAX_BYTES: usize = 16 * 1024;

    pub fn said(text: String) -> Self {
        Self::new(text, Source::Person)
    }

    pub fn notice(text: String) -> Self {
        Self::new(text, Source::Notice)
    }

    fn new(mut text: String, source: Source) -> Self {
        const CUT: &str = "\n[message truncated by the gateway]";
        if text.len() > Self::MAX_BYTES {
            text.truncate(text.floor_char_boundary(Self::MAX_BYTES - CUT.len()));
            text.push_str(CUT);
        }
        Self { text, source }
    }
}
