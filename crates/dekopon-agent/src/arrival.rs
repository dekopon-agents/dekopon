use crate::receipt::ReadReceipt;
use dekopon_broker_protocol::EffectKind;
use dekopon_core::{AgentId, PrincipalId, Subject, github::GithubId};
use dekopon_process::{JobId, SubagentId};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AnswerBy {
    Message,
    FinalAnswer,
}

#[derive(Eq, PartialEq)]
pub enum Speaker {
    ParentAgent(AnswerBy),
    Subagent(SubagentId),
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
            Self::ParentAgent(AnswerBy::Message) => format!(
                "[message from your parent agent; answer with `dekopon agent message 0 \"...\"`]\n{text}"
            ),
            Self::ParentAgent(AnswerBy::FinalAnswer) => {
                format!("[message from your parent agent]\n{text}")
            }
            Self::Subagent(id) => format!(
                "[message from your subagent in job {}; answer with `dekopon agent message {id} \"...\"`]\n{text}",
                id.job()
            ),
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
            Self::Fact(Fact::Unread(mail)) => Some(mail.render()),
            Self::Fact(Fact::Unanswered) => Some(
                "[gateway: nobody answered your question; put it in your final answer]".to_owned(),
            ),
            // GitHub facts are rendered after coalescing, inside the session span, and landed mail
            // when the turn takes it, so the notice never lists mail the turn has since read.
            Self::Fact(Fact::GithubBatch | Fact::MailLanded) => None,
        }
    }
}

pub enum Fact {
    Opening(Opening),
    GithubBatch,
    MailLanded,
    Unread(UnreadMail),
    Unanswered,
    Joined(Vec<crate::meta::EffectiveCapabilityView>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MailId(i64);

impl MailId {
    #[must_use]
    pub const fn new(row: i64) -> Self {
        Self(row)
    }

    #[must_use]
    pub const fn row(self) -> i64 {
        self.0
    }
}

impl fmt::Display for MailId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Correspondent {
    SamePerson(AgentId),
    Across(AgentId, PrincipalId),
}

impl fmt::Display for Correspondent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SamePerson(agent) => write!(formatter, "{agent}"),
            Self::Across(agent, person) => write!(formatter, "{agent}@{person}"),
        }
    }
}

// The notice is built from this alone, so a field for the sender's words would put them in a prompt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Envelope {
    pub id: MailId,
    pub from: Correspondent,
    pub bytes: u32,
}

#[derive(Debug)]
pub struct UnreadMail {
    first: Envelope,
    rest: Vec<Envelope>,
}

impl UnreadMail {
    const SHOWN: usize = 10;

    #[must_use]
    pub fn new(unread: Vec<Envelope>) -> Option<Self> {
        let mut unread = unread.into_iter();
        Some(Self {
            first: unread.next()?,
            rest: unread.collect(),
        })
    }

    fn render(&self) -> String {
        let shown = std::iter::once(&self.first)
            .chain(&self.rest)
            .take(Self::SHOWN)
            .map(|Envelope { id, from, bytes }| format!("{id} from {from} ({bytes} bytes)"))
            .collect::<Vec<_>>()
            .join(", ");
        let count = self.rest.len() + 1;
        let more = match count.saturating_sub(Self::SHOWN) {
            0 => String::new(),
            more => format!(" and {more} more"),
        };
        format!(
            "[gateway: {count} unread mail: {shown}{more}; read one with `mail read {}`]",
            self.first.id
        )
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PreviousTurn {
    TimedOut,
    Stopped { reason: String },
    StoppedPartway { rest: bool, reason: String },
    Refused { rest: bool, said: String },
    Unconfirmed { rest: bool, said: String },
    UndeliveredFiles(UndeliveredFiles),
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UndeliveredFiles {
    pub failed: Vec<String>,
    pub unconfirmed: Vec<String>,
}

impl UndeliveredFiles {
    pub fn is_empty(&self) -> bool {
        self.failed.is_empty() && self.unconfirmed.is_empty()
    }

    pub fn merge(&mut self, other: Self) {
        for (kept, files) in [
            (&mut self.failed, other.failed),
            (&mut self.unconfirmed, other.unconfirmed),
        ] {
            for file in files {
                if !kept.contains(&file) {
                    kept.push(file);
                }
            }
        }
    }

    fn render(self) -> String {
        let shown = |files: &[String]| {
            const SHOWN: usize = 10;
            let more = match files.len().saturating_sub(SHOWN) {
                0 => String::new(),
                more => format!(" and {more} more"),
            };
            format!("{}{more}", files[..files.len().min(SHOWN)].join(", "))
        };
        let failed = (!self.failed.is_empty()).then(|| {
            format!(
                "[gateway: a previous asset send did not complete: {}. Sent flags remain set; no automatic retry was made.]",
                shown(&self.failed)
            )
        });
        let unconfirmed = (!self.unconfirmed.is_empty()).then(|| {
            format!(
                "[gateway: a previous asset send may not have arrived: {}. The person may already have it; ask before making or sending it again.]",
                shown(&self.unconfirmed)
            )
        });
        failed
            .into_iter()
            .chain(unconfirmed)
            .collect::<Vec<_>>()
            .join("\n")
    }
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
            Self::StoppedPartway { rest: true, reason } => format!(
                "[gateway: your previous answer was stopped partway: {reason}. The person saw only the part kept above.]"
            ),
            Self::StoppedPartway {
                rest: false,
                reason,
            } => format!(
                "[gateway: your previous answer was stopped before any of it was delivered: {reason}. The person has not seen it.]"
            ),
            Self::Refused { rest, said } => format!(
                "[gateway: {} was not delivered ({said}). The person has not seen it.]",
                answer(rest)
            ),
            Self::Unconfirmed { rest, said } => format!(
                "[gateway: {} may not have been delivered ({said}). The person may have seen it.]",
                answer(rest)
            ),
            Self::UndeliveredFiles(files) => files.render(),
        }
    }
}

pub struct StoppedJob {
    pub id: JobId,
    pub script: Option<String>,
}

impl StoppedJob {
    fn render(&self) -> String {
        const SHOWN: usize = 120;
        let Self { id, script } = self;
        let Some(script) = script else {
            return format!("job {id}");
        };
        let cut = if script.chars().nth(SHOWN).is_some() {
            "…"
        } else {
            ""
        };
        let shown: String = script.chars().take(SHOWN).collect();
        format!("job {id} ({shown:?}{cut})")
    }

    fn list(jobs: &[Self]) -> String {
        const SHOWN: usize = 10;
        let more = match jobs.len().saturating_sub(SHOWN) {
            0 => String::new(),
            more => format!(" and {more} more"),
        };
        let shown: Vec<_> = jobs.iter().take(SHOWN).map(Self::render).collect();
        format!("{}{more}", shown.join(", "))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResultFor {
    Speaker,
    Starter,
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
    JobsStopped(Vec<StoppedJob>),
    ReportsDropped {
        jobs: Vec<StoppedJob>,
        result: ResultFor,
    },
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
                format!(
                    "[gateway: This thread resumed after about {hours} {unit}. Recheck any live state you're relying on before acting.]"
                )
            }
            Self::WorkspaceEmptied {
                at,
                provider,
                empty,
            } => {
                let owner =
                    provider.map_or_else(String::new, |provider| format!(" for {provider}"));
                let now = if empty {
                    "The workspace works and is empty."
                } else {
                    "The workspace works, and what it holds now was put there since."
                };
                format!(
                    "[gateway: this conversation's workspace{owner} was emptied at {at}. Files and checkouts from before then are gone, unpushed changes included. {now}]"
                )
            }
            Self::Switched(change) => format!("[gateway: {change}]"),
            Self::Previous(outcome) => outcome.render(),
            Self::JobsStopped(jobs) => format!(
                "[gateway: the person stopped {}. A stopped job doesn't report back, and what it already did was not undone.]",
                StoppedJob::list(&jobs)
            ),
            Self::ReportsDropped { jobs, result } => {
                let (reports, result) = match (jobs.as_slice(), result) {
                    ([StoppedJob { id, .. }], ResultFor::Speaker) => (
                        "its report",
                        format!("`jobs --result {id}` shows the result."),
                    ),
                    (_, ResultFor::Speaker) => (
                        "their reports",
                        "`jobs --result N` shows each result.".to_owned(),
                    ),
                    ([_], ResultFor::Starter) => (
                        "its report",
                        "Its result is kept for the person who started it, where they started it."
                            .to_owned(),
                    ),
                    (_, ResultFor::Starter) => (
                        "their reports",
                        "Each result is kept for the person who started the job, where they started it."
                            .to_owned(),
                    ),
                };
                format!(
                    "[gateway: {} had already ended when the person said stop, and the stop dropped {reports}. {result}]",
                    StoppedJob::list(&jobs)
                )
            }
            Self::Memory(notice) => notice.into_text(),
            Self::Reply(instruction) => instruction.to_owned(),
        }
    }
}

fn joined(capabilities: Vec<crate::meta::EffectiveCapabilityView>) -> String {
    let mut providers = BTreeMap::<String, BTreeSet<String>>::new();
    for capability in capabilities {
        providers.entry(capability.provider).or_default().insert(
            match capability.effect {
                EffectKind::ReadOnly => "read",
                EffectKind::LocalWrite | EffectKind::ExternalWrite => "write",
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

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    Eq,
    Ord,
    PartialEq,
    PartialOrd,
    serde::Serialize,
    serde::Deserialize,
)]
pub(crate) enum Expects {
    #[default]
    Nothing,
    // Ends a turn's silence only where a subagent's question allowed it.
    Reply,
    Answer,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[must_use]
pub struct Shown {
    pub(crate) text: String,
    pub(crate) expects: Expects,
    pub(crate) receipt: Option<ReadReceipt>,
}

impl Shown {
    pub const MAX_BYTES: usize = 16 * 1024;

    pub fn new(text: String) -> Self {
        Self {
            text: Self::bounded(text),
            expects: Expects::Nothing,
            receipt: None,
        }
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn expecting_reply(text: String) -> Self {
        Self {
            expects: Expects::Reply,
            ..Self::new(text)
        }
    }

    pub fn requiring_answer(text: String) -> Self {
        Self {
            expects: Expects::Answer,
            ..Self::new(text)
        }
    }

    pub fn with_receipt(self, receipt: Option<ReadReceipt>) -> Self {
        Self { receipt, ..self }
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
