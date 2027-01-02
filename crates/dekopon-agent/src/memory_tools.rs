use crate::memory::{Call, Kept, SEARCH_ARGUMENTS, Tool, TurnLine, TurnObserver};
use dekopon_core::AssetNumber;
use dekopon_model::model::ToolCallId;
use dekopon_process::{RecordCommand, RecordFailure};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, OnceLock};
use std::{fmt, io, num::NonZeroU8, str::FromStr};
use thiserror::Error;

pub const MAX_READ_BYTES: u64 = 16 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Rung {
    Native,
    Summary(NonZeroU8),
    Metadata,
}

impl fmt::Display for Rung {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Native => formatter.write_str("native"),
            Self::Summary(part) => write!(formatter, "summary-{part}"),
            Self::Metadata => formatter.write_str("metadata"),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UnknownRung;

impl FromStr for Rung {
    type Err = UnknownRung;

    fn from_str(id: &str) -> Result<Self, Self::Err> {
        match id {
            "native" => Ok(Self::Native),
            "metadata" => Ok(Self::Metadata),
            _ => id
                .strip_prefix("summary-")
                .filter(|part| !part.starts_with(['0', '+']))
                .and_then(|part| part.parse().ok())
                .map(Self::Summary)
                .ok_or(UnknownRung),
        }
    }
}

fn ids(available: &[Rung]) -> String {
    available
        .iter()
        .map(Rung::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

fn numbers(records: &[u64]) -> String {
    records
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Debug, Error)]
pub enum MemoryRefusal {
    #[error("record unavailable: expired, evicted or unknown")]
    RecordUnknown,
    #[error("record unavailable: expired or changed grant")]
    RecordIneligible,
    #[error("record unavailable: storage error")]
    Storage { kind: io::ErrorKind },
    #[error(
        "representation unavailable: unknown representation; eligible representation IDs: {}",
        ids(available)
    )]
    UnknownRepresentation { available: Vec<Rung> },
    #[error(
        "representation unavailable: missing, discarded or not generated; eligible representation IDs: {}",
        ids(available)
    )]
    RepresentationUnavailable { available: Vec<Rung> },
    #[error("range unavailable: select at most {MAX_READ_BYTES} UTF-8 bytes (0..{len})")]
    Range { len: u64 },
    #[error("Read the entire quoted contribution with --range {start} {end} to keep its source.")]
    SplitQuote { start: u64, end: u64 },
    #[error("No summary character fits with attribution. Try another representation.")]
    SummaryAttributionTooLarge,
    #[error(
        "nothing was removed: record find did not list record {} in this turn",
        numbers(records)
    )]
    NotListed { records: Vec<u64> },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttachmentTargets {
    Off,
    On,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Forgetting {
    #[default]
    Off,
    On,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Target {
    Record(u64),
    Asset(AssetNumber),
}

#[derive(Debug, Eq, PartialEq)]
pub enum MemoryRead {
    Replay(String),
    Quoted(String),
}

pub struct Forgotten {
    pub text: String,
    pub removed: usize,
}

pub trait MemoryTools: Send + Sync {
    fn attachment_targets(&self) -> AttachmentTargets {
        AttachmentTargets::Off
    }
    fn forgetting(&self) -> Forgetting {
        Forgetting::Off
    }
    fn read(
        &self,
        target: Target,
        representation_id: &str,
        range: Option<(u64, u64)>,
    ) -> Result<MemoryRead, MemoryRefusal>;
    fn set_pin(&self, target: Target, representation_id: &str) -> Result<String, MemoryRefusal>;
    fn clear_pin(&self, target: Option<Target>) -> Result<String, MemoryRefusal>;
    fn find(&self, terms: &[String]) -> Result<String, MemoryRefusal>;
    fn forget(&self, topic: &str, records: &[u64]) -> Result<Forgotten, MemoryRefusal>;
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Record(id) => write!(f, "{id}"),
            Self::Asset(id) => write!(f, "--asset {}", id.get()),
        }
    }
}

fn help(memory: &dyn MemoryTools) -> String {
    let mut text = format!("Conversation history. No capability calls. Use the number from [memory #N …].
record read 12 summary-1 --range 0 4096
record pin 12 native
record unpin 12
Choose native (original), summary-N (generated part N) or metadata. Omit --range for the whole text up to {MAX_READ_BYTES} UTF-8 bytes. The end byte is exclusive. Follow any continuation shown.
A pin chooses a rung for future replay without forcing inclusion. Bare record unpin clears all pins.");
    if memory.attachment_targets() == AttachmentTargets::On {
        text.push_str("\nReplace the number with --asset 3 for an attachment. Read summaries or metadata here and originals with fetch_chat_asset. Only live images and binary documents this model accepts can be pinned to native.");
    }
    if memory.forgetting() == Forgetting::On {
        text.push_str("\nrecord find 'blue door' 'the invoice'
Lists records matching any term in original text or summaries, ignoring case. Removes nothing.
record forget --topic 'the invoice' 12 14
Only when the person asks you to forget something: remove whole records (original, summaries and pin) from this conversation's memory, for every thread that shares it. Use their words for --topic and only numbers record find listed this turn that you judge to be about it. Slack and the trace keep their own copies; say so.");
    }
    text
}

#[derive(Debug, Error)]
enum Error {
    #[error("check the action and arguments")]
    Usage,
    #[error("expected a number, got {value:?}: {source}")]
    Number {
        value: String,
        source: std::num::ParseIntError,
    },
    #[error("attachment memory is off")]
    AttachmentsOff,
    #[error("asset numbers start at 1")]
    Asset(#[from] std::num::TryFromIntError),
    #[error("forgetting is off")]
    ForgettingOff,
    #[error("give at least one non-empty search term")]
    Terms,
    #[error("give --topic in the person's words and at least one record number")]
    Topic,
    #[error(transparent)]
    Memory(#[from] MemoryRefusal),
}

fn number(value: &str) -> Result<u64, Error> {
    value.parse().map_err(|source| Error::Number {
        value: value.to_owned(),
        source,
    })
}

fn target(args: &[String], attachments: AttachmentTargets) -> Result<(Target, &[String]), Error> {
    match args {
        [flag, id, rest @ ..] if flag == "--asset" => match attachments {
            AttachmentTargets::Off => Err(Error::AttachmentsOff),
            AttachmentTargets::On => Ok((Target::Asset(AssetNumber::try_from(number(id)?)?), rest)),
        },
        [id, rest @ ..] => Ok((Target::Record(number(id)?), rest)),
        [] => Err(Error::Usage),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Output {
    Ordinary,
    Read,
    Quoted,
    Search,
}

pub(crate) struct ScriptRecords {
    memory: Arc<dyn MemoryTools>,
    output: dekopon_concurrency::Mutex<Output>,
    forgot: Arc<OnceLock<()>>,
    observer: Option<(TurnObserver, ToolCallId)>,
}

impl ScriptRecords {
    pub(crate) fn new(
        memory: Arc<dyn MemoryTools>,
        forgot: Arc<OnceLock<()>>,
        observer: Option<(TurnObserver, ToolCallId)>,
    ) -> Arc<Self> {
        Arc::new(Self {
            memory,
            output: dekopon_concurrency::Mutex::new("record.output", Output::Ordinary),
            forgot,
            observer,
        })
    }

    pub(crate) fn output(&self) -> Output {
        *self.output.lock()
    }

    pub(crate) fn command(self: &Arc<Self>) -> RecordCommand {
        let script = Arc::downgrade(self);
        RecordCommand(Arc::new(move |args| {
            let Some(script) = script.upgrade() else {
                return Err(RecordFailure::Failed(
                    "record: turn ended. Run in the current turn.".into(),
                ));
            };
            script.run(args).map_err(|error| {
                let message = format!(
                    "record: {}. See record --help.",
                    error.to_string().trim_end_matches('.')
                );
                match error {
                    Error::Memory(_) => RecordFailure::Failed(message),
                    Error::Usage
                    | Error::Number { .. }
                    | Error::Asset(_)
                    | Error::AttachmentsOff
                    | Error::ForgettingOff
                    | Error::Terms
                    | Error::Topic => RecordFailure::Usage(message),
                }
            })
        }))
    }

    fn mark(&self, kind: Output) {
        let mut output = self.output.lock();
        let first_search = kind == Output::Search && *output != Output::Search;
        *output = (*output).max(kind);
        drop(output);
        if first_search && let Some((observer, id)) = &self.observer {
            observer(TurnLine::Script(&Call {
                id: id.clone(),
                tool: Tool::Bash,
                arguments: Kept::new(SEARCH_ARGUMENTS, usize::MAX),
            }));
        }
    }

    fn run(&self, args: &[String]) -> Result<String, Error> {
        let memory = self.memory.as_ref();
        let (action, args) = args.split_first().ok_or(Error::Usage)?;
        match action.as_str() {
            "--help" if args.is_empty() => Ok(help(memory)),
            "unpin" if args.is_empty() => Ok(memory.clear_pin(None)?),
            "read" | "pin" | "unpin" => {
                let (target, rest) = target(args, memory.attachment_targets())?;
                match (action.as_str(), rest) {
                    ("unpin", []) => Ok(memory.clear_pin(Some(target))?),
                    ("pin", [rung]) => Ok(memory.set_pin(target, rung)?),
                    ("read", [rung, range @ ..]) => {
                        let range = match range {
                            [] => None,
                            [flag, start, end] if flag == "--range" => {
                                Some((number(start)?, number(end)?))
                            }
                            _ => return Err(Error::Usage),
                        };
                        match memory.read(target, rung, range)? {
                            MemoryRead::Quoted(text) => {
                                self.mark(Output::Quoted);
                                Ok(text)
                            }
                            MemoryRead::Replay(text) => {
                                self.mark(Output::Read);
                                Ok(text)
                            }
                        }
                    }
                    _ => Err(Error::Usage),
                }
            }
            "find" | "forget" if memory.forgetting() == Forgetting::Off => {
                Err(Error::ForgettingOff)
            }
            "find" => {
                let terms: Vec<_> = args
                    .iter()
                    .filter(|term| !term.trim().is_empty())
                    .cloned()
                    .collect();
                if terms.is_empty() {
                    return Err(Error::Terms);
                }
                let text = memory.find(&terms)?;
                self.mark(Output::Search);
                Ok(text)
            }
            "forget" => {
                let [flag, topic, ids @ ..] = args else {
                    return Err(Error::Topic);
                };
                if flag != "--topic" || topic.trim().is_empty() || ids.is_empty() {
                    return Err(Error::Topic);
                }
                let ids = ids
                    .iter()
                    .map(|id| number(id))
                    .collect::<Result<Vec<_>, _>>()?;
                let result = memory.forget(topic, &ids)?;
                if result.removed > 0 {
                    self.forgot.get_or_init(|| ());
                    if let Some((observer, _)) = &self.observer {
                        observer(TurnLine::Forgot);
                    }
                }
                Ok(result.text)
            }
            _ => Err(Error::Usage),
        }
    }
}
