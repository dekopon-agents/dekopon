pub(crate) mod walk;

use std::{
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Write},
    num::{NonZeroU8, NonZeroU64, NonZeroUsize},
    os::unix::fs::{FileExt, OpenOptionsExt},
    sync::Arc,
};

use dekopon_agent::memory::{Item, Kept, Outcome, Reasoning, Tool};
use dekopon_model::model::ModelKey;
use serde::{Deserialize, Serialize};

use super::{Journal, JournalError};
use crate::memory::engine::Replacement;
use crate::memory::record::{
    ArrivedAsset, AssetRow, AssetSideLine, ChoiceLine, GrantDigest, PinLine, RecordId,
    RetirementTold, RoomMessage, Slot, SlotLine, Subject, SummaryError, SummaryFailure,
    SummaryPlan, TurnId, TurnRecord,
};

const BUFFER: usize = 64 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Header {
    pub id: RecordId,
    pub next_record_id: NonZeroU64,
    pub turn: TurnId,
    pub at_ms: u64,
    pub grant: GrantDigest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_message: Option<RoomMessage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_notice: Option<dekopon_agent::arrival::PreviousTurn>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retirements_told: Vec<RetirementTold>,
    pub model: ModelKey,
    pub summaries: Vec<Slot>,
    pub plan: Option<SummaryPlan>,
    pub assets: Vec<AssetRow>,
    pub next_asset_id: u64,
    pub body_len: u64,
    pub spans: Vec<Span>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub job_receipts: Vec<dekopon_core::spool::Receipt>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub arrived: Vec<ArrivedAsset>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin: Option<dekopon_agent::memory_tools::Rung>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choice: Option<dekopon_agent::memory_tools::Rung>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Span {
    pub item: u32,
    pub field: Field,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_bytes: Option<u64>,
    pub kind: Kind,
    pub rel_offset: u64,
    pub len: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Field {
    Instruction {
        original_bytes: u64,
    },
    User {
        original_bytes: u64,
    },
    Steer {
        original_bytes: u64,
    },
    Assistant {
        original_bytes: u64,
    },
    Plain {
        original_bytes: u64,
    },
    Opaque {
        model: ModelKey,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prefix: Option<dekopon_model::openrouter::ReasoningPrefix>,
    },
    CallId,
    RejectedTool,
    Step,
    Arguments {
        tool: NamedTool,
        original_bytes: u64,
    },
    Result {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        receipt: Option<Box<dekopon_core::spool::Receipt>>,
        outcome: Outcome,
        original_bytes: u64,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) enum NamedTool {
    Bash,
    ReadSkill,
    FetchChatAsset,
    ReadMemoryRecord,
    SetMemoryPin,
    ClearMemoryPin,
    FindMemoryRecords,
    ForgetMemoryRecords,
    InspectAgentConfig,
    SuggestImprovement,
    Wake,
    Rejected,
}

impl From<&Tool> for NamedTool {
    fn from(tool: &Tool) -> Self {
        match tool {
            Tool::Bash => Self::Bash,
            Tool::ReadSkill => Self::ReadSkill,
            Tool::FetchChatAsset => Self::FetchChatAsset,
            Tool::ReadMemoryRecord => Self::ReadMemoryRecord,
            Tool::SetMemoryPin => Self::SetMemoryPin,
            Tool::ClearMemoryPin => Self::ClearMemoryPin,
            Tool::FindMemoryRecords => Self::FindMemoryRecords,
            Tool::ForgetMemoryRecords => Self::ForgetMemoryRecords,
            Tool::InspectAgentConfig => Self::InspectAgentConfig,
            Tool::SuggestImprovement => Self::SuggestImprovement,
            Tool::Wake => Self::Wake,
            Tool::Rejected(_) => Self::Rejected,
        }
    }
}

impl NamedTool {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Bash => "bash",
            Self::ReadSkill => "read_skill",
            Self::FetchChatAsset => "fetch_chat_asset",
            Self::ReadMemoryRecord => "read_memory_record",
            Self::SetMemoryPin => "set_memory_pin",
            Self::ClearMemoryPin => "clear_memory_pin",
            Self::FindMemoryRecords => "find_memory_records",
            Self::ForgetMemoryRecords => "forget_memory_records",
            Self::InspectAgentConfig => "inspect_agent_config",
            Self::SuggestImprovement => "suggest_improvement",
            Self::Wake => "wake",
            Self::Rejected => "other",
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Kind {
    Escaped,
    Raw,
}

pub(crate) struct Snapshot {
    pub file: Arc<File>,
    pub records: Vec<Head>,
    pub(super) tail: Tail,
}

pub(super) enum Tail {
    Clean,
    Torn { at: u64, bytes: u64 },
}

impl Tail {
    fn new(at: u64, end: u64) -> Self {
        if at == end {
            Self::Clean
        } else {
            Self::Torn {
                at,
                bytes: end - at,
            }
        }
    }

    pub(super) fn trim(&self, path: &std::path::Path) -> Result<u64, JournalError> {
        match *self {
            Self::Clean => Ok(0),
            Self::Torn { at, bytes } => {
                OpenOptions::new().write(true).open(path)?.set_len(at)?;
                dekopon_core::warn_event!(
                    event: "gateway_journal_tail_truncated",
                    class: "incomplete-record",
                    memory.discarded_bytes = bytes
                );
                Ok(bytes)
            }
        }
    }
}

impl Snapshot {
    pub(crate) fn last_activity_ms(&self) -> Option<u64> {
        self.records.iter().map(|head| head.header.at_ms).max()
    }
}

pub(crate) struct Head {
    pub header: Header,
    pub body_at: u64,
    pub asset_lines: Vec<AssetSideLine>,
    raw_asset_lines: Vec<Vec<u8>>,
    arrived_raw: Option<Box<serde_json::value::RawValue>>,
}

impl Head {
    pub(crate) fn slots(&self, subject: Subject) -> Option<std::borrow::Cow<'_, [Slot]>> {
        match subject {
            Subject::Record => Some(std::borrow::Cow::Borrowed(&self.header.summaries)),
            Subject::Asset(number) => self
                .header
                .arrived
                .iter()
                .find(|asset| asset.number == number)
                .map(|asset| std::borrow::Cow::Owned(asset.join(&self.asset_lines).summaries)),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct HeaderLine<T = Header> {
    h: T,
}

#[derive(Serialize, Deserialize)]
struct SummaryLine {
    s: SlotLine,
}

#[derive(Serialize, Deserialize)]
struct PinEnvelope {
    p: PinLine,
}

#[derive(Serialize, Deserialize)]
struct ChoiceEnvelope {
    c: ChoiceLine,
}

#[derive(Deserialize)]
struct RawArrivals {
    #[serde(default)]
    arrived: Option<Box<serde_json::value::RawValue>>,
}
#[derive(Deserialize)]
struct RawHeaderLine {
    h: RawArrivals,
}

#[cfg(test)]
thread_local! {
    pub(super) static DECODED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static DECODED_HEADERS: std::cell::RefCell<Vec<bool>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn decode_line<T: serde::de::DeserializeOwned>(line: &[u8]) -> Result<T, JournalError> {
    #[cfg(test)]
    {
        DECODED_BYTES.with(|bytes| bytes.set(bytes.get() + line.len()));
        DECODED_HEADERS.with_borrow_mut(|kinds| kinds.push(line.starts_with(b"{\"h\":")));
    }
    serde_json::from_slice(line).map_err(|error| {
        if error.is_data()
            && let Ok(value) = serde_json::from_slice::<serde_value::Value>(line)
            && let Err(serde_value::DeserializerError::UnknownVariant(kind, _)) =
                value.deserialize_into::<T>()
            && kind.starts_with(|c: char| c.is_ascii_alphabetic())
            && kind.len() <= 64
            && kind
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        {
            return JournalError::Corrupt(super::ResetReason::NewerFormat(kind));
        }
        corrupt(error)
    })
}

#[derive(PartialEq, Eq)]
enum LineTag {
    Body,
    Header,
    Slot,
    Pin,
    Choice,
}

impl LineTag {
    fn parse(line: &[u8]) -> Result<Self, JournalError> {
        let [b'{', b'"', tag, b'"', b':', ..] = line else {
            return Err(JournalError::DAMAGED);
        };
        match *tag {
            b'b' => Ok(Self::Body),
            b'h' => Ok(Self::Header),
            b's' => Ok(Self::Slot),
            b'p' => Ok(Self::Pin),
            b'c' => Ok(Self::Choice),
            letter if letter.is_ascii_alphabetic() => Err(JournalError::Corrupt(
                super::ResetReason::NewerFormat(char::from(letter).to_string()),
            )),
            _ => Err(JournalError::DAMAGED),
        }
    }
}

enum Side {
    Slot(SlotLine),
    Pin(PinLine),
    Choice(ChoiceLine),
}
impl Side {
    fn decode(line: &[u8]) -> Result<Self, JournalError> {
        match LineTag::parse(line)? {
            LineTag::Slot => Ok(Self::Slot(decode_line::<SummaryLine>(line)?.s)),
            LineTag::Pin => Ok(Self::Pin(decode_line::<PinEnvelope>(line)?.p)),
            LineTag::Choice => Ok(Self::Choice(decode_line::<ChoiceEnvelope>(line)?.c)),
            LineTag::Body | LineTag::Header => Err(JournalError::DAMAGED),
        }
    }
    fn record(&self) -> RecordId {
        match self {
            Self::Slot(line) => line.record,
            Self::Pin(line) => line.record,
            Self::Choice(line) => line.record,
        }
    }
    fn apply(self, head: &mut Head, raw: &[u8]) -> Result<(), JournalError> {
        match self {
            Self::Slot(line) => match line.subject {
                Subject::Record => {
                    *head
                        .header
                        .summaries
                        .get_mut(usize::from(line.part.get() - 1))
                        .ok_or(JournalError::DAMAGED)? = line.slot
                }
                Subject::Asset(_) => {
                    head.asset_lines.push(AssetSideLine::Slot(line));
                    head.raw_asset_lines.push(raw.to_vec());
                }
            },
            Self::Pin(line) => match line.subject {
                Subject::Record => head.header.pin = line.pin,
                Subject::Asset(_) => {
                    head.asset_lines.push(AssetSideLine::Pin(line));
                    head.raw_asset_lines.push(raw.to_vec());
                }
            },
            Self::Choice(line) => head.header.choice = Some(line.choice),
        }
        Ok(())
    }
}

fn corrupt(error: serde_json::Error) -> JournalError {
    error
        .io_error_kind()
        .map_or(JournalError::DAMAGED, |kind| JournalError::Io { kind })
}

struct BodyWriter<W> {
    out: W,
    room: bool,
    offset: u64,
    spans: Vec<Span>,
}

impl<W: Write> Write for BodyWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.out.write(bytes)?;
        self.offset += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

impl<W: Write> BodyWriter<W> {
    fn json(&mut self, value: &(impl Serialize + ?Sized)) -> Result<(), JournalError> {
        serde_json::to_writer(self, value).map_err(corrupt)
    }
    fn text(&mut self, item: u32, field: Field, value: &str) -> Result<(), JournalError> {
        let start = self.offset;
        self.json(value)?;
        let quote_bytes = match field {
            Field::User { .. } | Field::Steer { .. } => {
                (self.room && RoomMessage::quoted(value)).then_some(value.len() as u64)
            }
            Field::Instruction { .. }
            | Field::Assistant { .. }
            | Field::Plain { .. }
            | Field::Opaque { .. }
            | Field::CallId
            | Field::RejectedTool
            | Field::Step
            | Field::Arguments { .. }
            | Field::Result { .. } => None,
        };
        self.spans.push(Span {
            item,
            quote_bytes,
            field,
            kind: Kind::Escaped,
            rel_offset: start + 1,
            len: self.offset - start - 2,
        });
        Ok(())
    }
    fn kept(&mut self, item: u32, field: Field, value: &Kept) -> Result<(), JournalError> {
        self.write_all(b"{\"text\":")?;
        self.text(item, field, value.text())?;
        self.write_all(b",\"original_bytes\":")?;
        self.json(&value.original_bytes())?;
        self.write_all(b"}")?;
        Ok(())
    }
    fn item(&mut self, index: u32, item: &Item) -> Result<(), JournalError> {
        match item {
            Item::Instruction(text) => {
                self.write_all(b"{\"instruction\":")?;
                self.kept(
                    index,
                    Field::Instruction {
                        original_bytes: text.original_bytes(),
                    },
                    text,
                )?;
            }
            Item::User(text) => {
                self.write_all(b"{\"user\":")?;
                self.kept(
                    index,
                    Field::User {
                        original_bytes: text.original_bytes(),
                    },
                    text,
                )?;
            }
            Item::Steer(text) => {
                self.write_all(b"{\"steer\":")?;
                self.kept(
                    index,
                    Field::Steer {
                        original_bytes: text.original_bytes(),
                    },
                    text,
                )?;
            }
            Item::Assistant(text) => {
                self.write_all(b"{\"assistant\":")?;
                self.kept(
                    index,
                    Field::Assistant {
                        original_bytes: text.original_bytes(),
                    },
                    text,
                )?;
            }
            Item::Reasoning(Reasoning::Plain(text)) => {
                self.write_all(b"{\"reasoning\":{\"Plain\":")?;
                self.kept(
                    index,
                    Field::Plain {
                        original_bytes: text.original_bytes(),
                    },
                    text,
                )?;
                self.write_all(b"}")?;
            }
            Item::Reasoning(Reasoning::Opaque { model, bytes }) => {
                self.write_all(b"{\"reasoning\":{\"Opaque\":{\"model\":")?;
                self.json(model)?;
                self.write_all(b",\"bytes\":")?;
                let start = self.offset;
                self.write_all(bytes.bytes())?;
                self.spans.push(Span {
                    item: index,
                    field: Field::Opaque {
                        model: model.clone(),
                        prefix: bytes.prefix(),
                    },
                    quote_bytes: None,
                    kind: Kind::Raw,
                    rel_offset: start,
                    len: self.offset - start,
                });
                self.write_all(b"}}")?;
            }
            Item::Exchange(exchange) => {
                self.write_all(b"{\"exchange\":{\"call\":{\"id\":")?;
                self.text(index, Field::CallId, exchange.call.id.as_str())?;
                self.write_all(b",\"tool\":")?;
                let tool = NamedTool::from(&exchange.call.tool);
                if let Tool::Rejected(name) = &exchange.call.tool {
                    self.write_all(b"{\"Rejected\":")?;
                    self.kept(index, Field::RejectedTool, name)?;
                    self.write_all(b"}")?;
                } else {
                    self.json(&exchange.call.tool)?;
                }
                self.write_all(b",\"arguments\":")?;
                self.kept(
                    index,
                    Field::Arguments {
                        tool,
                        original_bytes: exchange.call.arguments.original_bytes(),
                    },
                    &exchange.call.arguments,
                )?;
                self.write_all(b"},\"result\":{\"outcome\":")?;
                self.json(&exchange.result.outcome)?;
                self.write_all(b",\"text\":")?;
                self.kept(
                    index,
                    Field::Result {
                        receipt: exchange.result.receipt.clone().map(Box::new),
                        outcome: exchange.result.outcome,
                        original_bytes: exchange.result.text.original_bytes(),
                    },
                    &exchange.result.text,
                )?;
                if let Some(receipt) = &exchange.result.receipt {
                    self.write_all(b",\"receipt\":")?;
                    self.json(receipt)?;
                }
                self.write_all(b"}}")?;
            }
            Item::Asset(number) => {
                self.write_all(b"{\"asset\":")?;
                self.json(number)?;
            }
            Item::Step => {
                self.spans.push(Span {
                    item: index,
                    field: Field::Step,
                    quote_bytes: None,
                    kind: Kind::Raw,
                    rel_offset: self.offset,
                    len: 0,
                });
                return self.json(item);
            }
        }
        self.write_all(b"}")?;
        Ok(())
    }
}

pub(super) struct Counted(pub u64);

impl Write for Counted {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len() as u64;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn encode_record(
    out: &mut impl Write,
    record: &TurnRecord,
    arrived: Vec<ArrivedAsset>,
) -> Result<Header, JournalError> {
    let next_record_id = NonZeroU64::new(
        record
            .id
            .0
            .get()
            .checked_add(1)
            .ok_or(JournalError::DAMAGED)?,
    )
    .ok_or(JournalError::DAMAGED)?;
    u32::try_from(record.original.len()).map_err(|_invalid| JournalError::DAMAGED)?;
    let mut body = BodyWriter {
        out: &mut *out,
        room: record.room_message.is_some(),
        offset: 0,
        spans: Vec::new(),
    };
    body.write_all(b"{\"b\":[")?;
    for (index, item) in record.original.iter().enumerate() {
        if index > 0 {
            body.write_all(b",")?;
        }
        body.item(
            u32::try_from(index).map_err(|_invalid| JournalError::DAMAGED)?,
            item,
        )?;
    }
    body.write_all(b"]}\n")?;
    let header = Header {
        id: record.id,
        next_record_id,
        turn: record.turn,
        at_ms: record.at_ms,
        grant: record.grant.clone(),
        room_message: record.room_message.clone(),
        next_notice: record.next_notice.clone(),
        retirements_told: record.retirements_told.clone(),
        model: record.model.clone(),
        summaries: record.summaries.clone(),
        plan: record.plan.clone(),
        assets: record.assets.clone(),
        next_asset_id: record.next_asset_id,
        body_len: body.offset,
        spans: body.spans,
        job_receipts: record.job_receipts.clone(),
        arrived,
        pin: None,
        choice: None,
    };
    serde_json::to_writer(&mut *out, &HeaderLine { h: &header }).map_err(corrupt)?;
    out.write_all(b"\n")?;
    Ok(header)
}

impl Journal {
    #[cfg(test)]
    pub(crate) fn append_record(
        &self,
        stem: &str,
        record: &TurnRecord,
        arrived: Vec<ArrivedAsset>,
    ) -> Result<(), JournalError> {
        let _lock = self.lock.lock();
        use std::os::unix::fs::DirBuilderExt as _;
        let path = self.path(stem);
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path.parent().ok_or(JournalError::DAMAGED)?)?;
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(self.path(stem))?;
        encode_record(&mut file, record, arrived).map(|_header| ())
    }

    pub(crate) fn record_snapshot(
        &self,
        stem: &str,
        strict: bool,
    ) -> Result<Option<Snapshot>, JournalError> {
        self.record_view(stem, strict, None)
    }

    pub(crate) fn record_lookup(
        &self,
        stem: &str,
        record: RecordId,
    ) -> Result<Option<Snapshot>, JournalError> {
        self.record_view(stem, false, Some(record))
    }

    fn record_view(
        &self,
        stem: &str,
        strict: bool,
        wanted: Option<RecordId>,
    ) -> Result<Option<Snapshot>, JournalError> {
        let file = match File::open(self.path(stem)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        scan(file, strict, wanted).map(Some)
    }

    #[cfg(test)]
    pub(crate) fn write_slot(&self, stem: &str, line: SlotLine) -> Result<bool, JournalError> {
        self.write_record_side(stem, line.record, None, None, &SummaryLine { s: line })
    }

    pub(crate) fn write_slot_for(
        &self,
        stem: &str,
        line: SlotLine,
        turn: TurnId,
    ) -> Result<bool, JournalError> {
        self.write_record_side(
            stem,
            line.record,
            Some(turn),
            None,
            &SummaryLine { s: line },
        )
    }

    pub(crate) fn write_pending_slot_for(
        &self,
        stem: &str,
        line: SlotLine,
        turn: TurnId,
    ) -> Result<bool, JournalError> {
        self.write_record_side(
            stem,
            line.record,
            Some(turn),
            Some((line.subject, line.part)),
            &SummaryLine { s: line },
        )
    }

    pub(crate) fn while_current<R>(
        &self,
        stem: &str,
        record: RecordId,
        turn: TurnId,
        then: impl FnOnce() -> R,
    ) -> Option<R> {
        let _lock = self.lock.lock();
        let replaced = match self.record_lookup(stem, record) {
            Ok(Some(snapshot)) => !snapshot
                .records
                .first()
                .is_some_and(|head| head.header.id == record && head.header.turn == turn),
            Ok(None) => true,
            Err(_unread) => false,
        };
        (!replaced).then(then)
    }

    #[cfg(test)]
    pub(crate) fn write_pin(&self, stem: &str, line: PinLine) -> Result<bool, JournalError> {
        self.write_record_side(stem, line.record, None, None, &PinEnvelope { p: line })
    }

    #[cfg(test)]
    pub(crate) fn write_choice(&self, stem: &str, line: ChoiceLine) -> Result<bool, JournalError> {
        self.write_record_side(stem, line.record, None, None, &ChoiceEnvelope { c: line })
    }

    pub(crate) fn write_pin_for(
        &self,
        stem: &str,
        line: PinLine,
        turn: TurnId,
    ) -> Result<bool, JournalError> {
        self.write_turn_side(stem, turn, |record| PinEnvelope {
            p: PinLine { record, ..line },
        })
    }

    pub(crate) fn write_choice_for(
        &self,
        stem: &str,
        line: ChoiceLine,
        turn: TurnId,
    ) -> Result<bool, JournalError> {
        self.write_turn_side(stem, turn, |record| ChoiceEnvelope {
            c: ChoiceLine { record, ..line },
        })
    }

    // A rewrite since the line was decided may have moved the record to another number.
    fn write_turn_side<L: Serialize>(
        &self,
        stem: &str,
        turn: TurnId,
        line: impl FnOnce(RecordId) -> L,
    ) -> Result<bool, JournalError> {
        let _lock = self.lock.lock();
        let Some(snapshot) = self.record_snapshot(stem, false)? else {
            return Ok(false);
        };
        let Some(head) = snapshot
            .records
            .iter()
            .find(|head| head.header.turn == turn)
        else {
            return Ok(false);
        };
        self.append_side(stem, &snapshot, &line(head.header.id))?;
        Ok(true)
    }

    fn append_side(
        &self,
        stem: &str,
        snapshot: &Snapshot,
        line: &impl Serialize,
    ) -> Result<(), JournalError> {
        let mut bytes = serde_json::to_vec(line).map_err(corrupt)?;
        bytes.push(b'\n');
        let path = self.path(stem);
        snapshot.tail.trim(&path)?;
        let mut file = OpenOptions::new().append(true).open(path)?;
        append_to(&mut file, |file| Ok(file.write_all(&bytes)?))
    }

    fn write_record_side(
        &self,
        stem: &str,
        record: RecordId,
        turn: Option<TurnId>,
        pending: Option<(Subject, NonZeroU8)>,
        line: &impl Serialize,
    ) -> Result<bool, JournalError> {
        let _lock = self.lock.lock();
        let Some(snapshot) = self.record_lookup(stem, record)? else {
            return Ok(false);
        };
        let Some(head) = snapshot.records.first().filter(|head| {
            head.header.id == record && turn.is_none_or(|turn| head.header.turn == turn)
        }) else {
            return Ok(false);
        };
        if pending.is_some_and(|(subject, part)| {
            !head
                .slots(subject)
                .and_then(|slots| slots.get(usize::from(part.get() - 1)).map(Slot::is_pending))
                .unwrap_or(false)
        }) {
            return Ok(false);
        }
        self.append_side(stem, &snapshot, line)?;
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) fn rewrite_records(
        &self,
        stem: &str,
        keep: impl FnMut(&Header) -> bool,
    ) -> Result<(), JournalError> {
        let _lock = self.lock.lock();
        rewrite_path(&self.path(stem), keep).map(|_rewritten| ())
    }
}

#[derive(Debug, Default)]
pub(crate) struct Adopted {
    pub copied: usize,
    pub skipped: usize,
}

fn order_room_rows(rows: &mut [(&Arc<File>, &Head)]) -> Result<u64, JournalError> {
    // Attachment side lines name record ids this renumbering moves.
    if rows
        .iter()
        .any(|(_, head)| head.arrived_raw.is_some() || !head.raw_asset_lines.is_empty())
    {
        return Err(JournalError::DAMAGED);
    }
    let next_asset_id = rows
        .iter()
        .map(|(_, head)| head.header.next_asset_id())
        .max()
        .unwrap_or(1);
    rows.sort_by_cached_key(|(_, head)| {
        head.header
            .room_message
            .as_ref()
            .map(|room| room.message_id.clone())
    });
    Ok(next_asset_id)
}

fn escaped_len(text: &str) -> Result<u64, JournalError> {
    let mut count = Counted(0);
    serde_json::to_writer(&mut count, text).map_err(corrupt)?;
    Ok(count.0 - 2)
}

fn omit_prior_files(
    body: &mut SliceReader<'_>,
    header: &mut Header,
    out: &mut impl Write,
) -> Result<(), JournalError> {
    let Some(prior) = header
        .room_message
        .as_mut()
        .and_then(|room| room.prior_files.take())
    else {
        return Ok(());
    };
    let mut posts = header.spans.iter_mut().filter_map(|span| match span.field {
        Field::User { original_bytes } | Field::Steer { original_bytes } => {
            Some((span, original_bytes))
        }
        Field::Instruction { .. }
        | Field::Assistant { .. }
        | Field::Plain { .. }
        | Field::Opaque { .. }
        | Field::CallId
        | Field::RejectedTool
        | Field::Step
        | Field::Arguments { .. }
        | Field::Result { .. } => None,
    });
    let (span, original) = posts.nth(prior.post).ok_or(JournalError::DAMAGED)?;
    let end = usize::try_from(original)
        .map_err(|_invalid| JournalError::DAMAGED)?
        .checked_sub(prior.trailing)
        .filter(|end| *end <= BUFFER)
        .ok_or(JournalError::DAMAGED)?;
    let start = end.checked_sub(prior.bytes).ok_or(JournalError::DAMAGED)?;
    let text = escaped_text(body.file, body.offset + span.rel_offset, span.len, end)?;
    if start >= text.len() {
        return Ok(());
    }
    let (prefix, files) = text.split_at_checked(start).ok_or(JournalError::DAMAGED)?;
    let keep = span.rel_offset + escaped_len(prefix)?;
    let skip = escaped_len(files)?;
    if io::copy(&mut body.take(keep), out)? != keep {
        return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
    }
    body.left = body.left.checked_sub(skip).ok_or(JournalError::DAMAGED)?;
    body.offset += skip;
    header.body_len -= skip;
    span.len = span.len.checked_sub(skip).ok_or(JournalError::DAMAGED)?;
    for later in header
        .spans
        .iter_mut()
        .filter(|span| span.rel_offset > keep)
    {
        later.rel_offset = later
            .rel_offset
            .checked_sub(skip)
            .ok_or(JournalError::DAMAGED)?;
    }
    header.summaries.fill(Slot::Queued);
    Ok(())
}

impl Journal {
    pub(crate) fn adopt(
        &self,
        from: &str,
        into: &str,
        mut take: impl FnMut(&Header) -> bool,
        requeue: &mut dyn FnMut(Replacement),
    ) -> Result<Adopted, JournalError> {
        let mut retired = Vec::new();
        let _lock = self.lock.lock();
        let mut assets = super::AssetSync::new(self);
        let mut adopted = Adopted::default();
        let mut spools = Vec::new();
        let mut requeued = Vec::new();
        let mut moved = std::collections::HashSet::new();
        let Some(source) = self.record_snapshot(from, false)? else {
            return Ok(adopted);
        };
        let path = self.path(into);
        let held = match self.record_snapshot(into, false) {
            Err(JournalError::Corrupt(reason)) => {
                assets.changed.insert(into.to_owned());
                super::reset_file(&path, reason);
                None
            }
            held => held?,
        };
        let held_rows = held.iter().flat_map(|snapshot| {
            snapshot
                .records
                .iter()
                .map(move |head| (&snapshot.file, head))
        });
        let known = held_rows
            .clone()
            .filter_map(|(_, head)| head.header.room_message.as_ref())
            .map(|room| room.message_id.as_str())
            .collect::<std::collections::HashSet<_>>();
        let mut rows = held_rows.collect::<Vec<_>>();
        for head in &source.records {
            if head
                .header
                .room_message
                .as_ref()
                .is_some_and(|room| !known.contains(room.message_id.as_str()))
                && take(&head.header)
            {
                rows.push((&source.file, head));
                adopted.copied += 1;
            } else {
                adopted.skipped += 1;
            }
        }
        if adopted.copied == 0 {
            return Ok(adopted);
        }
        let next_asset_id = order_room_rows(&mut rows)?;
        assets.changed.insert(into.to_owned());
        let destination = held.as_ref().and_then(|snapshot| snapshot.records.last());
        let first = held
            .as_ref()
            .and_then(|snapshot| snapshot.records.first())
            .map_or(NonZeroU64::MIN, |head| head.header.id.0);
        let temporary = path.with_extension("tmp");
        let result = (|| -> Result<(), JournalError> {
            if let Some(parent) = path.parent() {
                use std::os::unix::fs::DirBuilderExt as _;
                std::fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(parent)?;
            }
            let mut out = io::BufWriter::with_capacity(
                BUFFER,
                OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .mode(0o600)
                    .open(&temporary)?,
            );
            for (index, (file, head)) in rows.iter().enumerate() {
                let id = first
                    .checked_add(index as u64)
                    .ok_or(JournalError::DAMAGED)?;
                let mut header = head.header.clone();
                header.id = RecordId(id);
                header.next_record_id = id.checked_add(1).ok_or(JournalError::DAMAGED)?;
                let carried = std::ptr::eq(*file, &source.file);
                // A copied turn can mention old numbers, but its inventory belongs to another room.
                if carried {
                    header.assets.clear();
                    spools.extend(header.spools());
                }
                if index + 1 == rows.len() {
                    header.next_asset_id = next_asset_id;
                    if let Some(latest) = destination {
                        header.assets.clone_from(&latest.header.assets);
                    }
                }
                let renumbered = carried || header.id != head.header.id;
                if renumbered {
                    header.summaries.iter_mut().for_each(Slot::requeue);
                }
                if !carried && renumbered {
                    moved.insert(head.header.id);
                }
                let mut body = SliceReader {
                    file,
                    offset: head.body_at,
                    left: header.body_len,
                };
                if carried {
                    omit_prior_files(&mut body, &mut header, &mut out)?;
                }
                let remaining = body.left;
                if io::copy(&mut body, &mut out)? != remaining {
                    return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
                }
                serde_json::to_writer(&mut out, &HeaderLine { h: &header }).map_err(corrupt)?;
                out.write_all(b"\n")?;
                if let Some(part) = header
                    .summaries
                    .iter()
                    .position(Slot::is_pending)
                    .filter(|_| renumbered)
                {
                    requeued.push(crate::memory::engine::SlotTask {
                        stem: into.to_owned(),
                        record: header.id,
                        turn: header.turn,
                        part: NonZeroU8::new(u8::try_from(part + 1).unwrap_or(u8::MAX))
                            .unwrap_or(NonZeroU8::MIN),
                        subject: Subject::Record,
                        access: None,
                    });
                }
            }
            out.into_inner()
                .map_err(io::IntoInnerError::into_error)?
                .sync_all()?;
            std::fs::rename(&temporary, &path)?;
            Ok(())
        })();
        if result.is_err() {
            let _removed = std::fs::remove_file(&temporary);
        }
        result?;
        self.retain_spools(spools.into_iter());
        requeue(Replacement {
            stem: into.to_owned(),
            invalidated: moved,
            tasks: requeued,
        });
        if let Some((agent, _)) = into.split_once('/') {
            self.enforce_agent_cap(agent, requeue, &mut assets, &mut retired)?;
        }
        Ok(adopted)
    }
}

#[derive(Debug, Default)]
pub(super) struct Rewritten {
    pub spools: Vec<(String, u64)>,
    pub evicted: Vec<RecordId>,
    pub moved: Vec<RecordId>,
    pub requeued: Vec<(RecordId, TurnId, NonZeroU8)>,
    pub survivors: usize,
}

impl Rewritten {
    pub(super) fn replacement(&self, stem: &str) -> Replacement {
        Replacement {
            stem: stem.to_owned(),
            invalidated: self.evicted.iter().chain(&self.moved).copied().collect(),
            tasks: self
                .requeued
                .iter()
                .map(|&(record, turn, part)| crate::memory::engine::SlotTask {
                    stem: stem.to_owned(),
                    record,
                    turn,
                    part,
                    subject: Subject::Record,
                    access: None,
                })
                .collect(),
        }
    }
}

// A record dropped from the middle moves every older survivor up one id, so ids stay contiguous
// and the next record's id is unchanged.
pub(super) fn rewrite_path(
    path: &std::path::Path,
    mut keep: impl FnMut(&Header) -> bool,
) -> Result<Rewritten, JournalError> {
    {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Rewritten::default());
            }
            Err(error) => return Err(error.into()),
        };
        let snapshot = scan(file, true, None)?;
        let kept = snapshot
            .records
            .iter()
            .map(|head| keep(&head.header))
            .collect::<Vec<_>>();
        let mut rewritten = Rewritten {
            spools: snapshot
                .records
                .iter()
                .zip(&kept)
                .filter(|(_, kept)| !**kept)
                .flat_map(|(head, _)| head.header.spools())
                .collect(),
            evicted: snapshot
                .records
                .iter()
                .zip(&kept)
                .filter(|(_, kept)| !**kept)
                .map(|(head, _)| head.header.id)
                .collect(),
            moved: Vec::new(),
            requeued: Vec::new(),
            survivors: kept.iter().filter(|kept| **kept).count(),
        };
        let last = snapshot
            .records
            .last()
            .map_or(NonZeroU64::MIN, |head| head.header.id.0);
        let mut newer = rewritten.survivors as u64;
        let path = path.to_path_buf();
        let temporary = path.with_extension("tmp");
        match std::fs::remove_file(&temporary) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let result = (|| {
            let mut out = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(&temporary)?;
            for (mut head, kept) in snapshot.records.into_iter().zip(kept) {
                if !kept {
                    continue;
                }
                newer -= 1;
                let id = NonZeroU64::new(last.get() - newer).ok_or(JournalError::DAMAGED)?;
                if id != head.header.id.0 {
                    rewritten.moved.push(head.header.id);
                    renumber(&mut head, RecordId(id), &mut rewritten.requeued)?;
                }
                let mut body = SliceReader {
                    file: &snapshot.file,
                    offset: head.body_at,
                    left: head.header.body_len,
                };
                if io::copy(&mut body, &mut out)? != head.header.body_len {
                    return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
                }
                head.header.arrived.clear();
                let mut header = serde_json::to_vec(&head.header).map_err(corrupt)?;
                header.pop();
                if let Some(arrived) = head.arrived_raw {
                    header.extend_from_slice(b",\"arrived\":");
                    header.extend_from_slice(arrived.get().as_bytes());
                }
                header.push(b'}');
                out.write_all(b"{\"h\":")?;
                out.write_all(&header)?;
                out.write_all(b"}\n")?;
                for line in head.raw_asset_lines {
                    out.write_all(&line)?;
                }
            }
            out.sync_all()?;
            std::fs::rename(&temporary, &path)?;
            Ok(())
        })();
        if result.is_err() {
            let _removed = std::fs::remove_file(temporary);
        }
        result.map(|()| rewritten)
    }
}

// A summary in flight under the old id is refused at write-back, so its slot is queued afresh:
// record slots by a returned task, asset slots by the next turn's asset sweep.
fn renumber(
    head: &mut Head,
    id: RecordId,
    requeued: &mut Vec<(RecordId, TurnId, NonZeroU8)>,
) -> Result<(), JournalError> {
    head.header.id = id;
    head.header.next_record_id = id.0.checked_add(1).ok_or(JournalError::DAMAGED)?;
    head.header.summaries.iter_mut().for_each(Slot::requeue);
    if let Some(part) = head.header.summaries.iter().position(Slot::is_pending) {
        requeued.push((
            id,
            head.header.turn,
            NonZeroU8::new(u8::try_from(part + 1).map_err(|_invalid| JournalError::DAMAGED)?)
                .ok_or(JournalError::DAMAGED)?,
        ));
    }
    head.raw_asset_lines = head
        .asset_lines
        .iter()
        .map(|line| {
            let mut bytes = match line {
                AssetSideLine::Slot(line) => {
                    let mut line = SlotLine {
                        record: id,
                        ..line.clone()
                    };
                    line.slot.requeue();
                    serde_json::to_vec(&SummaryLine { s: line })
                }
                AssetSideLine::Pin(line) => serde_json::to_vec(&PinEnvelope {
                    p: PinLine {
                        record: id,
                        ..line.clone()
                    },
                }),
            }
            .map_err(corrupt)?;
            bytes.push(b'\n');
            Ok(bytes)
        })
        .collect::<Result<_, JournalError>>()?;
    Ok(())
}

fn validate_header(header: &Header, body_len: u64) -> Result<(), JournalError> {
    let valid_plan = match &header.plan {
        Some(plan) => {
            !plan.parts.is_empty()
                && plan.parts.len() <= usize::from(u8::MAX)
                && plan.parts.len() == header.summaries.len()
        }
        None => header.summaries.is_empty(),
    };
    if !valid_plan
        || header.body_len != body_len
        || body_len < 8
        || header.spans.iter().any(|span| {
            span.rel_offset
                .checked_add(span.len)
                .is_none_or(|end| end > body_len)
        })
        || header.id.0.get().checked_add(1) != Some(header.next_record_id.get())
        || header
            .arrived
            .iter()
            .any(|asset| asset.summaries.len() > usize::from(u8::MAX))
    {
        return Err(JournalError::DAMAGED);
    }
    Ok(())
}

impl Journal {
    #[cfg(test)]
    pub(crate) fn record_window(
        &self,
        stem: &str,
        limit: NonZeroUsize,
    ) -> Result<Option<Snapshot>, JournalError> {
        let file = match File::open(self.path(stem)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        walk::window(file, limit).map(Some)
    }
}

fn scan(file: File, strict: bool, wanted: Option<RecordId>) -> Result<Snapshot, JournalError> {
    let end = file.metadata()?.len();
    let file = Arc::new(file);
    let mut reader = BufReader::with_capacity(BUFFER, file.as_ref());
    let mut offset = 0_u64;
    let mut body = None;
    let mut first_id: Option<RecordId> = None;
    let mut next_id: Option<NonZeroU64> = None;
    let mut records: Vec<Head> = Vec::new();
    let mut line = Vec::new();
    while offset < end {
        let at = offset;
        line.clear();
        let mut tag = None;
        loop {
            let buffer = reader.fill_buf()?;
            if buffer.is_empty() {
                break;
            }
            let available = buffer
                .len()
                .min(usize::try_from(end - offset).unwrap_or(usize::MAX));
            let buffer = &buffer[..available];
            let count = buffer
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(buffer.len(), |n| n + 1);
            if line.len() < 5 {
                line.extend_from_slice(&buffer[..count.min(5 - line.len())]);
                if line.len() == 5 {
                    tag = Some(LineTag::parse(&line)?);
                }
            }
            if tag != Some(LineTag::Body) {
                let already = usize::try_from(offset - at).unwrap_or(usize::MAX);
                let skip = line.len().saturating_sub(already).min(count);
                line.extend_from_slice(&buffer[skip..count]);
            }
            let newline = buffer[count - 1] == b'\n';
            reader.consume(count);
            offset += count as u64;
            if newline || offset == end {
                break;
            }
        }
        let mut last = [0];
        if offset == at {
            return Err(JournalError::DAMAGED);
        }
        file.read_exact_at(&mut last, offset - 1)?;
        if last[0] != b'\n' {
            if strict {
                return Err(JournalError::DAMAGED);
            }
            offset = at;
            break;
        }
        if tag == Some(LineTag::Body) {
            if body.replace((at, offset - at)).is_some() {
                return Err(JournalError::DAMAGED);
            }
            continue;
        }
        if tag == Some(LineTag::Header) {
            let header = decode_line::<HeaderLine>(&line)?.h;
            let (body_at, body_len) = body.take().ok_or(JournalError::DAMAGED)?;
            validate_header(&header, body_len)?;
            if next_id.is_some_and(|next| next != header.id.0) {
                return Err(JournalError::DAMAGED);
            }
            first_id.get_or_insert(header.id);
            next_id = Some(header.next_record_id);
            if wanted.is_some_and(|wanted| wanted != header.id) {
                continue;
            }
            let arrived_raw = decode_line::<RawHeaderLine>(&line)?.h.arrived;
            records.push(Head {
                header,
                body_at,
                asset_lines: Vec::new(),
                raw_asset_lines: Vec::new(),
                arrived_raw,
            });
        } else {
            if body.is_some() {
                return Err(JournalError::DAMAGED);
            }
            let side = Side::decode(&line)?;
            let record = side.record();
            if first_id.is_none_or(|first| record < first)
                || next_id.is_none_or(|next| record.0 >= next)
            {
                return Err(JournalError::DAMAGED);
            }
            if wanted.is_some_and(|wanted| wanted != record) {
                continue;
            }
            let first = records.first().ok_or(JournalError::DAMAGED)?.header.id;
            let index = record
                .0
                .get()
                .checked_sub(first.0.get())
                .and_then(|index| usize::try_from(index).ok())
                .ok_or(JournalError::DAMAGED)?;
            let head = records.get_mut(index).ok_or(JournalError::DAMAGED)?;
            side.apply(head, &line)?;
        }
    }
    if strict && body.is_some() {
        return Err(JournalError::DAMAGED);
    }
    Ok(Snapshot {
        file,
        records,
        tail: Tail::new(body.map_or(offset, |(at, _)| at), end),
    })
}

pub(crate) fn scan_path(path: &std::path::Path) -> Result<Snapshot, JournalError> {
    scan(File::open(path)?, false, None)
}

#[derive(Clone, Debug)]
pub(crate) enum Audience {
    Grant(GrantDigest),
    Relaxed,
    SlackRoom(GrantDigest),
}

impl Audience {
    pub(crate) fn matches(&self, header: &Header) -> bool {
        match self {
            Self::Grant(grant) => header.room_message.is_none() && header.grant == *grant,
            Self::Relaxed => header.room_message.is_none(),
            Self::SlackRoom(_) => header.room_message.is_some(),
        }
    }

    pub(super) fn filter_reasoning(&self, header: &mut Header) {
        if let Self::SlackRoom(grant) = self
            && header.grant != *grant
        {
            for span in &mut header.spans {
                if let Field::Opaque { .. } = span.field {
                    span.field = Field::Step;
                    span.len = 0;
                }
            }
        }
    }

    pub(crate) fn admits(&self, header: &Header, horizon_ms: u64) -> bool {
        self.matches(header) && header.at_ms >= horizon_ms
    }
}

pub(crate) enum Quotes {
    None,
    Whole,
    Split { start: u64, end: u64 },
}

pub(crate) struct RecordText {
    pub total: u64,
    pub selected: Vec<u8>,
    pub quotes: Quotes,
    range: Option<(u64, u64)>,
}

pub(super) trait TextSink {
    fn push(&mut self, bytes: &[u8]);
    fn quote(&mut self, _bytes: u64) {}
}

impl TextSink for RecordText {
    fn quote(&mut self, bytes: u64) {
        if let Some((start, end)) = self.range {
            let from = self.total;
            let to = from.saturating_add(bytes);
            if start < to && end > from {
                self.quotes = if start > from || end < to {
                    self.range = None;
                    Quotes::Split {
                        start: from,
                        end: to,
                    }
                } else {
                    Quotes::Whole
                };
            }
        }
    }

    fn push(&mut self, bytes: &[u8]) {
        let from = self.total;
        self.total += bytes.len() as u64;
        let Some((start, end)) = self.range else {
            return;
        };
        let lo = start.max(from);
        let hi = end.min(self.total);
        if lo < hi {
            let lo = usize::try_from(lo - from).unwrap_or(usize::MAX);
            let hi = usize::try_from(hi - from).unwrap_or(usize::MAX);
            self.selected.extend_from_slice(&bytes[lo..hi]);
        }
    }
}

pub(crate) fn record_text(
    file: &File,
    head: &Head,
    range: Option<(u64, u64)>,
) -> Result<RecordText, JournalError> {
    let mut window = RecordText {
        total: 0,
        quotes: Quotes::None,
        range,
        selected: Vec::new(),
    };
    visit_text(file, head, &mut window)?;
    Ok(window)
}

pub(super) fn visit_text(
    file: &File,
    head: &Head,
    sink: &mut impl TextSink,
) -> Result<(), JournalError> {
    let mut buffer = vec![0; BUFFER];
    let mut first = true;
    let mut tool: Option<String> = None;
    for span in &head.header.spans {
        let offset = head
            .body_at
            .checked_add(span.rel_offset)
            .ok_or(JournalError::DAMAGED)?;
        match &span.field {
            Field::Instruction { .. } | Field::Opaque { .. } | Field::CallId | Field::Step => {
                continue;
            }
            Field::RejectedTool => {
                let mut name = Vec::new();
                decode_escaped(file, offset, span.len, &mut buffer, &mut |bytes| {
                    name.extend_from_slice(bytes);
                })?;
                tool = Some(String::from_utf8_lossy(&name).into_owned());
                continue;
            }
            Field::User { .. }
            | Field::Steer { .. }
            | Field::Assistant { .. }
            | Field::Plain { .. } => {
                if !first {
                    sink.push(b"\n");
                }
            }
            Field::Arguments { tool: named, .. } => {
                if !first {
                    sink.push(b"\n");
                }
                let name = match named {
                    NamedTool::Rejected => tool.take().unwrap_or_default(),
                    named @ (NamedTool::Bash
                    | NamedTool::ReadSkill
                    | NamedTool::FetchChatAsset
                    | NamedTool::ReadMemoryRecord
                    | NamedTool::SetMemoryPin
                    | NamedTool::ClearMemoryPin
                    | NamedTool::FindMemoryRecords
                    | NamedTool::ForgetMemoryRecords
                    | NamedTool::InspectAgentConfig
                    | NamedTool::SuggestImprovement
                    | NamedTool::Wake) => named.name().to_owned(),
                };
                let outcome = head
                    .header
                    .spans
                    .iter()
                    .find_map(|other| match other.field {
                        Field::Result { outcome, .. } if other.item == span.item => Some(outcome),
                        Field::Instruction { .. }
                        | Field::User { .. }
                        | Field::Steer { .. }
                        | Field::Assistant { .. }
                        | Field::Plain { .. }
                        | Field::Opaque { .. }
                        | Field::CallId
                        | Field::RejectedTool
                        | Field::Step
                        | Field::Arguments { .. }
                        | Field::Result { .. } => None,
                    });
                let outcome = match outcome {
                    Some(Outcome::Exit(code)) => format!("exit {code}"),
                    Some(Outcome::Refused) => "refused".to_owned(),
                    Some(Outcome::Failed) | None => "failed".to_owned(),
                };
                sink.push(format!("[tool: {name}, outcome: {outcome}]\n[request] ").as_bytes());
            }
            Field::Result { .. } => sink.push(b"\n[result] "),
        }
        first = false;
        if let Some(bytes) = span.quote_bytes {
            sink.quote(bytes);
        }
        decode_escaped(file, offset, span.len, &mut buffer, &mut |bytes| {
            sink.push(bytes)
        })?;
        if let Field::Result {
            receipt: Some(receipt),
            ..
        } = &span.field
        {
            sink.push(format!("\n{receipt}").as_bytes());
        }
    }
    Ok(())
}

pub(crate) fn decode_escaped(
    file: &File,
    offset: u64,
    len: u64,
    buffer: &mut [u8],
    sink: &mut dyn FnMut(&[u8]),
) -> Result<(), JournalError> {
    let mut at = 0_u64;
    let mut unescaper = Unescaper::default();
    while at < len {
        let count = usize::try_from((len - at).min(buffer.len() as u64)).unwrap_or(buffer.len());
        let chunk = &mut buffer[..count];
        file.read_exact_at(chunk, offset + at)?;
        at += count as u64;
        unescaper.feed(chunk, sink)?;
    }
    unescaper.finish()
}

#[derive(Default)]
struct Unescaper {
    pending: Vec<u8>,
    high: Option<u16>,
}

impl Unescaper {
    fn feed(&mut self, chunk: &[u8], sink: &mut dyn FnMut(&[u8])) -> Result<(), JournalError> {
        let Self { pending, high } = self;
        let mut run = 0;
        let mut index = 0;
        while index < chunk.len() {
            if pending.is_empty() && chunk[index] != b'\\' {
                index += 1;
                continue;
            }
            if pending.is_empty() {
                sink(&chunk[run..index]);
            }
            pending.push(chunk[index]);
            index += 1;
            run = index;
            let complete = match pending.get(1) {
                None => false,
                Some(b'u') => pending.len() == 6,
                Some(_) => true,
            };
            if !complete {
                continue;
            }
            let decoded: Option<char> = match pending[1] {
                b'"' => Some('"'),
                b'\\' => Some('\\'),
                b'/' => Some('/'),
                b'b' => Some('\u{8}'),
                b'f' => Some('\u{c}'),
                b'n' => Some('\n'),
                b'r' => Some('\r'),
                b't' => Some('\t'),
                b'u' => {
                    let code = std::str::from_utf8(&pending[2..6])
                        .ok()
                        .and_then(|hex| u16::from_str_radix(hex, 16).ok())
                        .ok_or(JournalError::DAMAGED)?;
                    match (high.take(), code) {
                        (None, 0xd800..=0xdbff) => {
                            *high = Some(code);
                            None
                        }
                        (Some(high), 0xdc00..=0xdfff) => char::from_u32(
                            0x10000
                                + ((u32::from(high) - 0xd800) << 10)
                                + (u32::from(code) - 0xdc00),
                        ),
                        (None, code) => char::from_u32(u32::from(code)),
                        (Some(_), _) => return Err(JournalError::DAMAGED),
                    }
                    .map_or_else(
                        || {
                            if high.is_some() {
                                Ok(None)
                            } else {
                                Err(JournalError::DAMAGED)
                            }
                        },
                        |character| Ok(Some(character)),
                    )?
                }
                _ => return Err(JournalError::DAMAGED),
            };
            pending.clear();
            if let Some(character) = decoded {
                let mut utf8 = [0; 4];
                sink(character.encode_utf8(&mut utf8).as_bytes());
            }
        }
        if pending.is_empty() {
            sink(&chunk[run..]);
        }
        Ok(())
    }

    fn finish(self) -> Result<(), JournalError> {
        if !self.pending.is_empty() || self.high.is_some() {
            return Err(JournalError::DAMAGED);
        }
        Ok(())
    }
}

pub(crate) struct Unescaped<'a> {
    file: &'a File,
    offset: u64,
    len: u64,
    raw: Vec<u8>,
    out: Vec<u8>,
    served: usize,
    state: Option<Unescaper>,
}

impl<'a> Unescaped<'a> {
    pub(crate) fn new(file: &'a File, offset: u64, len: u64, chunk: usize) -> Self {
        Self {
            file,
            offset,
            len,
            raw: vec![0; chunk],
            out: Vec::with_capacity(chunk),
            served: 0,
            state: Some(Unescaper::default()),
        }
    }
}

impl BufRead for Unescaped<'_> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        let invalid = |_corrupt: JournalError| io::Error::from(io::ErrorKind::InvalidData);
        while self.served == self.out.len() {
            let Some(state) = self.state.as_mut() else {
                return Ok(&[]);
            };
            if self.len == 0 {
                self.state
                    .take()
                    .map_or(Ok(()), Unescaper::finish)
                    .map_err(invalid)?;
                return Ok(&[]);
            }
            let count =
                usize::try_from(self.len.min(self.raw.len() as u64)).unwrap_or(self.raw.len());
            self.file
                .read_exact_at(&mut self.raw[..count], self.offset)?;
            self.offset += count as u64;
            self.len -= count as u64;
            self.out.clear();
            self.served = 0;
            let out = &mut self.out;
            state
                .feed(&self.raw[..count], &mut |bytes| {
                    out.extend_from_slice(bytes)
                })
                .map_err(invalid)?;
        }
        Ok(&self.out[self.served..])
    }

    fn consume(&mut self, amount: usize) {
        self.served = (self.served + amount).min(self.out.len());
    }
}

impl Read for Unescaped<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let available = self.fill_buf()?;
        let count = buf.len().min(available.len());
        buf[..count].copy_from_slice(&available[..count]);
        self.consume(count);
        Ok(count)
    }
}

pub(crate) fn escaped_text(
    file: &File,
    offset: u64,
    len: u64,
    cap: usize,
) -> Result<String, JournalError> {
    let mut reader = BufReader::with_capacity(
        BUFFER,
        SliceReader {
            file,
            offset,
            left: len,
        },
    );
    let mut left = len;
    let mut text = String::with_capacity(cap.min(usize::try_from(len).unwrap_or(usize::MAX)));
    while left > 0 && text.len() < cap {
        let mut atom = [0_u8; 14];
        atom[0] = b'"';
        read_atom_byte(&mut reader, &mut left, &mut atom[1])?;
        let n = match atom[1] {
            b'\\' => {
                read_atom_byte(&mut reader, &mut left, &mut atom[2])?;
                if atom[2] == b'u' {
                    for byte in &mut atom[3..7] {
                        read_atom_byte(&mut reader, &mut left, byte)?;
                    }
                    let code = u16::from_str_radix(
                        std::str::from_utf8(&atom[3..7])
                            .map_err(|_invalid| JournalError::DAMAGED)?,
                        16,
                    )
                    .map_err(|_invalid| JournalError::DAMAGED)?;
                    if (0xd800..=0xdbff).contains(&code) {
                        for byte in &mut atom[7..13] {
                            read_atom_byte(&mut reader, &mut left, byte)?;
                        }
                        13
                    } else {
                        7
                    }
                } else {
                    3
                }
            }
            0..=0x7f => 2,
            0xc2..=0xdf => {
                read_atom_byte(&mut reader, &mut left, &mut atom[2])?;
                3
            }
            0xe0..=0xef => {
                for byte in &mut atom[2..4] {
                    read_atom_byte(&mut reader, &mut left, byte)?;
                }
                4
            }
            0xf0..=0xf4 => {
                for byte in &mut atom[2..5] {
                    read_atom_byte(&mut reader, &mut left, byte)?;
                }
                5
            }
            0x80..=0xc1 | 0xf5..=0xff => return Err(JournalError::DAMAGED),
        };
        atom[n] = b'"';
        let value: String = serde_json::from_slice(&atom[..=n]).map_err(corrupt)?;
        if text.len() + value.len() > cap {
            break;
        }
        text.push_str(&value);
    }
    Ok(text)
}

fn read_atom_byte(
    reader: &mut impl Read,
    left: &mut u64,
    out: &mut u8,
) -> Result<(), JournalError> {
    if *left == 0 {
        return Err(JournalError::DAMAGED);
    }
    reader.read_exact(std::slice::from_mut(out))?;
    *left -= 1;
    Ok(())
}

struct SliceReader<'a> {
    file: &'a File,
    offset: u64,
    left: u64,
}
impl Read for SliceReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let len = out
            .len()
            .min(usize::try_from(self.left).unwrap_or(usize::MAX));
        let n = self.file.read_at(&mut out[..len], self.offset)?;
        self.offset += n as u64;
        self.left -= n as u64;
        Ok(n)
    }
}

#[cfg(test)]
mod boot_io;
#[cfg(test)]
pub(crate) mod tests;

#[derive(Default)]
pub(crate) struct Boot {
    pub reset: u32,
    pub requeued: u32,
    pub overflowed: u32,
    pub tasks: Vec<crate::memory::engine::SlotTask>,
}

impl Journal {
    #[cfg(test)]
    pub(crate) fn open_records(
        dir: &std::path::Path,
        max_age: std::time::Duration,
        retention: std::time::Duration,
        queue: NonZeroUsize,
    ) -> Result<(Self, Boot), JournalError> {
        let journal = Self::create(dir, max_age, retention)?;
        let boot = journal.load_summary_tasks(queue)?;
        Ok((journal, boot))
    }

    #[cfg(test)]
    pub(crate) fn load_summary_tasks(&self, queue: NonZeroUsize) -> Result<Boot, JournalError> {
        let mut boot = Boot::default();
        self.load_files(queue, &mut boot)?;
        Ok(boot)
    }

    pub(super) fn load_files(
        &self,
        queue: NonZeroUsize,
        boot: &mut Boot,
    ) -> Result<(), JournalError> {
        use std::fs;
        let _lock = self.lock.lock();
        let mut agents = fs::read_dir(&self.dir)?.collect::<Result<Vec<_>, _>>()?;
        agents.sort_by_key(std::fs::DirEntry::file_name);
        for agent in agents {
            if !agent.file_type()?.is_dir() {
                continue;
            }
            let name = agent.file_name();
            let Some(name) = name
                .to_str()
                .filter(|name| name.parse::<dekopon_core::AgentId>().is_ok())
            else {
                continue;
            };
            let mut files = fs::read_dir(agent.path())?.collect::<Result<Vec<_>, _>>()?;
            files.sort_by_key(std::fs::DirEntry::file_name);
            for file in files {
                if !file.file_type()?.is_file() {
                    continue;
                }
                let path = file.path();
                if path.extension().and_then(|extension| extension.to_str()) != Some("jsonl") {
                    continue;
                }
                let Some(hash) = path.file_stem().and_then(|stem| stem.to_str()) else {
                    continue;
                };
                let stem = format!("{name}/{hash}");
                if !valid_stem(&stem) {
                    continue;
                }
                match self.record_snapshot(&stem, false) {
                    Ok(Some(snapshot)) => boot_file(&path, &stem, &snapshot, queue, boot)?,
                    Ok(None) => {}
                    Err(JournalError::Corrupt(reason)) => {
                        super::try_reset_file(&path, reason, None)?;
                        boot.reset = boot.reset.saturating_add(1);
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }
}

fn boot_file(
    path: &std::path::Path,
    stem: &str,
    snapshot: &Snapshot,
    queue: NonZeroUsize,
    boot: &mut Boot,
) -> Result<(), JournalError> {
    snapshot.tail.trim(path)?;
    let mut append = OpenOptions::new().append(true).open(path)?;
    append_to(&mut append, |file| {
        snapshot
            .records
            .iter()
            .try_for_each(|head| boot_record(file, stem, head, queue, boot))
    })
}

pub(super) fn append_to<T>(
    file: &mut File,
    write: impl FnOnce(&mut File) -> Result<T, JournalError>,
) -> Result<T, JournalError> {
    let length = file.metadata()?.len();
    let result = write(file);
    if result.is_err()
        && let Err(error) = file.set_len(length)
    {
        dekopon_core::warn_event!(
            event: "gateway_journal_truncate_failed",
            class: error.kind(),
            error: &error
        );
    }
    result
}

fn boot_record(
    append: &mut File,
    stem: &str,
    head: &Head,
    queue: NonZeroUsize,
    boot: &mut Boot,
) -> Result<(), JournalError> {
    let mut lowest = None;
    let at_ms = super::millis(std::time::SystemTime::now());
    for (index, slot) in head.header.summaries.iter().enumerate() {
        let part =
            NonZeroU8::new(u8::try_from(index + 1).map_err(|_invalid| JournalError::DAMAGED)?)
                .ok_or(JournalError::DAMAGED)?;
        match slot {
            Slot::Running => {
                append_boot_slot(
                    append,
                    SlotLine {
                        at_ms,
                        record: head.header.id,
                        part,
                        slot: Slot::Queued,
                        subject: Subject::Record,
                    },
                )?;
                boot.requeued = boot.requeued.saturating_add(1);
                lowest.get_or_insert(part);
            }
            Slot::Queued => {
                lowest.get_or_insert(part);
            }
            Slot::Generated(_) | Slot::Error(_) => {}
        }
    }
    for asset in &head.header.arrived {
        let state = asset.join(&head.asset_lines);
        for (index, slot) in state.summaries.iter().enumerate() {
            match slot {
                Slot::Running => {
                    let part = NonZeroU8::new(
                        u8::try_from(index + 1).map_err(|_invalid| JournalError::DAMAGED)?,
                    )
                    .ok_or(JournalError::DAMAGED)?;
                    append_boot_slot(
                        append,
                        SlotLine {
                            at_ms,
                            record: head.header.id,
                            subject: Subject::Asset(asset.number),
                            part,
                            slot: Slot::Queued,
                        },
                    )?;
                    boot.requeued = boot.requeued.saturating_add(1);
                }
                Slot::Queued | Slot::Generated(_) | Slot::Error(_) => {}
            }
        }
    }
    if let Some(part) = lowest {
        if boot.tasks.len() < queue.get() {
            boot.tasks.push(crate::memory::engine::SlotTask {
                stem: stem.to_owned(),
                record: head.header.id,
                turn: head.header.turn,
                part,
                subject: Subject::Record,
                access: None,
            });
        } else {
            for index in usize::from(part.get() - 1)..head.header.summaries.len() {
                if !head.header.summaries[index].is_pending() {
                    continue;
                }
                let part = NonZeroU8::new(
                    u8::try_from(index + 1).map_err(|_invalid| JournalError::DAMAGED)?,
                )
                .ok_or(JournalError::DAMAGED)?;
                append_boot_slot(
                    append,
                    SlotLine {
                        at_ms,
                        record: head.header.id,
                        part,
                        slot: Slot::Error(SummaryError {
                            kind: SummaryFailure::Overflow,
                            detail: "summary queue is full".to_owned(),
                        }),
                        subject: Subject::Record,
                    },
                )?;
                boot.overflowed = boot.overflowed.saturating_add(1);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static FAIL_BOOT_APPEND: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn fail_next_boot_append() {
    FAIL_BOOT_APPEND.with(|cell| cell.set(true));
}

fn append_boot_slot(file: &mut File, line: SlotLine) -> Result<(), JournalError> {
    let mut bytes = serde_json::to_vec(&SummaryLine { s: line }).map_err(corrupt)?;
    bytes.push(b'\n');
    #[cfg(test)]
    if FAIL_BOOT_APPEND.with(|cell| cell.replace(false)) {
        file.write_all(&bytes[..bytes.len() / 2])?;
        return Err(io::Error::from(io::ErrorKind::StorageFull).into());
    }
    file.write_all(&bytes)?;
    Ok(())
}

fn valid_stem(stem: &str) -> bool {
    stem.split_once('/').is_some_and(|(agent, hash)| {
        let hash = hash
            .strip_prefix(crate::conversation::ROOM_JOURNAL_PREFIX)
            .unwrap_or(hash);
        agent.parse::<dekopon_core::AgentId>().is_ok()
            && hash.len() == 64
            && hash
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}
