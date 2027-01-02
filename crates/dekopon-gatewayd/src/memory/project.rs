use std::{fs::File, num::NonZeroU8, sync::Arc};

mod assets;
mod object;

use dekopon_agent::{
    memory_tools::Rung,
    prompt::{MemoryNotice, ThreadReader},
};
use dekopon_core::tool_output::{Form, Strategy};
use dekopon_model::{
    body::OpaqueSource,
    model::{Backend, ModelKey, ModelMessage},
    replay::{ReplayCall, ReplayMessage, ReplayReasoning},
    text::Text,
};

use crate::config::memory::JournalProjection;

use super::{
    journal::{
        JournalError,
        records::{Field, Head, NamedTool, Snapshot, Span, Unescaped, escaped_text},
        tools::{envelope, memory_label},
    },
    record::{RecordId, Slot, TurnId},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PriorAsset {
    pub number: dekopon_core::AssetNumber,
    pub rung: Rung,
    pub pin: Option<Rung>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PriorRecord {
    pub projection: JournalProjection,
    pub turn: TurnId,
    pub record: RecordId,
    pub rung: Option<Rung>,
    pub pin: Option<Rung>,
    pub hot: bool,
    // What `trim_results` was asked to save, not what it saved: only the same request cuts to the same bytes.
    pub cut: u64,
    pub assets: Vec<PriorAsset>,
}

pub(crate) struct ProjectionInput<'a> {
    pub projection: JournalProjection,
    pub file: &'a Arc<File>,
    pub records: &'a [Head],
    pub prior: &'a [PriorRecord],
    pub hot_turns: usize,
    pub max_turns: usize,
    pub max_bytes: usize,
    pub model: &'a ModelKey,
    pub thread_reader: Option<(Option<&'a str>, ThreadReader)>,
    pub assets: Option<crate::asset::MemoryAssets>,
}

impl ProjectionInput<'_> {
    fn hot_from(&self) -> usize {
        match self.projection {
            JournalProjection::Ladder => self.records.len().saturating_sub(self.hot_turns),
            JournalProjection::NativeOnly => 0,
        }
    }
}

#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct RungCounts {
    pub native: u32,
    pub summary: u32,
    pub metadata: u32,
}

pub(crate) struct Projected {
    pub messages: Vec<ModelMessage>,
    pub prior: Vec<PriorRecord>,
    pub omitted: Vec<RecordId>,
    pub opaque_dropped: u32,
    pub repacked: bool,
    pub rungs: RungCounts,
    pub bytes: u64,
    pub assets: assets::Counts,
}

impl Projected {
    pub(crate) fn remembers_root(&self, snapshot: &Snapshot, root: &str) -> bool {
        let mut shown = snapshot
            .records
            .iter()
            .zip(&self.prior)
            .filter(|(_, prior)| content_visible(prior.rung))
            .map(|(head, _)| head);
        let Some(first) = shown.next() else {
            return false;
        };
        if first.header.room_message.is_some() {
            return std::iter::once(first).chain(shown).any(|head| {
                head.header
                    .room_message
                    .as_ref()
                    .is_some_and(|message| message.posts().any(|id| id == root))
            });
        }
        if first.header.id.0 != std::num::NonZeroU64::MIN {
            return false;
        }
        let Some(span) = first.header.spans.first() else {
            return false;
        };
        let original_bytes = match span.field {
            Field::Instruction { original_bytes } => original_bytes,
            Field::User { .. } | Field::Quote(_) => return true,
            Field::Steer { .. }
            | Field::Assistant { .. }
            | Field::Plain { .. }
            | Field::Opaque { .. }
            | Field::CallId
            | Field::RejectedTool
            | Field::Step
            | Field::Arguments { .. }
            | Field::Result { .. } => return false,
        };
        match instruction_text(&snapshot.file, first, span, MemoryNotice::MAX_BYTES) {
            Ok(text) => {
                text.len() as u64 == original_bytes && !MemoryNotice::records_missing_thread(&text)
            }
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "gateway_recall_failed",
                    class: error.label(),
                    error: &error,
                    source = "thread-root"
                );
                false
            }
        }
    }
}

const EARLIER: &str = "[gateway: earlier conversation]";
const RESULT_CUT: &str = "[gateway: result cut to save room; read it again if needed]";

fn ladder(head: &Head) -> Vec<Rung> {
    let mut rungs = vec![Rung::Native];
    rungs.extend(generated(head).into_iter().rev().map(Rung::Summary));
    rungs.push(Rung::Metadata);
    rungs
}

fn generated(head: &Head) -> Vec<NonZeroU8> {
    head.header
        .summaries
        .iter()
        .enumerate()
        .filter(|(_, slot)| matches!(slot, Slot::Generated(_)))
        .filter_map(|(index, _)| u8::try_from(index + 1).ok().and_then(NonZeroU8::new))
        .collect()
}

fn ladder_start(head: &Head) -> Rung {
    if let Some(pin) = head.header.pin.filter(|pin| ladder(head).contains(pin)) {
        return pin;
    }
    if let Some(choice) = head
        .header
        .choice
        .filter(|choice| ladder(head).contains(choice))
    {
        return choice;
    }
    generated(head)
        .last()
        .copied()
        .map_or(Rung::Native, Rung::Summary)
}

fn step_down(head: &Head, rung: Option<Rung>) -> Option<Rung> {
    let rung = rung?;
    let ladder = ladder(head);
    let at = ladder.iter().position(|candidate| *candidate == rung)?;
    ladder.get(at + 1).copied()
}

fn summary_text(head: &Head, part: NonZeroU8) -> String {
    head.header.summaries[..usize::from(part.get())]
        .iter()
        .filter_map(|slot| match slot {
            Slot::Generated(text) => Some(text.as_str()),
            Slot::Queued | Slot::Running | Slot::Error(_) => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn tool_lines(head: &Head) -> String {
    let mut lines = String::new();
    let mut item = None;
    let mut tool = NamedTool::Rejected;
    for span in &head.header.spans {
        if item != Some(span.item) {
            item = Some(span.item);
            tool = NamedTool::Rejected;
        }
        match span.field {
            Field::Arguments { tool: named, .. } => tool = named,
            Field::Result { outcome, .. } => {
                let outcome = match outcome {
                    dekopon_agent::memory::Outcome::Exit(code) => format!("exit {code}"),
                    dekopon_agent::memory::Outcome::Refused => "refused".to_owned(),
                    dekopon_agent::memory::Outcome::Failed => "failed".to_owned(),
                };
                lines.push_str(&format!("\n[tool: {}, {outcome}]", tool.name()));
            }
            Field::Instruction { .. }
            | Field::Quote(_)
            | Field::User { .. }
            | Field::Steer { .. }
            | Field::Assistant { .. }
            | Field::Plain { .. }
            | Field::Opaque { .. }
            | Field::CallId
            | Field::RejectedTool
            | Field::Step => {}
        }
    }
    lines
}

fn envelope_text(head: &Head, rung: Rung) -> String {
    let mut text = envelope(head, rung);
    if let Rung::Summary(part) = rung {
        text.push('\n');
        text.push_str(&summary_text(head, part));
    }
    text.push_str(&tool_lines(head));
    text
}

struct Native {
    quote_words: std::collections::BTreeMap<usize, u64>,
    receipts: std::collections::BTreeMap<u64, String>,
    script_offsets: std::collections::BTreeSet<u64>,
    messages: Vec<ModelMessage>,
    bytes: u64,
    opaque_dropped: u32,
    positions: Vec<(u32, usize)>,
    cut: u64,
}

fn marks_cuts(strategy: &Strategy) -> bool {
    match &strategy.text.elision {
        None => false,
        Some(
            Form::Always(text)
            | Form::Conditional {
                otherwise: text, ..
            },
        ) => !text.is_empty(),
    }
}

fn script_ending<'a>(original: &'a str, suffix: &str, room: usize) -> Option<(&'a str, String)> {
    let start = original.rfind("\n[exit code: ").map_or(0, |at| at + 1);
    let (before, tail) = original.split_at(start);
    let exit = tail.lines().next()?;
    if !exit.starts_with("[exit code: ") || !exit.ends_with(']') {
        return None;
    }
    let preview = if suffix.is_empty() {
        before.strip_suffix('\n').unwrap_or(before)
    } else {
        original.strip_suffix(suffix)?
    };
    let (body, line) = preview.rsplit_once('\n').unwrap_or(("", preview));
    let (body, failure) = if dekopon_shell::FailedCommands::is_failure_line(line) {
        (body, line)
    } else {
        (preview, "")
    };
    let full = original.get(body.len()..)?.trim_start_matches('\n');
    let ending = if full.len() < room {
        format!("\n{full}")
    } else if failure.is_empty() && exit.len() < room {
        format!("\n{exit}")
    } else if !failure.is_empty() && failure.len() + exit.len() + 2 <= room {
        format!("\n{failure}\n{exit}")
    } else {
        String::new()
    };
    Some((body, ending))
}

fn cut_result(
    strategy: &Strategy,
    original: &str,
    script_suffix: Option<&str>,
    room: usize,
) -> String {
    if original.len() <= room {
        return original.to_owned();
    }
    let ending =
        script_suffix.and_then(|suffix| script_ending(original, suffix, room - RESULT_CUT.len()));
    if ending.is_none() && marks_cuts(strategy) {
        let shown = dekopon_shell::context_slice(strategy, original, room);
        if !original.contains(&shown) {
            return shown;
        }
    }
    let (body, tail) = ending.unwrap_or_else(|| (original, String::new()));
    let room = room - RESULT_CUT.len() - tail.len();
    let mut shown = dekopon_shell::context_slice(strategy, body, room.saturating_sub(1));
    if !shown.is_empty() {
        shown.push('\n');
    }
    shown.push_str(RESULT_CUT);
    shown.push_str(&tail);
    shown
}

impl Native {
    // Never more than `trim_results` can save, or a repack keeps turns that cannot fit.
    fn trimmable(&self) -> u64 {
        self.messages
            .iter()
            .filter_map(|message| {
                let ModelMessage::Journal {
                    message:
                        ReplayMessage::Tool {
                            text: Text::File { offset, len, .. },
                            ..
                        },
                } = message
                else {
                    return None;
                };
                let suffix = self.receipts.get(offset).map_or(0, String::len) as u64;
                Some((len + suffix).saturating_sub(RESULT_CUT.len() as u64))
            })
            .chain(self.quote_words.values().copied())
            .sum()
    }

    fn trim_results(&mut self, mut excess: u64, strategy: &Strategy) -> Result<u64, JournalError> {
        let before = self.bytes;
        self.cut = excess;
        for (i, message) in self.messages.iter_mut().enumerate() {
            if excess == 0 {
                break;
            }
            if let Some(len) = self.quote_words.remove(&i)
                && let ModelMessage::Journal {
                    message: ReplayMessage::User(parts),
                } = message
            {
                parts.truncate(1);
                self.bytes -= len;
                excess = excess.saturating_sub(len);
                continue;
            }
            let ModelMessage::Journal {
                message: ReplayMessage::Tool { text, .. },
            } = message
            else {
                continue;
            };
            let Text::File {
                ref file,
                offset,
                len,
            } = *text
            else {
                continue;
            };
            let suffix = self.receipts.get(&offset).map_or("", String::as_str);
            let cost = len.saturating_add(suffix.len() as u64);
            if cost <= RESULT_CUT.len() as u64 {
                continue;
            }
            let room = cost.saturating_sub(excess).max(RESULT_CUT.len() as u64);
            let mut original = whole(file, offset, len)?;
            original.push_str(suffix);
            let shown = cut_result(
                strategy,
                &original,
                self.script_offsets.contains(&offset).then_some(suffix),
                usize::try_from(room).unwrap_or(usize::MAX),
            );
            let saved = cost.saturating_sub(shown.len() as u64);
            let replacement = Text::Owned(shown);
            *text = replacement;
            self.bytes -= saved;
            excess = excess.saturating_sub(saved);
        }
        Ok(before - self.bytes)
    }
}

#[derive(Default)]
struct Step {
    content: Option<Text>,
    calls: Vec<ReplayCall>,
    reasoning: Vec<ReplayReasoning>,
    results: Vec<ReplayMessage>,
}

impl Step {
    fn exchange(&mut self, id: String, name: String, arguments: Text, text: Text) {
        let id: dekopon_model::model::ToolCallId = id.into();
        self.calls.push(ReplayCall {
            id: id.clone(),
            name,
            arguments,
        });
        self.results.push(ReplayMessage::Tool { id, text });
    }

    fn flush(&mut self, out: &mut Vec<ModelMessage>, model: &ModelKey) {
        let step = std::mem::take(self);
        let message = ReplayMessage::Assistant {
            content: step.content,
            calls: step.calls,
            reasoning: step.reasoning,
        };
        if !message.is_empty_for(model) {
            out.push(ModelMessage::Journal { message });
        }
        out.extend(
            step.results
                .into_iter()
                .map(|message| ModelMessage::Journal { message }),
        );
    }

    fn started(&self) -> bool {
        self.content.is_some() || !self.calls.is_empty()
    }
}

fn body_offset(head: &Head, rel_offset: u64) -> Result<u64, JournalError> {
    head.body_at
        .checked_add(rel_offset)
        .ok_or(JournalError::DAMAGED)
}

fn slice(file: &Arc<File>, head: &Head, rel_offset: u64, len: u64) -> Result<Text, JournalError> {
    Ok(Text::File {
        file: Arc::clone(file),
        offset: body_offset(head, rel_offset)?,
        len,
    })
}

impl Projected {
    pub(crate) fn decode_tool_inputs(mut self) -> Result<Self, JournalError> {
        for message in &mut self.messages {
            if let ModelMessage::Journal {
                message: ReplayMessage::Assistant { calls, .. },
            } = message
            {
                for call in calls {
                    if let Text::File { file, offset, len } = &call.arguments {
                        call.arguments = Text::Owned(whole(file, *offset, *len)?);
                    }
                }
            }
        }
        Ok(self)
    }
}

fn is_object(file: &File, offset: u64, len: u64) -> Result<bool, JournalError> {
    object::is_json_object(Unescaped::new(file, offset, len, 16 * 1024)).map_err(|error| {
        if error.kind() == std::io::ErrorKind::InvalidData {
            JournalError::DAMAGED
        } else {
            JournalError::Io { kind: error.kind() }
        }
    })
}

fn instruction(
    input: &ProjectionInput<'_>,
    head: &Head,
    span: &Span,
) -> Result<Option<ModelMessage>, JournalError> {
    let model = input.model;
    let anthropic = model.is_for(Backend::Anthropic, model.upstream());
    let room = head.header.room_message.is_some();
    if room && !anthropic && !model.is_for(Backend::OpenRouter, model.upstream()) {
        return Ok(None);
    }
    let mut text = instruction_text(input.file, head, span, usize::MAX)?;
    let reader = input.thread_reader.and_then(|(root, reader)| {
        head.header
            .room_message
            .as_ref()
            .is_none_or(|message| Some(message.native_root.as_str()) == root)
            .then_some(reader)
    });
    MemoryNotice::filter_thread_hint(&mut text, reader);
    Ok(Some(if room && anthropic {
        ModelMessage::Journal {
            message: ReplayMessage::User(vec![Text::Owned(text)]),
        }
    } else {
        ModelMessage::system(text)
    }))
}

fn instruction_text(
    file: &File,
    head: &Head,
    span: &Span,
    cap: usize,
) -> Result<String, JournalError> {
    let offset = body_offset(head, span.rel_offset)?;
    escaped_text(file, offset, span.len, cap)
}

fn whole(file: &File, offset: u64, len: u64) -> Result<String, JournalError> {
    escaped_text(file, offset, len, usize::MAX)
}

fn asset_positions(
    head: &Head,
    item: u32,
    next_item: u32,
    at: usize,
) -> impl Iterator<Item = (u32, usize)> {
    head.header
        .arrived
        .iter()
        .filter(move |asset| asset.item > item && asset.item < next_item)
        .map(move |asset| (asset.item, at))
}

fn native(input: &ProjectionInput<'_>, head: &Head) -> Result<Native, JournalError> {
    let file = input.file;
    let model = input.model;
    let spans = &head.header.spans;
    let mut out = Vec::new();
    let mut step = Step::default();
    let mut receipts = std::collections::BTreeMap::new();
    let mut script_offsets = std::collections::BTreeSet::new();
    let mut quote_words = std::collections::BTreeMap::new();
    let mut bytes = 0_u64;
    let mut opaque_dropped = 0;
    let mut positions = Vec::new();
    let mut groups = spans.chunk_by(|a, b| a.item == b.item).peekable();
    while let Some(group) = groups.next() {
        let first = &group[0];
        match &first.field {
            Field::Instruction { .. } => {
                step.flush(&mut out, model);
                if let Some(message) = instruction(input, head, first)? {
                    bytes = bytes.saturating_add(first.len);
                    out.push(message);
                }
            }
            Field::Step => step.flush(&mut out, model),
            Field::Quote(_) | Field::User { .. } | Field::Steer { .. } => {
                step.flush(&mut out, model);
                bytes = bytes.saturating_add(first.len);
                let mut parts = Vec::new();
                if let Field::Quote(by) = &first.field {
                    let header = format!("{}\n", by.header());
                    quote_words.insert(out.len(), first.len);
                    bytes = bytes.saturating_add(header.len() as u64);
                    parts.push(Text::Owned(header));
                }
                parts.push(slice(file, head, first.rel_offset, first.len)?);
                out.push(ModelMessage::Journal {
                    message: ReplayMessage::User(parts),
                });
                let next_item = groups.peek().map_or(u32::MAX, |group| group[0].item);
                positions.extend(asset_positions(head, first.item, next_item, out.len()));
            }
            Field::Assistant { .. } => {
                if step.started() {
                    step.flush(&mut out, model);
                }
                bytes = bytes.saturating_add(first.len);
                step.content = Some(slice(file, head, first.rel_offset, first.len)?);
            }
            Field::Plain { .. } => {
                if step.started() {
                    step.flush(&mut out, model);
                }
            }
            Field::Opaque {
                model: stored,
                prefix,
            } => {
                if step.started() {
                    step.flush(&mut out, model);
                }
                if stored == model {
                    bytes = bytes.saturating_add(first.len);
                    step.reasoning.push(ReplayReasoning {
                        prefix: *prefix,
                        model: stored.clone(),
                        value: OpaqueSource::File {
                            file: Arc::clone(file),
                            offset: body_offset(head, first.rel_offset)?,
                            len: first.len,
                        },
                    });
                } else {
                    opaque_dropped += 1;
                }
            }
            Field::CallId
            | Field::RejectedTool
            | Field::Arguments { .. }
            | Field::Result { .. } => {
                let mut id = None;
                let mut name = None;
                let mut tool = NamedTool::Rejected;
                let mut arguments = None;
                let mut result = None;
                for span in group {
                    let offset = body_offset(head, span.rel_offset)?;
                    match &span.field {
                        Field::CallId => id = Some(whole(file, offset, span.len)?),
                        Field::RejectedTool => name = Some(whole(file, offset, span.len)?),
                        Field::Arguments {
                            tool: named,
                            original_bytes,
                        } => {
                            tool = *named;
                            name.get_or_insert_with(|| tool.name().to_owned());
                            arguments = Some(if is_object(file, offset, span.len)? {
                                bytes = bytes.saturating_add(span.len);
                                slice(file, head, span.rel_offset, span.len)?
                            } else {
                                let cut = serde_json::json!({ "cut": original_bytes }).to_string();
                                bytes = bytes.saturating_add(cut.len() as u64);
                                Text::Owned(cut)
                            });
                        }
                        Field::Result {
                            receipt, outcome, ..
                        } => {
                            if let NamedTool::Bash = tool {
                                script_offsets.insert(offset);
                            }
                            if let (Some(receipt), dekopon_agent::memory::Outcome::Exit(code)) =
                                (receipt, outcome)
                            {
                                let suffix = format!("\n{receipt}\n[exit code: {code}]");
                                bytes = bytes.saturating_add(suffix.len() as u64);
                                receipts.insert(offset, suffix);
                            }
                            bytes = bytes.saturating_add(span.len);
                            result = Some(slice(file, head, span.rel_offset, span.len)?);
                        }
                        Field::Instruction { .. }
                        | Field::Quote(_)
                        | Field::User { .. }
                        | Field::Steer { .. }
                        | Field::Assistant { .. }
                        | Field::Plain { .. }
                        | Field::Opaque { .. }
                        | Field::Step => return Err(JournalError::DAMAGED),
                    }
                }
                let (Some(id), Some(name), Some(arguments), Some(text)) =
                    (id, name, arguments, result)
                else {
                    return Err(JournalError::DAMAGED);
                };
                step.exchange(id, name, arguments, text);
            }
        }
    }
    step.flush(&mut out, model);
    Ok(Native {
        receipts,
        script_offsets,
        quote_words,
        messages: out,
        bytes,
        opaque_dropped,
        positions,
        cut: 0,
    })
}

fn cost(head: &Head, rung: Option<Rung>, native_bytes: u64) -> u64 {
    match rung {
        None => 0,
        Some(Rung::Native) => native_bytes,
        Some(rung @ (Rung::Summary(_) | Rung::Metadata)) => {
            envelope_text(head, rung).len() as u64 + 1
        }
    }
}

fn asset_text(rows: &[assets::Row]) -> u64 {
    rows.iter().map(assets::Row::text_bytes).sum()
}

fn projected_cost(head: &Head, rung: Option<Rung>, native: &Native, rows: &[assets::Row]) -> u64 {
    let text = match rung {
        Some(Rung::Native) => asset_text(rows),
        Some(Rung::Summary(_)) => rows
            .iter()
            .filter_map(assets::Row::line)
            .map(|line| line.len() as u64 + 1)
            .sum(),
        Some(Rung::Metadata) | None => 0,
    };
    cost(head, rung, native.bytes) + text
}

fn content_visible(rung: Option<Rung>) -> bool {
    match rung {
        Some(Rung::Native | Rung::Summary(_)) => true,
        Some(Rung::Metadata) | None => false,
    }
}

#[cfg(test)]
pub(crate) fn project(input: &ProjectionInput<'_>) -> Result<Projected, JournalError> {
    project_with_strategy(input, &Default::default())
}

pub(crate) fn project_with_strategy(
    input: &ProjectionInput<'_>,
    strategy: &Strategy,
) -> Result<Projected, JournalError> {
    let records = input.records;
    let hot_from = input.hot_from();
    let prior = match input.prior.first() {
        Some(first) if first.projection == input.projection => input.prior,
        Some(_) | None => &[],
    };
    let prior_of = |turn: TurnId| prior.iter().find(|prior| prior.turn == turn);
    let fresh = |index: usize, head: &Head| {
        if index >= hot_from {
            Some(Rung::Native)
        } else {
            Some(ladder_start(head))
        }
    };
    let mut rungs: Vec<_> = records
        .iter()
        .enumerate()
        .map(|(index, head)| match prior_of(head.header.turn) {
            Some(prior) if prior.hot == (index >= hot_from) && prior.pin == head.header.pin => {
                prior.rung.filter(|rung| ladder(head).contains(rung))
            }
            Some(_) | None => fresh(index, head),
        })
        .collect();
    let mut rows: Vec<Vec<_>> = records
        .iter()
        .enumerate()
        .map(|(index, head)| {
            let prior = prior_of(head.header.turn);
            let stable = prior.is_some_and(|prior| prior.hot == (index >= hot_from));
            head.header
                .arrived
                .iter()
                .filter(|_| input.assets.is_some())
                .map(|asset| assets::Row::new(asset, head, prior, stable))
                .collect()
        })
        .collect();
    for (index, row) in rows.iter_mut().enumerate() {
        for asset in row {
            asset.prepare(
                &records[index],
                input.assets.as_ref(),
                content_visible(rungs[index]),
            );
        }
    }
    let mut natives: Vec<_> = records
        .iter()
        .map(|head| native(input, head))
        .collect::<Result<_, _>>()?;
    for (i, head) in records.iter().enumerate() {
        let cut = prior_of(head.header.turn).map_or(0, |prior| prior.cut);
        if cut > 0 && rungs[i] == Some(Rung::Native) {
            natives[i].trim_results(cut, strategy)?;
        }
    }
    let total = |rungs: &[Option<Rung>], rows: &[Vec<assets::Row>], natives: &[Native]| -> u64 {
        records
            .iter()
            .enumerate()
            .map(|(i, head)| projected_cost(head, rungs[i], &natives[i], &rows[i]))
            .sum()
    };
    fit_native_assets(&rungs, &mut rows);
    let budget = input.max_bytes as u64;
    let shown = rungs.iter().filter(|rung| rung.is_some()).count();
    let mut repacked = false;
    if total(&rungs, &rows, &natives) > budget
        || shown > input.max_turns.saturating_mul(2)
        || (prior.is_empty() && records.len() >= input.max_turns.saturating_mul(2))
    {
        repacked = true;
        for (i, head) in records.iter().enumerate() {
            if natives[i].cut > 0 {
                natives[i] = native(input, head)?;
            }
        }
        rungs = records
            .iter()
            .enumerate()
            .map(|(i, head)| fresh(i, head))
            .collect();
        for (i, assets) in rows.iter_mut().enumerate() {
            for asset in assets {
                asset.reset();
                asset.prepare(
                    &records[i],
                    input.assets.as_ref(),
                    content_visible(rungs[i]),
                );
            }
        }
        for rung in rungs
            .iter_mut()
            .take(records.len().saturating_sub(input.max_turns))
        {
            *rung = None;
        }
        fit_native_assets(&rungs, &mut rows);
        let mut bytes = total(&rungs, &rows, &natives);
        let target = budget.saturating_mul(3) / 4;
        if bytes > budget {
            while bytes > target {
                if !visible_assets(&rungs, &mut rows).any(assets::Row::step) {
                    let Some(i) = (0..hot_from).find(|i| rungs[*i].is_some()) else {
                        break;
                    };
                    rungs[i] = step_down(&records[i], rungs[i]);
                }
                bytes = total(&rungs, &rows, &natives);
            }
        }
        let newest = records.len().saturating_sub(1);
        let mut trimmable: u64 = (hot_from..newest)
            .filter(|i| rungs[*i].is_some())
            .map(|i| natives[i].trimmable())
            .sum();
        if let Some(native) = natives.last() {
            let alone = projected_cost(&records[newest], rungs[newest], native, &rows[newest]);
            if alone > budget {
                trimmable += (alone - target).min(native.trimmable());
            }
        }
        for i in hot_from..records.len() {
            if i == newest {
                trimmable = natives[i].trimmable();
            }
            if bytes.saturating_sub(trimmable) <= budget {
                break;
            }
            if rungs[i].is_some() {
                bytes -= projected_cost(&records[i], rungs[i], &natives[i], &rows[i]);
                trimmable -= natives[i].trimmable();
                rungs[i] = None;
            }
        }
        if bytes > budget {
            for i in hot_from..records.len() {
                if bytes <= if i == newest { budget } else { target } {
                    break;
                }
                if rungs[i].is_some() {
                    bytes -= natives[i].trim_results(bytes - target, strategy)?;
                }
            }
        }
    }
    assemble(input, rungs, rows, natives, repacked)
}

fn visible_assets<'a>(
    rungs: &'a [Option<Rung>],
    rows: &'a mut [Vec<assets::Row>],
) -> impl Iterator<Item = &'a mut assets::Row> {
    rows.iter_mut()
        .zip(rungs)
        .filter(|(_, rung)| content_visible(**rung))
        .flat_map(|(rows, _)| rows)
}

fn fit_native_assets(rungs: &[Option<Rung>], rows: &mut [Vec<assets::Row>]) {
    let mut bytes: u64 = visible_assets(rungs, rows).map(|asset| asset.bytes()).sum();
    for asset in visible_assets(rungs, rows) {
        if bytes <= dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES as u64 {
            break;
        }
        let native = asset.bytes();
        if native > 0 && asset.step() {
            bytes -= native;
        }
    }
}

fn flush_earlier(texts: &mut Vec<Text>, messages: &mut Vec<ModelMessage>) {
    if !texts.is_empty() {
        messages.push(ModelMessage::Journal {
            message: ReplayMessage::User(std::mem::take(texts)),
        });
    }
}

fn assemble(
    input: &ProjectionInput<'_>,
    rungs: Vec<Option<Rung>>,
    mut rows: Vec<Vec<assets::Row>>,
    natives: Vec<Native>,
    repacked: bool,
) -> Result<Projected, JournalError> {
    let mut messages = Vec::new();
    let mut earlier = Vec::new();
    let mut earlier_messages = Vec::new();
    let mut omitted = Vec::new();
    let mut prior = Vec::with_capacity(input.records.len());
    let mut counts = RungCounts::default();
    let mut asset_counts = assets::Counts::default();
    let mut opaque_dropped = 0;
    let mut bytes: u64 = input
        .records
        .iter()
        .enumerate()
        .map(|(i, head)| projected_cost(head, rungs[i], &natives[i], &rows[i]))
        .sum();
    let hot_from = input.hot_from();
    for (i, ((head, rung), native)) in input.records.iter().zip(&rungs).zip(natives).enumerate() {
        prior.push(PriorRecord {
            projection: input.projection,
            turn: head.header.turn,
            record: head.header.id,
            rung: *rung,
            pin: head.header.pin,
            hot: i >= hot_from,
            cut: native.cut,
            assets: rows[i]
                .iter()
                .map(|asset| PriorAsset {
                    number: asset.number,
                    rung: asset.rung,
                    pin: asset.pin,
                })
                .collect(),
        });
        asset_counts.lines += head.asset_lines.len() as u64;
        for asset in &rows[i] {
            asset.count(&mut asset_counts, content_visible(*rung));
        }
        match rung {
            None => omitted.push(head.header.id),
            Some(Rung::Native) => {
                counts.native += 1;
                opaque_dropped += native.opaque_dropped;
                for (index, mut message) in native.messages.into_iter().enumerate() {
                    if let ModelMessage::Journal {
                        message: ReplayMessage::Tool { text, .. },
                    } = &mut message
                        && let Text::File { file, offset, len } = text
                        && let Some(suffix) = native.receipts.get(offset)
                    {
                        let mut preview = whole(file, *offset, *len)?;
                        preview.push_str(suffix);
                        *text = Text::Owned(preview);
                    }
                    messages.push(message);
                    for asset in &mut rows[i] {
                        if native
                            .positions
                            .iter()
                            .any(|(item, at)| *item == asset.item && *at == index + 1)
                            && let Some(message) = asset.message()
                        {
                            messages.push(message);
                        }
                    }
                }
            }
            Some(rung @ (Rung::Summary(_) | Rung::Metadata)) => {
                match rung {
                    Rung::Summary(_) => counts.summary += 1,
                    Rung::Native | Rung::Metadata => counts.metadata += 1,
                }
                if earlier.is_empty() && earlier_messages.is_empty() {
                    earlier.push(Text::Owned(EARLIER.to_owned()));
                }
                let mut text = memory_label(head, *rung);
                if let Rung::Summary(part) = rung {
                    text.push('\n');
                    text.push_str(&summary_text(head, *part));
                }
                for span in &head.header.spans {
                    if let Field::Quote(by) = &span.field {
                        text.push('\n');
                        text.push_str(&by.header());
                        let extra = span.len + 1;
                        if matches!(rung, Rung::Summary(_))
                            && extra <= (input.max_bytes as u64).saturating_sub(bytes)
                        {
                            text.push('\n');
                            text.push_str(&whole(
                                input.file,
                                body_offset(head, span.rel_offset)?,
                                span.len,
                            )?);
                            bytes += extra;
                        }
                    }
                }
                if content_visible(Some(*rung)) {
                    for asset in &rows[i] {
                        if let Some(line) = asset.line() {
                            text.push('\n');
                            text.push_str(&line);
                        }
                    }
                }
                text.push_str(&tool_lines(head));
                earlier.push(Text::Owned(format!("\n{text}")));
                if content_visible(Some(*rung)) {
                    for asset in &mut rows[i] {
                        if asset.shown == Rung::Native
                            && let Some(message) = asset.message()
                        {
                            flush_earlier(&mut earlier, &mut earlier_messages);
                            earlier_messages.push(message);
                        }
                    }
                }
            }
        }
    }
    flush_earlier(&mut earlier, &mut earlier_messages);
    earlier_messages.extend(messages);
    Ok(Projected {
        messages: earlier_messages,
        prior,
        omitted,
        opaque_dropped,
        repacked,
        rungs: counts,
        bytes,
        assets: asset_counts,
    })
}

pub(crate) fn decider_candidate(records: &[Head], hot_turns: usize) -> Option<&Head> {
    let hot_from = records.len().saturating_sub(hot_turns);
    records[..hot_from].iter().find(|head| {
        head.header.choice.is_none()
            && !head.header.summaries.iter().any(Slot::is_pending)
            && head
                .header
                .summaries
                .iter()
                .any(|slot| matches!(slot, Slot::Generated(_)))
    })
}

pub(crate) fn decider_labels(head: &Head) -> Vec<Rung> {
    let mut labels: Vec<Rung> = generated(head).into_iter().map(Rung::Summary).collect();
    labels.push(Rung::Metadata);
    labels
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct FileSlices {
    pub count: u64,
    pub bytes: u64,
}

impl FileSlices {
    fn text(&mut self, text: &Text) {
        match text {
            Text::File { len, .. } => self.add(*len),
            Text::Opaque(source) => self.source(source),
            Text::Owned(_) => {}
        }
    }

    fn source(&mut self, source: &OpaqueSource) {
        match source {
            OpaqueSource::File { len, .. } => self.add(*len),
            OpaqueSource::Owned(_) => {}
        }
    }

    fn add(&mut self, len: u64) {
        self.count += 1;
        self.bytes += len;
    }
}

pub(crate) fn file_slices(messages: &[ModelMessage]) -> FileSlices {
    let mut slices = FileSlices::default();
    for message in messages {
        match message {
            ModelMessage::Journal { message } => match message {
                ReplayMessage::User(texts) => texts.iter().for_each(|text| slices.text(text)),
                ReplayMessage::Assistant {
                    content,
                    calls,
                    reasoning,
                } => {
                    content.iter().for_each(|text| slices.text(text));
                    calls.iter().for_each(|call| slices.text(&call.arguments));
                    reasoning.iter().for_each(|item| slices.source(&item.value));
                }
                ReplayMessage::Tool { text, .. } => slices.text(text),
            },
            ModelMessage::System { .. }
            | ModelMessage::User { .. }
            | ModelMessage::Assistant { .. }
            | ModelMessage::ToolResults { .. } => {}
        }
    }
    slices
}

#[cfg(test)]
mod tests {
    use std::{io::Write as _, sync::Arc};

    use dekopon_model::{
        body::OpaqueSource,
        model::{Backend, ModelKey, ModelMessage},
        replay::{ReplayCall, ReplayMessage, ReplayReasoning},
        text::Text,
    };

    use dekopon_agent::memory::{Call, Exchange, Item, Kept, Outcome, Tool, ToolResult};

    use super::{FileSlices, file_slices, tool_lines};
    use crate::memory::journal::records::tests::{fixture, journal};

    fn file(len: u64) -> Arc<std::fs::File> {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&vec![b'x'; usize::try_from(len).unwrap()])
            .unwrap();
        Arc::new(file)
    }

    fn reasoning(value: OpaqueSource) -> ReplayReasoning {
        ReplayReasoning {
            prefix: None,
            model: ModelKey::new(Backend::OpenRouter, "alias"),
            value,
        }
    }

    #[test]
    fn a_shortened_record_never_calls_a_tool_that_ran_rejected() {
        let (_dir, journal) = journal();
        let mut record = fixture();
        record.original.push(Item::Exchange(Exchange {
            call: Call {
                id: "call".into(),
                tool: Tool::Rejected(Kept::new("listen_to_chat_asset", 1024)),
                arguments: Kept::new("{\"id\":1}", 1024),
            },
            result: ToolResult {
                receipt: None,
                outcome: Outcome::Exit(0),
                text: Kept::new("a wren", 1024),
            },
        }));
        journal
            .append_record("reviewer/record", &record, Vec::new())
            .unwrap();
        let snapshot = journal
            .record_snapshot("reviewer/record", true)
            .unwrap()
            .unwrap();
        assert_eq!(tool_lines(&snapshot.records[0]), "\n[tool: other, exit 0]");
    }

    #[test]
    fn opaque_file_slices_count_in_the_body_metrics_and_owned_sources_do_not() {
        let opaque = OpaqueSource::File {
            file: file(47),
            offset: 0,
            len: 47,
        };
        let owned = OpaqueSource::owned(b"{\"owned\":1}");
        let reasoning_only = [ModelMessage::Journal {
            message: ReplayMessage::Assistant {
                content: None,
                calls: Vec::new(),
                reasoning: vec![reasoning(opaque.clone()), reasoning(owned.clone())],
            },
        }];
        assert_eq!(
            file_slices(&reasoning_only),
            FileSlices {
                count: 1,
                bytes: 47
            }
        );
        let text = |len: u64| Text::File {
            file: file(len),
            offset: 0,
            len,
        };
        let mixed = [
            ModelMessage::user("owned question"),
            ModelMessage::Journal {
                message: ReplayMessage::User(vec![text(10), Text::Owned("owned".to_owned())]),
            },
            ModelMessage::Journal {
                message: ReplayMessage::Assistant {
                    content: Some(text(5)),
                    calls: vec![ReplayCall {
                        id: "call".into(),
                        name: "bash".to_owned(),
                        arguments: text(7),
                    }],
                    reasoning: vec![reasoning(opaque), reasoning(owned)],
                },
            },
            ModelMessage::Journal {
                message: ReplayMessage::Tool {
                    id: "call".into(),
                    text: text(3),
                },
            },
        ];
        assert_eq!(
            file_slices(&mixed),
            FileSlices {
                count: 5,
                bytes: 72
            }
        );
    }
}

#[cfg(test)]
mod asset_tests;
