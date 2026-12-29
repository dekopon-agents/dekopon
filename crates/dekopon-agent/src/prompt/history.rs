use dekopon_model::model::{AssistantTurn, ModelMessage, assistant_message};

use crate::memory::{CapturedTurn, Item};

pub const DEFAULT_MAX_TURNS: usize = 16;

pub const DEFAULT_MAX_BYTES: usize = 32 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryLimits {
    pub max_turns: usize,
    pub max_bytes: usize,
}

impl Default for HistoryLimits {
    fn default() -> Self {
        Self {
            max_turns: DEFAULT_MAX_TURNS,
            max_bytes: DEFAULT_MAX_BYTES,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RawAnswer(String);

impl RawAnswer {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for RawAnswer {
    fn from(answer: String) -> Self {
        Self(answer)
    }
}

impl From<&str> for RawAnswer {
    fn from(answer: &str) -> Self {
        Self(answer.to_owned())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ThreadRoot {
    Included,
    Absent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConversationTurn {
    user: String,
    quotes: Vec<crate::memory::Quote>,
    answer: Option<RawAnswer>,
    thread_root: ThreadRoot,
}

impl ConversationTurn {
    #[must_use]
    pub fn completed(user: impl Into<String>, answer: impl Into<RawAnswer>) -> Self {
        Self {
            user: user.into(),
            quotes: Vec::new(),
            thread_root: ThreadRoot::Absent,
            answer: Some(answer.into()),
        }
    }

    #[must_use]
    pub fn unanswered(user: impl Into<String>) -> Self {
        Self {
            user: user.into(),
            quotes: Vec::new(),
            thread_root: ThreadRoot::Absent,
            answer: None,
        }
    }

    #[must_use]
    pub fn from_captured(captured: &CapturedTurn, answer: Option<&str>) -> Self {
        let mut user = String::new();
        let mut quotes = Vec::new();
        for item in &captured.original {
            let text = match item {
                Item::Quote(source) => {
                    quotes.push(source.clone());
                    continue;
                }
                Item::User(text) | Item::Steer(text) => text.text(),
                Item::Instruction(_)
                | Item::Assistant(_)
                | Item::Reasoning(_)
                | Item::Exchange(_)
                | Item::Asset(_)
                | Item::Step => {
                    continue;
                }
            };
            if !user.is_empty() {
                user.push_str("\n\n");
            }
            user.push_str(text);
        }
        Self {
            user,
            quotes,
            answer: answer.map(RawAnswer::from),
            thread_root: ThreadRoot::Absent,
        }
    }

    #[must_use]
    pub fn with_subagents(mut self, notes: &super::ScriptNotes) -> Self {
        self.user.push_str(&notes.history);
        self
    }

    #[must_use]
    pub fn with_thread_root(mut self, root: ThreadRoot) -> Self {
        self.thread_root = root;
        self
    }

    #[must_use]
    pub fn includes_thread_root(&self) -> bool {
        self.thread_root == ThreadRoot::Included
    }

    #[must_use]
    pub fn clipped(mut self, max_bytes: usize) -> Self {
        const MARKER: &str = "[…]";
        if self.bytes() > max_bytes {
            for quote in &mut self.quotes {
                quote.words.clear();
            }
            if self.bytes() > max_bytes {
                self.quotes.clear();
            }
        }
        if self.bytes() > max_bytes
            && let Some(prefix_bytes) = max_bytes
                .checked_sub(self.answer.as_ref().map_or(0, |answer| answer.0.len()))
                .and_then(|remaining| remaining.checked_sub(MARKER.len()))
        {
            self.user
                .truncate(self.user.floor_char_boundary(prefix_bytes));
            self.user.push_str(MARKER);
        }
        self
    }

    #[must_use]
    pub fn has_quotes(&self) -> bool {
        !self.quotes.is_empty()
    }

    #[must_use]
    pub fn user(&self) -> &str {
        &self.user
    }

    #[must_use]
    pub fn answer(&self) -> Option<&str> {
        self.answer.as_ref().map(RawAnswer::as_str)
    }

    #[must_use]
    pub fn is_answered(&self) -> bool {
        self.answer.is_some()
    }

    #[must_use]
    pub fn bytes(&self) -> usize {
        self.user
            .len()
            .saturating_add(
                self.quotes
                    .iter()
                    .map(|q| q.by.header().len() + 1 + q.words.len())
                    .sum::<usize>(),
            )
            .saturating_add(self.answer.as_ref().map_or(0, |answer| answer.0.len()))
    }

    fn replay_into(&self, messages: &mut Vec<ModelMessage>) {
        messages.extend(
            self.quotes
                .iter()
                .map(|quote| ModelMessage::user(quote.render())),
        );
        messages.push(ModelMessage::user(&self.user));
        if let Some(answer) = &self.answer {
            messages.push(assistant_message(&AssistantTurn::new(
                Some(answer.0.clone()),
                Vec::new(),
                None,
            )));
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct History {
    turns: Vec<ConversationTurn>,
    limits: HistoryLimits,
}

impl History {
    #[must_use]
    pub fn new(limits: HistoryLimits) -> Self {
        Self {
            turns: Vec::new(),
            limits,
        }
    }

    #[must_use]
    pub fn limits(&self) -> HistoryLimits {
        self.limits
    }

    #[must_use]
    pub fn turns(&self) -> &[ConversationTurn] {
        &self.turns
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.turns.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.turns.is_empty()
    }

    #[must_use]
    pub fn bytes(&self) -> usize {
        self.turns
            .iter()
            .map(ConversationTurn::bytes)
            .fold(0, usize::saturating_add)
    }

    pub fn record(&mut self, turn: ConversationTurn) {
        self.turns.push(turn.clipped(self.limits.max_bytes));
        self.trim();
    }

    #[must_use]
    pub fn replay(&self) -> Vec<ModelMessage> {
        let mut messages = Vec::with_capacity(self.turns.len() * 2);
        for turn in &self.turns {
            turn.replay_into(&mut messages);
        }
        messages
    }

    fn trim(&mut self) {
        if self.turns.len() > self.limits.max_turns {
            let excess = self.turns.len() - self.limits.max_turns;
            self.turns.drain(..excess);
        }

        let mut bytes = self.bytes();
        let mut dropped = 0;
        for turn in &self.turns {
            if bytes <= self.limits.max_bytes {
                break;
            }
            bytes = bytes.saturating_sub(turn.bytes());
            dropped += 1;
        }
        self.turns.drain(..dropped);
    }
}
