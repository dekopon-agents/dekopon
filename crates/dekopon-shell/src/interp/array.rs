use dekopon_process::{LimitExceeded, RetainedBytes};
use serde::{Deserialize, Serialize};

use super::{
    ArithExpr, Budget, CommandFailure, Evaluator, ExpansionOutput, FatalError, ListItem, Number,
    RetainedText, VALUE_NODE_BYTES, Value, Word, grow_charge, is_variable_name, parse_subscript,
    refund_charge, text_bytes,
};
use crate::ast::ArithNode;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(super) enum Binding {
    Scalar(#[serde(with = "crate::script_process::bytes::text")] String),
    Indexed(Array),
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub(super) struct Array {
    pub(super) items: Vec<Option<String>>,
    count: usize,
}

impl FromIterator<String> for Array {
    fn from_iter<T: IntoIterator<Item = String>>(texts: T) -> Self {
        let items: Vec<_> = texts.into_iter().map(Some).collect();
        Self {
            count: items.len(),
            items,
        }
    }
}

impl Binding {
    pub(super) fn element(&self, index: usize) -> Option<&str> {
        match self {
            Self::Scalar(text) => (index == 0).then_some(text),
            Self::Indexed(array) => array.items.get(index)?.as_deref(),
        }
    }

    pub(super) fn count(&self) -> usize {
        match self {
            Self::Scalar(_) => 1,
            Self::Indexed(array) => array.count,
        }
    }

    pub(super) fn bytes(&self) -> u64 {
        match self {
            Self::Scalar(text) => text_bytes(text),
            Self::Indexed(array) => {
                VALUE_NODE_BYTES
                    + array
                        .items
                        .iter()
                        .map(|item| item.as_deref().map_or(VALUE_NODE_BYTES, text_bytes))
                        .sum::<u64>()
            }
        }
    }
}

struct Write {
    index: Option<i64>,
    text: String,
    append: bool,
}

#[derive(Clone, Copy)]
pub(super) enum TextAccess {
    Read,
    Write,
    Remove,
}

#[derive(Clone, Copy)]
pub(super) struct TextIndex<'a> {
    variable: &'a str,
    subscript: &'a str,
    expression: &'a ArithExpr,
    access: TextAccess,
}

impl TextIndex<'_> {
    pub(super) fn refusal(self, unset: &str) -> CommandFailure {
        let Self {
            variable,
            subscript,
            expression,
            access,
        } = self;
        let key = subscript.trim();
        let (read, write) = if is_variable_name(key) {
            (format!(".{key}"), format!(".{key}"))
        } else {
            let path = format!(".[{}]", Value::from(key));
            (format!("'{path}'"), path)
        };
        let (effect, advice) = match access {
            TextAccess::Read => (
                "give",
                format!("To read a JSON field: echo \"${variable}\" | jq -r {read}"),
            ),
            TextAccess::Write => (
                "change",
                format!(
                    "To set a JSON field: {variable}=$(echo \"${variable}\" | jq '{write} = \"value\"')"
                ),
            ),
            TextAccess::Remove => (
                "remove",
                format!(
                    "To remove a JSON field: {variable}=$(echo \"${variable}\" | jq 'del({write})')"
                ),
            ),
        };
        // A sum can land on another index; a lone unset name is always index 0, the whole text.
        let effect = if matches!(expression.node(), ArithNode::Variable(_)) {
            format!(", so this would {effect} all of {variable}")
        } else {
            String::new()
        };
        CommandFailure::Fatal(FatalError::Assertion(format!(
            "{variable}[{key}]: {variable} holds text, not an array, and {unset} isn't set{effect}. {advice}"
        )))
    }
}

fn bad_subscript(name: &str, text: impl std::fmt::Display) -> CommandFailure {
    CommandFailure::Fatal(FatalError::Assertion(format!(
        "{name}[{text}]: bad array subscript"
    )))
}

pub(super) fn resolve(name: &str, index: i64, length: usize) -> Result<usize, CommandFailure> {
    let offset = usize::try_from(index.unsigned_abs()).map_err(|error| {
        CommandFailure::Fatal(FatalError::Assertion(format!("{name}[{index}]: {error}")))
    })?;
    if index < 0 {
        length
            .checked_sub(offset)
            .ok_or_else(|| bad_subscript(name, index))
    } else {
        Ok(offset)
    }
}

impl Evaluator<'_> {
    pub(super) fn subscript(
        &mut self,
        name: &str,
        word: &Word,
        on_text: Option<TextAccess>,
    ) -> Result<i64, CommandFailure> {
        let mark = self.expansion_charges.len();
        let fields = self.expand_word_with(word, ExpansionOutput::Legacy)?;
        let text = self.join_expanded(mark, fields)?;
        self.expansion_charges.truncate(mark);
        if text.trim().is_empty() {
            return Err(bad_subscript(name, &text));
        }
        let expression = parse_subscript(&text).map_err(|error| {
            CommandFailure::Fatal(FatalError::Unsupported(format!(
                "{name}[{text}]: {}",
                error.reason()
            )))
        })?;
        let text_index = match (self.binding(name), on_text) {
            (Some(Binding::Scalar(_)), Some(access)) => Some(TextIndex {
                variable: name,
                subscript: &text,
                expression: &expression,
                access,
            }),
            (Some(Binding::Scalar(_)), None) | (Some(Binding::Indexed(_)) | None, _) => None,
        };
        match self.evaluate_arithmetic_with(&expression, text_index)? {
            Number::Integer(index) => Ok(index),
            Number::Float(_) => Err(CommandFailure::Fatal(FatalError::Unsupported(format!(
                "{name}[{text}]: an array subscript must be a whole number"
            )))),
        }
    }

    fn element(
        &mut self,
        name: &str,
        subscript: &Word,
        word: &Word,
        append: bool,
        on_text: Option<TextAccess>,
    ) -> Result<Write, CommandFailure> {
        let index = self.subscript(name, subscript, on_text)?;
        let RetainedText { text, retained } = self.expanded_assignment(word)?;
        self.expansion_charges.extend(retained);
        Ok(Write {
            index: Some(index),
            text,
            append,
        })
    }

    pub(super) fn assign_element(
        &mut self,
        name: &str,
        subscript: &Word,
        word: &Word,
        append: bool,
    ) -> Result<(), CommandFailure> {
        let mark = self.expansion_charges.len();
        let write = self.element(name, subscript, word, append, Some(TextAccess::Write))?;
        self.expansion_charges.truncate(mark);
        self.write_array(name, [write], true)
    }

    pub(super) fn assign_list(
        &mut self,
        name: &str,
        items: &[ListItem],
        append: bool,
    ) -> Result<(), CommandFailure> {
        let mark = self.expansion_charges.len();
        let mut writes = Vec::new();
        let mut held = self.budget.charge_value_bytes(0)?;
        for item in items {
            match item {
                ListItem::Plain(word) => {
                    let start = self.expansion_charges.len();
                    let fields = self.expand_word(word)?;
                    self.expansion_charges.truncate(start);
                    for text in fields {
                        held.grow(VALUE_NODE_BYTES + text.len() as u64)?;
                        writes.push(Write {
                            index: None,
                            text,
                            append: false,
                        });
                    }
                }
                ListItem::Keyed {
                    subscript,
                    value,
                    append,
                } => {
                    writes.push(self.element(name, subscript, value, *append, None)?);
                }
            }
        }
        self.expansion_charges.truncate(mark);
        drop(held);
        self.write_array(name, writes, append)
    }

    fn write_array(
        &mut self,
        name: &str,
        writes: impl IntoIterator<Item = Write>,
        append: bool,
    ) -> Result<(), CommandFailure> {
        self.with_binding(name, |budget, slot, charges| {
            if !append {
                *slot = None;
                charges.clear();
            }
            match slot {
                Some(Binding::Indexed(_)) => {}
                Some(Binding::Scalar(_)) | None => {
                    grow_charge(budget, charges, VALUE_NODE_BYTES)?;
                }
            }
            let mut array = match slot.take() {
                Some(Binding::Indexed(array)) => array,
                Some(Binding::Scalar(text)) => Array::from_iter([text]),
                None => Array::default(),
            };
            let written = array.write(name, writes, budget, charges);
            *slot = Some(Binding::Indexed(array));
            written
        })
    }
}

impl Array {
    fn write(
        &mut self,
        name: &str,
        writes: impl IntoIterator<Item = Write>,
        budget: &mut Budget,
        charges: &mut Vec<RetainedBytes>,
    ) -> Result<(), CommandFailure> {
        let mut next = self.items.len();
        for write in writes {
            let index = match write.index {
                Some(index) => resolve(name, index, self.items.len())?,
                None => next,
            };
            self.put(budget, charges, index, write.text, write.append)?;
            next = index.saturating_add(1);
        }
        Ok(())
    }

    pub(super) fn clear(&mut self, index: usize, charges: &mut Vec<RetainedBytes>) {
        let Some(text) = self.items.get_mut(index).and_then(Option::take) else {
            return;
        };
        self.count -= 1;
        // An append goes after the last slot, so empty slots at the end must go.
        let kept = self
            .items
            .iter()
            .rposition(Option::is_some)
            .map_or(0, |last| last + 1);
        let dropped = (self.items.len() - kept) as u64;
        self.items.truncate(kept);
        refund_charge(charges, text.len() as u64 + dropped * VALUE_NODE_BYTES);
    }

    pub(super) fn put(
        &mut self,
        budget: &mut Budget,
        charges: &mut Vec<RetainedBytes>,
        index: usize,
        text: String,
        append: bool,
    ) -> Result<(), LimitExceeded> {
        let Self { items, count } = self;
        budget.charge_step()?;
        if let Some(current) = items.get_mut(index) {
            match current {
                Some(existing) if append => {
                    grow_charge(budget, charges, text.len() as u64)?;
                    existing.push_str(&text);
                }
                Some(_) | None => {
                    let before = current.as_ref().map_or(0, String::len) as u64;
                    let after = text.len() as u64;
                    grow_charge(budget, charges, after.saturating_sub(before))?;
                    refund_charge(charges, before.saturating_sub(after));
                    *count += usize::from(current.is_none());
                    *current = Some(text);
                }
            }
        } else {
            let holes = index - items.len();
            let bytes = (holes as u64 + 1)
                .saturating_mul(VALUE_NODE_BYTES)
                .saturating_add(text.len() as u64);
            grow_charge(budget, charges, bytes)?;
            for _ in 0..holes {
                budget.charge_step()?;
            }
            items.reserve(holes + 1);
            items.resize(index, None);
            items.push(Some(text));
            *count += 1;
        }
        Ok(())
    }
}
