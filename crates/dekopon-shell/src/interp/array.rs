use dekopon_process::{LimitExceeded, RetainedBytes};
use serde_json::Value;

use super::{
    Budget, CommandFailure, Evaluator, ExpansionOutput, FatalError, ListItem, Number,
    VALUE_NODE_BYTES, Word, appended_text, display, grow_charge, into_text, parse_subscript,
    refund_charge, value_bytes,
};

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Binding {
    Scalar(Value),
    Indexed { items: Vec<Value>, count: usize },
}

impl Binding {
    pub(super) fn first(&self) -> Option<&Value> {
        match self {
            Self::Scalar(value) => Some(value),
            Self::Indexed { items, .. } => items.first().filter(|v| !v.is_null()),
        }
    }

    pub(super) fn bytes(&self) -> u64 {
        match self {
            Self::Scalar(value) => value_bytes(value),
            Self::Indexed { items, .. } => {
                VALUE_NODE_BYTES + items.iter().map(value_bytes).sum::<u64>()
            }
        }
    }
}

struct Write {
    index: Option<i64>,
    text: String,
    append: bool,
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
    pub(super) fn subscript(&mut self, name: &str, word: &Word) -> Result<i64, CommandFailure> {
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
        match self.evaluate_arithmetic(&expression)? {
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
    ) -> Result<Write, CommandFailure> {
        let index = self.subscript(name, subscript)?;
        let mut result = self.expanded_assignment(word)?;
        let text = appended_text(&self.budget, &mut result)?;
        self.expansion_charges.extend(result.retained);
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
        let write = self.element(name, subscript, word, append)?;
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
                    writes.push(self.element(name, subscript, value, *append)?);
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
            let mut elements = Elements::bind(name, budget, slot, charges)?;
            let mut next = elements.items.len();
            for write in writes {
                let index = match write.index {
                    Some(index) => resolve(name, index, elements.items.len())?,
                    None => next,
                };
                if elements.count.is_none() && index > elements.items.len() {
                    return Err(CommandFailure::Fatal(FatalError::Unsupported(format!(
                        "{name}[{index}]: a JSON array has no holes; set an index up to {}, or append with `{name}+=(value)`",
                        elements.items.len()
                    ))));
                }
                elements.put(budget, charges, index, write.text, write.append)?;
                next = index.saturating_add(1);
            }
            Ok(())
        })
    }
}

pub(super) struct Elements<'a> {
    items: &'a mut Vec<Value>,
    count: Option<&'a mut usize>,
}

impl<'a> Elements<'a> {
    pub(super) fn indexed(items: &'a mut Vec<Value>, count: &'a mut usize) -> Self {
        Self {
            items,
            count: Some(count),
        }
    }

    fn bind(
        name: &str,
        budget: &Budget,
        slot: &'a mut Option<Binding>,
        charges: &mut Vec<RetainedBytes>,
    ) -> Result<Self, CommandFailure> {
        if slot.is_none() {
            grow_charge(budget, charges, VALUE_NODE_BYTES)?;
        }
        let binding = slot.get_or_insert_with(|| Binding::Indexed {
            items: Vec::new(),
            count: 0,
        });
        if let Binding::Scalar(
            scalar @ (Value::Null | Value::String(_) | Value::Number(_) | Value::Bool(_)),
        ) = binding
        {
            let before = value_bytes(scalar);
            let first = Value::String(into_text(std::mem::take(scalar)));
            grow_charge(
                budget,
                charges,
                VALUE_NODE_BYTES + value_bytes(&first) - before,
            )?;
            *binding = Binding::Indexed {
                items: vec![first],
                count: 1,
            };
        }
        match binding {
            Binding::Indexed { items, count } => Ok(Self::indexed(items, count)),
            Binding::Scalar(Value::Array(items)) => Ok(Self { items, count: None }),
            Binding::Scalar(_) => Err(CommandFailure::Fatal(FatalError::Unsupported(format!(
                "{name}: cannot index a JSON object as an array"
            )))),
        }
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
            if append && let Value::String(existing) = current {
                grow_charge(budget, charges, text.len() as u64)?;
                existing.push_str(&text);
                return Ok(());
            }
            let element = Value::String(if append {
                display(current) + &text
            } else {
                text
            });
            let before = value_bytes(current);
            let after = value_bytes(&element);
            grow_charge(budget, charges, after.saturating_sub(before))?;
            refund_charge(charges, before.saturating_sub(after));
            if current.is_null()
                && let Some(count) = count
            {
                **count += 1;
            }
            *current = element;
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
            items.resize(index, Value::Null);
            items.push(Value::String(text));
            if let Some(count) = count {
                **count += 1;
            }
        }
        Ok(())
    }
}
