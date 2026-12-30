use std::borrow::Cow;

use dekopon_process::LimitExceeded;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use super::{
    ArithExpr, Budget, CommandFailure, Evaluator, ExpansionOutput, FatalError, Index, ListItem,
    Live, Modifier, Number, Parameter, Value, Word, WordPart, is_variable_name, joined,
    parse_subscript,
};
use crate::{ast::ArithNode, parser::parse_key};

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(super) enum Binding {
    Scalar(#[serde(with = "crate::script_process::bytes::text")] String),
    Indexed(Array),
    Table(Table),
    Live(Live),
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub(super) struct Array {
    pub(super) items: Vec<Option<String>>,
    count: usize,
}

// Keys stay in the order they were first set.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub(super) struct Table(IndexMap<String, String>);

// Bash reads and writes a table named without a key at this one.
const BARE_KEY: &str = "0";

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
    pub(super) fn element(&self, index: usize) -> Result<Option<Cow<'_, str>>, CommandFailure> {
        match self {
            Self::Live(live) if index == 0 => live.read().map(|text| Some(text.into())),
            Self::Scalar(_) | Self::Indexed(_) | Self::Table(_) | Self::Live(_) => {
                Ok(self.stored(index).map(Cow::Borrowed))
            }
        }
    }

    pub(super) fn stored(&self, index: usize) -> Option<&str> {
        match self {
            Self::Scalar(text) => (index == 0).then_some(text),
            Self::Indexed(array) => array.items.get(index)?.as_deref(),
            Self::Table(Table(entries)) if index == 0 => entries.get(BARE_KEY).map(String::as_str),
            Self::Table(_) | Self::Live(_) => None,
        }
    }

    pub(super) fn count(&self) -> usize {
        match self {
            Self::Scalar(_) | Self::Live(_) => 1,
            Self::Indexed(array) => array.count,
            Self::Table(Table(entries)) => entries.len(),
        }
    }

    pub(super) fn items(&self) -> Option<Vec<Value>> {
        match self {
            Self::Scalar(_) | Self::Live(_) => None,
            Self::Indexed(array) => {
                let items = array.items.iter().flatten().cloned();
                Some(items.map(Value::String).collect())
            }
            Self::Table(Table(entries)) => {
                Some(entries.values().cloned().map(Value::String).collect())
            }
        }
    }

    pub(super) fn keys(&self) -> Vec<Value> {
        match self {
            Self::Scalar(_) | Self::Live(_) => vec![Value::from(BARE_KEY)],
            Self::Indexed(array) => {
                let slots = array.items.iter().enumerate();
                slots
                    .filter(|(_, item)| item.is_some())
                    .map(|(index, _)| Value::String(index.to_string()))
                    .collect()
            }
            Self::Table(Table(entries)) => entries.keys().cloned().map(Value::String).collect(),
        }
    }

    pub(super) fn is_table(&self) -> bool {
        match self {
            Self::Table(_) => true,
            Self::Scalar(_) | Self::Indexed(_) | Self::Live(_) => false,
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Shape {
    List,
    Table,
}

impl Shape {
    pub(super) fn clash(self, name: &str, current: Option<&Binding>) -> Option<String> {
        match (self, current?) {
            (Self::List, Binding::Table(_)) => Some(format!(
                "{name}: cannot convert associative to indexed array"
            )),
            (Self::Table, Binding::Indexed(_)) => Some(format!(
                "{name}: cannot convert indexed to associative array"
            )),
            (Self::List, Binding::Scalar(_) | Binding::Indexed(_) | Binding::Live(_))
            | (Self::Table, Binding::Scalar(_) | Binding::Table(_) | Binding::Live(_)) => None,
        }
    }

    pub(super) fn apply(self, slot: &mut Option<Binding>) -> Result<(), CommandFailure> {
        let text = match slot {
            Some(Binding::Indexed(_) | Binding::Table(_)) => return Ok(()),
            Some(Binding::Scalar(text)) => Some(std::mem::take(text)),
            Some(Binding::Live(live)) => Some(live.read()?),
            None => None,
        };
        *slot = Some(match self {
            Self::List => Binding::Indexed(text.into_iter().collect()),
            Self::Table => {
                let entry = text.map(|text| (BARE_KEY.to_owned(), text));
                Binding::Table(Table(entry.into_iter().collect()))
            }
        });
        Ok(())
    }
}

// Bash expands a subscript once more when it was quoted: `[[ -v 'm[$k]' ]]`, `unset 'm[$k]'`.
#[derive(Clone, Copy)]
pub(super) enum SubscriptText {
    Expanded,
    Quoted,
}

pub(super) enum Spot {
    Index(i64),
    Key(String),
}

pub(super) struct Write {
    pub(super) at: Option<Spot>,
    pub(super) text: String,
    pub(super) append: bool,
}

pub(super) fn item_name(text: &str) -> Option<(&str, &str)> {
    let (name, subscript) = text.strip_suffix(']')?.split_once('[')?;
    is_variable_name(name).then_some((name, subscript))
}

// The text can be data a script read, so only names expand in it and no command runs.
fn expands_only_names(parts: &[WordPart]) -> bool {
    parts.iter().all(|part| match part {
        WordPart::Literal(_) | WordPart::SingleQuoted(_) | WordPart::Asset(_) => true,
        WordPart::DoubleQuoted(inner) => expands_only_names(inner),
        WordPart::Parameter(Parameter::Positional(_)) => true,
        WordPart::Parameter(Parameter::Named {
            index,
            modifier: Modifier::None,
            ..
        }) => match index {
            Some(Index::At(word)) => expands_only_names(&word.parts),
            Some(Index::All | Index::AllJoined | Index::Keys | Index::KeysJoined) | None => true,
        },
        WordPart::Parameter(_) | WordPart::CommandSubstitution(_) | WordPart::Arithmetic(_) => {
            false
        }
    })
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
    pub(super) fn subscript_text(&mut self, word: &Word) -> Result<String, CommandFailure> {
        Ok(joined(
            self.expand_word_with(word, ExpansionOutput::Legacy)?,
        ))
    }

    pub(super) fn subscript(
        &mut self,
        name: &str,
        word: &Word,
        on_text: Option<TextAccess>,
    ) -> Result<i64, CommandFailure> {
        let text = self.subscript_text(word)?;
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
            (Some(Binding::Scalar(_) | Binding::Live(_)), Some(access)) => Some(TextIndex {
                variable: name,
                subscript: &text,
                expression: &expression,
                access,
            }),
            (Some(Binding::Scalar(_) | Binding::Live(_)), None)
            | (Some(Binding::Indexed(_) | Binding::Table(_)) | None, _) => None,
        };
        match self.evaluate_arithmetic_with(&expression, text_index)? {
            Number::Integer(index) => Ok(index),
            Number::Float(_) => Err(CommandFailure::Fatal(FatalError::Unsupported(format!(
                "{name}[{text}]: an array subscript must be a whole number"
            )))),
        }
    }

    pub(super) fn is_table(&self, name: &str) -> bool {
        self.binding(name).is_some_and(Binding::is_table)
    }

    pub(super) fn locate(
        &mut self,
        name: &str,
        word: &Word,
        on_text: TextAccess,
    ) -> Result<Spot, CommandFailure> {
        if self.is_table(name) {
            return self.expand_quoted(&word.parts).map(Spot::Key);
        }
        self.subscript(name, word, Some(on_text)).map(Spot::Index)
    }

    pub(super) fn item(
        &self,
        name: &str,
        spot: &Spot,
    ) -> Result<Option<Cow<'_, str>>, CommandFailure> {
        let binding = self.binding(name);
        match (spot, binding) {
            (Spot::Key(key), Some(Binding::Table(Table(entries)))) => {
                Ok(entries.get(key).map(|text| text.as_str().into()))
            }
            (Spot::Key(_), _) => Ok(None),
            (Spot::Index(index), _) => {
                let length = match binding {
                    Some(Binding::Indexed(array)) => array.items.len(),
                    Some(Binding::Scalar(_) | Binding::Table(_) | Binding::Live(_)) | None => 0,
                };
                let position = resolve(name, *index, length)?;
                binding.map_or(Ok(None), |binding| binding.element(position))
            }
        }
    }

    pub(super) fn stored_key(
        &mut self,
        name: &str,
        text: &str,
        written: SubscriptText,
    ) -> Result<Option<String>, CommandFailure> {
        let holds = |this: &Self, key: &str| match this.binding(name) {
            Some(Binding::Table(Table(entries))) => entries.contains_key(key),
            Some(Binding::Scalar(_) | Binding::Indexed(_) | Binding::Live(_)) | None => false,
        };
        if holds(self, text) {
            return Ok(Some(text.to_owned()));
        }
        if let SubscriptText::Expanded = written {
            return Ok(None);
        }
        // Text that isn't a shell word can only be a key as it stands, and that one isn't there.
        let Ok(Some(word)) = parse_key(text) else {
            return Ok(None);
        };
        if !expands_only_names(&word.parts) {
            return Ok(None);
        }
        let nounset = std::mem::replace(&mut self.options.nounset, false);
        let key = self.expand_quoted(&word.parts);
        self.options.nounset = nounset;
        Ok(Some(key?).filter(|key| holds(self, key)))
    }

    pub(super) fn is_set(
        &mut self,
        text: &str,
        written: SubscriptText,
    ) -> Result<bool, CommandFailure> {
        if let Ok(position) = text.parse::<usize>() {
            return Ok(self.argument(position).is_some());
        }
        let (name, subscript) = match item_name(text) {
            Some((name, subscript)) => (name, Some(subscript)),
            None => (text, None),
        };
        let Some(binding) = self.binding(name) else {
            return Ok(false);
        };
        let (length, whole) = match binding {
            Binding::Table(_) => match subscript {
                Some(key) => return Ok(self.stored_key(name, key, written)?.is_some()),
                None => return Ok(binding.stored(0).is_some()),
            },
            Binding::Scalar(_) | Binding::Live(_) => (0, true),
            Binding::Indexed(array) => (array.items.len(), binding.stored(0).is_some()),
        };
        let Some(subscript) = subscript else {
            return Ok(whole);
        };
        if let "@" | "*" = subscript {
            return Ok(binding.count() > 0);
        }
        let word = Word {
            parts: vec![WordPart::SingleQuoted(subscript.to_owned())],
        };
        let index = self.subscript(name, &word, Some(TextAccess::Read))?;
        let before_the_first = index < 0 && index.unsigned_abs() > length as u64;
        Ok(!before_the_first && self.item(name, &Spot::Index(index))?.is_some())
    }

    pub(super) fn assign_element(
        &mut self,
        name: &str,
        subscript: &Word,
        word: &Word,
        append: bool,
    ) -> Result<(), CommandFailure> {
        let spot = self.locate(name, subscript, TextAccess::Write)?;
        let write = Write {
            at: Some(spot),
            text: self.expanded_assignment(word)?,
            append,
        };
        self.write_items(name, [write], true)
    }

    pub(super) fn assign_list(
        &mut self,
        name: &str,
        items: &[ListItem],
        append: bool,
    ) -> Result<(), CommandFailure> {
        let shape = if self.is_table(name) {
            Shape::Table
        } else {
            Shape::List
        };
        let writes = self.expand_items(name, items, shape)?;
        self.write_items(name, writes, append)
    }

    pub(super) fn expand_items(
        &mut self,
        name: &str,
        items: &[ListItem],
        shape: Shape,
    ) -> Result<Vec<Write>, CommandFailure> {
        if let (Shape::Table, Some(ListItem::Plain(_))) = (shape, items.first()) {
            return self.expand_pairs(name, items);
        }
        let mut writes = Vec::new();
        for item in items {
            match (item, shape) {
                (ListItem::Plain(word), Shape::List) => {
                    writes.extend(self.expand_word(word)?.into_iter().map(|text| Write {
                        at: None,
                        text,
                        append: false,
                    }));
                }
                (ListItem::Plain(word), Shape::Table) => {
                    let text = self.expanded_assignment(word)?;
                    return Err(CommandFailure::Fatal(FatalError::Assertion(format!(
                        "{name}: '{text}': must use subscript when assigning associative array: write `[{text}]=value`"
                    ))));
                }
                (
                    ListItem::Keyed {
                        subscript,
                        value,
                        append,
                    },
                    Shape::List | Shape::Table,
                ) => {
                    let spot = match shape {
                        Shape::List => Spot::Index(self.subscript(name, subscript, None)?),
                        Shape::Table => Spot::Key(self.expand_quoted(&subscript.parts)?),
                    };
                    writes.push(Write {
                        at: Some(spot),
                        text: self.expanded_assignment(value)?,
                        append: *append,
                    });
                }
            }
        }
        Ok(writes)
    }

    fn expand_pairs(
        &mut self,
        name: &str,
        items: &[ListItem],
    ) -> Result<Vec<Write>, CommandFailure> {
        let mut texts = Vec::new();
        for item in items {
            match item {
                ListItem::Plain(word) => texts.push(self.expanded_assignment(word)?),
                ListItem::Keyed { .. } => {
                    return Err(CommandFailure::Fatal(FatalError::Unsupported(format!(
                        "{name}: a table's list holds `[key]=value` items or `key value` pairs, not both"
                    ))));
                }
            }
        }
        let mut texts = texts.into_iter();
        Ok(std::iter::from_fn(|| {
            Some(Write {
                at: Some(Spot::Key(texts.next()?)),
                text: texts.next().unwrap_or_default(),
                append: false,
            })
        })
        .collect())
    }

    pub(super) fn write_items(
        &mut self,
        name: &str,
        writes: impl IntoIterator<Item = Write>,
        append: bool,
    ) -> Result<(), CommandFailure> {
        self.with_binding(name, |budget, slot| {
            write_slot(budget, slot, name, writes, append)
        })
    }
}

pub(super) fn write_slot(
    budget: &mut Budget,
    slot: &mut Option<Binding>,
    name: &str,
    writes: impl IntoIterator<Item = Write>,
    append: bool,
) -> Result<(), CommandFailure> {
    if let Some(Binding::Table(table)) = slot {
        if !append {
            *table = Table::default();
        }
        return table.write(name, writes, budget);
    }
    if !append {
        *slot = None;
    }
    Shape::List.apply(slot)?;
    match slot {
        Some(Binding::Indexed(array)) => array.write(name, writes, budget),
        Some(Binding::Scalar(_) | Binding::Table(_) | Binding::Live(_)) | None => Ok(()),
    }
}

impl Table {
    fn write(
        &mut self,
        name: &str,
        writes: impl IntoIterator<Item = Write>,
        budget: &mut Budget,
    ) -> Result<(), CommandFailure> {
        for write in writes {
            let key = match write.at {
                Some(Spot::Key(key)) if !key.is_empty() => key,
                Some(Spot::Index(index)) => index.to_string(),
                Some(Spot::Key(_)) | None => return Err(bad_subscript(name, "")),
            };
            self.put(budget, key, write.text, write.append)?;
        }
        Ok(())
    }

    pub(super) fn put_bare(
        &mut self,
        budget: &mut Budget,
        text: String,
        append: bool,
    ) -> Result<(), LimitExceeded> {
        self.put(budget, BARE_KEY.to_owned(), text, append)
    }

    fn put(
        &mut self,
        budget: &mut Budget,
        key: String,
        text: String,
        append: bool,
    ) -> Result<(), LimitExceeded> {
        budget.charge_step()?;
        let entry = self.0.entry(key).or_default();
        if append {
            entry.push_str(&text);
        } else {
            *entry = text;
        }
        Ok(())
    }

    pub(super) fn remove(&mut self, key: &str) {
        self.0.shift_remove(key);
    }
}

impl Array {
    fn write(
        &mut self,
        name: &str,
        writes: impl IntoIterator<Item = Write>,
        budget: &mut Budget,
    ) -> Result<(), CommandFailure> {
        let mut next = self.items.len();
        for write in writes {
            let index = match write.at {
                Some(Spot::Index(index)) => resolve(name, index, self.items.len())?,
                Some(Spot::Key(key)) => return Err(bad_subscript(name, key)),
                None => next,
            };
            self.put(budget, index, write.text, write.append)?;
            next = index.saturating_add(1);
        }
        Ok(())
    }

    pub(super) fn clear(&mut self, index: usize) {
        if self.items.get_mut(index).and_then(Option::take).is_none() {
            return;
        }
        self.count -= 1;
        // An append goes after the last slot, so empty slots at the end must go.
        let kept = self
            .items
            .iter()
            .rposition(Option::is_some)
            .map_or(0, |last| last + 1);
        self.items.truncate(kept);
    }

    pub(super) fn put(
        &mut self,
        budget: &mut Budget,
        index: usize,
        text: String,
        append: bool,
    ) -> Result<(), LimitExceeded> {
        let Self { items, count } = self;
        budget.charge_step()?;
        if let Some(current) = items.get_mut(index) {
            match current {
                Some(existing) if append => existing.push_str(&text),
                Some(_) | None => {
                    *count += usize::from(current.is_none());
                    *current = Some(text);
                }
            }
        } else {
            let holes = index - items.len();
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
