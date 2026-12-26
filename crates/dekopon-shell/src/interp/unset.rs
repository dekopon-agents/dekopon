use std::sync::Arc;

use dekopon_process::{ExitCode, LimitExceeded};

use super::{
    Binding, CommandFailure, Evaluator, FrameKind, TextAccess, Word,
    array::{self, SubscriptText, item_name},
    is_variable_name,
};
use crate::{ast::WordPart, builtins::CommandResult};

#[derive(Clone, Copy)]
enum Kind {
    Either,
    Function,
    Variable,
}

enum Target<'a> {
    Name(&'a str),
    Element { name: &'a str, subscript: &'a str },
}

impl<'a> Target<'a> {
    fn parse(kind: Kind, text: &'a str) -> Result<Self, CommandFailure> {
        if is_variable_name(text) {
            return Ok(Self::Name(text));
        }
        match (kind, item_name(text)) {
            (Kind::Either | Kind::Variable, Some((name, subscript))) => {
                Ok(Self::Element { name, subscript })
            }
            (Kind::Function, _) => Err(CommandFailure::usage(format!(
                "unset: {text:?} is not a valid function name"
            ))),
            (Kind::Either | Kind::Variable, None) => Err(CommandFailure::usage(format!(
                "unset: {text:?} is not a valid name; write `unset NAME` or `unset 'NAME[INDEX or KEY]'`"
            ))),
        }
    }
}

fn parse(arguments: &[String]) -> Result<(Kind, Vec<Target<'_>>), CommandFailure> {
    let mut kind = Kind::Either;
    let mut names = arguments;
    while let [flag, rest @ ..] = names
        && flag.starts_with('-')
    {
        names = rest;
        kind = match (flag.as_str(), kind) {
            ("--", _) => break,
            ("-f", Kind::Either | Kind::Function) => Kind::Function,
            ("-v", Kind::Either | Kind::Variable) => Kind::Variable,
            _ => {
                return Err(CommandFailure::usage(format!(
                    "unset: option {flag:?} is not supported here; this shell has only `unset [-f | -v] NAME...`"
                )));
            }
        };
    }
    let targets = names
        .iter()
        .map(|name| Target::parse(kind, name))
        .collect::<Result<_, _>>()?;
    Ok((kind, targets))
}

impl Evaluator<'_> {
    pub(super) fn run_unset(
        &mut self,
        arguments: &[String],
    ) -> Result<CommandResult, CommandFailure> {
        let (kind, targets) = parse(arguments)?;
        let mut status = ExitCode::SUCCESS;
        for target in targets {
            match target {
                Target::Element { name, subscript } => {
                    if !self.unset_element(name, subscript)? {
                        self.write_line(&format!(
                            "dekopon-shell: unset: {name}: not an array variable"
                        ));
                        status = ExitCode::FAILURE;
                    }
                }
                Target::Name(name) => match kind {
                    Kind::Variable => self.unset_variable(name),
                    Kind::Either if self.declared(name) => self.unset_variable(name),
                    Kind::Either | Kind::Function => {
                        self.functions.remove(name);
                        self.function_names.remove(name);
                    }
                },
            }
        }
        Ok(CommandResult::status(status))
    }

    fn unset_variable(&mut self, name: &str) {
        let Some(index) = self
            .frames
            .iter()
            .rposition(|frame| frame.locals.contains_key(name))
        else {
            Arc::make_mut(&mut self.globals).remove(name);
            return;
        };
        let current = self.frames[index].kind == FrameKind::Function
            && !self.frames[index + 1..]
                .iter()
                .any(|frame| frame.kind == FrameKind::Function);
        let frame = &mut self.frames[index];
        if current {
            frame.locals.insert(name.to_owned(), None);
        } else {
            frame.locals.remove(name);
        }
    }

    fn unset_element(&mut self, name: &str, subscript: &str) -> Result<bool, CommandFailure> {
        if self.is_table(name) {
            if let Some(key) = self.stored_key(name, subscript, SubscriptText::Quoted)? {
                self.budget.charge_step()?;
                self.with_binding::<LimitExceeded>(name, |_, slot| {
                    if let Some(Binding::Table(table)) = slot {
                        table.remove(&key);
                    }
                    Ok(())
                })?;
            }
            return Ok(true);
        }
        if let "@" | "*" = subscript {
            return Err(CommandFailure::usage(format!(
                "unset: {name}[{subscript}] is not supported; empty the whole array with `{name}=()`"
            )));
        }
        let word = Word {
            parts: vec![WordPart::SingleQuoted(subscript.to_owned())],
        };
        let index = self.subscript(name, &word, Some(TextAccess::Remove))?;
        match self.binding(name) {
            None | Some(Binding::Table(_)) => Ok(true),
            Some(Binding::Scalar(_) | Binding::Live(_)) if index == 0 => {
                self.unset_variable(name);
                Ok(true)
            }
            Some(Binding::Scalar(_) | Binding::Live(_)) => Ok(false),
            Some(Binding::Indexed(array)) => {
                let index = array::resolve(name, index, array.items.len())?;
                self.budget.charge_step()?;
                self.with_binding::<LimitExceeded>(name, |_, slot| {
                    match slot {
                        Some(Binding::Indexed(array)) => array.clear(index),
                        Some(Binding::Scalar(_) | Binding::Table(_) | Binding::Live(_)) | None => {}
                    }
                    Ok(())
                })?;
                Ok(true)
            }
        }
    }
}
