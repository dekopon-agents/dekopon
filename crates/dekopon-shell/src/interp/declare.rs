use std::sync::Arc;

use dekopon_process::{ExitCode, LimitExceeded};

use super::{
    Assigned, Assignment, Binding, Budget, CommandFailure, CommandResult, Evaluator, FatalError,
    FrameKind,
    array::{Shape, Write, write_slot},
    is_variable_name, unsupported_option,
};

struct Declaration<'a> {
    shape: Option<Shape>,
    operands: &'a [String],
}

pub(super) struct DeclaredList {
    name: String,
    writes: Vec<Write>,
    append: bool,
}

fn instead(flag: char) -> &'static str {
    match flag {
        'i' => "is not supported; work the number out, as in `n=$(( n + 1 ))`",
        'r' => "is not supported: nothing here is read-only; leave it out",
        'x' => {
            "is not supported: there is no environment to export into; pass the value to the command as an argument"
        }
        'n' => "is not supported: no name can stand for another; use the variable's own name",
        'p' => {
            "is not supported; print text with `echo \"$NAME\"` and a table with `for k in \"${!NAME[@]}\"; do echo \"$k=${NAME[$k]}\"; done`"
        }
        'g' => "is not supported; declare the name outside the function, then set it inside",
        'f' | 'F' => "is not supported: functions can't be listed; call one by its name",
        'l' | 'u' => "is not supported; change case with awk's `tolower` and `toupper`",
        _ => "is not an option",
    }
}

fn parse<'a>(command: &str, arguments: &'a [String]) -> Result<Declaration<'a>, CommandFailure> {
    let mut shape = None;
    let mut operands = arguments;
    let form = format!(
        "This shell has `{command} [-a | -A] NAME[=VALUE]...`: -a is a list, -A a table, as in `{command} -A price=([tea]=3)`"
    );
    while let [flag, rest @ ..] = operands
        && flag.len() > 1
        && flag.starts_with(['-', '+'])
    {
        operands = rest;
        if flag == "--" {
            break;
        }
        if flag.starts_with("--") {
            return Err(unsupported_option(format!(
                "{command}: `{flag}` is not an option. {form}"
            )));
        }
        for letter in flag.chars().skip(1) {
            shape = Some(match letter {
                'a' if flag.starts_with('-') && shape != Some(Shape::Table) => Shape::List,
                'A' if flag.starts_with('-') => Shape::Table,
                'a' | 'A' if flag.starts_with('+') => {
                    return Err(unsupported_option(format!(
                        "{command}: `{flag}` is not supported; start over with `unset NAME`. {form}"
                    )));
                }
                'a' => Shape::Table,
                other => {
                    return Err(unsupported_option(format!(
                        "{command}: `-{other}` {}. {form}",
                        instead(other)
                    )));
                }
            });
        }
    }
    if operands.is_empty() {
        return Err(unsupported_option(format!(
            "{command}: no variable is named. {form}"
        )));
    }
    Ok(Declaration { shape, operands })
}

impl Evaluator<'_> {
    pub(super) fn in_function(&self) -> bool {
        self.function_frame().is_some()
    }

    fn function_frame(&self) -> Option<usize> {
        self.frames
            .iter()
            .rposition(|frame| frame.kind == FrameKind::Function)
    }

    fn declared_binding(&self, name: &str) -> Option<&Binding> {
        match self.function_frame() {
            Some(index) => self.frames[index].locals.get(name)?.as_ref(),
            None => self.globals.get(name),
        }
    }

    fn with_declared<E: From<LimitExceeded>>(
        &mut self,
        name: &str,
        change: impl FnOnce(&mut Budget, &mut Option<Binding>) -> Result<(), E>,
    ) -> Result<(), E> {
        let Some(index) = self.function_frame() else {
            return self.with_global(name, change);
        };
        let prefix = self
            .frames
            .iter()
            .rev()
            .find(|frame| frame.locals.contains_key(name))
            .filter(|frame| frame.kind == FrameKind::Prefix)
            .and_then(|frame| frame.locals.get(name).cloned());
        let locals = &mut self.frames[index].locals;
        if let Some(value) = prefix {
            locals.insert(name.to_owned(), value);
        }
        change(
            &mut self.budget,
            locals.entry(name.to_owned()).or_insert(None),
        )
    }

    // As in Bash, a list is worked out before its name is made local, so
    // `local a=("${a[@]}" more)` reads the outer one.
    pub(super) fn expand_declared(
        &mut self,
        argv: &[crate::Arg],
        lists: &[Assignment],
    ) -> Result<Vec<DeclaredList>, CommandFailure> {
        let (Some((command, arguments)), false) = (argv.split_first(), lists.is_empty()) else {
            return Ok(Vec::new());
        };
        let command = command.to_string();
        if command == "local" && !self.in_function() {
            return Ok(Vec::new());
        }
        let arguments: Vec<_> = arguments.iter().map(ToString::to_string).collect();
        let shape = parse(&command, &arguments)?.shape;
        let mut declared = Vec::new();
        for list in lists {
            let name = &list.name;
            let current = self.declared_binding(name);
            if let Some(clash) = shape.and_then(|shape| shape.clash(name, current)) {
                return Err(CommandFailure::Fatal(FatalError::Assertion(clash)));
            }
            let table = shape == Some(Shape::Table) || current.is_some_and(Binding::is_table);
            let shape = if table { Shape::Table } else { Shape::List };
            let Assigned::List(items) = &list.value else {
                continue;
            };
            declared.push(DeclaredList {
                name: name.clone(),
                writes: self.expand_items(name, items, shape)?,
                append: list.append,
            });
        }
        Ok(declared)
    }

    pub(super) fn write_declared(
        &mut self,
        lists: Vec<DeclaredList>,
    ) -> Result<(), CommandFailure> {
        for list in lists {
            self.with_declared(&list.name, |budget, slot| {
                write_slot(budget, slot, &list.name, list.writes, list.append)
            })?;
        }
        Ok(())
    }

    pub(super) fn run_declare(
        &mut self,
        command: &str,
        arguments: &[String],
    ) -> Result<CommandResult, CommandFailure> {
        let Declaration { shape, operands } = parse(command, arguments)?;
        let mut status = ExitCode::SUCCESS;
        for operand in operands {
            if let Err(failure) = self.declare(command, shape, operand) {
                status = self.absorb(failure).map_err(CommandFailure::Fatal)?;
            }
        }
        Ok(CommandResult::status(status))
    }

    fn declare(
        &mut self,
        command: &str,
        shape: Option<Shape>,
        operand: &str,
    ) -> Result<(), CommandFailure> {
        let (name, value) = match operand.split_once('=') {
            Some((name, value)) => (name, Some(value)),
            None => (operand, None),
        };
        let (name, append) = match (name.strip_suffix('+'), value) {
            (Some(name), Some(_)) => (name, true),
            (Some(_), None) | (None, _) => (name, false),
        };
        if !is_variable_name(name) {
            return Err(CommandFailure::failed(format!(
                "dekopon-shell: {command}: `{operand}': not a valid identifier; set one item on a line of its own, as in `name[key]=value`"
            )));
        }
        if let Some(shape) = shape {
            if let Some(clash) = shape.clash(name, self.declared_binding(name)) {
                return Err(CommandFailure::failed(format!(
                    "dekopon-shell: {command}: {clash}"
                )));
            }
            if value.is_some_and(|value| value.starts_with('(') && value.ends_with(')')) {
                return Err(unsupported_option(format!(
                    "{command}: {name}: a list in quotes or in a variable is only text; write its items here, as in `{command} -A {name}=([key]=value)`"
                )));
            }
        }
        self.with_declared(name, |budget, slot| {
            if let Some(shape) = shape {
                shape.apply(slot)?;
            }
            match value {
                Some(value) if append => super::append_bare(budget, slot, value.to_owned()),
                Some(value) => Ok(super::set_bare(budget, slot, value.to_owned())?),
                None => Ok(()),
            }
        })
    }

    pub(super) fn with_global<E: From<LimitExceeded>>(
        &mut self,
        name: &str,
        change: impl FnOnce(&mut Budget, &mut Option<Binding>) -> Result<(), E>,
    ) -> Result<(), E> {
        let globals = Arc::make_mut(&mut self.globals);
        let mut slot = globals.remove(name);
        let changed = change(&mut self.budget, &mut slot);
        if let Some(binding) = slot {
            globals.insert(name.to_owned(), binding);
        }
        changed
    }
}
