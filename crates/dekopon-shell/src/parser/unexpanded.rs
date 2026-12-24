use crate::ast::{Word, WordPart};

#[derive(Clone, Copy, PartialEq)]
enum Unit {
    Bare(char),
    Protected,
}

fn units(word: &Word) -> Vec<Unit> {
    word.parts
        .iter()
        .flat_map(|part| {
            let (bare, protected) = match part {
                WordPart::Literal(text) => (text.as_str(), None),
                WordPart::Asset(_)
                | WordPart::SingleQuoted(_)
                | WordPart::DoubleQuoted(_)
                | WordPart::Parameter(_)
                | WordPart::CommandSubstitution(_)
                | WordPart::Arithmetic(_) => ("", Some(Unit::Protected)),
            };
            bare.chars().map(Unit::Bare).chain(protected)
        })
        .collect()
}

pub(super) fn is_file_pattern(word: &Word) -> bool {
    let units = units(word);
    let opened = units.iter().position(|unit| *unit == Unit::Bare('['));
    let closed = units.iter().rposition(|unit| *unit == Unit::Bare(']'));
    units
        .iter()
        .any(|unit| matches!(unit, Unit::Bare('*' | '?')))
        || opened
            .zip(closed)
            .is_some_and(|(opened, closed)| closed > opened + 1)
}

pub(super) fn has_brace_expansion(word: &Word) -> bool {
    let units = units(word);
    if !units.contains(&Unit::Bare('{')) {
        return false;
    }
    let closes = brace_closes(&units);
    let mut segment = 0;
    let mut index = 0;
    while index < units.len() {
        // Bash skips a `{}` that starts the text, so `{},a}` is text and `x{},a}` is not.
        let skipped = index == segment && units.get(index + 1) == Some(&Unit::Bare('}'));
        let Some(close) = closes[index].filter(|_| !skipped) else {
            index += 1;
            continue;
        };
        let inside = &units[index + 1..close];
        if inside.contains(&Unit::Bare(',')) || is_sequence(inside) {
            return true;
        }
        index = close + 1;
        segment = index;
    }
    false
}

#[derive(Default)]
struct Level {
    separated: Vec<usize>,
    plain: Vec<usize>,
}

fn join(into: &mut Vec<usize>, mut from: Vec<usize>) {
    if into.len() < from.len() {
        std::mem::swap(into, &mut from);
    }
    into.append(&mut from);
}

// As in Bash, a brace closes at the first `}` of its own level after a `,` or `..` there; an
// earlier `}` is text. One pass serves every opening brace, so a run of them stays linear.
fn brace_closes(units: &[Unit]) -> Vec<Option<usize>> {
    let mut closes = vec![None; units.len()];
    let mut levels: Vec<Level> = Vec::new();
    for (index, unit) in units.iter().enumerate() {
        let separator = match unit {
            Unit::Bare('{') => {
                levels.push(Level {
                    plain: vec![index],
                    ..Level::default()
                });
                false
            }
            Unit::Bare('}') => {
                if let Some(level) = levels.last_mut() {
                    for open in level.separated.drain(..) {
                        closes[open] = Some(index);
                    }
                }
                if levels.len() > 1
                    && let Some(inner) = levels.pop()
                    && let Some(outer) = levels.last_mut()
                {
                    join(&mut outer.plain, inner.plain);
                }
                false
            }
            Unit::Bare(',') => true,
            Unit::Bare('.') => {
                units.get(index + 1) == Some(&Unit::Bare('.'))
                    && units.get(index + 2) != Some(&Unit::Bare('}'))
            }
            Unit::Bare(_) | Unit::Protected => false,
        };
        if separator && let Some(level) = levels.last_mut() {
            join(&mut level.separated, std::mem::take(&mut level.plain));
        }
    }
    closes
}

fn is_sequence(inside: &[Unit]) -> bool {
    let Some(text) = inside
        .iter()
        .map(|unit| match unit {
            Unit::Bare(character) => Some(*character),
            Unit::Protected => None,
        })
        .collect::<Option<String>>()
    else {
        return false;
    };
    let number = |text: &str| text.parse::<i64>().is_ok();
    let letter = |text: &str| matches!(text.as_bytes(), [byte] if byte.is_ascii_alphabetic());
    let ends = |from: &str, to: &str| number(from) && number(to) || letter(from) && letter(to);
    match text.split("..").collect::<Vec<_>>().as_slice() {
        [from, to] => ends(from, to),
        [from, to, step] => ends(from, to) && number(step),
        _ => false,
    }
}
