use std::str::Chars;

use thiserror::Error;

use super::EXTENDED_PATTERN_MAX_BYTES;

const CLASS_NAMES: &[&str] = &[
    "alnum", "alpha", "blank", "cntrl", "digit", "graph", "lower", "print", "punct", "space",
    "upper", "xdigit",
];

#[derive(Debug, Error, PartialEq)]
pub(crate) enum Refusal {
    #[error(
        "uses the back-reference `\\{0}`, which is not supported; split the line with `awk` and compare its parts there"
    )]
    BackReference(char),
    #[error("uses `\\d`, which is not supported in a basic pattern; write `[0-9]` for a digit")]
    Digit,
    #[error("uses `\\t`, which is not supported in a basic pattern; use `-E`, where it is a tab")]
    Tab,
    #[error(
        "uses `\\{0}`, which is not supported in a basic pattern; write `{0}` for the character itself"
    )]
    Escape(char),
    #[error("ends in a lone `\\`; write `\\\\` for the character itself")]
    TrailingBackslash,
    #[error("opens a group with `\\(` that nothing closes; write `(` for the character itself")]
    UnclosedGroup,
    #[error("closes a group with `\\)` that nothing opens; write `)` for the character itself")]
    UnopenedGroup,
    #[error(
        "has a `\\{{` that starts no count such as `\\{{2\\}}` or `\\{{2,5\\}}`; write `{{` for the character itself"
    )]
    Count,
    #[error("opens a `[` that nothing closes; write `\\[` for the character itself")]
    UnclosedBracket,
    #[error("has `[:{0}:]` outside a bracket; write `[[:{0}:]]`")]
    BareClass(String),
    #[error("names the class `[:{0}:]`, which does not exist; the classes are {names}", names = CLASS_NAMES.join(" "))]
    ClassName(String),
    #[error("uses `[{0}` inside a bracket, which is not supported; name the characters themselves")]
    Collation(char),
    #[error(
        "takes the patterns with an operator such as `.` or `*` past {EXTENDED_PATTERN_MAX_BYTES} bytes together, which is the limit; use `grep -F` for plain text"
    )]
    TooLong,
    #[error("has a range in a bracket that does not run from one character up to another")]
    Range,
}

pub(crate) struct Plain {
    pub(crate) needle: String,
    pub(crate) anchored_start: bool,
    pub(crate) anchored_end: bool,
}

pub(crate) struct Basic {
    pub(crate) extended: String,
    pub(crate) plain: Option<Plain>,
}

#[derive(Clone, Copy)]
enum Before {
    Start,
    Anchor,
    Atom,
}

impl Before {
    fn starts(self) -> bool {
        match self {
            Self::Start => true,
            Self::Anchor | Self::Atom => false,
        }
    }

    fn repeats(self) -> bool {
        match self {
            Self::Atom => true,
            Self::Start | Self::Anchor => false,
        }
    }
}

struct Translation {
    extended: String,
    plain: Option<Plain>,
    before: Before,
    ignore_case: bool,
}

impl Translation {
    fn operator(&mut self, extended: &str, leaves: Before) {
        self.extended.push_str(extended);
        self.plain = None;
        self.before = leaves;
    }

    fn anchor(&mut self, extended: char, set: impl FnOnce(&mut Plain)) {
        self.extended.push(extended);
        if let Some(plain) = &mut self.plain {
            set(plain);
        }
        self.before = Before::Anchor;
    }

    fn literal(&mut self, character: char) {
        // The engine folds only ASCII.
        if self.ignore_case && !character.is_ascii() {
            self.extended.push('[');
            push_range(&mut self.extended, character, character, true);
            self.extended.push(']');
        } else {
            push_escaped(&mut self.extended, character);
        }
        if let Some(plain) = &mut self.plain {
            plain.needle.push(character);
        }
        self.before = Before::Atom;
    }
}

pub(crate) fn translate(
    pattern: &str,
    ignore_case: bool,
    used_bytes: usize,
) -> Result<Basic, Refusal> {
    let fits = used_bytes + pattern.len() <= EXTENDED_PATTERN_MAX_BYTES;
    let mut to = Translation {
        extended: String::with_capacity(pattern.len()),
        plain: Some(Plain {
            needle: String::with_capacity(pattern.len()),
            anchored_start: false,
            anchored_end: false,
        }),
        before: Before::Start,
        ignore_case,
    };
    let mut open_groups = 0_usize;
    let mut chars = pattern.chars();
    while let Some(character) = chars.next() {
        match character {
            '^' if to.before.starts() => to.anchor('^', |plain| plain.anchored_start = true),
            '$' if ends_here(chars.as_str()) => to.anchor('$', |plain| plain.anchored_end = true),
            '.' => to.operator(".", Before::Atom),
            '*' if to.before.repeats() => to.operator("*", Before::Atom),
            // Before the bracket is read: folding the case of many wide ranges is slow.
            '[' if !fits => return Err(Refusal::TooLong),
            '[' => {
                let class = bracket(&mut chars, ignore_case)?;
                to.operator(&class, Before::Atom);
            }
            '\\' => match chars.next().ok_or(Refusal::TrailingBackslash)? {
                '(' => {
                    open_groups += 1;
                    to.operator("(", Before::Start);
                }
                ')' => {
                    open_groups = open_groups.checked_sub(1).ok_or(Refusal::UnopenedGroup)?;
                    to.operator(")", Before::Atom);
                }
                '|' => to.operator("|", Before::Start),
                '+' if to.before.repeats() => to.operator("+", Before::Atom),
                // After another repetition the engine reads `?` as "match as little as possible".
                '?' if to.before.repeats() => to.operator("{0,1}", Before::Atom),
                '{' if to.before.repeats() => {
                    let count = count(&mut chars)?;
                    to.operator(&count, Before::Atom);
                }
                '`' => to.operator("\\A", Before::Anchor),
                '\'' => to.operator("\\z", Before::Anchor),
                'b' => to.operator("\\b", Before::Anchor),
                'B' => to.operator("\\B", Before::Anchor),
                '<' => to.operator("\\<", Before::Anchor),
                '>' => to.operator("\\>", Before::Anchor),
                'w' => to.operator("\\w", Before::Atom),
                'W' => to.operator("\\W", Before::Atom),
                's' => to.operator("\\s", Before::Atom),
                'S' => to.operator("\\S", Before::Atom),
                digit @ '1'..='9' => return Err(Refusal::BackReference(digit)),
                'd' => return Err(Refusal::Digit),
                't' => return Err(Refusal::Tab),
                other if other.is_ascii_alphanumeric() => return Err(Refusal::Escape(other)),
                other => to.literal(other),
            },
            other => to.literal(other),
        }
    }
    if to.plain.is_none() && !fits {
        return Err(Refusal::TooLong);
    }
    if open_groups > 0 {
        return Err(Refusal::UnclosedGroup);
    }
    Ok(Basic {
        extended: to.extended,
        plain: to.plain,
    })
}

fn ends_here(rest: &str) -> bool {
    rest.is_empty() || rest.starts_with("\\)") || rest.starts_with("\\|")
}

fn count(chars: &mut Chars<'_>) -> Result<String, Refusal> {
    let (count, rest) = chars.as_str().split_once("\\}").ok_or(Refusal::Count)?;
    let digits = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
    let extended = match count.split_once(',') {
        Some((least, most)) if digits(least) && digits(most) => {
            let least = if least.is_empty() { "0" } else { least };
            format!("{{{least},{most}}}")
        }
        None if digits(count) && !count.is_empty() => format!("{{{count}}}"),
        Some(_) | None => return Err(Refusal::Count),
    };
    *chars = rest.chars();
    Ok(extended)
}

fn bracket(chars: &mut Chars<'_>, ignore_case: bool) -> Result<String, Refusal> {
    let body = chars.as_str();
    let mut class = String::from("[");
    if let Some(rest) = body.strip_prefix('^') {
        class.push('^');
        *chars = rest.chars();
    }
    let members = chars.as_str();
    let mut first = true;
    loop {
        let character = chars.next().ok_or(Refusal::UnclosedBracket)?;
        if character == ']' && !first {
            break;
        }
        first = false;
        let end_of_range = |chars: &mut Chars<'_>| {
            let end = chars.as_str().strip_prefix('-')?.chars().next()?;
            (end != ']').then(|| chars.nth(1)).flatten()
        };
        if let Some(name) = class_name(character, chars)? {
            class.push_str("[:");
            class.push_str(name);
            class.push_str(":]");
            if end_of_range(chars).is_some() {
                return Err(Refusal::Range);
            }
            continue;
        }
        let end = match end_of_range(chars) {
            None => character,
            Some(end) => match class_name(end, chars)? {
                None if character <= end => end,
                None | Some(_) => return Err(Refusal::Range),
            },
        };
        push_range(&mut class, character, end, ignore_case);
    }
    let members = &members[..members.len() - chars.as_str().len() - 1];
    if let Some(name) = members
        .strip_prefix(':')
        .and_then(|rest| rest.strip_suffix(':'))
        && !name.is_empty()
        && name.bytes().all(|byte| byte.is_ascii_alphabetic())
    {
        return Err(Refusal::BareClass(name.to_owned()));
    }
    class.push(']');
    Ok(class)
}

fn class_name<'a>(opening: char, chars: &mut Chars<'a>) -> Result<Option<&'a str>, Refusal> {
    if opening != '[' {
        return Ok(None);
    }
    let rest = chars.as_str();
    if let Some(kind) = rest.chars().next().filter(|kind| ['.', '='].contains(kind)) {
        return Err(Refusal::Collation(kind));
    }
    let Some(rest) = rest.strip_prefix(':') else {
        return Ok(None);
    };
    let (name, rest) = rest.split_once(":]").ok_or(Refusal::UnclosedBracket)?;
    if !CLASS_NAMES.contains(&name) {
        return Err(Refusal::ClassName(name.to_owned()));
    }
    *chars = rest.chars();
    Ok(Some(name))
}

fn push_escaped(extended: &mut String, character: char) {
    if character.is_ascii_punctuation() && !['<', '>'].contains(&character) {
        extended.push('\\');
    }
    extended.push(character);
}

fn push_range(class: &mut String, start: char, end: char, ignore_case: bool) {
    let mut push = |start, end| {
        push_escaped(class, start);
        if start != end {
            class.push('-');
            push_escaped(class, end);
        }
    };
    push(start, end);
    if !ignore_case {
        return;
    }
    // No character past this has a case.
    let cased = start..=end.min('\u{1ffff}');
    let mut run: Option<(char, char)> = None;
    for other in cased.flat_map(other_cases) {
        if (start..=end).contains(&other) {
            continue;
        }
        run = match run {
            Some((first, last)) if u32::from(last) + 1 == u32::from(other) => Some((first, other)),
            Some((first, last)) => {
                push(first, last);
                Some((other, other))
            }
            None => Some((other, other)),
        };
    }
    if let Some((first, last)) = run {
        push(first, last);
    }
}

fn other_cases(character: char) -> impl Iterator<Item = char> {
    fn single(mut mapped: impl ExactSizeIterator<Item = char>) -> Option<char> {
        (mapped.len() == 1).then(|| mapped.next()).flatten()
    }
    let upper = single(character.to_uppercase());
    let lower_of_upper = upper.and_then(|upper| single(upper.to_lowercase()));
    [single(character.to_lowercase()), upper, lower_of_upper]
        .into_iter()
        .flatten()
        .filter(move |other| *other != character)
}
