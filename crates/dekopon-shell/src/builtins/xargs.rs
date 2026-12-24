use std::{borrow::Cow, str::Chars};

use clap::{Arg, Command};

use super::{CommandFailure, parse_flags};
use crate::builtins::text::lines::parse_count;

pub(crate) const NAME: &str = "xargs";

macro_rules! flags {
    () => {
        "-I R -n 1"
    };
}

pub(crate) const HELP: &str = concat!(
    flags!(),
    "\n",
    "Makes one call at a time, one for each word of the input: `echo a b | xargs echo` prints two ",
    "lines. Bash without -n joins the words into one call; this never does, so a provider ",
    "command spends one capability call a word.\n",
    "Words end at blanks and newlines; quotes and backslashes are read as in GNU xargs.\n",
    "With -I each line is one call, and R in the command becomes the line as it is, quotes ",
    "included: `echo \"it's here\" | xargs -I {} echo '<{}>'`"
);

pub(crate) struct Template {
    words: Vec<String>,
    placeholder: Option<String>,
}

pub(crate) enum Pieces {
    Lines,
    Words { open: Option<String> },
}

impl Pieces {
    // An escaped newline leaves its word open for the next line, so a caller ends the input with "\n".
    pub(crate) fn next<'a>(
        &mut self,
        rest: &mut Chars<'a>,
    ) -> Result<Option<Cow<'a, str>>, CommandFailure> {
        let open = match self {
            Self::Lines => {
                let line = std::mem::replace(rest, "".chars()).as_str();
                let line = line.strip_suffix('\n').unwrap_or(line);
                let blank = line.trim_start_matches([' ', '\t']).is_empty();
                return Ok((!blank).then_some(Cow::Borrowed(line)));
            }
            Self::Words { open } => open,
        };
        while let Some(character) = rest.next() {
            match character {
                ' ' | '\t'..='\r' if open.is_none() => {}
                ' ' | '\t' | '\n' => return Ok(open.take().map(Cow::Owned)),
                '\'' | '"' => {
                    let word = open.get_or_insert_default();
                    loop {
                        match rest.next() {
                            Some(quoted) if quoted == character => break,
                            None | Some('\n') => return Err(unmatched(character)),
                            Some(quoted) => word.push(quoted),
                        }
                    }
                }
                '\\' => {
                    if let Some(escaped) = rest.next() {
                        open.get_or_insert_default().push(escaped);
                    }
                }
                plain => open.get_or_insert_default().push(plain),
            }
        }
        Ok(None)
    }

    pub(crate) fn open_bytes(&self) -> u64 {
        match self {
            Self::Lines | Self::Words { open: None } => 0,
            Self::Words { open: Some(word) } => word.len() as u64,
        }
    }
}

fn unmatched(quote: char) -> CommandFailure {
    let name = if quote == '"' { "double" } else { "single" };
    CommandFailure::failed(format!(
        "xargs: unmatched {name} quote ({quote}): quotes and backslashes are special in the input; \
         `xargs -I {{}} COMMAND {{}}` passes each line as it is"
    ))
}

pub(crate) fn parse(arguments: &[String]) -> Result<Template, CommandFailure> {
    let matches = parse_flags(
        Command::new(NAME)
            .arg(
                Arg::new("replace")
                    .short('I')
                    .long("replace")
                    .num_args(1)
                    .allow_hyphen_values(true),
            )
            .arg(Arg::new("count").short('n').num_args(1))
            .arg(
                Arg::new("command")
                    .required(true)
                    .num_args(1..)
                    .trailing_var_arg(true),
            ),
        arguments,
        NAME,
        flags!(),
    )?;
    let placeholder = matches.get_one::<String>("replace").cloned();
    if placeholder.as_deref() == Some("") {
        return Err(CommandFailure::usage(
            "xargs: the -I placeholder must not be empty",
        ));
    }
    if let Some(count) = matches.get_one::<String>("count")
        && parse_count(NAME, count)? != 1
    {
        return Err(CommandFailure::usage(
            "xargs: only -n 1 is supported; each word becomes one call",
        ));
    }
    let words = matches
        .get_many::<String>("command")
        .ok_or_else(|| CommandFailure::usage("xargs: a command is required"))?
        .cloned()
        .collect::<Vec<_>>();
    if let Some(command) = words.first()
        && command.starts_with('-')
    {
        return Err(CommandFailure::usage(format!(
            "xargs: expected a command, found flag {command}"
        )));
    }
    Ok(Template { words, placeholder })
}

impl Template {
    pub(crate) fn pieces(&self) -> Pieces {
        match self.placeholder {
            Some(_) => Pieces::Lines,
            None => Pieces::Words { open: None },
        }
    }

    pub(crate) fn expanded_bytes(&self, element: &str) -> Option<u64> {
        let mut total = 0u64;
        for word in &self.words {
            let length = match self.placeholder.as_deref() {
                Some(token) => {
                    let count = u64::try_from(word.matches(token).count()).ok()?;
                    let original = u64::try_from(word.len()).ok()?;
                    let removed = count.checked_mul(u64::try_from(token.len()).ok()?)?;
                    original
                        .checked_sub(removed)?
                        .checked_add(count.checked_mul(u64::try_from(element.len()).ok()?)?)?
                }
                None => u64::try_from(word.len()).ok()?,
            };
            total = total.checked_add(length)?;
        }
        if self.placeholder.is_none() {
            total = total.checked_add(u64::try_from(element.len()).ok()?)?;
        }
        Some(total)
    }

    pub(crate) fn expand(&self, element: Cow<'_, str>) -> Vec<String> {
        let mut invocation: Vec<String> = self
            .words
            .iter()
            .map(|word| match self.placeholder.as_deref() {
                Some(token) => word.replace(token, &element),
                None => word.clone(),
            })
            .collect();
        if self.placeholder.is_none() {
            invocation.push(element.into_owned());
        }
        invocation
    }
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn replacement_size_is_checked_before_expansion() {
        let words = vec!["-I".into(), "x".into(), "echo".into(), "xx".into()];
        let template = parse(&words).expect("template");
        assert_eq!(template.expanded_bytes("abc"), Some(10));
        assert_eq!(template.expand("abc".into()), ["echo", "abcabc"]);
    }

    #[test]
    fn child_flags_remain_child_words_after_attached_count() {
        let args = ["-n1", "grep", "-in", "P"].map(str::to_owned);
        let template = parse(&args).expect("child argv");
        assert_eq!(
            template.expand("needle".into()),
            ["grep", "-in", "P", "needle"]
        );
    }

    #[test]
    fn malformed_usage_is_refused() {
        for words in [
            vec![],
            vec!["-I"],
            vec!["-n", "5", "echo"],
            vec!["-P", "4", "echo"],
        ] {
            assert!(parse(&words.into_iter().map(str::to_owned).collect::<Vec<_>>()).is_err());
        }
    }
}
