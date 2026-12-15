use std::error::Error;

use crate::attribute::{TRUNCATION_MARKER, bounded_attribute};

pub fn error_chain(error: &dyn Error) -> String {
    let mut rendered = error.to_string();
    let mut source = error.source();
    while let Some(current) = source {
        rendered.push_str(": ");
        rendered.push_str(&current.to_string());
        source = current.source();
    }
    rendered
}

#[must_use]
pub fn cause_chain(error: &(dyn Error + 'static)) -> String {
    bounded_attribute(&without_addresses(&safe_chain(error))).into_owned()
}

fn safe_chain(error: &(dyn Error + 'static)) -> String {
    let own = match error.downcast_ref::<serde_json::Error>() {
        // Serde quotes the value it refused, which can be message text or a credential.
        Some(json) if json.is_data() => format!(
            "JSON value of the wrong type or shape at line {} column {}",
            json.line(),
            json.column()
        ),
        Some(_) | None => error.to_string(),
    };
    let Some(source) = error.source() else {
        return own;
    };
    let cause = safe_chain(source);
    let quoted = source.to_string();
    // A wrapper that prints its source would repeat the text the source's own rendering removed.
    if !quoted.is_empty() && own.contains(&quoted) {
        own.replacen(&quoted, &cause, 1)
    } else {
        format!("{own}: {cause}")
    }
}

fn without_addresses(text: &str) -> String {
    let mut kept = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(separator) = rest.find("://") {
        let scheme = rest[..separator]
            .trim_end_matches(|character: char| {
                character.is_ascii_alphanumeric() || matches!(character, '+' | '-' | '.')
            })
            .len();
        let address = &rest[scheme..];
        let end = address
            .find(|character: char| character.is_whitespace() || character == '"')
            .unwrap_or(address.len());
        let end = address[..end]
            .trim_end_matches([')', ']', '>', '\'', '`', ',', ';', ':', '.', '\\'])
            .len()
            .max(separator - scheme + "://".len());
        kept.push_str(&rest[..scheme]);
        kept.push_str("[address]");
        rest = &address[end..];
    }
    kept.push_str(rest);
    kept
}

pub const MAX_RENDERED_PROBLEMS: usize = 8;
pub const MAX_PROBLEM_BYTES: usize = 512;

#[must_use]
pub fn bounded_problems(problems: impl ExactSizeIterator<Item = String>) -> String {
    let total = problems.len();
    let mut rendered = problems
        .take(MAX_RENDERED_PROBLEMS)
        .map(|problem| {
            if problem.len() <= MAX_PROBLEM_BYTES {
                return problem;
            }
            let cut = problem.floor_char_boundary(MAX_PROBLEM_BYTES - TRUNCATION_MARKER.len());
            format!("{}{TRUNCATION_MARKER}", &problem[..cut])
        })
        .collect::<Vec<_>>();
    if let Some(more) = total
        .checked_sub(MAX_RENDERED_PROBLEMS)
        .filter(|more| *more > 0)
    {
        rendered.push(format!("and {more} more"));
    }
    rendered.join("; ")
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::{MAX_PROBLEM_BYTES, bounded_problems, cause_chain, error_chain};

    #[derive(Debug, thiserror::Error)]
    #[error("accepting a connection failed")]
    struct Wrapper(#[source] io::Error);

    #[test]
    fn refusal_renders_eight_bounded_problems_and_the_remaining_count() {
        let long = "界".repeat(300);
        let problems = std::iter::once(long)
            .chain((1..10).map(|index| format!("problem #{index}")))
            .collect::<Vec<_>>();
        let rendered = bounded_problems(problems.into_iter());
        let parts = rendered.split("; ").collect::<Vec<_>>();
        assert_eq!(parts.len(), 9);
        assert!(parts[0].len() <= MAX_PROBLEM_BYTES);
        assert!(parts[0].ends_with("…[truncated]"));
        assert_eq!(parts[7], "problem #7");
        assert_eq!(parts[8], "and 2 more");
    }

    #[derive(Debug, thiserror::Error)]
    #[error("{context}: {source}")]
    struct Quoting {
        context: &'static str,
        source: Box<dyn std::error::Error + Send + Sync>,
    }

    fn quoting(
        context: &'static str,
        source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Quoting {
        Quoting {
            context,
            source: source.into(),
        }
    }

    #[test]
    fn a_logged_cause_is_printed_once_however_its_wrappers_print_it() {
        let error = quoting(
            "reply failed",
            quoting("upload failed", Wrapper(io::Error::other("reset by peer"))),
        );
        assert_eq!(
            cause_chain(&error),
            "reply failed: upload failed: accepting a connection failed: reset by peer"
        );
    }

    #[test]
    fn a_logged_cause_omits_every_address_and_keeps_the_text_around_it() {
        for (text, expected) in [
            (
                "error for url (https://files.example.com/a)b?sig=secret): reset by peer",
                "error for url ([address]): reset by peer",
            ),
            (
                "could not reach \"wss://example.com/link?ticket=secret\", then http://[::1]:80/x.",
                "could not reach \"[address]\", then [address].",
            ),
            ("needs https://", "needs [address]"),
            ("é://secret and gopher://secret", "é[address] and [address]"),
            ("no address: just a colon", "no address: just a colon"),
        ] {
            assert_eq!(
                cause_chain(&quoting("request failed", io::Error::other(text))),
                format!("request failed: {expected}")
            );
        }
    }

    #[test]
    fn a_logged_json_cause_names_the_position_and_never_the_value() {
        let refused = serde_json::from_str::<u32>("\"meet me at noon\"").unwrap_err();
        assert!(refused.to_string().contains("meet me at noon"));
        assert_eq!(
            cause_chain(&quoting("invalid reply", refused)),
            "invalid reply: JSON value of the wrong type or shape at line 1 column 17"
        );
        let cut = serde_json::from_str::<Vec<u32>>("[1,").unwrap_err();
        let expected = format!("invalid reply: {cut}");
        assert_eq!(cause_chain(&quoting("invalid reply", cut)), expected);
    }

    #[test]
    fn renders_the_wrapper_and_its_cause() {
        let rendered = error_chain(&Wrapper(io::Error::other("too many open files")));
        assert_eq!(
            rendered,
            "accepting a connection failed: too many open files"
        );
    }
}
