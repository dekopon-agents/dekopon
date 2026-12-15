use std::{borrow::Cow, error::Error, fmt, ops::Deref};

use crate::attribute::{TRUNCATION_MARKER, bounded_attribute};

pub fn error_chain(error: &dyn Error) -> String {
    let mut rendered = error.to_string();
    let mut source = error.source();
    while let Some(current) = source {
        let text = current.to_string();
        // A wrapper that prints its source has already said it.
        if !rendered.ends_with(&text) {
            rendered.push_str(": ");
            rendered.push_str(&text);
        }
        source = current.source();
    }
    rendered
}

/// Text another party wrote, such as a provider's error body or a chat service's error
/// description. A person's screen shows it whole. A logged cause chain keeps it only when it is a
/// short lower-case code, because such text can echo the message or a credential it was sent.
#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
pub struct RemoteText(String);

impl RemoteText {
    #[must_use]
    pub const fn new(text: String) -> Self {
        Self(text)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// How a logged cause chain prints this text.
    #[must_use]
    pub fn logged(&self) -> Cow<'_, str> {
        if is_code(&self.0) {
            Cow::Borrowed(&self.0)
        } else {
            Cow::Owned(format!("[{} bytes of remote text]", self.0.len()))
        }
    }
}

const MAX_CODE_BYTES: usize = 64;
// Longer runs look like a key or a token rather than a word.
const MAX_CODE_SEGMENT_BYTES: usize = 24;

fn is_code(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= MAX_CODE_BYTES
        && text.split(['_', '-', '.']).all(|segment| {
            !segment.is_empty()
                && segment.len() <= MAX_CODE_SEGMENT_BYTES
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        })
}

impl Deref for RemoteText {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RemoteText {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for RemoteText {}

impl From<String> for RemoteText {
    fn from(text: String) -> Self {
        Self(text)
    }
}

impl From<&str> for RemoteText {
    fn from(text: &str) -> Self {
        Self(text.to_owned())
    }
}

impl PartialEq<str> for RemoteText {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for RemoteText {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

#[must_use]
pub fn cause_chain(error: &(dyn Error + 'static)) -> String {
    bounded_attribute(&without_addresses(&safe_chain(error))).into_owned()
}

fn safe_chain(error: &(dyn Error + 'static)) -> String {
    let own = safe_text(error);
    let Some(source) = error.source() else {
        return own;
    };
    let cause = safe_chain(source);
    // A wrapper that prints its source, or its source's whole chain, would repeat the text the
    // source's own rendering removed. Wrappers print their source last, so the last match is it.
    for quoted in [error_chain(source), source.to_string()] {
        if let Some(at) = own.rfind(&quoted).filter(|_| !quoted.is_empty()) {
            return format!("{}{cause}{}", &own[..at], &own[at + quoted.len()..]);
        }
    }
    format!("{own}: {cause}")
}

fn safe_text(error: &(dyn Error + 'static)) -> String {
    if let Some(text) = error.downcast_ref::<RemoteText>() {
        return text.logged().into_owned();
    }
    // Serde quotes the value it refused, which can be message text or a credential.
    if let Some(json) = error.downcast_ref::<serde_json::Error>()
        && json.is_data()
    {
        return format!(
            "JSON value of the wrong type or shape at line {} column {}",
            json.line(),
            json.column()
        );
    }
    if let Some(yaml) = error.downcast_ref::<serde_yaml::Error>().or_else(|| {
        match error.downcast_ref::<crate::yaml::YamlError>() {
            Some(crate::yaml::YamlError::Syntax(yaml)) => Some(yaml),
            Some(crate::yaml::YamlError::Expansion { .. }) | None => None,
        }
    }) {
        return without_quoted(&yaml.to_string());
    }
    // A panic's payload is whatever the panicking code wrote.
    #[cfg(feature = "tokio-task")]
    if let Some(join) = error.downcast_ref::<tokio::task::JoinError>() {
        let outcome: crate::TaskOutcome = if join.is_panic() {
            crate::TaskOutcome::Panicked
        } else {
            crate::TaskOutcome::Cancelled
        };
        return outcome.to_string();
    }
    error.to_string()
}

/// Serde quotes a refused value as `"…"` and a refused key, variant or number as `` `…` ``.
fn without_quoted(text: &str) -> String {
    let mut kept = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(open) = rest.find(['"', '`']) {
        let quote = rest[open..].chars().next().unwrap_or('"');
        kept.push_str(&rest[..open]);
        kept.push_str("[value]");
        let quoted = &rest[open + 1..];
        let mut escaped = false;
        let close = quoted.char_indices().find_map(|(index, character)| {
            if escaped {
                escaped = false;
            } else if character == '\\' && quote == '"' {
                escaped = true;
            } else if character == quote {
                return Some(index);
            }
            None
        });
        // An unclosed quote runs to the end.
        rest = close.map_or("", |close| &quoted[close + 1..]);
    }
    kept.push_str(rest);
    kept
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

    use super::{MAX_PROBLEM_BYTES, RemoteText, bounded_problems, cause_chain, error_chain};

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

    #[derive(Debug, thiserror::Error)]
    #[error("HTTP 400: {text}")]
    struct Refused {
        #[source]
        text: RemoteText,
    }

    #[test]
    fn a_logged_cause_keeps_a_remote_code_and_only_the_length_of_remote_prose() {
        let echoed = Refused {
            text: "Invalid 'messages[0]': meet me at noon, token sk-live-0123".into(),
        };
        assert!(error_chain(&echoed).contains("meet me at noon"));
        assert_eq!(
            cause_chain(&quoting("model request failed", echoed)),
            "model request failed: HTTP 400: [58 bytes of remote text]"
        );
        for code in ["channel_not_found", "http-429", "50013", "invalid.request"] {
            let refused = Refused { text: code.into() };
            assert_eq!(cause_chain(&refused), format!("HTTP 400: {code}"));
        }
        for withheld in [
            "Bad Request: chat not found",
            "xoxb-0123456789abcdef0123456789",
            "Channel_Not_Found",
            "a".repeat(65).as_str(),
            "",
        ] {
            let refused = Refused {
                text: withheld.into(),
            };
            assert!(!cause_chain(&refused).contains(withheld) || withheld.is_empty());
            assert!(cause_chain(&refused).contains("bytes of remote text"));
        }
    }

    #[test]
    fn a_logged_yaml_cause_keeps_the_kind_and_position_and_never_the_value() {
        #[derive(Debug, serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        #[expect(dead_code, reason = "decoded only to be refused")]
        struct Document {
            port: u16,
        }
        let refused =
            serde_yaml::from_str::<Document>("port: \"hunter2 \\\" said\"\n").unwrap_err();
        assert!(refused.to_string().contains("hunter2"));
        let logged = cause_chain(&quoting("configuration is not valid YAML", refused));
        assert_eq!(
            logged,
            "configuration is not valid YAML: port: invalid type: string [value], expected u16 at line \
             1 column 7"
        );
        let unknown = crate::yaml::from_slice::<Document>(b"secret_key: 5\n").unwrap_err();
        let logged = cause_chain(&unknown);
        assert!(!logged.contains("secret_key"), "{logged}");
        assert!(logged.contains("unknown field [value]"), "{logged}");
    }

    #[cfg(feature = "tokio-task")]
    #[tokio::test]
    async fn a_logged_join_failure_names_the_outcome_and_never_the_panic_payload() {
        let joined = tokio::spawn(async { std::panic::panic_any("meet me at noon".to_owned()) })
            .await
            .unwrap_err();
        assert!(error_chain(&joined).contains("meet me at noon"));
        assert_eq!(
            cause_chain(&quoting("session task died", joined)),
            "session task died: task panicked"
        );
    }

    #[test]
    fn a_logged_cause_already_printed_in_full_by_its_wrapper_is_printed_once() {
        let source = Wrapper(io::Error::other("connection closed"));
        let printed = error_chain(&source);
        let error = quoting_owned(format!("HTTP: {printed}"), source);
        assert_eq!(
            cause_chain(&error),
            "HTTP: accepting a connection failed: connection closed"
        );
    }

    #[derive(Debug, thiserror::Error)]
    #[error("{context}")]
    struct QuotingOwned {
        context: String,
        #[source]
        source: Wrapper,
    }

    fn quoting_owned(context: String, source: Wrapper) -> QuotingOwned {
        QuotingOwned { context, source }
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
