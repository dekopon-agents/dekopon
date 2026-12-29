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
/// description. A person's screen shows it whole. A logged cause chain shows only its length,
/// however short, because a service can echo the message or credential it was sent. Text this
/// program wrote, a status number, or a code matched against a list the service documents is a
/// code, and a logged chain keeps it.
#[derive(Clone, Debug)]
pub struct RemoteText(Remote);

#[derive(Clone, Debug)]
enum Remote {
    Code(Cow<'static, str>),
    Prose(String),
}

impl Default for RemoteText {
    fn default() -> Self {
        Self(Remote::Prose(String::new()))
    }
}

impl RemoteText {
    #[must_use]
    pub const fn new(text: String) -> Self {
        Self(Remote::Prose(text))
    }

    /// A status the service sent as a number, such as `http-429` or `50013`.
    #[must_use]
    pub fn numbered(prefix: &'static str, number: i64) -> Self {
        Self(Remote::Code(Cow::Owned(format!("{prefix}{number}"))))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        match &self.0 {
            Remote::Code(code) => code,
            Remote::Prose(text) => text,
        }
    }

    #[must_use]
    pub fn code(&self) -> Option<&str> {
        match &self.0 {
            Remote::Code(code) => Some(code),
            Remote::Prose(_) => None,
        }
    }

    /// How a logged cause chain prints this text.
    #[must_use]
    pub fn logged(&self) -> Cow<'_, str> {
        match &self.0 {
            Remote::Code(code) => Cow::Borrowed(code),
            Remote::Prose(text) => Cow::Owned(format!("[{} bytes of remote text]", text.len())),
        }
    }
}

impl Deref for RemoteText {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for RemoteText {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl Error for RemoteText {}

/// Text the other party wrote.
impl From<String> for RemoteText {
    fn from(text: String) -> Self {
        Self(Remote::Prose(text))
    }
}

/// A code written into this program, which no service reply can supply.
impl From<&'static str> for RemoteText {
    fn from(code: &'static str) -> Self {
        Self(Remote::Code(Cow::Borrowed(code)))
    }
}

impl PartialEq for RemoteText {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for RemoteText {}

impl std::hash::Hash for RemoteText {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl PartialEq<str> for RemoteText {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for RemoteText {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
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
    // YAML parsing exists only on Unix builds of this crate.
    #[cfg(unix)]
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
#[cfg(unix)]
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
    fn a_logged_cause_keeps_a_code_and_only_the_length_of_remote_text() {
        let echoed = Refused {
            text: "Invalid 'messages[0]': meet me at noon, token sk-live-0123"
                .to_owned()
                .into(),
        };
        assert!(error_chain(&echoed).contains("meet me at noon"));
        assert_eq!(
            cause_chain(&quoting("model request failed", echoed)),
            "model request failed: HTTP 400: [58 bytes of remote text]"
        );
        for code in [
            RemoteText::from("channel_not_found"),
            RemoteText::numbered("http-", 429),
            RemoteText::numbered("", 50013),
        ] {
            let expected = format!("HTTP 400: {code}");
            assert_eq!(cause_chain(&Refused { text: code }), expected);
        }
        // A reply that looks like a code is still the service's text.
        for withheld in ["lunch", "meet-me-at-noon", "channel_not_found", "429"] {
            let refused = Refused {
                text: withheld.to_owned().into(),
            };
            assert_eq!(
                cause_chain(&refused),
                format!("HTTP 400: [{} bytes of remote text]", withheld.len())
            );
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
