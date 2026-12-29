use std::{borrow::Cow, fmt};

use serde::{Deserialize, Deserializer, Serialize};

use crate::attribute::{TRUNCATION_MARKER, bounded_text};

pub const MAX_FAILURE_CODE_BYTES: usize = 128;

pub const MAX_FAILURE_MESSAGE_BYTES: usize = 1024;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ProviderFailureDetail {
    #[serde(deserialize_with = "deserialize_code")]
    pub code: String,
    #[serde(deserialize_with = "deserialize_message")]
    pub message: String,
}

impl ProviderFailureDetail {
    #[must_use]
    pub fn new(code: &str, message: &str) -> Self {
        Self {
            code: bounded_text(code, MAX_FAILURE_CODE_BYTES).into_owned(),
            message: bounded_message(message).into_owned(),
        }
    }
}

impl fmt::Display for ProviderFailureDetail {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

fn bounded_message(value: &str) -> Cow<'_, str> {
    if value.len() <= MAX_FAILURE_MESSAGE_BYTES {
        return Cow::Borrowed(value);
    }
    let half = MAX_FAILURE_MESSAGE_BYTES / 2;
    // Rounding to a UTF-8 boundary can shorten either half by up to three bytes.
    let side = half - 3..=half;
    if side.clone().any(|start| {
        value
            .get(start..)
            .and_then(|rest| rest.strip_prefix(TRUNCATION_MARKER))
            .is_some_and(|tail| side.contains(&tail.len()))
    }) {
        return Cow::Borrowed(value);
    }
    let head = &value[..value.floor_char_boundary(half)];
    let tail = &value[value.ceil_char_boundary(value.len() - half)..];
    Cow::Owned(format!("{head}{TRUNCATION_MARKER}{tail}"))
}

fn deserialize_code<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    bound_on_decode(deserializer, |code| {
        bounded_text(code, MAX_FAILURE_CODE_BYTES)
    })
}

fn deserialize_message<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    bound_on_decode(deserializer, bounded_message)
}

fn bound_on_decode<'de, D>(
    deserializer: D,
    bound: fn(&str) -> Cow<'_, str>,
) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    Ok(match bound(&value) {
        Cow::Borrowed(_) => value,
        Cow::Owned(cut) => cut,
    })
}

#[cfg(test)]
mod tests {
    use super::{MAX_FAILURE_CODE_BYTES, MAX_FAILURE_MESSAGE_BYTES, ProviderFailureDetail};

    #[test]
    fn a_code_and_message_within_their_bounds_are_carried_verbatim() {
        let detail = ProviderFailureDetail::new(
            "upstream-rejected",
            "the image route refused the request with HTTP 400 (moderation_blocked)",
        );

        assert_eq!(detail.code, "upstream-rejected");
        assert_eq!(
            detail.message,
            "the image route refused the request with HTTP 400 (moderation_blocked)"
        );
        assert_eq!(
            detail.to_string(),
            "upstream-rejected: the image route refused the request with HTTP 400 \
             (moderation_blocked)"
        );
    }

    #[test]
    fn an_oversized_code_and_message_are_each_cut_at_their_own_bound() {
        let whole = "m".repeat(MAX_FAILURE_MESSAGE_BYTES);
        assert_eq!(ProviderFailureDetail::new("code", &whole).message, whole);
        let detail = ProviderFailureDetail::new(
            &"c".repeat(MAX_FAILURE_CODE_BYTES + 1),
            &format!("{whole}!"),
        );

        assert_eq!(
            detail.code,
            format!("{}\u{2026}[truncated]", "c".repeat(MAX_FAILURE_CODE_BYTES))
        );
        assert_eq!(
            detail.message,
            format!("{}…[truncated]{}!", "m".repeat(512), "m".repeat(511))
        );
    }

    #[test]
    fn a_peer_supplied_message_over_the_bound_is_cut_on_decode() {
        let document = serde_json::json!({
            "code": "upstream-rejected",
            "message": format!("{}…[truncated]{}", "a".repeat(512), "b".repeat(513)),
        })
        .to_string();

        let detail = serde_json::from_str::<ProviderFailureDetail>(&document)
            .expect("an oversized message is cut rather than refused");

        assert_eq!(
            detail.message,
            format!("{}…[truncated]{}", "a".repeat(512), "b".repeat(512))
        );
    }

    #[test]
    fn a_cut_message_stays_cut_once_across_wire_round_trips() {
        for (head, tail) in [(512, 512), (509, 512), (512, 509), (509, 509)] {
            let first = "a".repeat(head);
            let last = "b".repeat(tail);
            let mut detail =
                ProviderFailureDetail::new("code", &format!("{first}🦀middle🦀{last}"));
            let expected = format!("{first}…[truncated]{last}");
            assert!(detail.message.len() > MAX_FAILURE_MESSAGE_BYTES);
            assert_eq!(detail.message, expected);
            for _ in 0..2 {
                let wire = serde_json::to_string(&detail).unwrap();
                detail = serde_json::from_str(&wire).unwrap();
                assert_eq!(detail.message, expected);
            }
        }
    }

    #[test]
    fn the_wire_names_are_code_and_message_and_nothing_else_decodes() {
        let detail = ProviderFailureDetail::new("upstream-rejected", "refused");

        let document = serde_json::to_string(&detail).expect("the pair serializes");

        assert_eq!(
            document,
            r#"{"code":"upstream-rejected","message":"refused"}"#
        );
        assert!(
            serde_json::from_str::<ProviderFailureDetail>(
                r#"{"code":"c","message":"m","detail":"x"}"#
            )
            .is_err(),
            "an unknown field is refused rather than ignored"
        );
    }
}
