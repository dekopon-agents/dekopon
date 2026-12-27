use crate::odd_texts;

#[derive(Debug)]
pub enum TextReply {
    Returned(String),
    Refused(&'static str),
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum TextFailure<E> {
    #[error("{name}: expected {expected:?}, got {actual:?}")]
    Changed {
        name: &'static str,
        expected: &'static str,
        actual: String,
    },
    #[error("{name}: refusal named {refused:?}")]
    WrongRefusal {
        name: &'static str,
        refused: &'static str,
    },
    #[error("{name}: {source}")]
    Failed { name: &'static str, source: E },
}

pub fn check_text_round_trip<E>(
    mut pass: impl FnMut(&str) -> Result<TextReply, E>,
) -> Result<(), Vec<TextFailure<E>>> {
    let mut failures = Vec::new();
    for (name, expected) in odd_texts() {
        failures.push(match pass(expected) {
            Ok(TextReply::Returned(actual)) if actual == expected => continue,
            Ok(TextReply::Returned(actual)) => TextFailure::Changed {
                name,
                expected,
                actual,
            },
            Ok(TextReply::Refused(refused)) if refused == name => continue,
            Ok(TextReply::Refused(refused)) => TextFailure::WrongRefusal { name, refused },
            Err(source) => TextFailure::Failed { name, source },
        });
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_named_text_may_be_refused() {
        let mut seen = Vec::new();
        check_text_round_trip::<std::io::Error>(|text| {
            seen.push(text.to_owned());
            Ok(if text.is_empty() {
                TextReply::Refused("empty")
            } else {
                TextReply::Returned(text.to_owned())
            })
        })
        .unwrap();
        assert!(
            seen.iter()
                .map(String::as_str)
                .eq(odd_texts().map(|(_, text)| text))
        );
    }

    #[test]
    fn changed_text_wrong_refusal_and_a_trap_each_fail_with_their_input() {
        let failures = check_text_round_trip(|text| match text {
            "X\n\n" => Ok(TextReply::Returned("X".into())),
            "é" => Ok(TextReply::Refused("empty")),
            "🙂" => Err(std::io::ErrorKind::BrokenPipe),
            _ => Ok(TextReply::Returned(text.into())),
        });
        assert_eq!(
            failures,
            Err(vec![
                TextFailure::Changed {
                    name: "trailing-newlines",
                    expected: "X\n\n",
                    actual: "X".into()
                },
                TextFailure::WrongRefusal {
                    name: "accent",
                    refused: "empty"
                },
                TextFailure::Failed {
                    name: "emoji",
                    source: std::io::ErrorKind::BrokenPipe
                },
            ])
        );
    }
}
