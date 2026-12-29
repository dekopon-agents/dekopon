use std::time::Duration;

use crate::transport::{Chunk, TextUnit, split_answer};

#[derive(Clone, Debug)]
pub(crate) enum Footer {
    Standard(String),
    Custom(String),
}

pub(super) const DISCORD_MARK: char = '\u{2063}';

impl Footer {
    pub(crate) fn new(models: &[String], steps: usize, elapsed: Duration) -> Self {
        Self::Standard(super::FooterFields::standard(models, steps, elapsed))
    }

    pub(crate) fn line(&self) -> &str {
        match self {
            Self::Standard(line) | Self::Custom(line) => line,
        }
    }

    pub(crate) fn discord_suffix(&self) -> String {
        match self {
            Self::Standard(line) => format!("-# {line}"),
            Self::Custom(line) => format!("-# {DISCORD_MARK}{line}{DISCORD_MARK}"),
        }
    }

    pub(crate) fn chunks(
        text: &str,
        suffix: Option<&str>,
        max: usize,
        unit: TextUnit,
    ) -> Vec<Chunk> {
        let (mut chunks, standalone) = Self::parts(text, suffix, max, unit);
        chunks.extend(standalone);
        chunks
    }

    pub(crate) fn parts(
        text: &str,
        suffix: Option<&str>,
        max: usize,
        unit: TextUnit,
    ) -> (Vec<Chunk>, Option<Chunk>) {
        let mut chunks = if text.trim().is_empty() && suffix.is_some() {
            Vec::new()
        } else {
            split_answer(text, max, unit)
        };
        if let Some(suffix) = suffix {
            if let Some(last) = chunks.last_mut()
                && let Some(caption) = Self::caption(&last.text, suffix, max, unit)
            {
                last.text = caption;
            } else {
                return (
                    chunks,
                    Some(Chunk {
                        text: suffix.to_owned(),
                        confirms: text.len(),
                    }),
                );
            }
        }
        (chunks, None)
    }

    pub(crate) fn caption(text: &str, suffix: &str, max: usize, unit: TextUnit) -> Option<String> {
        let count = |value: &str| match unit {
            TextUnit::Utf16 => value.encode_utf16().count(),
            TextUnit::Scalar => value.chars().count(),
        };
        let separator = if text.is_empty() { "" } else { "\n\n" };
        (count(text) + separator.len() + count(suffix) <= max)
            .then(|| format!("{text}{separator}{suffix}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_footer_names_models_and_uses_singular_steps_and_whole_seconds() {
        assert_eq!(
            Footer::new(&["model-a".into()], 1, Duration::from_millis(7999)).line(),
            "model-a · 1 step · 8 s"
        );
        assert_eq!(
            Footer::new(
                &["model-b".into(), "model-a".into()],
                3,
                Duration::from_secs(12)
            )
            .line(),
            "model-b + model-a · 3 steps · 12 s"
        );
    }

    #[test]
    fn a_footer_stays_whole_after_the_last_service_sized_answer_chunk() {
        let suffix = "-# model · 1 step · 7 s";
        let texts = |text: &str| {
            Footer::chunks(text, Some(suffix), 40, TextUnit::Utf16)
                .into_iter()
                .map(|chunk| chunk.text)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            texts(&"😀".repeat(20)),
            ["😀".repeat(20), suffix.to_owned()]
        );
        assert_eq!(texts(""), [suffix]);
    }
}
