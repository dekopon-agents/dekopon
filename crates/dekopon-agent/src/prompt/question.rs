use dekopon_model::model::{ModelTool, ModelToolCall};
use serde::{Deserialize, de::Error as _};
use serde_json::json;

use super::PromptError;

pub(super) const NAME: &str = "ask_question";
const MAX_QUESTION: usize = 1000;
const MAX_LABEL: usize = 75;
const MAX_SNIPPET: usize = 1500;
const MAX_LINK: usize = 1000;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Question {
    pub question: String,
    pub choices: Vec<String>,
    pub snippet: Option<String>,
    pub diff_url: Option<String>,
}

pub enum Questions<'a> {
    Unlisted,
    Refused,
    Accepted(&'a mut Option<Question>),
}

impl Questions<'_> {
    pub(super) const fn listed(&self) -> bool {
        match self {
            Self::Unlisted => false,
            Self::Refused | Self::Accepted(_) => true,
        }
    }

    pub(super) const fn accepted(&self) -> bool {
        match self {
            Self::Unlisted | Self::Refused => false,
            Self::Accepted(_) => true,
        }
    }
}

pub(super) fn tool() -> ModelTool {
    ModelTool {
        name: NAME.to_owned(),
        description: "Ask the requester for one decision in Slack and end this turn. Call alone, without attachments. Their selection starts a new turn. Include enough context to resume. For code, optionally include a short literal snippet and an HTTPS link to the full diff.".to_owned(),
        parameters: json!({
            "type": "object",
            "properties": {
                "question": {"type": "string", "maxLength": MAX_QUESTION},
                "choices": {"type": "array", "minItems": 2, "maxItems": 4, "uniqueItems": true,
                    "items": {"type": "string", "maxLength": MAX_LABEL}},
                "snippet": {"type": "string", "maxLength": MAX_SNIPPET},
                "diff_url": {"type": "string", "maxLength": MAX_LINK}
            },
            "required": ["question", "choices"],
            "additionalProperties": false
        }),
    }
}

impl Question {
    pub(super) fn parse<'a>(
        calls: &'a [ModelToolCall],
        assets: Option<&crate::attachment::ReplyAttachments>,
    ) -> Result<(Self, &'a ModelToolCall), PromptError> {
        let invalid = |source| PromptError::InvalidArguments {
            tool: NAME.to_owned(),
            source,
        };
        let [call] = calls else {
            return Err(invalid(serde_json::Error::custom(
                "Call ask_question alone. No calls in this batch ran.",
            )));
        };
        if assets.is_some_and(crate::attachment::ReplyAttachments::has_queued) {
            return Err(invalid(serde_json::Error::custom(
                "Send the queued attachments in a regular reply.",
            )));
        }
        let mut input: Self = serde_json::from_str(&call.function.arguments).map_err(invalid)?;
        let mut problems = Vec::<String>::new();
        if input.question.trim().is_empty() || input.question.chars().count() > MAX_QUESTION {
            problems.push("question must be nonblank and within its length limit".to_owned());
        }
        for label in &mut input.choices {
            *label = label.trim().to_owned();
        }
        if !(2..=4).contains(&input.choices.len())
            || input.choices.iter().enumerate().any(|(i, label)| {
                label.is_empty()
                    || label.chars().count() > MAX_LABEL
                    || label.chars().any(char::is_control)
                    || input.choices[..i].contains(label)
            })
        {
            problems.push(
                "choices must contain two to four distinct, short, nonblank single-line labels"
                    .to_owned(),
            );
        }
        if input
            .snippet
            .as_ref()
            .is_some_and(|s| s.trim().is_empty() || s.chars().count() > MAX_SNIPPET)
        {
            problems.push("snippet must be nonblank and within its length limit".to_owned());
        }
        if let Some(link) = &input.diff_url {
            match url::Url::parse(link) {
                Ok(url)
                    if url.scheme() == "https"
                        && url.username().is_empty()
                        && url.password().is_none()
                        && link.len() <= MAX_LINK
                        && !link.contains(['<', '>', '|'])
                        && !link.contains(char::is_whitespace) => {}
                Ok(_) => problems.push(
                    "diff_url must be a short HTTPS URL without credentials or Slack markup"
                        .to_owned(),
                ),
                Err(error) => problems.push(format!("invalid diff_url ({error})")),
            }
        }
        if !problems.is_empty() {
            return Err(invalid(serde_json::Error::custom(problems.join(", "))));
        }
        Ok((input, call))
    }

    pub fn text(&self) -> String {
        let mut lines = vec![self.question.as_str()];
        lines.extend(self.snippet.as_deref());
        lines.extend(self.diff_url.as_deref());
        let choices = self.choices.join(" / ");
        lines.push(&choices);
        lines.join("\n")
    }
}
