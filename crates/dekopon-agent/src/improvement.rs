use std::fmt;

use dekopon_model::model::{ModelMessage, ModelTool, ModelToolCall};
use serde::{Deserialize, Serialize, de::Error as _};
use serde_json::{Value, json};

use crate::prompt::{PromptError, ToolRejection};

pub const IMPROVEMENT_TOOL_NAME: &str = "suggest_improvement";

const MAX_SUGGESTIONS_PER_EXECUTION: usize = 10;
pub const MAX_SUGGESTION_TARGET_CODE_POINTS: usize = 128;
pub const MAX_SUGGESTION_SUMMARY_CODE_POINTS: usize = 512;
pub const MAX_SUGGESTION_DETAIL_CODE_POINTS: usize = 2048;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ImprovementCategory {
    Instructions,
    Skill,
    Capability,
    Tool,
    Limits,
    Efficiency,
    Other,
}

impl ImprovementCategory {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Instructions => "instructions",
            Self::Skill => "skill",
            Self::Capability => "capability",
            Self::Tool => "tool",
            Self::Limits => "limits",
            Self::Efficiency => "efficiency",
            Self::Other => "other",
        }
    }
}

impl fmt::Display for ImprovementCategory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SuggestionConfidence {
    Low,
    Medium,
    High,
}

impl SuggestionConfidence {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
        }
    }
}

impl fmt::Display for SuggestionConfidence {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImprovementSuggestion {
    pub category: ImprovementCategory,
    pub target: String,
    pub summary: String,
    pub evidence: String,
    pub proposal: String,
    pub confidence: SuggestionConfidence,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSuggestion {
    category: String,
    target: String,
    summary: String,
    evidence: String,
    proposal: String,
    confidence: String,
}

pub(crate) fn improvement_tool() -> ModelTool {
    ModelTool {
        name: IMPROVEMENT_TOOL_NAME.to_owned(),
        description: "Send the operator a note when it would change how this agent is run: \
             an instruction that was wrong or missing, a capability or skill you needed, or a \
             limit you hit. Quote what you saw. Don't spam; three per message you answer is a \
             good ceiling. A note exists only when this tool returns a receipt; saying you will \
             send one records nothing. When a person asks you to record a suggestion, call this \
             tool or tell them it was not recorded. The person never sees the note."
            .to_owned(),
        parameters: json!({
            "type": "object",
            "description": "String length limits count Unicode code points. The tool checks the limits after removing control characters (except newlines and tabs) and trimming surrounding whitespace.",
            "properties": {
                "category": {
                    "type": "string",
                    "enum": ["instructions", "skill", "capability", "tool", "limits", "efficiency", "other"]
                },
                "target": {
                    "type": "string",
                    "maxLength": MAX_SUGGESTION_TARGET_CODE_POINTS,
                    "description": "What to change: a skill, capability id, `instructions`, limit or builtin."
                },
                "summary": {
                    "type": "string",
                    "maxLength": MAX_SUGGESTION_SUMMARY_CODE_POINTS,
                    "description": "One sentence."
                },
                "evidence": {
                    "type": "string",
                    "maxLength": MAX_SUGGESTION_DETAIL_CODE_POINTS,
                    "description": "What you saw: an exit code, a refusal, a missing fact."
                },
                "proposal": {
                    "type": "string",
                    "maxLength": MAX_SUGGESTION_DETAIL_CODE_POINTS,
                    "description": "The change to make."
                },
                "confidence": {
                    "type": "string",
                    "enum": ["low", "medium", "high"]
                }
            },
            "required": ["category", "target", "summary", "evidence", "proposal", "confidence"],
            "additionalProperties": false
        }),
    }
}

pub(crate) fn suggest_improvement_into(
    messages: &mut Vec<ModelMessage>,
    suggestions: &mut Vec<ImprovementSuggestion>,
    call: &ModelToolCall,
    model_step: u32,
) -> Result<crate::memory::Outcome, ToolRejection> {
    let raw = raw_suggestion(&call.function.name, &call.function.arguments)?;
    let suggestion = match validate(raw) {
        Ok(suggestion) => suggestion,
        Err((reason, message)) => {
            return Err(ToolRejection::new(
                PromptError::InvalidSuggestion {
                    tool: call.function.name.clone(),
                    reason,
                    source: serde_json::Error::custom(&message),
                },
                format!("Suggestion not recorded: {message} Fix it and call again, or continue."),
            ));
        }
    };
    if suggestions.len() >= MAX_SUGGESTIONS_PER_EXECUTION {
        refuse(model_step, call.id.as_str(), "session-limit");
        messages.push(ModelMessage::tool(
            call.id.clone(),
            "No more notes this message; this one was not recorded. Continue with the task.",
        ));
        return Ok(crate::memory::Outcome::Refused);
    }
    let index = suggestions.len() + 1;
    tracing::info!(
        name: "agent.improvement.suggested",
        target: "dekopon_agent::audit",
        {
            audit.event = "agent.improvement.suggested",
            step.number = model_step,
            gen_ai.tool.call.id = dekopon_core::bounded_attribute(call.id.as_str()).as_ref(),
            suggestion.index = index,
            suggestion.category = suggestion.category.as_str(),
            suggestion.confidence = suggestion.confidence.as_str(),
            suggestion.target = suggestion.target.as_str(),
            suggestion.summary = suggestion.summary.as_str(),
            suggestion.evidence = suggestion.evidence.as_str(),
            suggestion.proposal = suggestion.proposal.as_str(),
        },
        "agent.improvement.suggested"
    );
    suggestions.push(suggestion);
    messages.push(ModelMessage::tool(
        call.id.clone(),
        "Recorded suggestion for the operator. Continue with the task, or finish.",
    ));
    Ok(crate::memory::Outcome::Exit(0))
}

fn refuse(model_step: u32, call_id: &str, reason: &'static str) {
    tracing::Span::current().record("error.type", reason);
    tracing::info!(
        name: "agent.improvement.refused",
        target: "dekopon_agent::audit",
        {
            audit.event = "agent.improvement.refused",
            step.number = model_step,
            gen_ai.tool.call.id = dekopon_core::bounded_attribute(call_id).as_ref(),
            reason = reason,
        },
        "agent.improvement.refused"
    );
}

fn raw_suggestion(tool: &str, arguments: &str) -> Result<RawSuggestion, PromptError> {
    let value = serde_json::from_str::<Value>(arguments).map_err(|source| {
        PromptError::InvalidArguments {
            tool: tool.to_owned(),
            source,
        }
    })?;
    if !value.is_object() {
        return Err(PromptError::ArgumentsNotObject {
            tool: tool.to_owned(),
        });
    }
    serde_json::from_value::<RawSuggestion>(value).map_err(|source| {
        PromptError::InvalidSuggestion {
            tool: tool.to_owned(),
            reason: "invalid-suggestion",
            source,
        }
    })
}

fn validate(raw: RawSuggestion) -> Result<ImprovementSuggestion, (&'static str, String)> {
    let category = match raw.category.trim() {
        "instructions" => ImprovementCategory::Instructions,
        "skill" => ImprovementCategory::Skill,
        "capability" => ImprovementCategory::Capability,
        "tool" => ImprovementCategory::Tool,
        "limits" => ImprovementCategory::Limits,
        "efficiency" => ImprovementCategory::Efficiency,
        "other" => ImprovementCategory::Other,
        _ => {
            return Err((
                "invalid-category",
                "`category` must be one of instructions, skill, capability, tool, limits, \
                 efficiency, other."
                    .to_owned(),
            ));
        }
    };
    let confidence = match raw.confidence.trim() {
        "low" => SuggestionConfidence::Low,
        "medium" => SuggestionConfidence::Medium,
        "high" => SuggestionConfidence::High,
        _ => {
            return Err((
                "invalid-confidence",
                "`confidence` must be one of low, medium, high.".to_owned(),
            ));
        }
    };
    let target = bounded("target", &raw.target, MAX_SUGGESTION_TARGET_CODE_POINTS)?;
    let summary = bounded("summary", &raw.summary, MAX_SUGGESTION_SUMMARY_CODE_POINTS)?;
    let evidence = bounded("evidence", &raw.evidence, MAX_SUGGESTION_DETAIL_CODE_POINTS)?;
    let proposal = bounded("proposal", &raw.proposal, MAX_SUGGESTION_DETAIL_CODE_POINTS)?;
    Ok(ImprovementSuggestion {
        category,
        target,
        summary,
        evidence,
        proposal,
        confidence,
    })
}

fn bounded(
    field: &'static str,
    value: &str,
    maximum: usize,
) -> Result<String, (&'static str, String)> {
    let cleaned = value
        .chars()
        .filter(|character| !character.is_control() || matches!(character, '\n' | '\t'))
        .collect::<String>()
        .trim()
        .to_owned();
    if cleaned.is_empty() {
        return Err(("empty-field", format!("`{field}` must not be empty.")));
    }
    let length = cleaned.chars().count();
    if length > maximum {
        return Err((
            "field-too-long",
            format!("`{field}` is {length} Unicode code points; the maximum is {maximum}."),
        ));
    }
    Ok(cleaned)
}

#[cfg(test)]
mod tests {
    use super::{
        ImprovementCategory, MAX_SUGGESTION_DETAIL_CODE_POINTS, RawSuggestion,
        SuggestionConfidence, raw_suggestion, validate,
    };

    fn raw(category: &str, confidence: &str) -> RawSuggestion {
        RawSuggestion {
            category: category.to_owned(),
            target: "gh.pull-request.read".to_owned(),
            summary: "The read capability was not granted.".to_owned(),
            evidence: "exit code 127 on every attempt".to_owned(),
            proposal: "Grant gh.pull-request.read to this agent.".to_owned(),
            confidence: confidence.to_owned(),
        }
    }

    #[test]
    fn a_well_formed_suggestion_validates() {
        let suggestion = validate(raw("capability", "high")).expect("valid");
        assert_eq!(suggestion.category, ImprovementCategory::Capability);
        assert_eq!(suggestion.confidence, SuggestionConfidence::High);
        assert_eq!(suggestion.target, "gh.pull-request.read");
    }

    #[test]
    fn an_efficiency_suggestion_validates() {
        let suggestion = validate(raw("efficiency", "medium")).expect("valid");
        assert_eq!(suggestion.category, ImprovementCategory::Efficiency);
    }

    #[test]
    fn bounds_and_tokens_are_refused_by_reason() {
        assert_eq!(
            validate(raw("bogus", "high")).unwrap_err().0,
            "invalid-category"
        );
        assert_eq!(
            validate(raw("tool", "certain")).unwrap_err().0,
            "invalid-confidence"
        );
        let mut empty = raw("tool", "low");
        empty.target = "  \n".to_owned();
        assert_eq!(validate(empty).unwrap_err().0, "empty-field");
        let mut full = raw("tool", "low");
        full.proposal = "p".repeat(MAX_SUGGESTION_DETAIL_CODE_POINTS);
        let full = validate(full).expect("ASCII at the limit");
        let mut long = raw("tool", "low");
        long.proposal = full.proposal + "p";
        let (reason, message) = validate(long).unwrap_err();
        assert_eq!(reason, "field-too-long");
        assert!(message.contains("proposal"), "{message}");
    }

    #[test]
    fn control_characters_are_stripped_before_the_record_is_written() {
        let mut noisy = raw("other", "medium");
        noisy.summary = "line one\u{1b}[31m\r\n".to_owned();
        let suggestion = validate(noisy).expect("valid after cleaning");
        assert_eq!(suggestion.summary, "line one[31m");
    }

    #[test]
    fn arguments_must_be_a_json_object_of_the_six_fields() {
        assert!(raw_suggestion("suggest_improvement", "not json").is_err());
        assert!(raw_suggestion("suggest_improvement", "[]").is_err());
        assert!(raw_suggestion("suggest_improvement", r#"{"category":"tool"}"#).is_err());
        assert!(
            raw_suggestion(
                "suggest_improvement",
                r#"{"category":"tool","target":"t","summary":"s","evidence":"e","proposal":"p","confidence":"low","extra":1}"#
            )
            .is_err()
        );
        assert!(
            raw_suggestion(
                "suggest_improvement",
                r#"{"category":"tool","target":"t","summary":"s","evidence":"e","proposal":"p","confidence":"low"}"#
            )
            .is_ok()
        );
    }
}
