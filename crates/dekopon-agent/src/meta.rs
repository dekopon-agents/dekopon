use dekopon_broker_protocol::EffectKind;
use serde::Serialize;

pub const MAX_AGENT_CONFIG_TOOL_BYTES: usize = 128 * 1024;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveCapabilityView {
    pub id: String,
    pub provider: String,
    pub description: String,
    pub effect: EffectKind,
    pub risk: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum MemoryLevelView {
    Thread,
    Channel,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "mode", rename_all = "camelCase")]
pub enum MemoryConfigView {
    OneShot,
    Persistent {
        level: MemoryLevelView,
        idle_timeout_ms: u64,
        max_turns: usize,
        max_bytes: usize,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfigView {
    pub max_steps: u32,
    pub max_capability_calls: u32,
    pub memory: MemoryConfigView,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillView {
    pub name: String,
    pub description: String,
    pub resources: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct ReactionsView {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thumbs_up: Option<&'static str>,
    #[serde(rename = "heart, fire")]
    pub heart_or_fire: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thumbs_down: Option<&'static str>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentConfigView {
    agent: AgentView,
    prompt: PromptView,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    skills: Vec<SkillView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reactions_on_my_answers_here: Option<ReactionsView>,
    session: SessionConfigView,
    effective_authorization: EffectiveAuthorizationView,
    security: SecurityView,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct AgentView {
    id: String,
    description: String,
    model_class: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct PromptView {
    instructions: Option<String>,
    note: &'static str,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct EffectiveAuthorizationView {
    engine: &'static str,
    view: &'static str,
    capabilities: Vec<EffectiveCapabilityView>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct SecurityView {
    credentials_included: bool,
    raw_cedar_included: bool,
    identity_included: bool,
}

impl AgentConfigView {
    #[must_use]
    pub fn new(
        id: String,
        description: String,
        model_class: Option<String>,
        instructions: Option<String>,
        session: SessionConfigView,
        mut capabilities: Vec<EffectiveCapabilityView>,
    ) -> Self {
        capabilities.sort_by(|left, right| left.id.cmp(&right.id));
        Self {
            agent: AgentView {
                id,
                description,
                model_class,
            },
            prompt: PromptView {
                instructions,
                note: "A drn: name here is a name, not a secret.",
            },
            skills: Vec::new(),
            reactions_on_my_answers_here: None,
            session,
            effective_authorization: EffectiveAuthorizationView {
                engine: "Cedar",
                view: "effective-grants",
                capabilities,
            },
            security: SecurityView {
                credentials_included: false,
                raw_cedar_included: false,
                identity_included: false,
            },
        }
    }

    #[must_use]
    pub fn with_skills(mut self, mut skills: Vec<SkillView>) -> Self {
        skills.sort_by(|left, right| left.name.cmp(&right.name));
        self.skills = skills;
        self
    }

    #[must_use]
    pub const fn with_reactions(mut self, reactions: Option<ReactionsView>) -> Self {
        self.reactions_on_my_answers_here = reactions;
        self
    }

    #[must_use]
    pub fn tool_result(&self) -> String {
        let encoded = match serde_json::to_string(self) {
            Ok(encoded) => encoded,
            Err(_) => {
                return r#"{"error":"agent configuration could not be serialized"}"#.to_owned();
            }
        };
        if encoded.len() > MAX_AGENT_CONFIG_TOOL_BYTES {
            return format!(
                "{{\"error\":\"agent configuration exceeds the safe tool-result bound\",\"maximumBytes\":{MAX_AGENT_CONFIG_TOOL_BYTES}}}"
            );
        }
        encoded
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::{
        AgentConfigView, EffectiveCapabilityView, MAX_AGENT_CONFIG_TOOL_BYTES, MemoryConfigView,
        MemoryLevelView, SessionConfigView, SkillView,
    };

    fn view(instructions: String) -> AgentConfigView {
        AgentConfigView::new(
            "reviewer".to_owned(),
            "Reviews pull requests".to_owned(),
            Some("reasoning".to_owned()),
            Some(instructions),
            SessionConfigView {
                max_steps: 8,
                max_capability_calls: 16,
                memory: MemoryConfigView::Persistent {
                    level: MemoryLevelView::Thread,
                    idle_timeout_ms: 900_000,
                    max_turns: 12,
                    max_bytes: 65_536,
                },
            },
            vec![EffectiveCapabilityView {
                id: "gh.pull-request.read".to_owned(),
                provider: "gh".to_owned(),
                description: "Reads one pull request".to_owned(),
                effect: dekopon_broker_protocol::EffectKind::ReadOnly,
                risk: "Low".to_owned(),
            }],
        )
    }

    #[test]
    fn view_contains_prompt_limits_and_effective_cedar_grants() {
        let encoded = view("Be concise.".to_owned()).tool_result();
        let value: Value = serde_json::from_str(&encoded).expect("view is JSON");

        assert_eq!(value["agent"]["id"], "reviewer");
        assert_eq!(value["prompt"]["instructions"], "Be concise.");
        assert_eq!(value["session"]["maxSteps"], 8);
        assert_eq!(
            value["session"]["memory"],
            serde_json::json!({
                "mode": "persistent",
                "level": "thread",
                "idle_timeout_ms": 900_000,
                "max_turns": 12,
                "max_bytes": 65_536
            })
        );
        assert_eq!(value["effectiveAuthorization"]["engine"], "Cedar");
        assert_eq!(
            value["effectiveAuthorization"]["capabilities"][0]["id"],
            "gh.pull-request.read"
        );
    }

    #[test]
    fn conversation_inspection_is_mode_only_for_one_shot_and_names_the_level() {
        assert_eq!(
            serde_json::to_value(MemoryConfigView::OneShot).expect("view serializes"),
            serde_json::json!({"mode": "oneShot"}),
            "persistent-only fields stay absent from one-shot inspection"
        );
        assert_eq!(
            serde_json::to_value(MemoryConfigView::Persistent {
                level: MemoryLevelView::Channel,
                idle_timeout_ms: 1,
                max_turns: 2,
                max_bytes: 3,
            })
            .expect("view serializes"),
            serde_json::json!({
                "mode": "persistent",
                "level": "channel",
                "idle_timeout_ms": 1,
                "max_turns": 2,
                "max_bytes": 3
            })
        );
    }

    #[test]
    fn mounted_skills_are_listed_without_their_text() {
        let bare = view("Be concise.".to_owned()).tool_result();
        let value: Value = serde_json::from_str(&bare).expect("view is JSON");
        assert!(value.get("skills").is_none(), "{value}");

        let encoded = view("Be concise.".to_owned())
            .with_skills(vec![
                SkillView {
                    name: "release-notes".to_owned(),
                    description: "Use when drafting release notes.".to_owned(),
                    resources: Vec::new(),
                },
                SkillView {
                    name: "pull-request-review".to_owned(),
                    description: "Use when reviewing a pull request.".to_owned(),
                    resources: vec!["references/checklist.md".to_owned()],
                },
            ])
            .tool_result();
        let value: Value = serde_json::from_str(&encoded).expect("view is JSON");
        assert_eq!(value["skills"][0]["name"], "pull-request-review");
        assert_eq!(
            value["skills"][0]["resources"][0],
            "references/checklist.md"
        );
        assert_eq!(value["skills"][1]["name"], "release-notes");
        assert!(value["skills"][0].get("body").is_none());
    }

    #[test]
    fn view_structurally_omits_credentials_identity_and_raw_policy() {
        let encoded = view("No secrets live here.".to_owned()).tool_result();
        let value: Value = serde_json::from_str(&encoded).expect("view is JSON");

        assert_eq!(value["security"]["credentialsIncluded"], false);
        assert_eq!(value["security"]["rawCedarIncluded"], false);
        assert_eq!(value["security"]["identityIncluded"], false);
        assert!(value.get("principal").is_none());
        assert!(value.get("subject").is_none());
        assert!(value.get("credential").is_none());
        assert!(value.get("modelEndpoint").is_none());
    }

    #[test]
    fn oversized_view_returns_no_partial_configuration() {
        let sentinel = "do-not-copy-this-tail";
        let instructions = format!("{}{sentinel}", "x".repeat(MAX_AGENT_CONFIG_TOOL_BYTES));
        let encoded = view(instructions).tool_result();
        let value: Value = serde_json::from_str(&encoded).expect("diagnostic is JSON");

        assert_eq!(
            value["error"],
            "agent configuration exceeds the safe tool-result bound"
        );
        assert_eq!(value["maximumBytes"], MAX_AGENT_CONFIG_TOOL_BYTES);
        assert!(!encoded.contains(sentinel));
        assert!(value.get("agent").is_none());
    }
}
