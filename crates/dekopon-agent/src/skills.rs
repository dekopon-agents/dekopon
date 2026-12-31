use std::collections::BTreeSet;

use dekopon_config::Skill;
use dekopon_model::model::{ModelMessage, ModelTool, ModelToolCall};
use serde_json::{Value, json};

use crate::prompt::{PromptError, ToolRejection};

pub const SKILL_TOOL_NAME: &str = "read_skill";

const SKILL_ALREADY_SHOWN: &str = "That skill text is already in this conversation, in an earlier read_skill result; read it \
     there again.";

const PROMPT_BLOCK_PREFIX: &str = "Skills. When a request matches one, call `read_skill` with its name before you start, and follow it.";

fn ordered_skills(skills: &[Skill]) -> Vec<&Skill> {
    let mut ordered = skills.iter().collect::<Vec<_>>();
    ordered.sort_unstable_by_key(|skill| skill.name());
    ordered
}

#[must_use]
pub(crate) fn prompt_block(skills: &[Skill]) -> Option<String> {
    if skills.is_empty() {
        return None;
    }
    let ordered = ordered_skills(skills);
    let prefix = if skills.iter().any(Skill::is_open) {
        "Skills. When a request matches one, follow it. If its text isn't below, call `read_skill` with its name before you start."
    } else {
        PROMPT_BLOCK_PREFIX
    };
    let mut block = format!("{prefix}\n");
    for skill in &ordered {
        block.push_str("\n- ");
        block.push_str(skill.name().as_str());
        block.push_str(": ");
        block.push_str(skill.description());
    }
    for skill in ordered.into_iter().filter(|skill| skill.is_open()) {
        block.push_str("\n\n");
        block.push_str(&render_skill(skill));
    }
    Some(block)
}

pub(crate) fn skill_tool(skills: &[Skill]) -> ModelTool {
    let names = ordered_skills(skills)
        .into_iter()
        .map(Skill::name)
        .collect::<Vec<_>>();
    ModelTool {
        name: SKILL_TOOL_NAME.to_owned(),
        description: "Read a listed skill, or one of its files with `resource`.".to_owned(),
        parameters: json!({
            "type": "object",
            "properties": {
                "name": { "type": "string", "enum": names },
                "resource": { "type": "string", "description": "A file path the skill names." }
            },
            "required": ["name"],
            "additionalProperties": false
        }),
    }
}

#[derive(Default)]
pub(crate) struct SkillReads {
    shown: BTreeSet<(String, Option<String>)>,
}

pub(crate) fn read_skill_into(
    messages: &mut Vec<ModelMessage>,
    skills: &[Skill],
    reads: &mut SkillReads,
    call: &ModelToolCall,
    model_step: u32,
) -> Result<crate::memory::Outcome, ToolRejection> {
    let (name, resource) = skill_arguments(&call.function.name, &call.function.arguments)?;
    // Never copy the model-chosen skill name into telemetry, since it is untrusted text an operator
    // may read.
    let Some(skill) = skills.iter().find(|skill| skill.name().as_str() == name) else {
        let mounted = skills
            .iter()
            .map(|skill| skill.name().as_str())
            .collect::<Vec<_>>()
            .join(", ");
        return Err(ToolRejection::new(
            PromptError::UnknownSkill,
            format!("No skill by that name is mounted for this agent. Mounted skills: {mounted}."),
        ));
    };
    let resource = resource
        .as_deref()
        .map(|path| {
            skill.resource(path).ok_or_else(|| {
                ToolRejection::new(
                    PromptError::UnknownSkillResource,
                    format!(
                        "Skill `{}` has no resource by that path. {}",
                        skill.name(),
                        resource_listing(skill)
                    ),
                )
            })
        })
        .transpose()?;
    let resource_path = resource.map(|resource| resource.path.as_str());
    let key = (skill.name().to_string(), resource_path.map(str::to_owned));
    let repeated = !reads.shown.insert(key);
    let result = match resource {
        None if skill.is_open() => {
            "This skill is already open. Read its text above in the system message.".to_owned()
        }
        _ if repeated => SKILL_ALREADY_SHOWN.to_owned(),
        None => render_skill(skill),
        Some(resource) => format!("# {}/{}\n\n{}", skill.name(), resource.path, resource.text),
    };
    tracing::info!(
        name: "agent.skill.read",
        target: "dekopon_agent::audit",
        {
            audit.event = "agent.skill.read",
            step.number = model_step,
            gen_ai.tool.call.id = dekopon_core::bounded_attribute(call.id.as_str()).as_ref(),
            skill.name = skill.name().as_str(),
            skill.resource = resource_path.unwrap_or_default(),
            skill.bytes = result.len(),
            skill.repeated = repeated,
        },
        "agent.skill.read"
    );
    messages.push(ModelMessage::tool(call.id.clone(), result));
    Ok(crate::memory::Outcome::Exit(0))
}

fn render_skill(skill: &Skill) -> String {
    format!(
        "# Skill: {}\n{}\n\n{}\n\n{}",
        skill.name(),
        skill.description(),
        skill.body(),
        resource_listing(skill)
    )
}

fn resource_listing(skill: &Skill) -> String {
    if skill.resources().is_empty() {
        return "This skill has no resource files.".to_owned();
    }
    format!(
        "Resource files (read one with read_skill, giving this skill's name and the path): {}",
        skill
            .resources()
            .iter()
            .map(|resource| resource.path.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn skill_arguments(tool: &str, arguments: &str) -> Result<(String, Option<String>), PromptError> {
    let arguments = serde_json::from_str::<Value>(arguments).map_err(|source| {
        PromptError::InvalidArguments {
            tool: tool.to_owned(),
            source,
        }
    })?;
    let Value::Object(mut arguments) = arguments else {
        return Err(PromptError::ArgumentsNotObject {
            tool: tool.to_owned(),
        });
    };
    let name = arguments
        .remove("name")
        .and_then(|value| value.as_str().map(str::trim).map(str::to_owned))
        .filter(|name| !name.is_empty())
        .ok_or_else(|| PromptError::MissingSkillName {
            tool: tool.to_owned(),
        })?;
    let resource = match arguments.remove("resource") {
        None | Some(Value::Null) => None,
        Some(Value::String(path)) => {
            let path = path.trim().to_owned();
            (!path.is_empty()).then_some(path)
        }
        Some(_) => {
            return Err(PromptError::UnexpectedSkillArguments {
                tool: tool.to_owned(),
            });
        }
    };
    if !arguments.is_empty() {
        return Err(PromptError::UnexpectedSkillArguments {
            tool: tool.to_owned(),
        });
    }
    Ok((name, resource))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use dekopon_config::{Skill, load_skill};

    use super::{prompt_block, skill_arguments};

    fn fixture() -> Skill {
        let root = tempfile::tempdir().expect("temporary directory");
        let directory = root.path().join("pull-request-review");
        fs::create_dir_all(directory.join("references")).expect("skill directory");
        fs::write(
            directory.join("SKILL.md"),
            "---\nname: pull-request-review\ndescription: Use when reviewing a pull request.\n---\nRead the diff first.\n",
        )
        .expect("skill file");
        fs::write(directory.join("references/checklist.md"), "- tests\n").expect("resource");
        load_skill(&directory).expect("fixture loads")
    }

    #[test]
    fn the_listing_carries_names_and_descriptions_only() {
        assert_eq!(prompt_block(&[]), None);
        let block = prompt_block(&[fixture()]).expect("a mounted skill is listed");
        assert!(
            block.contains("- pull-request-review: Use when reviewing a pull request."),
            "{block}"
        );
        assert!(
            !block.contains("Read the diff first"),
            "the body must wait behind the tool: {block}"
        );
        assert!(block.contains("`read_skill`"), "{block}");
    }

    #[test]
    fn arguments_are_strict() {
        assert_eq!(
            skill_arguments("read_skill", r#"{"name":"pdf"}"#).expect("name alone"),
            ("pdf".to_owned(), None)
        );
        assert_eq!(
            skill_arguments("read_skill", r#"{"name":" pdf ","resource":"a/b.md"}"#)
                .expect("name and resource"),
            ("pdf".to_owned(), Some("a/b.md".to_owned()))
        );
        assert_eq!(
            skill_arguments("read_skill", r#"{"name":"pdf","resource":null}"#).expect("null"),
            ("pdf".to_owned(), None)
        );
        assert!(skill_arguments("read_skill", r#"{}"#).is_err());
        assert!(skill_arguments("read_skill", r#"{"name":""}"#).is_err());
        assert!(skill_arguments("read_skill", r#"{"name":"pdf","extra":1}"#).is_err());
        assert!(skill_arguments("read_skill", r#"{"name":"pdf","resource":7}"#).is_err());
        assert!(skill_arguments("read_skill", r#"[]"#).is_err());
        assert!(skill_arguments("read_skill", r#"not json"#).is_err());
    }
}
