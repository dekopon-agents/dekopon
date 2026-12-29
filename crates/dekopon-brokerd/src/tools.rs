use std::collections::{BTreeMap, BTreeSet};

use dekopon_broker::{PolicyWorld, RESERVED_POLICY_ID_PREFIX};
use dekopon_core::{AgentId, PrincipalId, RoomName, SecretDrn, ToolSetName, TransportId};
use serde::Deserialize;
use thiserror::Error;

use crate::config::{ConfigError, HARD_MAX_POLICY_BYTES, PrincipalConfig};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ToolSet {
    #[serde(default)]
    agents: Vec<AgentId>,
    #[serde(default)]
    actions: Vec<String>,
    #[serde(default, deserialize_with = "login")]
    login: Option<SecretDrn>,
}

fn login<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<SecretDrn>, D::Error> {
    SecretDrn::deserialize(input).map(Some)
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Room {
    transport: TransportId,
    id: String,
    #[serde(rename = "use")]
    tools: BTreeMap<PrincipalId, Vec<ToolSetName>>,
}

#[derive(Debug, Error)]
pub enum ToolProblem {
    #[error("{path} must be a nonempty list")]
    Empty { path: String },
    #[error("{path} repeats {value:?}")]
    Duplicate { path: String, value: String },
    #[error("{path} names unknown tool set {name}")]
    UnknownSet { path: String, name: ToolSetName },
    #[error("rooms.{room}.use names unknown principal {person}")]
    UnknownPerson { room: RoomName, person: PrincipalId },
    #[error(
        "toolSets.{set}.actions names unknown provider action {action:?}. Define command groups in actionGroups"
    )]
    UnknownAction { set: ToolSetName, action: String },
    #[error("toolSets.{set}.login names unknown secret {login}")]
    UnknownLogin { set: ToolSetName, login: SecretDrn },
    #[error("rooms.{room}.id is not a conversation id")]
    InvalidId { room: RoomName },
    #[error("rooms.{room} and rooms.{other} name the same transport and conversation")]
    DuplicatePlace { room: RoomName, other: RoomName },
}

fn check_list<T: Ord + ToString>(path: &str, values: &[T], problems: &mut Vec<ToolProblem>) {
    let mut seen = BTreeSet::new();
    for value in values {
        if !seen.insert(value) {
            problems.push(ToolProblem::Duplicate {
                path: path.to_owned(),
                value: value.to_string(),
            });
        }
    }
}

pub(crate) enum Check {
    Local,
    GeneratePermits,
}

pub(crate) fn check(
    principals: &BTreeMap<PrincipalId, PrincipalConfig>,
    sets: &BTreeMap<ToolSetName, ToolSet>,
    rooms: &BTreeMap<RoomName, Room>,
    world: &PolicyWorld,
    check: Check,
) -> Result<String, ConfigError> {
    if sets.is_empty()
        && rooms.is_empty()
        && principals.values().all(|entry| entry.tools.is_empty())
    {
        return Ok(String::new());
    }
    let mut problems = Vec::new();
    let mut lists = Vec::new();
    let mut places = BTreeMap::new();
    let mut exceptions = BTreeMap::<_, Vec<_>>::new();
    for (name, room) in rooms {
        if !dekopon_broker::Conversation::possible_id(&room.id) {
            problems.push(ToolProblem::InvalidId { room: name.clone() });
        }
        if let Some(other) = places.insert((&room.transport, &room.id), name) {
            problems.push(ToolProblem::DuplicatePlace {
                room: name.clone(),
                other: other.clone(),
            });
        }
        for (person, tools) in &room.tools {
            if !principals.contains_key(person) {
                problems.push(ToolProblem::UnknownPerson {
                    room: name.clone(),
                    person: person.clone(),
                });
            }
            exceptions.entry(person).or_default().push(room);
            lists.push((person, tools, Some((name, room))));
        }
    }
    for (person, entry) in principals {
        lists.push((person, &entry.tools, None));
    }
    let mut grants = Vec::new();
    for (person, tools, place) in lists {
        let path = match place {
            Some((name, _)) => format!("rooms.{name}.use.{person}"),
            None => format!("principals.{person}.use"),
        };
        check_list(&path, tools, &mut problems);
        for name in tools {
            if let Some(set) = sets.get(name) {
                grants.push((person, place, name, set));
            } else {
                problems.push(ToolProblem::UnknownSet {
                    path: path.clone(),
                    name: name.clone(),
                });
            }
        }
    }
    let groups = world.action_groups();
    check_sets(sets, world, &groups, &check, &mut problems);
    if !problems.is_empty() {
        return Err(ConfigError::Tools { problems });
    }
    match check {
        Check::Local => return Ok(String::new()),
        Check::GeneratePermits => {}
    }
    let mut text = String::new();
    for (person, place, name, set) in grants {
        let (scope, condition) = match place {
            Some((name, room)) => (format!("room..{name}"), room.condition("when")),
            None => (
                "default".to_owned(),
                exceptions
                    .get(person)
                    .into_iter()
                    .flatten()
                    .map(|room| room.condition("unless"))
                    .collect(),
            ),
        };
        let id = format!("{RESERVED_POLICY_ID_PREFIX}tools..{person}..{name}..{scope}");
        let agents = set.agents.iter().map(AgentId::as_str).collect::<Vec<_>>();
        let guard = format!("when {{ {agents:?}.contains(context.agent) }}{condition}");
        let actions = set
            .actions
            .iter()
            .map(|action| format!("Dekopon::Action::{action:?}"))
            .collect::<Vec<_>>()
            .join(", ");
        text.push_str(&format!(
            r#"
@id("{id}")
permit(principal == Dekopon::Principal::"{person}", action in [{actions}], resource)
{guard};"#
        ));
        if let Some(login) = &set.login {
            let mut members = BTreeSet::new();
            for action in &set.actions {
                if let Some(group) = groups.get(action) {
                    members.extend(group.iter().map(|cap| cap.as_str()));
                } else {
                    members.insert(action.as_str());
                }
            }
            if !members.is_empty() {
                let actions = members.into_iter().collect::<Vec<_>>();
                text.push_str(&format!(r#"
@id("{id}..login")
permit(principal == Dekopon::Principal::"{person}", action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"{login}")
{guard} when {{ {actions:?}.contains(context.capability) }};"#));
            }
        }
        if text.len() > HARD_MAX_POLICY_BYTES {
            return Err(ConfigError::TooLarge {
                length: text.len() as u64,
                maximum: HARD_MAX_POLICY_BYTES,
            });
        }
    }
    Ok(text)
}

impl Room {
    fn condition(&self, clause: &str) -> String {
        format!(
            r#" {clause} {{ context has transport && context.transport == "{}" && context has conversation && context.conversation.id == "{}" }}"#,
            self.transport, self.id
        )
    }
}

fn check_sets(
    sets: &BTreeMap<ToolSetName, ToolSet>,
    world: &PolicyWorld,
    groups: &BTreeMap<String, BTreeSet<&dekopon_core::CapabilityId>>,
    check: &Check,
    problems: &mut Vec<ToolProblem>,
) {
    let capabilities = world
        .capabilities()
        .map(|(cap, _)| cap.as_str())
        .collect::<BTreeSet<_>>();
    for (name, set) in sets {
        for (field, empty) in [
            ("agents", set.agents.is_empty()),
            ("actions", set.actions.is_empty()),
        ] {
            if empty {
                problems.push(ToolProblem::Empty {
                    path: format!("toolSets.{name}.{field}"),
                });
            }
        }
        check_list(&format!("toolSets.{name}.agents"), &set.agents, problems);
        check_list(&format!("toolSets.{name}.actions"), &set.actions, problems);
        for action in &set.actions {
            let valid = groups.contains_key(action)
                || match check {
                    Check::GeneratePermits => capabilities.contains(action.as_str()),
                    Check::Local => PolicyWorld::possible_provider_action(action),
                };
            if !valid {
                problems.push(ToolProblem::UnknownAction {
                    set: name.clone(),
                    action: action.clone(),
                });
            }
        }
        if let Some(login) = &set.login
            && !world.covers_secret(login)
        {
            problems.push(ToolProblem::UnknownLogin {
                set: name.clone(),
                login: login.clone(),
            });
        }
    }
}
