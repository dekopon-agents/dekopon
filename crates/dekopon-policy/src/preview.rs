use std::collections::BTreeSet;

use cedar_policy::{Policy, PolicySet};
use serde_json::{Value, json};

use crate::{PolicyEngine, RequestError, Unknown};

pub struct ChatPartition {
    pub ids: BTreeSet<String>,
    passes: Vec<Pass>,
}

struct Pass {
    named: PolicySet,
    remaining: PolicySet,
}

impl PolicyEngine {
    pub fn chat_partition(&self) -> Result<ChatPartition, RequestError> {
        let mut ids = BTreeSet::new();
        let remaining = specialize(&self.policies, |expr| exclude_named_chats(expr, &mut ids))?;
        Ok(ChatPartition {
            ids,
            passes: vec![Pass {
                named: self.policies.clone(),
                remaining,
            }],
        })
    }
}

impl ChatPartition {
    pub fn for_github_event(
        &self,
        event: dekopon_core::github::GithubEventName,
    ) -> Result<Self, RequestError> {
        let event = serde_json::to_value(event).map_err(residual)?;
        let mut passes = Vec::new();
        for pass in &self.passes {
            for author in [Author::Stripped, Author::Present] {
                let bind = |expr: &mut Value| bind_github(expr, &event, author);
                passes.push(Pass {
                    named: specialize(&pass.named, bind)?,
                    remaining: specialize(&pass.remaining, bind)?,
                });
            }
        }
        Ok(Self {
            ids: self.ids.clone(),
            passes,
        })
    }

    pub(super) fn policies(&self, unknown: &[Unknown]) -> impl Iterator<Item = &PolicySet> {
        let remaining = unknown.contains(&Unknown::Id);
        self.passes.iter().map(move |pass| {
            if remaining {
                &pass.remaining
            } else {
                &pass.named
            }
        })
    }
}

fn specialize(
    source: &PolicySet,
    mut bind: impl FnMut(&mut Value),
) -> Result<PolicySet, RequestError> {
    let mut result = PolicySet::new();
    for policy in source.policies() {
        let mut expression = policy.to_json().map_err(residual)?;
        visit(&mut expression, &mut bind);
        let other = Policy::from_json(Some(policy.id().clone()), expression).map_err(residual)?;
        result.add(other).map_err(residual)?;
    }
    Ok(result)
}

fn visit(expr: &mut Value, bind: &mut impl FnMut(&mut Value)) {
    bind(expr);
    match expr {
        Value::Object(fields) => {
            for child in fields.values_mut() {
                visit(child, bind);
            }
        }
        Value::Array(values) => {
            for child in values {
                visit(child, bind);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

#[derive(Clone, Copy)]
enum Author {
    Stripped,
    Present,
}

fn bind_github(expr: &mut Value, event: &Value, author: Author) {
    let github = |access: &Value| {
        access["left"]["."]["attr"] == "github" && access["left"]["."]["left"]["Var"] == "context"
    };
    if github(&expr["."]) && expr["."]["attr"] == "event" {
        *expr = json!({"Value":event});
    } else if github(&expr["has"]) && expr["has"]["attr"] == "authorSet" {
        let present = match author {
            Author::Stripped => false,
            Author::Present => true,
        };
        *expr = json!({"Value": present});
    }
}

fn residual(error: impl std::fmt::Display) -> RequestError {
    RequestError::Residual {
        message: error.to_string(),
    }
}

fn chat_id(expr: &Value) -> bool {
    expr.pointer("/./attr").and_then(Value::as_str) == Some("id")
        && expr["."]["left"] == json!({".":{"left":{"Var":"context"},"attr":"conversation"}})
}

// Only exact tests are constant on the remaining chats; leave patterns and computed values to Cedar.
fn exclude_named_chats(expr: &mut Value, ids: &mut BTreeSet<String>) {
    if let Value::Object(fields) = expr {
        for op in ["==", "!="] {
            if let Some(args) = fields.get(op) {
                let (a, b) = (&args["left"], &args["right"]);
                let (field, literal) = if chat_id(a) { (a, b) } else { (b, a) };
                if chat_id(field)
                    && let Some(id) = literal["Value"].as_str()
                {
                    ids.insert(id.to_owned());
                    *expr = json!({"Value": op == "!="});
                    return;
                }
            }
        }
        if let Some(args) = fields.get("contains")
            && chat_id(&args["right"])
            && let Some(set) = args["left"]["Set"].as_array()
            && let Some(names) = set
                .iter()
                .map(|item| item["Value"].as_str())
                .collect::<Option<Vec<_>>>()
        {
            ids.extend(names.into_iter().map(str::to_owned));
            *expr = json!({"Value":false});
            return;
        }
        if let Some(args) = fields.get("like")
            && chat_id(&args["left"])
            && let Some(pattern) = args["pattern"].as_array()
            && let Some(name) = pattern
                .iter()
                .map(|piece| piece["Literal"].as_str())
                .collect::<Option<String>>()
        {
            ids.insert(name);
            *expr = json!({"Value":false});
        }
    }
}
