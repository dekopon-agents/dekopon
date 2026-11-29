use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use dekopon_agent::prompt::PromptLimits;
use dekopon_broker_protocol::{Conversation, ConversationKind, ConversationMatch};
use dekopon_config::{LocalCatalog, ModelAccess, ModelSwitching, Skill};
use dekopon_core::{AgentId, Subject};
use thiserror::Error;

use crate::{
    config::{
        GithubEvent, MemoryKnobs, MemoryPolicy, ModelConfig, ResolvedConfig, ResolvedLiveness,
        Steering, render_problems,
    },
    progress::ProgressDetail,
    transport::InboundMessage,
    wake::Anchor,
};

#[expect(
    clippy::struct_excessive_bools,
    reason = "bound route carries independent validated route switches"
)]
#[derive(Clone, Debug)]
pub(crate) struct BoundRoute {
    pub route_index: usize,
    pub transport: String,
    pub conversation: ConversationMatch,
    pub subjects: Option<Vec<Subject>>,
    pub github_events: Option<Vec<GithubEvent>>,
    pub agent: AgentId,
    pub description: String,
    pub model_class: Option<String>,
    pub instructions: Option<String>,
    pub skills: Arc<[Skill]>,
    pub model: Arc<ModelConfig>,
    pub selectable_models: Arc<BTreeMap<String, Arc<ModelConfig>>>,
    pub inspect_agent_config: bool,
    pub limits: PromptLimits,
    pub max_duration: Option<Duration>,
    pub script_timeout: Duration,
    pub job_timeout: Option<Duration>,
    pub progress_detail: ProgressDetail,
    pub steering: Steering,
    pub progress_notes: bool,
    pub memory: MemoryPolicy,
    pub memory_knobs: Option<MemoryKnobs>,
    pub indicators: std::collections::BTreeMap<ConversationKind, Arc<ResolvedLiveness>>,
    pub wakes: bool,
    pub follow: bool,
    pub ambient: crate::config::AmbientConfig,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RoutingTable {
    routes: Vec<BoundRoute>,
    pub(crate) models: BTreeMap<String, Arc<ModelConfig>>,
    guests: crate::proxy::Grants,
}

impl RoutingTable {
    pub(crate) fn routes(&self) -> &[BoundRoute] {
        &self.routes
    }

    pub(crate) const fn guests(&self) -> &crate::proxy::Grants {
        &self.guests
    }

    pub(crate) fn follow_routes<'a>(
        &'a self,
        transport: &'a str,
        conversation: &'a Conversation,
    ) -> impl Iterator<Item = &'a BoundRoute> {
        self.routes
            .iter()
            .filter(move |route| {
                route.transport == transport && route.conversation.matches(conversation)
            })
            .take(1)
            .filter(|route| route.follow)
    }

    pub(crate) fn has_persistent_memory(&self) -> bool {
        self.routes
            .iter()
            .any(|route| route.memory.window().is_some())
    }

    pub fn bind(config: &ResolvedConfig, catalog: &LocalCatalog) -> Result<Self, RouteError> {
        let models = config
            .models
            .iter()
            .cloned()
            .map(Arc::new)
            .collect::<Vec<_>>();
        let mut routes = Vec::with_capacity(config.routes.len());
        let mut problems = Vec::new();
        for (route_index, route) in config.routes.iter().enumerate() {
            let Some(agent) = catalog.agent(&route.agent) else {
                problems.push(RouteProblem::UnknownAgent { route: route_index });
                continue;
            };
            if !agent.spec.enabled {
                problems.push(RouteProblem::DisabledAgent {
                    route: route_index,
                    agent: route.agent.to_string(),
                });
                continue;
            }
            if let Some(name) = &agent.spec.default_model
                && !models.iter().any(|model| model.name() == name)
            {
                problems.push(RouteProblem::UnknownAgentDefault {
                    route: route_index,
                    model: name.clone(),
                });
                continue;
            }
            let selectable_models = match selectable_models(
                agent.spec.model_switching.as_ref(),
                &models,
                route_index,
            ) {
                Ok(aliases) => aliases,
                Err(problem) => {
                    problems.push(problem);
                    continue;
                }
            };
            let selected = match route.model.as_ref().or(agent.spec.default_model.as_ref()) {
                Some(name) => models
                    .iter()
                    .find(|model| model.name() == name)
                    .ok_or(RouteProblem::UnknownModel { route: route_index }),
                None => match agent.spec.model_class.as_deref() {
                    None => Err(RouteProblem::NoModelClass {
                        route: route_index,
                        agent: route.agent.to_string(),
                    }),
                    Some(class) => models
                        .iter()
                        .find(|model| model.classes().iter().any(|offered| offered == class))
                        .ok_or_else(|| RouteProblem::NoModelForClass {
                            route: route_index,
                            agent: route.agent.to_string(),
                            class: class.to_owned(),
                        }),
                },
            };
            let model = match selected {
                Ok(model) => model,
                Err(problem) => {
                    problems.push(problem);
                    continue;
                }
            };
            if route.model.is_none()
                && let Some(summaries) = route
                    .memory_knobs
                    .as_ref()
                    .and_then(|knobs| knobs.summaries.as_ref())
            {
                match &summaries.model {
                    crate::config::memory::SummaryModel::Named(_) => {}
                    crate::config::memory::SummaryModel::Route => {
                        for problem in summaries
                            .validate_attachments(Some(model), config.memory.summaries.queue)
                        {
                            problems.push(RouteProblem::MemoryPolicy {
                                route: route_index,
                                problem,
                            });
                        }
                    }
                }
            }
            routes.push(BoundRoute {
                route_index,
                transport: route.transport.clone(),
                conversation: route.conversation.clone(),
                subjects: route.subjects.clone(),
                github_events: route.github_events.clone(),
                agent: route.agent.clone(),
                description: agent.spec.description.clone(),
                model_class: agent.spec.model_class.clone(),
                instructions: agent.spec.instructions.clone(),
                skills: Arc::from(catalog.agent_skills(&route.agent).to_vec()),
                model: Arc::clone(model),
                selectable_models: Arc::new(selectable_models),
                inspect_agent_config: route.inspect_agent_config,
                limits: PromptLimits {
                    max_steps: route.limits.max_steps,
                    max_capability_calls: route.limits.max_capability_calls,
                },
                max_duration: Some(route.limits.max_duration()),
                script_timeout: route.limits.script_timeout(),
                job_timeout: route.limits.job_timeout_ms.map(Duration::from_millis),
                progress_detail: route.progress_detail,
                steering: route.steering,
                progress_notes: route.progress_notes,
                memory: route.memory,
                memory_knobs: route.memory_knobs.clone(),
                indicators: route.indicators.clone(),
                wakes: route.wakes,
                follow: route.follow,
                ambient: route.ambient,
            });
        }
        let mut table = Self {
            routes,
            models: models
                .into_iter()
                .map(|model| (model.name().to_owned(), model))
                .collect(),
            guests: crate::proxy::Grants::new(),
        };
        match crate::proxy::grants(config.proxy.as_ref(), &table) {
            Ok(guests) => table.guests = guests,
            Err(proxy) => problems.extend(proxy.into_iter().map(RouteProblem::Proxy)),
        }
        if problems.is_empty() {
            Ok(table)
        } else {
            Err(RouteError { problems })
        }
    }

    pub fn bound_models(&self) -> Vec<&ModelConfig> {
        let mut seen = BTreeSet::new();
        self.routes
            .iter()
            .flat_map(|route| {
                std::iter::once(route.model.as_ref())
                    .chain(route.selectable_models.values().map(Arc::as_ref))
            })
            .filter(|model| seen.insert(model.name().to_owned()))
            .collect()
    }

    pub(crate) fn new_binding(&self, model: &str, baseline: &Self) -> bool {
        self.routes
            .iter()
            .filter(|route| route.uses_model(model))
            .any(|route| {
                !baseline.routes.iter().any(|old| {
                    old.transport == route.transport
                        && old.conversation == route.conversation
                        && old.subjects == route.subjects
                        && old.agent == route.agent
                        && old.uses_model(model)
                })
            })
    }

    pub(crate) fn serving(&self, model: &str) -> Vec<String> {
        self.routes
            .iter()
            .filter(|route| route.uses_model(model))
            .map(|route| format!("{}:{}", route.transport, route.agent))
            .collect()
    }

    pub(crate) fn github_route(
        &self,
        transport: &str,
        conversation: &Conversation,
        subject: &Subject,
        event: GithubEvent,
    ) -> Option<&BoundRoute> {
        self.find(transport, conversation, subject)
            .map(|(_, route)| route)
            .filter(|route| {
                route
                    .github_events
                    .as_ref()
                    .is_some_and(|events| events.contains(&event))
            })
    }

    pub fn route(&self, message: &InboundMessage) -> Option<&BoundRoute> {
        self.route_index(message).map(|(_, route)| route)
    }

    pub(crate) fn route_index(&self, message: &InboundMessage) -> Option<(usize, &BoundRoute)> {
        self.find(
            &message.transport,
            &message.conversation,
            message.subject.name(),
        )
    }

    pub(crate) fn route_for_anchor(&self, anchor: &Anchor) -> Option<&BoundRoute> {
        self.find(
            &anchor.transport().to_string(),
            anchor.conversation(),
            anchor.subject(),
        )
        .map(|(_, route)| route)
        .filter(|route| route.wakes && &route.agent == anchor.agent())
    }

    pub(crate) fn find(
        &self,
        transport: &str,
        conversation: &Conversation,
        subject: &Subject,
    ) -> Option<(usize, &BoundRoute)> {
        self.routes.iter().enumerate().find(|(_, route)| {
            route.transport == transport
                && route.conversation.matches(conversation)
                && route
                    .subjects
                    .as_ref()
                    .is_none_or(|subjects| subjects.contains(subject))
        })
    }

    pub fn len(&self) -> usize {
        self.routes.len()
    }
}

impl BoundRoute {
    fn uses_model(&self, alias: &str) -> bool {
        self.model.name() == alias || self.selectable_models.contains_key(alias)
    }
}

fn selectable_models(
    switching: Option<&ModelSwitching>,
    models: &[Arc<ModelConfig>],
    route: usize,
) -> Result<BTreeMap<String, Arc<ModelConfig>>, RouteProblem> {
    let Some(switching) = switching else {
        return Ok(BTreeMap::new());
    };
    let available = match &switching.access {
        None if switching.enabled => return Err(RouteProblem::MissingModelAccess { route }),
        None => BTreeMap::new(),
        Some(ModelAccess::AllRegistered) => models
            .iter()
            .map(|model| (model.name().to_owned(), Arc::clone(model)))
            .collect(),
        Some(ModelAccess::Subset { aliases }) => {
            if aliases.is_empty() {
                return Err(RouteProblem::EmptyModelSubset { route });
            }
            aliases
                .iter()
                .map(|alias| {
                    models
                        .iter()
                        .find(|configured| configured.name() == alias)
                        .map(|model| (alias.clone(), Arc::clone(model)))
                        .ok_or_else(|| RouteProblem::UnknownSelectableModel {
                            route,
                            model: alias.clone(),
                        })
                })
                .collect::<Result<_, _>>()?
        }
    };
    Ok(if switching.enabled {
        available
    } else {
        BTreeMap::new()
    })
}

#[derive(Debug, Error)]
#[error("{}", render_problems(.problems))]
pub struct RouteError {
    pub problems: Vec<RouteProblem>,
}

#[derive(Debug, Error)]
pub enum RouteProblem {
    #[error("routes[{route}]: {problem}")]
    MemoryPolicy {
        route: usize,
        problem: crate::config::memory::PolicyProblem,
    },
    #[error(transparent)]
    Proxy(crate::proxy::ProxyProblem),
    #[error("routes[{route}] names an agent which is not in the catalog")]
    UnknownAgent { route: usize },
    #[error("routes[{route}] names agent {agent:?}, which the catalog disables")]
    DisabledAgent { route: usize, agent: String },
    #[error("routes[{route}] names a model which is not configured")]
    UnknownModel { route: usize },
    #[error("routes[{route}]: agent defaultModel {model:?} is not registered")]
    UnknownAgentDefault { route: usize, model: String },
    #[error("routes[{route}]: enabled modelSwitching requires an access mode")]
    MissingModelAccess { route: usize },
    #[error("routes[{route}]: modelSwitching subset must contain at least one registered alias")]
    EmptyModelSubset { route: usize },
    #[error("routes[{route}]: modelSwitching alias {model:?} is not registered")]
    UnknownSelectableModel { route: usize, model: String },
    #[error(
        "routes[{route}]: agent {agent:?} declares no modelClass and its route names no model, so no model can serve it"
    )]
    NoModelClass { route: usize, agent: String },
    #[error(
        "routes[{route}]: agent {agent:?} needs model class {class:?}, which no configured model offers"
    )]
    NoModelForClass {
        route: usize,
        agent: String,
        class: String,
    },
}
