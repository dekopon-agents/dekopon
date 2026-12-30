use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, SystemTime},
};

use dekopon_agent::{meta::ReactionsView, prompt::PromptLimits};
use dekopon_broker_protocol::{
    ChatTransportKind, Conversation, ConversationKind, ConversationMatch,
};
use dekopon_config::{LocalCatalog, Skill};
use dekopon_core::{
    AgentId, Subject,
    github::{GithubThread, RepoFullName},
};
use thiserror::Error;

use crate::{
    config::{
        GithubEvent, MemoryKnobs, MemoryPolicy, ModelConfig, ResolvedConfig, ResolvedLiveness,
        ResolvedRoute, Steering, Warning, render_problems,
    },
    follow::FollowTable,
    progress::ProgressDetail,
    transport::{InboundMessage, github::repository_conversation},
    wake::Anchor,
};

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
    pub private_prompt_overrides: bool,
    pub skills: Arc<[Skill]>,
    pub model: Arc<ModelConfig>,
    pub thread_models: Arc<BTreeMap<String, Arc<ModelConfig>>>,
    pub listen_model: Option<Arc<ModelConfig>>,
    pub failover: Option<Arc<crate::session::Failover>>,
    pub limits: PromptLimits,
    pub max_duration: Option<Duration>,
    pub script_timeout: Duration,
    pub tool_output: Arc<dekopon_core::tool_output::Strategy>,
    pub background_job_max_runtime: Duration,
    pub progress_detail: ProgressDetail,
    pub steering: Steering,
    pub memory: MemoryPolicy,
    pub memory_knobs: Option<MemoryKnobs>,
    pub indicators: std::collections::BTreeMap<ConversationKind, Arc<ResolvedLiveness>>,
    pub follow: bool,
    pub wake_on_thumbs_up: bool,
    pub trigger: Option<crate::config::MessageTrigger>,
}

pub(crate) fn session_thread(
    conversation: &Conversation,
    level: Option<dekopon_broker_protocol::ConversationLevel>,
) -> Option<&str> {
    let pooled = conversation.kind == ConversationKind::GroupDirectMessage
        && level == Some(dekopon_broker_protocol::ConversationLevel::Channel);
    conversation.thread.as_deref().filter(|_| !pooled)
}

impl BoundRoute {
    pub(crate) fn job_limits(&self) -> dekopon_process::Limits {
        dekopon_process::Limits {
            max_capability_calls: self.limits.max_capability_calls,
            timeout: self.background_job_max_runtime,
            ..dekopon_process::Limits::default()
        }
    }

    pub(crate) fn stores_memory(&self) -> bool {
        self.memory_knobs.is_some()
    }

    pub(crate) fn accepts_reaction(&self, agent: &AgentId) -> bool {
        self.wake_on_thumbs_up && self.agent == *agent
    }

    pub(crate) fn models(&self) -> &[Arc<ModelConfig>] {
        self.failover
            .as_ref()
            .map_or(std::slice::from_ref(&self.model), |chain| &chain.steps)
    }

    pub(crate) fn binds(&self, model: &str) -> bool {
        self.bound_models().any(|bound| bound.name() == model)
    }

    fn bound_models(&self) -> impl Iterator<Item = &Arc<ModelConfig>> {
        self.models()
            .iter()
            .chain(self.thread_models.values())
            .chain(&self.listen_model)
    }

    pub(crate) fn claim_level(&self) -> Option<dekopon_broker_protocol::ConversationLevel> {
        self.memory.window().map(|window| match window.level {
            crate::config::MemoryLevel::Thread => {
                dekopon_broker_protocol::ConversationLevel::Thread
            }
            crate::config::MemoryLevel::Channel => {
                dekopon_broker_protocol::ConversationLevel::Channel
            }
        })
    }

    pub(crate) fn lists(&self, event: GithubEvent) -> bool {
        self.github_events
            .as_ref()
            .is_some_and(|events| events.contains(&event))
    }

    pub(crate) fn supports_follow(&self, conversation: &Conversation) -> bool {
        self.follow && conversation.kind != dekopon_broker_protocol::ConversationKind::DirectMessage
    }

    pub(crate) fn reactions(
        &self,
        transport: ChatTransportKind,
        conversation: &Conversation,
        follows: Option<&Arc<FollowTable>>,
    ) -> Option<ReactionsView> {
        if transport != ChatTransportKind::Slack {
            return None;
        }
        let following = self.supports_follow(conversation)
            && follows.is_some_and(|table| {
                table
                    .ticket(&self.follow_key(conversation), SystemTime::now())
                    .invitation()
                    .is_some()
            });
        Some(ReactionsView {
            thumbs_up: self
                .wake_on_thumbs_up
                .then_some("wakes me to look at that answer again"),
            heart_or_fire: "saved as a rating",
            thumbs_down: following.then_some("I leave this chat"),
        })
    }

    pub(crate) fn session_thread<'a>(&self, conversation: &'a Conversation) -> Option<&'a str> {
        session_thread(conversation, self.claim_level())
    }

    pub(crate) fn session_key(&self, conversation: &Conversation) -> String {
        let session = Conversation {
            thread: self.session_thread(conversation).map(str::to_owned),
            ..conversation.clone()
        };
        crate::follow::follow_key(
            &self.transport,
            self.agent.as_str(),
            session.container.as_deref(),
            &session.key(),
        )
    }

    pub(crate) fn follow_key(&self, conversation: &Conversation) -> String {
        follow_key(&self.transport, &self.agent, conversation)
    }
}

pub(crate) fn follow_key(transport: &str, agent: &AgentId, conversation: &Conversation) -> String {
    let scope = if conversation.kind == ConversationKind::GroupDirectMessage {
        crate::transport::slack::group_scope(
            conversation.container.as_deref().unwrap_or_default(),
            &conversation.id,
        )
    } else {
        conversation.key()
    };
    crate::follow::follow_key(
        transport,
        agent.as_str(),
        conversation.container.as_deref(),
        &scope,
    )
}

#[derive(Clone, Debug)]
enum Entry {
    Silent {
        transport: String,
        conversation: ConversationMatch,
        subjects: Option<Vec<Subject>>,
    },
    Serving(Box<BoundRoute>),
}

impl Entry {
    fn selector(&self) -> (&str, &ConversationMatch, Option<&[Subject]>) {
        match self {
            Self::Silent {
                transport,
                conversation,
                subjects,
            } => (transport, conversation, subjects.as_deref()),
            Self::Serving(route) => (
                &route.transport,
                &route.conversation,
                route.subjects.as_deref(),
            ),
        }
    }

    fn answer(&self) -> Option<&BoundRoute> {
        match self {
            Self::Silent { .. } => None,
            Self::Serving(route) => Some(route),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RoutingTable {
    receives: BTreeMap<String, BTreeMap<String, Vec<GithubEvent>>>,
    routes: Vec<Entry>,
    pub(crate) models: BTreeMap<String, Arc<ModelConfig>>,
    pub(crate) warnings: BTreeSet<Warning>,
    guests: crate::proxy::Grants,
    descriptions: BTreeMap<String, String>,
}

impl RoutingTable {
    pub(crate) fn description(&self, agent: &AgentId) -> Option<&str> {
        self.descriptions.get(agent.as_str()).map(String::as_str)
    }

    pub(crate) fn routes(&self) -> impl Iterator<Item = &BoundRoute> {
        self.routes.iter().filter_map(Entry::answer)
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
            .find(|entry| {
                let (name, selector, _) = entry.selector();
                name == transport && selector.matches(conversation)
            })
            .and_then(Entry::answer)
            .into_iter()
            .filter(move |route| route.supports_follow(conversation))
    }

    pub(crate) fn has_persistent_memory(&self) -> bool {
        self.routes().any(|route| route.memory.window().is_some())
    }

    fn github_receipts(
        config: &ResolvedConfig,
    ) -> BTreeMap<String, BTreeMap<String, Vec<GithubEvent>>> {
        config
            .transports
            .iter()
            .filter_map(|transport| {
                if let crate::config::TransportConfig::GithubWebhook {
                    name,
                    receives: Some(owners),
                    ..
                } = transport
                {
                    Some((name.clone(), owners.clone()))
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn bind(config: &ResolvedConfig, catalog: &LocalCatalog) -> Result<Self, RouteError> {
        let by_name: BTreeMap<_, _> = config
            .models
            .iter()
            .map(|model| (model.name().to_owned(), Arc::new(model.clone())))
            .collect();
        let mut routes = Vec::with_capacity(config.routes.len());
        let mut problems = Vec::new();
        let mut warnings = BTreeSet::new();
        for (route_index, route) in config.routes.iter().enumerate() {
            let Some(agent) = catalog.agent(&route.agent) else {
                problems.push(RouteProblem::UnknownAgent { route: route_index });
                continue;
            };
            let selected = match (&route.model, agent.spec.model_class.as_deref()) {
                (Some(name), _) => by_name
                    .get(name)
                    .ok_or(RouteProblem::UnknownModel { route: route_index })
                    .map(Some),
                (None, Some(class)) => {
                    model_for_class(&by_name, route_index, &route.agent, class).map(Some)
                }
                (None, None) => Ok(None),
            };
            let model = match selected {
                Ok(Some(model)) if agent.spec.enabled => model,
                Ok(_) => {
                    warnings.insert(if agent.spec.enabled {
                        Warning::NoModel {
                            route: route_index,
                            agent: route.agent.clone(),
                        }
                    } else {
                        Warning::DisabledAgent {
                            route: route_index,
                            agent: route.agent.clone(),
                        }
                    });
                    routes.push(Entry::Silent {
                        transport: route.transport.clone(),
                        conversation: route.conversation.clone(),
                        subjects: route.subjects.clone(),
                    });
                    continue;
                }
                Err(problem) => {
                    problems.push(problem);
                    continue;
                }
            };
            let failover = match &route.failover {
                None => None,
                Some(failover) => match failover
                    .steps
                    .iter()
                    .map(|step| by_name.get(step).cloned())
                    .collect::<Option<Vec<_>>>()
                {
                    Some(steps) => Some(Arc::new(crate::session::Failover::new(
                        steps,
                        failover.sticky,
                        config.sessions.max_conversations,
                    ))),
                    None => {
                        problems.push(RouteProblem::UnknownModel { route: route_index });
                        continue;
                    }
                },
            };
            if let Some(summaries) = route.class_summaries() {
                warnings.extend(summaries.doubts(
                    route_index,
                    Some(model),
                    &config.metering,
                    config.memory.summaries.queue,
                ));
            }
            let (thread_models, listen_model) = match side_models(route_index, route, &by_name) {
                Ok(models) => models,
                Err(problem) => {
                    problems.push(problem);
                    continue;
                }
            };
            routes.push(Entry::Serving(Box::new(BoundRoute {
                thread_models: Arc::new(thread_models),
                listen_model,
                route_index,
                transport: route.transport.clone(),
                conversation: route.conversation.clone(),
                subjects: route.subjects.clone(),
                github_events: route.github_events.clone(),
                agent: route.agent.clone(),
                description: agent.spec.description.clone(),
                model_class: agent.spec.model_class.clone(),
                instructions: match (&config.system_instructions, &agent.spec.instructions) {
                    (Some(shared), Some(agent)) => Some(format!("{shared}\n\n{agent}")),
                    (shared, agent) => shared.as_ref().or(agent.as_ref()).cloned(),
                },
                private_prompt_overrides: config.private_prompt_overrides,
                skills: Arc::from(catalog.agent_skills(&route.agent).to_vec()),
                model: Arc::clone(model),
                failover,
                limits: PromptLimits {
                    max_steps: route.limits.max_steps(),
                    max_capability_calls: route.limits.max_capability_calls(),
                },
                max_duration: Some(route.limits.max_duration()),
                script_timeout: route.limits.script_timeout(),
                tool_output: Arc::clone(&route.tool_output),
                background_job_max_runtime: route.limits.background_job_max_runtime(),
                progress_detail: route.progress_detail,
                steering: route.steering,
                memory: route.memory,
                memory_knobs: route.memory_knobs.clone(),
                indicators: route.indicators.clone(),
                follow: route.follow,
                wake_on_thumbs_up: route.wake_on_thumbs_up,
                trigger: route.trigger.clone(),
            })));
        }
        let mut table = Self {
            receives: Self::github_receipts(config),
            routes,
            models: by_name,
            warnings,
            guests: crate::proxy::Grants::new(),
            descriptions: catalog
                .agents()
                .map(|agent| (agent.metadata.name.clone(), agent.spec.description.clone()))
                .collect(),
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
        self.routes()
            .flat_map(BoundRoute::bound_models)
            .filter(|model| seen.insert(model.name().to_owned()))
            .map(AsRef::as_ref)
            .collect()
    }

    pub(crate) fn new_binding(&self, model: &str, baseline: &Self) -> bool {
        self.routes()
            .filter(|route| route.binds(model))
            .any(|route| {
                !baseline.routes().any(|old| {
                    old.transport == route.transport
                        && old.conversation == route.conversation
                        && old.subjects == route.subjects
                        && old.agent == route.agent
                        && old.binds(model)
                })
            })
    }

    pub(crate) fn serving(&self, model: &str) -> Vec<String> {
        self.routes()
            .filter(|route| route.binds(model))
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
            .filter(|route| route.lists(event))
    }

    // A person can't name the repository's numeric id, so a route pinned to a subject still counts.
    pub(crate) fn hears(&self, repository: &RepoFullName, event: GithubEvent) -> bool {
        let Some((owner, _)) = repository.as_str().split_once('/') else {
            return false;
        };
        if self.receives.values().any(|owners| {
            owners
                .get(owner)
                .is_some_and(|events| events.contains(&event))
        }) {
            return true;
        }
        if !matches!(event, GithubEvent::WorkflowRun | GithubEvent::PullRequest) {
            return false;
        }
        let Some(conversation) = repository_conversation(repository, GithubThread::Repository)
        else {
            return false;
        };
        let mut answered = BTreeSet::new();
        self.routes.iter().any(|entry| {
            let (transport, selector, subjects) = entry.selector();
            if self.receives.contains_key(transport)
                || !selector.matches(&conversation)
                || answered.contains(transport)
            {
                return false;
            }
            if subjects.is_none() {
                answered.insert(transport);
            }
            entry
                .answer()
                .is_some_and(|route| route.lists(GithubEvent::WorkflowRun))
        })
    }

    pub fn route(&self, message: &InboundMessage) -> Option<&BoundRoute> {
        self.route_index(message).map(|(_, route)| route)
    }

    pub(crate) fn route_index(&self, message: &InboundMessage) -> Option<(usize, &BoundRoute)> {
        self.find(
            &message.transport,
            &message.conversation,
            message.comment.as_ref().map_or_else(
                || message.subject.name(),
                |origin| origin.destination.name(),
            ),
        )
        .filter(|(_, route)| {
            message
                .reaction_agent()
                .is_none_or(|agent| route.accepts_reaction(agent))
        })
    }

    pub(crate) fn route_for_anchor(&self, anchor: &Anchor) -> Option<&BoundRoute> {
        self.answering(anchor)
            .filter(|route| &route.agent == anchor.agent())
    }

    pub(crate) fn answering(&self, anchor: &Anchor) -> Option<&BoundRoute> {
        self.find(
            anchor.transport().as_str(),
            anchor.conversation(),
            anchor
                .comment
                .as_ref()
                .map_or_else(|| anchor.subject(), |origin| origin.destination.name()),
        )
        .map(|(_, route)| route)
    }

    pub(crate) fn find(
        &self,
        transport: &str,
        conversation: &Conversation,
        subject: &Subject,
    ) -> Option<(usize, &BoundRoute)> {
        let entry = self.routes.iter().find(|entry| {
            let (name, selector, subjects) = entry.selector();
            name == transport
                && selector.matches(conversation)
                && subjects.is_none_or(|subjects| subjects.contains(subject))
        })?;
        let route = entry.answer()?;
        Some((route.route_index, route))
    }

    pub fn len(&self) -> usize {
        self.routes.len()
    }
}

type NamedModels = BTreeMap<String, Arc<ModelConfig>>;

fn model_for_class<'a>(
    models: &'a NamedModels,
    route: usize,
    agent: &AgentId,
    class: &str,
) -> Result<&'a Arc<ModelConfig>, RouteProblem> {
    let matches = models
        .values()
        .filter(|model| model.classes().iter().any(|offered| offered == class))
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [] => Err(RouteProblem::NoModelForClass {
            route,
            agent: agent.to_string(),
            class: class.to_owned(),
        }),
        [model] => Ok(*model),
        _ => Err(RouteProblem::AmbiguousModelClass {
            route,
            agent: agent.to_string(),
            class: class.to_owned(),
            models: matches
                .iter()
                .map(|model| model.name().to_owned())
                .collect(),
        }),
    }
}

fn side_models(
    route_index: usize,
    route: &ResolvedRoute,
    by_name: &NamedModels,
) -> Result<(NamedModels, Option<Arc<ModelConfig>>), RouteProblem> {
    let named = |name: &String| {
        by_name
            .get(name)
            .cloned()
            .ok_or(RouteProblem::UnknownModel { route: route_index })
    };
    let thread_models = route
        .thread_models
        .iter()
        .map(|name| named(name).map(|model| (name.clone(), model)))
        .collect::<Result<_, _>>()?;
    let listen_model = route.listen_model.as_ref().map(named).transpose()?;
    Ok((thread_models, listen_model))
}

#[derive(Debug, Error)]
#[error("{}", render_problems(.problems))]
pub struct RouteError {
    pub problems: Vec<RouteProblem>,
}

#[derive(Debug, Error)]
pub enum RouteProblem {
    #[error(transparent)]
    Proxy(crate::proxy::ProxyProblem),
    #[error("routes[{route}] names an agent which is not in the catalog")]
    UnknownAgent { route: usize },
    #[error("routes[{route}] names a model which is not configured")]
    UnknownModel { route: usize },
    #[error(
        "routes[{route}]: agent {agent:?} needs model class {class:?}, which no configured model offers"
    )]
    NoModelForClass {
        route: usize,
        agent: String,
        class: String,
    },
    #[error(
        "routes[{route}]: agent {agent:?} requests class {class:?} offered by {models:?}. Set model on the route"
    )]
    AmbiguousModelClass {
        route: usize,
        agent: String,
        class: String,
        models: Vec<String>,
    },
}
