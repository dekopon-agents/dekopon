use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, SystemTime},
};

use dekopon_agent::{meta::ReactionsView, prompt::PromptLimits};
use dekopon_broker_protocol::{
    ChatIds, ChatTransportKind, CommentOrigin, Connection, Conversation, ConversationKind,
    FolderPath,
};
use dekopon_config::{LocalCatalog, Skill};
use dekopon_core::{
    AgentId, Subject,
    github::{GithubThread, RepoFullName},
};
use thiserror::Error;

use crate::{
    config::{
        FolderWarning, GithubEvent, MemoryKnobs, MemoryPolicy, ModelConfig, ResolvedConfig,
        ResolvedLiveness, ResolvedRoute, Steering, render_problems,
    },
    follow::FollowTable,
    progress::ProgressDetail,
    transport::{InboundMessage, github::repository_conversation},
    wake::Anchor,
};

#[derive(Clone, Debug)]
pub(crate) struct MountedModel(Arc<ModelConfig>);

impl std::ops::Deref for MountedModel {
    type Target = Arc<ModelConfig>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(test)]
impl From<ModelConfig> for MountedModel {
    fn from(model: ModelConfig) -> Self {
        Self(Arc::new(model))
    }
}

type Mounted = BTreeMap<String, MountedModel>;

#[derive(Clone, Debug)]
pub(crate) struct BoundRoute {
    pub path: FolderPath,
    pub transport: String,
    pub github_events: Option<Vec<GithubEvent>>,
    pub agent: AgentId,
    pub description: String,
    pub model_class: Option<String>,
    pub instructions: Option<String>,
    pub private_prompt_overrides: bool,
    pub skills: Arc<[Skill]>,
    pub mounted: Arc<Mounted>,
    pub model: MountedModel,
    pub thread_models: Arc<Mounted>,
    pub listen_model: Option<MountedModel>,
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

    pub(crate) fn models(&self) -> &[MountedModel] {
        self.failover
            .as_ref()
            .map_or(std::slice::from_ref(&self.model), |chain| &chain.steps)
    }

    pub(crate) fn binds(&self, model: &str) -> bool {
        self.mounted.contains_key(model)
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
pub(crate) enum Destination {
    Answering(Box<BoundRoute>),
    Disabled(AgentId),
    Silent,
}

impl Destination {
    pub(crate) fn answering(&self) -> Option<&BoundRoute> {
        match self {
            Self::Answering(route) => Some(route),
            Self::Disabled(_) | Self::Silent => None,
        }
    }

    pub(crate) fn disabled(&self, agent: &AgentId) -> bool {
        match self {
            Self::Disabled(id) => id == agent,
            Self::Answering(_) | Self::Silent => false,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RoutingTable {
    receives: BTreeMap<String, BTreeMap<String, Vec<GithubEvent>>>,
    routes: BTreeMap<FolderPath, Destination>,
    connections: BTreeMap<String, Connection>,
    chat_ids: ChatIds,
    pub(crate) models: BTreeMap<String, Arc<ModelConfig>>,
    root: Mounted,
    pub(crate) warnings: BTreeSet<FolderWarning>,
    guests: crate::proxy::Grants,
    descriptions: BTreeMap<String, String>,
}

impl RoutingTable {
    #[cfg(test)]
    pub(crate) fn mount_for_test(&mut self, name: String, model: Arc<ModelConfig>) {
        self.models.insert(name.clone(), Arc::clone(&model));
        self.root
            .insert(name.clone(), MountedModel(Arc::clone(&model)));
        for folder in self.routes.values_mut() {
            if let Destination::Answering(route) = folder {
                Arc::make_mut(&mut route.mounted)
                    .insert(name.clone(), MountedModel(Arc::clone(&model)));
            }
        }
    }

    pub(crate) fn description(&self, agent: &AgentId) -> Option<&str> {
        self.descriptions.get(agent.as_str()).map(String::as_str)
    }

    pub(crate) fn routes(&self) -> impl Iterator<Item = &BoundRoute> {
        self.routes.values().filter_map(Destination::answering)
    }

    pub(crate) const fn guests(&self) -> &crate::proxy::Grants {
        &self.guests
    }

    pub(crate) fn follow_route(
        &self,
        transport: &str,
        conversation: &Conversation,
    ) -> Option<&BoundRoute> {
        self.land(transport, conversation, None)
            .answering()
            .filter(|route| route.supports_follow(conversation))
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
        let mounted = |folder: &FolderPath| -> Mounted {
            config.origins[folder]
                .mounts
                .keys()
                .filter_map(|name| {
                    by_name
                        .get(name)
                        .map(|config| (name.clone(), MountedModel(Arc::clone(config))))
                })
                .collect()
        };
        let mut routes = BTreeMap::new();
        let mut connections = BTreeMap::new();
        for path in config.origins.keys() {
            if let Some(connection) = path.connection() {
                connections.insert(connection.name().to_owned(), connection.clone());
                routes.insert(path.clone(), Destination::Silent);
            }
        }
        let (mut problems, mut warnings) = check_agents(config, catalog);
        for route in &config.routes {
            let Some(agent) = catalog.agent(&route.agent) else {
                continue;
            };
            let source = |key: &str| {
                config
                    .origins
                    .get(&route.path)
                    .and_then(|sources| sources.keys.get(key))
                    .unwrap_or(&route.path)
            };
            let available = mounted(&route.path);
            let selected = select_models(
                route,
                &available,
                agent.spec.model_class.as_deref(),
                config.sessions.max_conversations,
            );
            let Selection {
                model,
                failover,
                thread_models,
                listen_model,
            } = match selected {
                Ok(Some(selection)) if agent.spec.enabled => selection,
                Ok(selected) => {
                    if agent.spec.enabled {
                        warnings.insert(FolderWarning::NoModel {
                            folder: source("agent").clone(),
                            agent: route.agent.clone(),
                        });
                    } else if selected.is_some() && route.memory_knobs.is_some() {
                        routes.insert(
                            route.path.clone(),
                            Destination::Disabled(route.agent.clone()),
                        );
                    }
                    continue;
                }
                Err(problem) => {
                    problems.push(problem);
                    continue;
                }
            };
            if let Some(summaries) = route.class_summaries() {
                warnings.extend(summaries.doubts(
                    source("memory.summaries"),
                    Some(&model),
                    &config.metering,
                    config.memory.summaries.queue,
                ));
            }
            routes.insert(
                route.path.clone(),
                Destination::Answering(Box::new(BoundRoute {
                    thread_models: Arc::new(thread_models),
                    listen_model,
                    path: route.path.clone(),
                    transport: route.transport.clone(),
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
                    model,
                    mounted: Arc::new(available),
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
                })),
            );
        }
        let mut table = Self {
            receives: Self::github_receipts(config),
            routes,
            connections,
            chat_ids: config.chat_ids.clone(),
            root: mounted(&FolderPath::Root),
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
            .flat_map(|route| route.mounted.values())
            .filter(|model| seen.insert(model.name().to_owned()))
            .map(|model| model.as_ref())
            .collect()
    }

    pub(crate) fn new_binding(&self, model: &str, baseline: &Self) -> bool {
        self.routes()
            .filter(|route| route.binds(model))
            .any(|route| {
                !baseline
                    .nearest_destination(&route.path)
                    .and_then(Destination::answering)
                    .is_some_and(|old| {
                        old.agent == route.agent
                            && old.binds(model)
                            && (route.model.name() != model || old.model.name() == model)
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
            .filter(|route| route.lists(event))
    }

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
        self.connections
            .keys()
            .filter(|transport| !self.receives.contains_key(*transport))
            .filter_map(|transport| self.land(transport, &conversation, None).answering())
            .any(|route| route.lists(GithubEvent::WorkflowRun))
    }

    pub fn route(&self, message: &InboundMessage) -> Option<&BoundRoute> {
        self.find_destination(
            &message.transport,
            &message.conversation,
            message.subject.name(),
            message.comment.as_deref(),
        )
        .answering()
        .filter(|route| {
            message
                .reaction_agent()
                .is_none_or(|agent| route.accepts_reaction(agent))
        })
    }

    pub(crate) fn route_for_claim(
        &self,
        claim: &dekopon_broker_protocol::Attestation,
    ) -> Option<&BoundRoute> {
        let scope = claim.scope.as_ref()?;
        self.find_destination(
            scope.transport.as_str(),
            &scope.conversation,
            claim.subjects.name(),
            claim.comment.as_deref(),
        )
        .answering()
        .filter(|route| route.agent == claim.agent && route.path.service() == Some(scope.kind))
    }

    pub(crate) fn summary_models(
        &self,
        claim: Option<&dekopon_broker_protocol::Attestation>,
    ) -> &Mounted {
        claim
            .and_then(|claim| self.route_for_claim(claim))
            .map_or(&self.root, |route| &route.mounted)
    }

    pub(crate) fn route_for_anchor(&self, anchor: &Anchor) -> Option<&BoundRoute> {
        self.answering(anchor)
            .filter(|route| &route.agent == anchor.agent())
    }

    pub(crate) fn answering(&self, anchor: &Anchor) -> Option<&BoundRoute> {
        self.destination(anchor).answering()
    }

    pub(crate) fn destination(&self, anchor: &Anchor) -> &Destination {
        self.find_destination(
            anchor.transport().as_str(),
            anchor.conversation(),
            anchor.subject(),
            anchor.comment.as_deref(),
        )
    }

    pub(crate) fn saved_destination(&self, anchor: &crate::store::AnchorRow) -> &Destination {
        self.find_destination(
            anchor.transport.as_str(),
            &anchor.conversation,
            &anchor.subject,
            anchor.comment.as_deref(),
        )
    }

    fn find_destination(
        &self,
        transport: &str,
        conversation: &Conversation,
        subject: &Subject,
        comment: Option<&CommentOrigin>,
    ) -> &Destination {
        let destination = comment.map_or(subject, |origin| origin.destination.name());
        self.land(transport, conversation, Some(destination))
    }

    pub(crate) fn find(
        &self,
        transport: &str,
        conversation: &Conversation,
        subject: &Subject,
    ) -> Option<&BoundRoute> {
        self.land(transport, conversation, Some(subject))
            .answering()
    }

    fn land(
        &self,
        transport: &str,
        conversation: &Conversation,
        person: Option<&Subject>,
    ) -> &Destination {
        self.connections
            .get(transport)
            .and_then(|connection| self.chat_ids.deepest(connection, conversation, person))
            .and_then(|path| self.nearest_destination(&path))
            .unwrap_or(&Destination::Silent)
    }

    fn nearest_destination(&self, path: &FolderPath) -> Option<&Destination> {
        path.upward().find_map(|path| self.routes.get(&path))
    }

    pub fn len(&self) -> usize {
        self.routes.len()
    }
}

fn check_agents(
    config: &ResolvedConfig,
    catalog: &LocalCatalog,
) -> (Vec<RouteProblem>, BTreeSet<FolderWarning>) {
    let mut problems = Vec::new();
    let mut warnings = BTreeSet::new();
    for (path, id) in &config.agents {
        match catalog.agent(id) {
            None => problems.push(RouteProblem::UnknownAgent {
                route: path.clone(),
            }),
            Some(agent) if !agent.spec.enabled => {
                warnings.insert(FolderWarning::DisabledAgent {
                    folder: path.clone(),
                    agent: id.clone(),
                });
            }
            Some(_) => {}
        }
    }
    (problems, warnings)
}

fn model_for_class<'a>(
    models: &'a Mounted,
    route: FolderPath,
    agent: &AgentId,
    class: &str,
) -> Result<&'a MountedModel, RouteProblem> {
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
            route: Box::new(route),
            agent: agent.to_string(),
            class: class.to_owned(),
            models: matches
                .iter()
                .map(|model| model.name().to_owned())
                .collect(),
        }),
    }
}

struct Selection {
    model: MountedModel,
    failover: Option<Arc<crate::session::Failover>>,
    thread_models: Mounted,
    listen_model: Option<MountedModel>,
}

fn select_models(
    route: &ResolvedRoute,
    mounted: &Mounted,
    class: Option<&str>,
    capacity: usize,
) -> Result<Option<Selection>, RouteProblem> {
    let named = |name: &String| {
        mounted
            .get(name)
            .cloned()
            .ok_or_else(|| RouteProblem::UnknownModel {
                route: route.path.clone(),
                model: name.clone(),
            })
    };
    let model = match (&route.model, class) {
        (Some(name), _) => named(name)?,
        (None, Some(class)) => {
            model_for_class(mounted, route.path.clone(), &route.agent, class)?.clone()
        }
        (None, None) => return Ok(None),
    };
    let failover = match &route.failover {
        None => None,
        Some(chain) => {
            let steps = chain.steps.iter().map(named).collect::<Result<_, _>>()?;
            Some(Arc::new(crate::session::Failover::new(
                steps,
                chain.sticky,
                capacity,
            )))
        }
    };
    let thread_models = route
        .thread_models
        .iter()
        .map(|name| named(name).map(|model| (name.clone(), model)))
        .collect::<Result<_, _>>()?;
    let listen_model = route.listen_model.as_ref().map(named).transpose()?;
    Ok(Some(Selection {
        model,
        failover,
        thread_models,
        listen_model,
    }))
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
    #[error("{route} names an agent which is not in the catalog")]
    UnknownAgent { route: FolderPath },
    #[error(
        "{route}: model {model:?} is not mounted here. Check models on this folder and its ancestors"
    )]
    UnknownModel { route: FolderPath, model: String },
    #[error("{route}: agent {agent:?} needs model class {class:?}, which no mounted model offers")]
    NoModelForClass {
        route: FolderPath,
        agent: String,
        class: String,
    },
    #[error(
        "{route}: agent {agent:?} requests class {class:?} offered by {models:?}. Set model on the folder"
    )]
    AmbiguousModelClass {
        route: Box<FolderPath>,
        agent: String,
        class: String,
        models: Vec<String>,
    },
}
