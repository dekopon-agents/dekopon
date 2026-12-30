use std::{collections::BTreeMap, fmt};

use dekopon_broker_protocol::OpenMemory;
use dekopon_capability::{StorageAccess, StorageConstraints, StorageRetention, StorageScope};
use dekopon_core::{AgentId, CapabilityId, MemoryName, ProviderFailureDetail, ProviderId};
use dekopon_policy::PolicyTarget;
use dekopon_storage_host::RetentionPolicies;
use serde::Deserialize;

use crate::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, BrokerBuildError, ConstraintCatalog,
    ConstraintSet, Refusal, logins::told, unevaluated_refusal,
};

const MEMORY_DENIED: &str = "memory-denied";
// A longer detail loses its end, and with it the names that follow.
const LISTED_BYTES: usize = 800;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct MemoryConfig {
    pub about: String,
    pub agent: Option<AgentId>,
    pub per: Option<MemoryOwner>,
    pub namespace: Option<ProviderId>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum MemoryOwner {
    Person,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Memory {
    about: String,
    database: Database,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Database {
    Deployment,
    Agent {
        agent: AgentId,
        namespace: ProviderId,
    },
    Person {
        agent: Option<AgentId>,
        namespace: ProviderId,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MemoryProblem {
    NamespaceMissing { memory: MemoryName },
    NamespaceAlone { memory: MemoryName },
    Retention { capability: CapabilityId },
}

impl fmt::Display for MemoryProblem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NamespaceMissing { memory } => write!(
                formatter,
                "memories.{memory} has `agent` or `per` but no `namespace`; name the storage \
                 namespace that holds those databases"
            ),
            Self::NamespaceAlone { memory } => write!(
                formatter,
                "memories.{memory} has a `namespace` but neither `agent` nor `per: person`; add \
                 one, or drop `namespace` for one database for the deployment"
            ),
            Self::Retention { capability } => write!(
                formatter,
                "capability {capability} has storage scope memory and an idle TTL; a memory is \
                 always kept, so drop `retention`"
            ),
        }
    }
}

impl Memory {
    fn resolve(memory: &MemoryName, config: MemoryConfig) -> Result<Self, MemoryProblem> {
        let database = match (config.per, config.agent, config.namespace) {
            (None, None, None) => Database::Deployment,
            (None, None, Some(_)) => {
                return Err(MemoryProblem::NamespaceAlone {
                    memory: memory.clone(),
                });
            }
            (Some(_), _, None) | (None, Some(_), None) => {
                return Err(MemoryProblem::NamespaceMissing {
                    memory: memory.clone(),
                });
            }
            (None, Some(agent), Some(namespace)) => Database::Agent { agent, namespace },
            (Some(MemoryOwner::Person), agent, Some(namespace)) => {
                Database::Person { agent, namespace }
            }
        };
        Ok(Self {
            about: config.about,
            database,
        })
    }

    fn place(&self) -> (StorageScope, Option<&ProviderId>) {
        match &self.database {
            Database::Deployment => (StorageScope::Memory, None),
            Database::Agent { namespace, .. } => (StorageScope::Agent, Some(namespace)),
            Database::Person { namespace, .. } => (StorageScope::Instance, Some(namespace)),
        }
    }

    pub(crate) fn open_in(&self, storage: &mut StorageConstraints) {
        let (scope, namespace) = self.place();
        storage.scope = scope;
        storage.namespace = namespace.cloned();
    }

    pub(crate) fn agent(&self) -> Option<&AgentId> {
        match &self.database {
            Database::Deployment => None,
            Database::Agent { agent, .. } => Some(agent),
            Database::Person { agent, .. } => agent.as_ref(),
        }
    }

    // A wake in a mapped channel runs as the channel, which has no database of its own to open.
    fn has_owner(&self, context: &AuthenticatedContext) -> bool {
        match &self.database {
            Database::Deployment | Database::Agent { .. } => true,
            Database::Person { .. } => context.space.as_ref() != Some(context.principal()),
        }
    }
}

impl ConstraintSet {
    #[must_use]
    pub fn takes_memory(&self) -> bool {
        self.constraints
            .storage
            .as_ref()
            .is_some_and(|storage| storage.scope == StorageScope::Memory)
    }
}

impl ConstraintCatalog {
    pub fn with_memories(
        mut self,
        memories: BTreeMap<MemoryName, MemoryConfig>,
    ) -> Result<Self, BrokerBuildError> {
        let mut problems = Vec::new();
        for (name, config) in memories {
            match Memory::resolve(&name, config) {
                Ok(memory) => {
                    self.memories.insert(name, memory);
                }
                Err(problem) => problems.push(problem),
            }
        }
        problems.extend(self.sets.iter().filter_map(|(capability, set)| {
            let storage = set.constraints.storage.as_ref()?;
            (set.takes_memory() && storage.retention != StorageRetention::Keep).then(|| {
                MemoryProblem::Retention {
                    capability: capability.clone(),
                }
            })
        }));
        if problems.is_empty() {
            Ok(self)
        } else {
            Err(BrokerBuildError::InvalidMemories { problems })
        }
    }

    // A capability that still declares the same storage decides how long it is kept.
    pub(crate) fn keep_memories(&self, policies: &mut RetentionPolicies) {
        for memory in self.memories.values() {
            if let (scope, Some(namespace)) = memory.place() {
                policies
                    .namespaces
                    .entry((namespace.clone(), scope))
                    .or_insert(StorageRetention::Keep);
            }
        }
    }
}

impl Broker {
    pub(crate) fn targets(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
    ) -> Vec<PolicyTarget> {
        if !set.takes_memory() {
            return vec![set.policy_target(capability, None)];
        }
        self.constraints
            .memories
            .iter()
            .filter(|(_, memory)| memory.has_owner(context))
            .map(|(name, _)| set.policy_target(capability, Some(name)))
            .collect()
    }

    pub(crate) fn named_memory(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
        asked: Option<&MemoryName>,
    ) -> Result<Option<&Memory>, Refusal> {
        match (set.takes_memory(), asked) {
            (false, None) => Ok(None),
            (false, Some(_)) => Err(Refusal {
                detail: Some(Box::new(told(
                    MEMORY_DENIED,
                    capability,
                    format!(
                        "{capability} doesn't open a memory here, so nothing ran. The operator has to give it storage scope `memory`."
                    ),
                ))),
                ..unevaluated_refusal(MEMORY_DENIED)
            }),
            (true, asked) => asked
                .and_then(|name| self.constraints.memories.get(name))
                .filter(|memory| memory.has_owner(context))
                .map(Some)
                .ok_or_else(|| {
                    self.memory_closed(
                        context,
                        capability,
                        asked,
                        unevaluated_refusal(MEMORY_DENIED),
                    )
                }),
        }
    }

    // One answer whether the memory is unknown or closed, so it never says which exist.
    pub(crate) fn memory_closed(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        asked: Option<&MemoryName>,
        refusal: Refusal,
    ) -> Refusal {
        let mut sentence = match asked {
            Some(name) => format!("{capability} can't open a memory named {name} here."),
            None => format!("{capability} needs the name of a memory."),
        };
        let open = self.memories_open(context);
        let name = |memory: &OpenMemory| match memory.access {
            StorageAccess::ReadOnly => format!("{} (read-only)", memory.name),
            StorageAccess::ReadWrite => memory.name.to_string(),
        };
        let full = open
            .iter()
            .map(|memory| format!("\n- {}: {}", name(memory), memory.about))
            .collect::<String>();
        if open.is_empty() {
            sentence.push_str(" No memory is open here.");
        } else if full.len() <= LISTED_BYTES {
            sentence.push_str(" Open here:");
            sentence.push_str(&full);
        } else {
            let names = open.iter().map(name).collect::<Vec<_>>();
            sentence.push_str(&format!(" Open here: {}.", names.join(", ")));
        }
        Refusal {
            wire: MEMORY_DENIED,
            detail: Some(Box::new(ProviderFailureDetail::new(
                MEMORY_DENIED,
                &sentence,
            ))),
            ..refusal
        }
    }

    fn memories_open(&self, context: &AuthenticatedContext) -> Vec<OpenMemory> {
        let takers = self
            .constraints
            .iter()
            .filter(|(_, set)| set.takes_memory() && set.available_in(context))
            .filter_map(|(capability, set)| {
                Some((capability, set, set.constraints.storage.as_ref()?.access))
            })
            .collect::<Vec<_>>();
        self.constraints
            .memories
            .iter()
            .filter(|(_, memory)| memory.has_owner(context))
            .filter_map(|(name, memory)| {
                let access = takers
                    .iter()
                    .filter(|(capability, set, _)| {
                        self.authorize_capability(
                            context,
                            set.policy_target(capability, Some(name)),
                            None,
                        )
                        .allowed
                    })
                    .map(|(_, _, access)| *access)
                    .max()?;
                Some(OpenMemory {
                    name: name.clone(),
                    about: memory.about.clone(),
                    access,
                })
            })
            .collect()
    }

    #[must_use]
    pub fn session_memories(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        attestation: Option<&Attestation>,
    ) -> Vec<OpenMemory> {
        let Some(claim) = attestation else {
            return Vec::new();
        };
        match self.resolve_context(peer, grant, claim) {
            (context, None) => self.memories_open(&context),
            (_, Some(_)) => Vec::new(),
        }
    }
}
