use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use dekopon_capability::EffectKind;
use dekopon_core::{
    Actor, AgentId, CapabilityId, ProviderId, SecretDrn, SecretSinkKind, SecretUseProposal,
};
use dekopon_policy::{
    DEFAULT_SECRET_USE_POLICY_ID, SecretSelection, SecretUseEffect, SecretUsePolicy,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{Broker, ConstraintCatalog, ConstraintSet, SecretCatalog, SecretUseBinding};

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(transparent)]
pub struct AgentCredentials {
    pub by_provider: BTreeMap<ProviderId, ProviderCredentials>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ProviderCredentials {
    pub default: BTreeSet<SecretDrn>,
    pub pick: BTreeSet<SecretDrn>,
    pub egress: BTreeSet<SecretDrn>,
}

impl ProviderCredentials {
    pub fn entries(&self) -> impl Iterator<Item = (CredentialRole, &SecretDrn)> {
        [
            (CredentialRole::Default, &self.default),
            (CredentialRole::Pick, &self.pick),
            (CredentialRole::Egress, &self.egress),
        ]
        .into_iter()
        .flat_map(|(role, secrets)| secrets.iter().map(move |secret| (role, secret)))
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Roles {
    default: BTreeSet<SecretDrn>,
    pick: BTreeSet<SecretDrn>,
    egress: BTreeSet<SecretDrn>,
}

impl<'de> Deserialize<'de> for ProviderCredentials {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Forms;
        impl<'de> serde::de::Visitor<'de> for Forms {
            type Value = ProviderCredentials;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a list of secret DRNs, or a map of default, pick and egress")
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut list: A,
            ) -> Result<Self::Value, A::Error> {
                let mut credentials = ProviderCredentials::default();
                credentials.default.extend(list.next_element()?);
                while let Some(secret) = list.next_element()? {
                    credentials.pick.insert(secret);
                }
                Ok(credentials)
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Self::Value, A::Error> {
                let Roles {
                    default,
                    pick,
                    egress,
                } = Roles::deserialize(serde::de::value::MapAccessDeserializer::new(map))?;
                Ok(ProviderCredentials {
                    default,
                    pick,
                    egress,
                })
            }
        }
        deserializer.deserialize_any(Forms)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum CredentialRole {
    Default,
    Pick,
    Egress,
}

impl CredentialRole {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Pick => "pick",
            Self::Egress => "egress",
        }
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum CredentialProblem {
    #[error("agents.{agent}.credentials.{provider} names a provider no loaded manifest declares")]
    UnknownProvider {
        agent: AgentId,
        provider: ProviderId,
    },
    #[error(
        "agents.{agent}.credentials.{provider}.default lists {}, which all bind {}; keep one default for each capability and list the others under pick",
        join(.secrets),
        join(.capabilities)
    )]
    OverlappingDefaults {
        agent: AgentId,
        provider: ProviderId,
        secrets: Vec<SecretDrn>,
        capabilities: Vec<CapabilityId>,
    },
    #[error(
        "agents.{agent}.credentials.{provider} lists {secret}, which the secret map binds more than once for {}; a listed credential needs one sink for each capability",
        join(.capabilities)
    )]
    AmbiguousCredential {
        agent: AgentId,
        provider: ProviderId,
        secret: SecretDrn,
        capabilities: Vec<CapabilityId>,
    },
    #[error(
        "capabilities.{provider}.capabilities.{capability}.egressProfile names {secret}, which no agent lists under credentials.{provider}.egress"
    )]
    UnlistedEgressProfile {
        provider: ProviderId,
        capability: CapabilityId,
        secret: SecretDrn,
    },
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum CredentialWarning {
    #[error("UNLISTED: {secret} is bound in the secret map, but no agent lists it")]
    Unlisted { secret: SecretDrn },
    #[error(
        "UNBOUND: agents.{agent}.credentials.{provider} lists {secret} as {}, which no {provider} capability can use: {}",
        role.as_str(),
        unbound_cause(*.role)
    )]
    Unbound {
        agent: AgentId,
        provider: ProviderId,
        role: CredentialRole,
        secret: SecretDrn,
    },
    #[error(
        "UNKNOWN AGENT: agents.{agent}.credentials is set, but no policy names that agent in agent.prompt or context.agent"
    )]
    UnknownAgent { agent: AgentId },
}

impl CredentialWarning {
    #[must_use]
    pub const fn reason(&self) -> &'static str {
        match self {
            Self::Unlisted { .. } => "unlisted-credential",
            Self::Unbound { .. } => "unbound-credential",
            Self::UnknownAgent { .. } => "unknown-agent",
        }
    }
}

const fn unbound_cause(role: CredentialRole) -> &'static str {
    match role {
        CredentialRole::Default => "a default needs an HTTP binding in the secret map",
        CredentialRole::Pick => "a pick needs an HTTP or VM persona binding in the secret map",
        CredentialRole::Egress => {
            "an egress login needs an egressProfile that names it, and a vmEgressProfile binding for that capability or a chatgptSubscription source"
        }
    }
}

fn join<T: fmt::Display>(values: &[T]) -> String {
    values
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialAccess {
    pub credentials: Vec<CredentialRow>,
    pub uncredentialed: Vec<UncredentialedRow>,
    #[serde(skip)]
    pub warnings: Vec<CredentialWarning>,
}

impl CredentialAccess {
    pub const HEADING: &str =
        "Who may hold each credential. Cedar decides which people and places.";
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialRow {
    pub secret: SecretDrn,
    pub capabilities: Vec<BoundCapability>,
    pub egress_profiles: Vec<CapabilityId>,
    pub agents: Vec<CredentialListing>,
    pub policies: Vec<SecretUsePolicy>,
    pub runners: Vec<CredentialRow>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BoundCapability {
    pub capability: CapabilityId,
    pub effect: EffectKind,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialListing {
    pub agent: AgentId,
    pub provider: ProviderId,
    pub role: CredentialRole,
    pub unbound: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UncredentialedRow {
    pub agent: AgentId,
    pub provider: ProviderId,
    pub capabilities: Vec<CapabilityId>,
}

impl CredentialRow {
    fn details(&self, formatter: &mut fmt::Formatter<'_>, indent: &str) -> fmt::Result {
        for bound in &self.capabilities {
            write!(formatter, "\n{indent}capability\t{}", bound.capability)?;
            match bound.effect {
                EffectKind::ReadOnly => {}
                EffectKind::LocalWrite | EffectKind::ExternalWrite => {
                    formatter.write_str("\twrite")?;
                }
            }
        }
        for capability in &self.egress_profiles {
            write!(formatter, "\n{indent}egress profile\t{capability}")?;
        }
        for listing in &self.agents {
            write!(
                formatter,
                "\n{indent}agent\t{}\t{} {}",
                listing.agent,
                listing.provider,
                listing.role.as_str()
            )?;
            if listing.unbound {
                formatter.write_str("\tUNBOUND")?;
            }
        }
        let mut forbids = Vec::new();
        for policy in &self.policies {
            match policy.effect {
                SecretUseEffect::Permit => {
                    let flags = policy
                        .flags
                        .iter()
                        .map(|flag| flag.as_str())
                        .collect::<Vec<_>>();
                    write!(
                        formatter,
                        "\n{indent}permit\t{}\t{}",
                        policy.id,
                        flags.join(", ")
                    )?;
                }
                SecretUseEffect::Forbid => forbids.push(policy.id.as_str()),
            }
        }
        write!(formatter, "\n{indent}forbids\t{}", forbids.len())?;
        if !forbids.is_empty() {
            write!(formatter, "\t{}", forbids.join(", "))?;
        }
        for runner in &self.runners {
            write!(formatter, "\n{indent}runner\t{}", runner.secret)?;
            runner.details(formatter, &format!("{indent}  "))?;
        }
        Ok(())
    }
}

impl fmt::Display for CredentialRow {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "credential\t{}", self.secret)?;
        if self.agents.is_empty() {
            formatter.write_str("\tUNLISTED")?;
        }
        self.details(formatter, "  ")
    }
}

impl fmt::Display for UncredentialedRow {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "agent\t{}\t{}", self.agent, self.provider)?;
        for capability in &self.capabilities {
            write!(formatter, "\n  {capability}: no credential")?;
        }
        Ok(())
    }
}

impl fmt::Display for CredentialAccess {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(Self::HEADING)?;
        for row in &self.credentials {
            write!(formatter, "\n{row}")?;
        }
        for row in &self.uncredentialed {
            write!(formatter, "\n{row}")?;
        }
        for warning in &self.warnings {
            write!(formatter, "\n{warning}")?;
        }
        Ok(())
    }
}

impl ConstraintCatalog {
    #[must_use]
    pub fn with_agent_credentials(mut self, agents: BTreeMap<AgentId, AgentCredentials>) -> Self {
        self.agents = agents;
        self
    }

    pub(crate) fn listed(
        &self,
        actor: &Actor,
        provider: &ProviderId,
    ) -> Option<&ProviderCredentials> {
        match actor {
            Actor::Agent { agent } => self.agents.get(agent)?.by_provider.get(provider),
            Actor::Human { .. } | Actor::Service { .. } => None,
        }
    }

    pub(crate) fn egress_profile<'a>(
        &self,
        set: &'a ConstraintSet,
        actor: &Actor,
    ) -> Option<&'a SecretDrn> {
        let profile = &set.egress_profile.as_ref()?.drn;
        self.listed(actor, &set.provider)?
            .egress
            .contains(profile)
            .then_some(profile)
    }

    fn lists(&self) -> impl Iterator<Item = (&AgentId, &ProviderId, &ProviderCredentials)> {
        self.agents.iter().flat_map(|(agent, credentials)| {
            credentials
                .by_provider
                .iter()
                .map(move |(provider, list)| (agent, provider, list))
        })
    }

    fn of_provider<'a>(
        &'a self,
        provider: &'a ProviderId,
    ) -> impl Iterator<Item = (&'a CapabilityId, &'a ConstraintSet)> {
        self.iter()
            .filter(move |(_, set)| &set.provider == provider)
    }
}

impl SecretCatalog {
    fn default_binding<'a>(
        &'a self,
        list: &ProviderCredentials,
        capability: &CapabilityId,
    ) -> Option<&'a SecretUseBinding> {
        list.default
            .iter()
            .find_map(|secret| self.http_binding(capability, secret))
    }

    fn http_binding(
        &self,
        capability: &CapabilityId,
        secret: &SecretDrn,
    ) -> Option<&SecretUseBinding> {
        if self.reserved_runner_secrets.contains(secret) {
            return None;
        }
        self.bindings.iter().find(|binding| {
            &binding.secret == secret
                && binding.capabilities.contains(capability)
                && match binding.sink {
                    SecretSinkKind::HttpBearer
                    | SecretSinkKind::HttpBasic
                    | SecretSinkKind::HttpBot => true,
                    SecretSinkKind::VmExecStdin | SecretSinkKind::VmEgressProfile => false,
                }
        })
    }

    fn can_use(
        &self,
        role: CredentialRole,
        secret: &SecretDrn,
        capability: &CapabilityId,
        set: &ConstraintSet,
    ) -> bool {
        match role {
            CredentialRole::Default => self.http_binding(capability, secret).is_some(),
            CredentialRole::Pick => {
                self.http_binding(capability, secret).is_some()
                    || (self
                        .binding_for_sink(capability, secret, SecretSinkKind::VmExecStdin)
                        .is_some()
                        && self.runner_binding(capability, secret).is_some())
            }
            CredentialRole::Egress => {
                set.egress_profile
                    .as_ref()
                    .is_some_and(|profile| &profile.drn == secret)
                    && (self
                        .binding_for_sink(capability, secret, SecretSinkKind::VmEgressProfile)
                        .is_some()
                        || self.subscription_profiles.contains(secret))
            }
        }
    }

    pub(crate) fn credential_problems(
        &self,
        constraints: &ConstraintCatalog,
        providers: &BTreeSet<ProviderId>,
    ) -> Vec<CredentialProblem> {
        let mut problems = Vec::new();
        for (agent, provider, list) in constraints.lists() {
            if !providers.contains(provider) {
                problems.push(CredentialProblem::UnknownProvider {
                    agent: agent.clone(),
                    provider: provider.clone(),
                });
            }
            let mut overlaps = BTreeMap::<Vec<&SecretDrn>, Vec<CapabilityId>>::new();
            let mut ambiguous = BTreeMap::<&SecretDrn, Vec<CapabilityId>>::new();
            for (capability, _) in constraints.of_provider(provider) {
                let defaults = list
                    .default
                    .iter()
                    .filter(|secret| self.http_binding(capability, secret).is_some())
                    .collect::<Vec<_>>();
                if defaults.len() > 1 {
                    overlaps
                        .entry(defaults)
                        .or_default()
                        .push(capability.clone());
                }
                for secret in list
                    .entries()
                    .map(|(_, secret)| secret)
                    .collect::<BTreeSet<_>>()
                {
                    let bound = self.bindings.iter().filter(|binding| {
                        &binding.secret == secret && binding.capabilities.contains(capability)
                    });
                    if bound.count() > 1 {
                        ambiguous
                            .entry(secret)
                            .or_default()
                            .push(capability.clone());
                    }
                }
            }
            problems.extend(overlaps.into_iter().map(|(secrets, capabilities)| {
                CredentialProblem::OverlappingDefaults {
                    agent: agent.clone(),
                    provider: provider.clone(),
                    secrets: secrets.into_iter().cloned().collect(),
                    capabilities,
                }
            }));
            problems.extend(ambiguous.into_iter().map(|(secret, capabilities)| {
                CredentialProblem::AmbiguousCredential {
                    agent: agent.clone(),
                    provider: provider.clone(),
                    secret: secret.clone(),
                    capabilities,
                }
            }));
        }
        for (capability, set) in constraints.iter() {
            if let Some(profile) = &set.egress_profile
                && !constraints.lists().any(|(_, provider, list)| {
                    provider == &set.provider && list.egress.contains(&profile.drn)
                })
            {
                problems.push(CredentialProblem::UnlistedEgressProfile {
                    provider: set.provider.clone(),
                    capability: capability.clone(),
                    secret: profile.drn.clone(),
                });
            }
        }
        problems
    }
}

pub(crate) struct SelectedSecret<'a> {
    pub(crate) binding: &'a SecretUseBinding,
    pub(crate) selection: SecretSelection,
    pub(crate) runner: Option<SecretUseProposal>,
}

impl SelectedSecret<'_> {
    pub(crate) fn uses<'a>(
        &'a self,
        proposal: &'a SecretUseProposal,
    ) -> impl Iterator<Item = (&'a SecretUseProposal, SecretSelection)> {
        std::iter::once((proposal, self.selection)).chain(
            self.runner
                .as_ref()
                .map(|runner| (runner, SecretSelection::Runner)),
        )
    }
}

impl Broker {
    pub(crate) fn default_binding(
        &self,
        actor: &Actor,
        capability: &CapabilityId,
    ) -> Option<&SecretUseBinding> {
        let set = self.constraints.get(capability)?;
        let list = self.constraints.listed(actor, &set.provider)?;
        self.secrets.default_binding(list, capability)
    }

    pub(crate) fn select_secret(
        &self,
        actor: &Actor,
        capability: &CapabilityId,
        proposal: &SecretUseProposal,
    ) -> Option<SelectedSecret<'_>> {
        let set = self.constraints.get(capability)?;
        let list = self.constraints.listed(actor, &set.provider)?;
        let binding = self.secrets.binding(capability, proposal)?;
        let selection = if self.secrets.default_binding(list, capability) == Some(binding) {
            SecretSelection::Default
        } else if list.pick.contains(proposal.secret()) {
            SecretSelection::Proposed
        } else {
            return None;
        };
        let runner = match proposal {
            SecretUseProposal::VmExecStdin { secret } => Some(
                self.secrets
                    .runner_binding(capability, secret)
                    .and_then(SecretUseBinding::proposal)?,
            ),
            SecretUseProposal::HttpBearer { .. }
            | SecretUseProposal::HttpBasic { .. }
            | SecretUseProposal::HttpBot { .. } => None,
        };
        Some(SelectedSecret {
            binding,
            selection,
            runner,
        })
    }

    #[must_use]
    pub fn credential_access(&self) -> CredentialAccess {
        let mut warnings = Vec::new();
        let mut listings = BTreeMap::<&SecretDrn, Vec<CredentialListing>>::new();
        let mut uncredentialed = Vec::new();
        for (agent, provider, list) in self.constraints.lists() {
            for (role, secret) in list.entries() {
                let unbound = !self
                    .constraints
                    .of_provider(provider)
                    .any(|(capability, set)| self.secrets.can_use(role, secret, capability, set));
                if unbound {
                    warnings.push(CredentialWarning::Unbound {
                        agent: agent.clone(),
                        provider: provider.clone(),
                        role,
                        secret: secret.clone(),
                    });
                }
                listings.entry(secret).or_default().push(CredentialListing {
                    agent: agent.clone(),
                    provider: provider.clone(),
                    role,
                    unbound,
                });
            }
            let capabilities = self
                .constraints
                .of_provider(provider)
                .filter(|(capability, _)| self.secrets.default_binding(list, capability).is_none())
                .map(|(capability, _)| capability.clone())
                .collect::<Vec<_>>();
            if !capabilities.is_empty() {
                uncredentialed.push(UncredentialedRow {
                    agent: agent.clone(),
                    provider: provider.clone(),
                    capabilities,
                });
            }
        }
        warnings.extend(self.unknown_agents());
        let bound = self.secrets.drns().collect::<BTreeSet<_>>();
        let mut credentials = Vec::new();
        for secret in bound
            .iter()
            .copied()
            .chain(listings.keys().copied())
            .collect::<BTreeSet<_>>()
        {
            let listed = listings.get(secret);
            let mut personas = self
                .secrets
                .jwt_runners
                .iter()
                .filter(|(_, runner)| *runner == secret)
                .map(|(persona, _)| persona)
                .peekable();
            let derived = personas.peek().is_some();
            if listed.is_none() && !personas.any(|persona| listings.contains_key(persona)) {
                warnings.push(CredentialWarning::Unlisted {
                    secret: secret.clone(),
                });
            }
            if derived && listed.is_none() {
                continue;
            }
            let mut row = self.credential_row(secret, listed.cloned().unwrap_or_default());
            if let Some(runner) = self.secrets.jwt_runners.get(secret) {
                row.runners.push(self.credential_row(runner, Vec::new()));
            }
            credentials.push(row);
        }
        CredentialAccess {
            credentials,
            uncredentialed,
            warnings,
        }
    }

    #[must_use]
    pub fn credential_access_without_bindings(&self) -> CredentialAccess {
        CredentialAccess {
            credentials: Vec::new(),
            uncredentialed: Vec::new(),
            warnings: self.unknown_agents().collect(),
        }
    }

    fn unknown_agents(&self) -> impl Iterator<Item = CredentialWarning> {
        self.constraints
            .agents
            .iter()
            .filter(|(agent, credentials)| {
                !credentials.by_provider.is_empty() && !self.policy.names_agent(agent)
            })
            .map(|(agent, _)| CredentialWarning::UnknownAgent {
                agent: agent.clone(),
            })
    }

    fn credential_row(&self, secret: &SecretDrn, agents: Vec<CredentialListing>) -> CredentialRow {
        let capabilities = self
            .secrets
            .bindings
            .iter()
            .filter(|binding| &binding.secret == secret)
            .flat_map(|binding| &binding.capabilities)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(|capability| {
                Some(BoundCapability {
                    capability: capability.clone(),
                    effect: self.constraints.get(capability)?.effect,
                })
            })
            .collect();
        let egress_profiles = self
            .constraints
            .iter()
            .filter(|(_, set)| {
                set.egress_profile
                    .as_ref()
                    .is_some_and(|profile| &profile.drn == secret)
            })
            .map(|(capability, _)| capability.clone())
            .collect();
        let is_default = agents.iter().any(|listing| match listing.role {
            CredentialRole::Default => true,
            CredentialRole::Pick | CredentialRole::Egress => false,
        });
        let mut policies = self.policy.secret_use_policies(secret);
        // The built-in permit admits a credential only as some agent's listed default.
        policies.retain(|policy| is_default || policy.id != DEFAULT_SECRET_USE_POLICY_ID);
        CredentialRow {
            secret: secret.clone(),
            capabilities,
            egress_profiles,
            agents,
            policies,
            runners: Vec::new(),
        }
    }
}
