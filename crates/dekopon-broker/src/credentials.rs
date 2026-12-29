use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use dekopon_capability::{EffectKind, is_destination_scope};
use dekopon_core::{
    Actor, AgentId, CapabilityId, ProviderId, SecretDrn, SecretSinkKind, SecretUse, SecretUseForm,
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
    pick: BTreeSet<Pick>,
    egress: BTreeSet<SecretDrn>,
}

#[derive(Eq, PartialEq, Ord, PartialOrd)]
struct Pick(SecretDrn);

impl<'de> Deserialize<'de> for Pick {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        SecretDrn::parse_entry(String::deserialize(input)?)
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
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
                while let Some(Pick(secret)) = list.next_element()? {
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
                    pick: pick.into_iter().map(|Pick(secret)| secret).collect(),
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
        "agents.{agent}.credentials.{provider}.default lists {}, which all bind {} on {}; keep one default for each capability and host and list the others under pick",
        join(.secrets),
        join(.capabilities),
        join(.hosts)
    )]
    OverlappingDefaults {
        agent: AgentId,
        provider: ProviderId,
        secrets: Vec<SecretDrn>,
        capabilities: Vec<CapabilityId>,
        hosts: Vec<String>,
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
    #[error(
        "capabilities.{provider}.capabilities.{capability}.egressProfile requires exact allowedHosts on the httpBearer binding for {secret}"
    )]
    WildcardEgressBearer {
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
    #[error("REFUSED: agents.{agent}.credentials.{provider} {}", refused_cause(.capabilities, .gap))]
    Refused {
        agent: AgentId,
        provider: ProviderId,
        capabilities: Vec<CapabilityId>,
        gap: LoginGap,
    },
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum LoginGap {
    EveryHost,
    Unnamed,
    Hosts(Vec<String>),
}

fn refused_cause(capabilities: &[CapabilityId], gap: &LoginGap) -> String {
    let commands = join(capabilities);
    let fix = "bind a listed login there, or list a `sink: none` entry as a default";
    match gap {
        LoginGap::EveryHost => format!("has no login bound for {commands}; {fix}"),
        LoginGap::Unnamed => format!(
            "has no default login for {commands}, only picks; a call that names none uses the one pick open to the person asking, and is refused when that is none or several: list a default or a `sink: none` entry, or permit each person one"
        ),
        LoginGap::Hosts(hosts) => {
            format!(
                "has no default login on {} for {commands}; {fix}",
                join(hosts)
            )
        }
    }
}

impl CredentialWarning {
    #[must_use]
    pub const fn reason(&self) -> &'static str {
        match self {
            Self::Unlisted { .. } => "unlisted-credential",
            Self::Unbound { .. } => "unbound-credential",
            Self::UnknownAgent { .. } => "unknown-agent",
            Self::Refused { .. } => "refused-command",
        }
    }
}

const fn unbound_cause(role: CredentialRole) -> &'static str {
    match role {
        CredentialRole::Default => "a default needs an HTTP or `none` binding in the secret map",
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
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BoundCapability {
    pub capability: CapabilityId,
    pub effect: EffectKind,
    pub sink: SecretSinkKind,
    pub hosts: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,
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
    pub unnamed: UnnamedCall,
    pub capabilities: Vec<CapabilityId>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum UnnamedCall {
    Anonymous,
    NeedsName,
    Refused,
}

impl UnnamedCall {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Anonymous => "no credential",
            Self::NeedsName => "the one pick open to the person, else refused without --secret",
            Self::Refused => "refused, no login bound",
        }
    }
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
            write!(formatter, "\t{}", bound.sink)?;
            if let Some(header) = &bound.header {
                write!(formatter, " {header}")?;
            }
            write!(formatter, " on {}", bound.hosts.join(", "))?;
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
            write!(formatter, "\n  {capability}: {}", self.unnamed.as_str())?;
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
    pub(crate) fn default_bindings<'a>(
        &'a self,
        list: &ProviderCredentials,
        capability: &CapabilityId,
    ) -> Vec<&'a SecretUseBinding> {
        list.default
            .iter()
            .filter_map(|secret| self.http_binding(capability, secret))
            .collect()
    }

    pub(crate) fn http_binding(
        &self,
        capability: &CapabilityId,
        secret: &SecretDrn,
    ) -> Option<&SecretUseBinding> {
        self.bindings.iter().find(|binding| {
            &binding.secret == secret
                && binding.capabilities.contains(capability)
                && binding.serves_http()
        })
    }

    pub(crate) fn unnamed_login<'a>(
        &'a self,
        list: &'a ProviderCredentials,
        capability: &CapabilityId,
        set: &ConstraintSet,
    ) -> CommandLogin<'a> {
        let mut defaults = self.default_bindings(list, capability);
        let bound = !defaults.is_empty();
        defaults.retain(|binding| binding.sink != SecretSinkKind::AwsSigV4);
        match defaults.as_slice() {
            [] if bound => CommandLogin::NeedsName {
                listed: &list.default,
                open: Vec::new(),
            },
            [] if set.constraints.http.is_none() => CommandLogin::Anonymous,
            [] if !list.default.is_empty() => CommandLogin::Unbound(&list.default),
            [] if !list.pick.is_empty() => CommandLogin::NeedsName {
                listed: &list.pick,
                open: Vec::new(),
            },
            [] => CommandLogin::Anonymous,
            [only] if !only.sends_nothing() => CommandLogin::One {
                binding: only,
                listed: &list.default,
            },
            [_, ..] => CommandLogin::ByHost {
                bindings: defaults,
                listed: &list.default,
            },
        }
    }

    pub(crate) fn sendable_picks<'a>(
        &'a self,
        list: &ProviderCredentials,
        capability: &CapabilityId,
        kind: CommandKind,
    ) -> Vec<&'a SecretUseBinding> {
        let defaults = self.default_bindings(list, capability);
        list.pick
            .iter()
            .filter_map(|secret| self.http_binding(capability, secret))
            .filter(|binding| kind.sends(binding) && !defaults.contains(binding))
            .collect()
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
                self.http_binding(capability, secret)
                    .is_some_and(|binding| !binding.sends_nothing())
                    || self
                        .binding_for_sink(capability, secret, SecretSinkKind::VmPrecondition)
                        .is_some()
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
            let mut overlaps = BTreeMap::<(Vec<SecretDrn>, Vec<String>), Vec<CapabilityId>>::new();
            let mut ambiguous = BTreeMap::<&SecretDrn, Vec<CapabilityId>>::new();
            for (capability, _) in constraints.of_provider(provider) {
                for overlap in shared_hosts(&self.default_bindings(list, capability)) {
                    overlaps
                        .entry(overlap)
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
            problems.extend(
                overlaps
                    .into_iter()
                    .map(|((secrets, hosts), capabilities)| {
                        CredentialProblem::OverlappingDefaults {
                            agent: agent.clone(),
                            provider: provider.clone(),
                            secrets,
                            capabilities,
                            hosts,
                        }
                    }),
            );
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
            let Some(profile) = &set.egress_profile else {
                continue;
            };
            if !constraints.lists().any(|(_, provider, list)| {
                provider == &set.provider && list.egress.contains(&profile.drn)
            }) {
                problems.push(CredentialProblem::UnlistedEgressProfile {
                    provider: set.provider.clone(),
                    capability: capability.clone(),
                    secret: profile.drn.clone(),
                });
            }
            for binding in &self.bindings {
                if binding.sink == SecretSinkKind::HttpBearer
                    && binding.capabilities.contains(capability)
                    && !binding
                        .allowed_hosts
                        .iter()
                        .all(|host| is_destination_scope(host))
                {
                    problems.push(CredentialProblem::WildcardEgressBearer {
                        provider: set.provider.clone(),
                        capability: capability.clone(),
                        secret: binding.secret.clone(),
                    });
                }
            }
        }
        problems
    }
}

impl SecretUseBinding {
    pub(crate) const fn serves_http(&self) -> bool {
        match self.sink {
            SecretSinkKind::HttpBearer
            | SecretSinkKind::HttpBasic
            | SecretSinkKind::HttpBot
            | SecretSinkKind::HttpHeader
            | SecretSinkKind::AwsSigV4
            | SecretSinkKind::Nothing => true,
            SecretSinkKind::VmPrecondition | SecretSinkKind::VmEgressProfile => false,
        }
    }
}

pub(crate) fn same_destination(left: &str, right: &str) -> bool {
    fn host(authority: &str) -> &str {
        authority.strip_suffix(":443").unwrap_or(authority)
    }
    host(left).eq_ignore_ascii_case(host(right))
}

fn uncovered(
    defaults: &[&SecretUseBinding],
    http: &dekopon_capability::HttpConstraints,
) -> Option<LoginGap> {
    let hosts = http
        .allowed_hosts
        .iter()
        .filter(|host| !defaults.iter().any(|binding| binds_host(binding, host)))
        .cloned()
        .collect::<Vec<_>>();
    (!hosts.is_empty()).then_some(LoginGap::Hosts(hosts))
}

fn binds_host(binding: &SecretUseBinding, host: &str) -> bool {
    binding
        .allowed_hosts
        .iter()
        .any(|bound| same_destination(bound, host))
}

fn shared_hosts(defaults: &[&SecretUseBinding]) -> BTreeMap<Vec<SecretDrn>, Vec<String>> {
    let mut shared = BTreeMap::<Vec<SecretDrn>, Vec<String>>::new();
    for host in defaults.iter().flat_map(|binding| &binding.allowed_hosts) {
        let secrets = defaults
            .iter()
            .filter(|binding| binds_host(binding, host))
            .map(|binding| binding.secret.clone())
            .collect::<Vec<_>>();
        if secrets.len() < 2 {
            continue;
        }
        let hosts = shared.entry(secrets).or_default();
        if !hosts.iter().any(|seen| same_destination(seen, host)) {
            hosts.push(host.clone());
        }
    }
    shared
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommandKind {
    Http,
    Vm,
}

impl CommandKind {
    pub(crate) const fn of(secret_use: Option<&SecretUse>) -> Self {
        match secret_use {
            Some(SecretUse {
                form: SecretUseForm::VmPreconditions { .. },
                ..
            }) => Self::Vm,
            Some(SecretUse {
                form:
                    SecretUseForm::HttpBearer
                    | SecretUseForm::HttpBasic { .. }
                    | SecretUseForm::HttpBot
                    | SecretUseForm::HttpHeader
                    | SecretUseForm::AwsSigV4 { .. },
                ..
            })
            | None => Self::Http,
        }
    }

    pub(crate) fn offers(self, binding: &SecretUseBinding) -> bool {
        match self {
            Self::Http => binding.serves_http() && !binding.sends_nothing(),
            Self::Vm => self.sends(binding),
        }
    }

    pub(crate) const fn sends(self, binding: &SecretUseBinding) -> bool {
        match binding.sink {
            SecretSinkKind::HttpBearer => true,
            SecretSinkKind::HttpBasic | SecretSinkKind::HttpBot | SecretSinkKind::HttpHeader => {
                match self {
                    Self::Http => true,
                    Self::Vm => false,
                }
            }
            SecretSinkKind::Nothing
            | SecretSinkKind::AwsSigV4
            | SecretSinkKind::VmPrecondition
            | SecretSinkKind::VmEgressProfile => false,
        }
    }
}

pub(crate) enum CommandLogin<'a> {
    Named,
    Anonymous,
    LonePick(&'a SecretUseBinding),
    One {
        binding: &'a SecretUseBinding,
        listed: &'a BTreeSet<SecretDrn>,
    },
    ByHost {
        bindings: Vec<&'a SecretUseBinding>,
        listed: &'a BTreeSet<SecretDrn>,
    },
    Unbound(&'a BTreeSet<SecretDrn>),
    NeedsName {
        listed: &'a BTreeSet<SecretDrn>,
        open: Vec<&'a SecretDrn>,
    },
    NeedsRunner {
        listed: Option<&'a BTreeSet<SecretDrn>>,
        open: Vec<&'a SecretDrn>,
    },
}

pub(crate) struct SelectedSecret<'a> {
    pub(crate) binding: &'a SecretUseBinding,
    pub(crate) selection: SecretSelection,
}

impl Broker {
    pub(crate) fn select_secret(
        &self,
        actor: &Actor,
        capability: &CapabilityId,
        secret_use: &SecretUse,
    ) -> Option<SelectedSecret<'_>> {
        let entry = self.secrets.entry(&secret_use.secret)?;
        let binding = self.secrets.bindings.iter().find(|binding| {
            &binding.secret == entry
                && binding.capabilities.contains(capability)
                && binding.sink == secret_use.sink()
                && binding.basic_username.as_deref() == secret_use.username()
        })?;
        self.select_binding(actor, capability, binding)
    }

    pub(crate) fn select_binding<'a>(
        &self,
        actor: &Actor,
        capability: &CapabilityId,
        binding: &'a SecretUseBinding,
    ) -> Option<SelectedSecret<'a>> {
        let set = self.constraints.get(capability)?;
        let list = self.constraints.listed(actor, &set.provider)?;
        let selection = if self
            .secrets
            .default_bindings(list, capability)
            .contains(&binding)
        {
            SecretSelection::Default
        } else if list.pick.contains(&binding.secret) {
            SecretSelection::Proposed
        } else {
            return None;
        };
        Some(SelectedSecret { binding, selection })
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
            let mut unnamed = BTreeMap::<UnnamedCall, Vec<CapabilityId>>::new();
            let mut gaps = BTreeMap::<LoginGap, Vec<CapabilityId>>::new();
            for (capability, set) in self.constraints.of_provider(provider) {
                let Some(http) = &set.constraints.http else {
                    continue;
                };
                let (call, gap) = match self.secrets.unnamed_login(list, capability, set) {
                    CommandLogin::Named | CommandLogin::Anonymous => {
                        (Some(UnnamedCall::Anonymous), None)
                    }
                    CommandLogin::NeedsName { listed, .. }
                        if listed.iter().any(|secret| {
                            self.secrets
                                .http_binding(capability, secret)
                                .is_some_and(|binding| binding.sink == SecretSinkKind::AwsSigV4)
                        }) =>
                    {
                        (Some(UnnamedCall::NeedsName), None)
                    }
                    CommandLogin::NeedsName { .. }
                        if !self
                            .secrets
                            .sendable_picks(list, capability, CommandKind::Http)
                            .is_empty() =>
                    {
                        (Some(UnnamedCall::NeedsName), Some(LoginGap::Unnamed))
                    }
                    CommandLogin::NeedsName { .. }
                    | CommandLogin::NeedsRunner { .. }
                    | CommandLogin::Unbound(_) => {
                        (Some(UnnamedCall::Refused), Some(LoginGap::EveryHost))
                    }
                    CommandLogin::One { binding, .. } | CommandLogin::LonePick(binding) => {
                        (None, uncovered(&[binding], http))
                    }
                    CommandLogin::ByHost { bindings, .. } => (None, uncovered(&bindings, http)),
                };
                if let Some(call) = call {
                    unnamed.entry(call).or_default().push(capability.clone());
                }
                // Cedar refuses a capability no permit names before any login matters.
                if let Some(gap) = gap.filter(|_| self.policy.names_in_a_permit(capability)) {
                    gaps.entry(gap).or_default().push(capability.clone());
                }
            }
            uncredentialed.extend(unnamed.into_iter().map(|(unnamed, capabilities)| {
                UncredentialedRow {
                    agent: agent.clone(),
                    provider: provider.clone(),
                    unnamed,
                    capabilities,
                }
            }));
            warnings.extend(gaps.into_iter().map(|(gap, capabilities)| {
                CredentialWarning::Refused {
                    agent: agent.clone(),
                    provider: provider.clone(),
                    capabilities,
                    gap,
                }
            }));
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
            if listed.is_none() {
                warnings.push(CredentialWarning::Unlisted {
                    secret: secret.clone(),
                });
            }
            credentials.push(self.credential_row(secret, listed.cloned().unwrap_or_default()));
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
            .flat_map(|binding| {
                binding.capabilities.iter().map(move |capability| {
                    (
                        capability,
                        binding.sink,
                        &binding.allowed_hosts,
                        binding.header.as_ref(),
                    )
                })
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(|(capability, sink, hosts, header)| {
                Some(BoundCapability {
                    capability: capability.clone(),
                    effect: self.constraints.get(capability)?.effect,
                    sink,
                    hosts: hosts.clone(),
                    header: header.cloned(),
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
        }
    }
}
