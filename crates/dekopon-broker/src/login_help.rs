use std::collections::{BTreeMap, BTreeSet};

use dekopon_core::{Actor, CapabilityId, ProviderId, SecretDrn, SecretSinkKind};
use dekopon_policy::SecretSelection;

use crate::{
    AuthenticatedContext, Broker, SecretUseBinding,
    credentials::{CommandKind, CommandLogin},
};

pub(crate) const LISTS_LOGINS: &str = "`--help` lists the logins you hold for this command.\n";
const SHOWN_SCOPES: usize = 3;

#[derive(Default)]
struct HeldLogin {
    unnamed: BTreeMap<CapabilityId, bool>,
    methods: BTreeMap<(String, String), BTreeSet<String>>,
    vm: bool,
}

impl HeldLogin {
    fn goes_unnamed(&self) -> bool {
        !self.unnamed.is_empty() && self.unnamed.values().all(|goes| *goes)
    }

    fn describe(&self, site: Option<&str>) -> String {
        let mut text = String::new();
        if !self.unnamed.is_empty() {
            let use_it = if self.goes_unnamed() {
                "used when you name none"
            } else {
                "--secret to use it"
            };
            let scopes = self
                .methods
                .iter()
                .take(SHOWN_SCOPES)
                .map(|((host, path), methods)| {
                    let methods = methods.iter().map(String::as_str).collect::<Vec<_>>();
                    format!("{} {host}{path}", methods.join(","))
                })
                .collect::<Vec<_>>();
            text = format!("{use_it:<25}  {}", scopes.join(", "));
            if let Some(more) = self
                .methods
                .len()
                .checked_sub(SHOWN_SCOPES)
                .filter(|more| *more > 0)
            {
                text.push_str(&format!(" and {more} more"));
            }
        }
        if self.vm {
            if !text.is_empty() {
                text.push_str("; ");
            }
            text.push_str("put in a VM when it starts");
            if let Some(site) = site {
                text.push_str(&format!(", for {site}"));
            }
        }
        text
    }
}

impl Broker {
    pub(crate) fn lists_picks(&self, actor: Option<&Actor>, provider: &ProviderId) -> bool {
        let agents = self.constraints.agents.iter().filter(|(agent, _)| {
            actor.is_none_or(|actor| match actor {
                Actor::Agent { agent: acting } => acting == *agent,
                Actor::Human { .. } | Actor::Service { .. } => false,
            })
        });
        agents
            .filter_map(|(_, credentials)| credentials.by_provider.get(provider))
            .any(|list| !list.pick.is_subset(&list.default))
    }

    pub(crate) fn held_logins(
        &self,
        context: &AuthenticatedContext,
        word: &str,
        granted: &BTreeSet<&CapabilityId>,
    ) -> Option<String> {
        let mut held = BTreeMap::<&SecretDrn, HeldLogin>::new();
        for capability in granted {
            self.hold(context, capability, &mut held);
        }
        if held.is_empty() {
            return None;
        }
        let width = held
            .keys()
            .map(|secret| secret.as_str().len())
            .max()
            .unwrap_or_default();
        let mut rows = held.into_iter().collect::<Vec<_>>();
        rows.sort_by_key(|(_, login)| !login.goes_unnamed());
        let mut page =
            format!("Logins you hold for `{word}`. The broker sends them; you never see a key.\n");
        for (secret, login) in rows {
            let sites = self.secrets.resolver.vm_sites(secret);
            if let Some(prefix) = secret.family_prefix() {
                if let Some(sites) = sites {
                    page.push_str(&format!("  {prefix}/ROLE  for {sites}\n"));
                }
                continue;
            }
            let use_it = login.describe(sites.as_deref());
            page.push_str(&format!("  {:<width$}  {use_it}\n", secret.as_str()));
        }
        Some(page)
    }

    fn hold<'a>(
        &'a self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        held: &mut BTreeMap<&'a SecretDrn, HeldLogin>,
    ) {
        let Some(set) = self.constraints.get(capability) else {
            return;
        };
        let unnamed = self.unnamed_login(context, capability, CommandKind::Http);
        for binding in self
            .secrets
            .bindings
            .iter()
            .filter(|binding| binding.capabilities.contains(capability))
        {
            let vm = binding.sink == SecretSinkKind::VmPrecondition;
            if !vm && !CommandKind::Http.sends(binding) {
                continue;
            }
            let Some(selected) = self.select_binding(context.actor(), capability, binding) else {
                continue;
            };
            if !self.login_open(context, capability, set, binding, selected.selection) {
                continue;
            }
            let login = held.entry(&binding.secret).or_default();
            if vm {
                login.vm = true;
                continue;
            }
            login.unnamed.insert(
                capability.clone(),
                goes_unnamed(&unnamed, binding, selected.selection),
            );
            for host in &binding.allowed_hosts {
                let host = host.strip_suffix(":443").unwrap_or(host).to_lowercase();
                for path in &binding.allowed_paths {
                    login
                        .methods
                        .entry((host.clone(), path.path().to_owned()))
                        .or_default()
                        .extend(binding.allowed_methods.iter().cloned());
                }
            }
        }
    }
}

fn goes_unnamed(
    unnamed: &CommandLogin<'_>,
    binding: &SecretUseBinding,
    selection: SecretSelection,
) -> bool {
    match selection {
        SecretSelection::Default => true,
        SecretSelection::Proposed | SecretSelection::Egress => match unnamed {
            CommandLogin::LonePick(lone) => *lone == binding,
            CommandLogin::Named
            | CommandLogin::Anonymous
            | CommandLogin::One { .. }
            | CommandLogin::ByHost { .. }
            | CommandLogin::Unbound(_)
            | CommandLogin::NeedsName { .. }
            | CommandLogin::NeedsRunner { .. } => false,
        },
    }
}
