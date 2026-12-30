mod github;

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Write},
    path::PathBuf,
};

use dekopon_broker::{
    Access, Attestation, ChatPartition, ChatScopeClaim, ChatTransportKind, ClosedLogins,
    Conversation, ConversationKind, ConversationKindMatch, LoginProblem, SessionAccess, Trigger,
    Unknown,
};
use dekopon_brokerd::{AccessSnapshot, sample_conversation};
use dekopon_core::{
    AgentId, AttestedSubject, CapabilityId, Namespace, PrincipalKind, SecretDrn, Subject,
    github::GithubEventName,
};
use dekopon_gatewayd::{CheckedRoutes, ResolvedRoute, TransportConfig};
use thiserror::Error;

#[derive(Clone, Debug, clap::Args)]
pub(super) struct Args {
    /// Gateway configuration file or directory.
    gateway: PathBuf,
    /// Broker configuration file or directory.
    broker: PathBuf,
    /// Agent catalog, in place of the one the gateway configuration names.
    #[arg(long, value_name = "PATH")]
    catalog: Option<PathBuf>,
    /// Directory `dekopon-brokerd check --store` filled. Without it, the providers come from the
    /// lock and store the broker configuration names. Nothing is downloaded; a provider that folder has
    /// no compiled copy of is compiled into it.
    #[arg(long, value_name = "DIR")]
    store: Option<PathBuf>,
}

#[derive(Debug, Error)]
pub(super) enum AccessError {
    #[error("invalid model logins:\n{}", .0.join("\n"))]
    ModelLogins(Vec<String>),
    #[error("invalid gateway")]
    Gateway(#[from] dekopon_gatewayd::GatewaydError),
    #[error("invalid broker")]
    Broker(#[from] dekopon_brokerd::BrokerdError),
    #[error("invalid transport")]
    Transport(#[from] dekopon_core::IdentifierError),
    #[error("invalid repository attestation")]
    Repository(#[from] dekopon_core::SubjectError),
    #[error("could not display the GitHub event")]
    Event(#[from] serde_json::Error),
    #[error("could not evaluate access")]
    Policy(#[from] dekopon_broker::RequestError),
    #[error("could not write access report")]
    Output(#[from] io::Error),
    #[error(
        "people may make calls that no login open to them is listed for; the end of the report names each one"
    )]
    ClosedLogins,
}

pub(super) async fn run(args: &Args, check_only: bool) -> Result<(), AccessError> {
    let routes = CheckedRoutes::load(&args.gateway, args.catalog.as_deref()).await?;
    let snapshot = dekopon_brokerd::check_access(&args.broker, args.store.as_deref()).await?;
    let mut faults = Vec::new();
    for (model, agent, target) in routes.aws_logins() {
        for reason in snapshot.broker.aws_problems(&target, agent) {
            faults.push(format!(
                "model {model} (agent {}, login {}): {reason}",
                agent.map_or("unbound", AgentId::as_str),
                target.login
            ));
        }
    }
    if !faults.is_empty() {
        return Err(AccessError::ModelLogins(faults));
    }
    if check_only {
        return Ok(());
    }
    let out = &mut io::stdout().lock();
    let gaps = report(&routes, &snapshot, out)?;
    gaps.write(out)?;
    if gaps.closed.is_empty() {
        Ok(())
    } else {
        Err(AccessError::ClosedLogins)
    }
}

// Wildcard rows must not accidentally select an earlier explicit route or a mapped space.
fn unused_part(routes: &CheckedRoutes, snapshot: &AccessSnapshot, chats: &ChatPartition) -> String {
    let mut used = BTreeSet::new();
    for (route, _) in routes.routes() {
        used.extend(route.conversation.container.as_deref());
    }
    for id in routes
        .routes()
        .flat_map(|(route, _)| route.conversation.ids.iter().flatten())
        .chain(&chats.ids)
    {
        used.insert(id);
        if let Some((owner, repo)) = id.split_once('.') {
            used.extend([owner, repo]);
        }
    }
    for grant in snapshot
        .peers
        .values()
        .filter_map(|peer| peer.attestor.as_ref())
    {
        for scope in grant.namespaces.iter().flatten() {
            used.extend(scope.tenant());
            used.extend(scope.id());
        }
    }
    for (subject, _) in snapshot.broker.subjects() {
        used.extend(subject.tenant());
        used.insert(subject.id());
    }
    let mut n = 1usize;
    while used.contains(n.to_string().as_str()) || used.contains(format!("-{n}").as_str()) {
        n += 1;
    }
    n.to_string()
}

fn write_route(out: &mut impl Write, index: usize, route: &ResolvedRoute) -> io::Result<()> {
    let selector = &route.conversation;
    writeln!(
        out,
        "routes[{index}] {} -> {}  kind={} container={} ids={}",
        route.transport,
        route.agent,
        match &selector.kind {
            ConversationKindMatch::Any => "any".to_owned(),
            ConversationKindMatch::Kinds(kinds) => kinds
                .iter()
                .map(|k| k.as_str())
                .collect::<Vec<_>>()
                .join(","),
        },
        selector.container.as_deref().unwrap_or("*"),
        selector
            .ids
            .as_ref()
            .map_or_else(|| "*".to_owned(), |ids| ids.join(","))
    )
}

#[derive(Clone, Copy)]
enum Pairing {
    Known,
    Unknown,
}

fn report(
    routes: &CheckedRoutes,
    snapshot: &AccessSnapshot,
    out: &mut impl Write,
) -> Result<Gaps, AccessError> {
    let chats = snapshot.broker.chat_partition()?;
    let unused = unused_part(routes, snapshot, &chats);
    let listing = Listing {
        routes,
        snapshot,
        chats: &chats,
        unused: &unused,
    };
    let mut gaps = Gaps::default();
    for (index, (route, transport)) in routes.routes().enumerate() {
        write_route(out, index, route)?;
        if let Some(events) = &route.github_events {
            for &event in events {
                listing.route(out, &mut gaps, (index, route, transport), Some(event))?;
            }
        } else {
            listing.route(out, &mut gaps, (index, route, transport), None)?;
        }
    }
    Ok(gaps)
}

type ClosedCalls = BTreeSet<(ClosedLogins, CapabilityId)>;

#[derive(Default)]
struct Gaps {
    closed: BTreeMap<(AgentId, String), BTreeMap<String, ClosedCalls>>,
    unlisted: BTreeSet<(AgentId, CapabilityId)>,
}

impl Gaps {
    fn record(&mut self, agent: &AgentId, place: &str, person: &str, session: &SessionAccess) {
        for (capability, tool) in &session.tools {
            match &tool.login {
                Some(LoginProblem::Unlisted) => {
                    self.unlisted.insert((agent.clone(), capability.clone()));
                }
                Some(LoginProblem::Closed(logins)) => {
                    self.closed
                        .entry((agent.clone(), place.to_owned()))
                        .or_default()
                        .entry(person.to_owned())
                        .or_default()
                        .insert((logins.clone(), capability.clone()));
                }
                None => {}
            }
        }
    }

    fn write(&self, out: &mut impl Write) -> io::Result<()> {
        if !self.closed.is_empty() || !self.unlisted.is_empty() {
            writeln!(out)?;
        }
        for ((agent, place), people) in &self.closed {
            let mut alike = BTreeMap::<_, Vec<&str>>::new();
            for (person, calls) in people {
                alike.entry(calls).or_default().push(person);
            }
            for (calls, people) in alike {
                writeln!(out, "{agent}  {}  {place}", people.join(", "))?;
                for (logins, capability) in calls {
                    writeln!(out, "  {capability}: allowed, but {}", cause(logins))?;
                }
            }
        }
        for (agent, capability) in &self.unlisted {
            writeln!(
                out,
                "warning: {agent}  {capability}: allowed, but none of this agent's logins is listed for it"
            )?;
        }
        Ok(())
    }
}

fn cause(logins: &ClosedLogins) -> String {
    let names = |secrets: &BTreeSet<SecretDrn>| {
        secrets
            .iter()
            .map(SecretDrn::as_str)
            .collect::<Vec<_>>()
            .join(", ")
    };
    let ClosedLogins {
        listed,
        open_unlisted,
    } = logins;
    match (open_unlisted.len(), listed.len()) {
        (0, 1) => format!("{}, the login listed for it, is closed here", names(listed)),
        (0, _) => format!(
            "{}, the logins listed for it, are closed here",
            names(listed)
        ),
        (1, _) => format!(
            "{}, the login open here, isn't listed for it",
            names(open_unlisted)
        ),
        _ => format!(
            "{}, the logins open here, aren't listed for it",
            names(open_unlisted)
        ),
    }
}

struct Listing<'a> {
    routes: &'a CheckedRoutes,
    snapshot: &'a AccessSnapshot,
    chats: &'a ChatPartition,
    unused: &'a str,
}

impl Listing<'_> {
    fn route(
        &self,
        out: &mut impl Write,
        gaps: &mut Gaps,
        (index, route, transport): (usize, &ResolvedRoute, &TransportConfig),
        event: Option<GithubEventName>,
    ) -> Result<(), AccessError> {
        let event = event
            .map(|event| {
                Ok::<_, AccessError>((
                    format!("event={}", serde_json::to_string(&event)?),
                    self.chats.for_github_event(event)?,
                ))
            })
            .transpose()?;
        let (event, chats) = match &event {
            Some((event, chats)) => {
                writeln!(out, "  {event}")?;
                (format!(" {event}"), chats)
            }
            None => (String::new(), self.chats),
        };
        let broker = &self.snapshot.broker;
        let unused = self.unused;
        let mut any = false;
        for (&uid, peer) in &self.snapshot.peers {
            let Some(grant) = &peer.attestor else {
                continue;
            };
            let mut visit = |subjects: AttestedSubject,
                             pairing: Pairing|
             -> Result<(), AccessError> {
                let subject = subjects.name();
                if !grant.permits(&subjects) {
                    return Ok(());
                }
                for kind in ConversationKind::ALL {
                    if !route.conversation.kind.contains(kind)
                        || !transport.chat_kind().produces(kind)
                    {
                        continue;
                    }
                    for case in self.conversations(route, transport, kind, subject, chats) {
                        let chat = &case.conversation;
                        if !chat.is_canonical_for(transport.chat_kind(), subject)
                            || self.routes.selected(&route.transport, chat, subject) != Some(index)
                        {
                            continue;
                        }
                        let claim = Attestation {
                            comment: None,
                            subjects: subjects.clone(),
                            agent: route.agent.clone(),
                            scope: Some(ChatScopeClaim {
                                transport: route.transport.parse()?,
                                kind: transport.chat_kind(),
                                conversation: chat.clone(),
                                level: None,
                                participant: None,
                                github: None,
                                delivery: None,
                                trigger: Trigger::Message,
                            }),
                            invocation: None,
                        };
                        let session = broker.preview_session(
                            chats,
                            &peer.context,
                            grant,
                            &claim,
                            &case.unknown,
                        )?;
                        let (place, person) = (case.place(), case.person(&subjects, unused));
                        gaps.record(
                            &route.agent,
                            &format!("{} {place}{event}", route.transport),
                            &person,
                            &session,
                        );
                        write!(
                            out,
                            "  {place}  {person} -> {} via {} (uid {uid})",
                            session
                                .principal
                                .as_ref()
                                .map_or("unresolved", |p| p.as_str()),
                            peer.context.principal()
                        )?;
                        write_session(out, &session, pairing)?;
                        any = true;
                    }
                }
                Ok(())
            };
            if transport.chat_kind() == ChatTransportKind::Github {
                let repositories = github::Repositories::new(route, broker, grant, chats, unused)?;
                for pair in repositories.pairs() {
                    let pair = pair?;
                    let pairing = repositories.pairing(&pair, unused);
                    visit(pair, pairing)?;
                }
            } else if let TransportConfig::CheckWebhook { subject, .. } = transport {
                visit(subject.clone(), Pairing::Known)?;
            } else {
                for (subject, _) in broker.subjects() {
                    if subject.principal_kind() != PrincipalKind::Space
                        && subject.namespace() != Namespace::Github
                    {
                        visit(AttestedSubject::one(subject.clone())?, Pairing::Known)?;
                    }
                }
            }
        }
        if !any {
            writeln!(out, "  no matching attested subjects")?;
        }
        Ok(())
    }
}

fn condition(unknown: &BTreeSet<Unknown>) -> String {
    unknown
        .iter()
        .map(|field| match field {
            Unknown::Id => "chat",
            Unknown::Container => "container",
            Unknown::Thread => "thread",
            Unknown::Subject => "repository name",
            Unknown::Github => "GitHub event",
            Unknown::Request => "request",
            Unknown::WatchTarget => "watch target",
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn write_session(
    out: &mut impl Write,
    session: &SessionAccess,
    pairing: Pairing,
) -> io::Result<()> {
    if let Some(space) = &session.space {
        write!(out, " space={space}")?;
    }
    match (&session.prompt, pairing) {
        (Access::Denied, _) => return writeln!(out, "  prompt=denied"),
        (Access::Conditional(fields), Pairing::Known) => {
            write!(out, "  prompt=conditional({})", condition(fields))?
        }
        (Access::Conditional(fields), Pairing::Unknown) => write!(
            out,
            "  prompt=conditional(repository pairing/{})",
            condition(fields)
        )?,
        (Access::Allowed, Pairing::Unknown) => {
            write!(out, "  prompt=conditional(repository pairing)")?
        }
        (Access::Allowed, Pairing::Known) => write!(out, "  prompt=allowed")?,
    }
    write!(out, "  tools=")?;
    if session.tools.is_empty() {
        write!(out, "none")?;
    }
    for (index, (id, tool)) in session.tools.iter().enumerate() {
        if index != 0 {
            write!(out, ", ")?;
        }
        write!(out, "{id}")?;
        if let Access::Conditional(fields) = &tool.grant {
            write!(out, " (conditional on {})", condition(fields))?;
        }
        match &tool.http {
            Some(Access::Denied) => write!(out, " (HTTP requests denied)")?,
            Some(Access::Conditional(fields))
                if fields.len() == 1 && fields.contains(&Unknown::Request) =>
            {
                write!(out, " (request conditional)")?
            }
            Some(access @ Access::Conditional(fields)) if access != &tool.grant => {
                write!(out, " (HTTP conditional on {})", condition(fields))?
            }
            Some(Access::Conditional(_)) | Some(Access::Allowed) | None => {}
        }
    }
    writeln!(out)
}

struct Case {
    conversation: Conversation,
    unknown: Vec<Unknown>,
}

impl Case {
    fn container(&self) -> &str {
        if self.unknown.contains(&Unknown::Container) {
            "*"
        } else {
            self.conversation.container.as_deref().unwrap_or("-")
        }
    }

    fn place(&self) -> String {
        let id = if self.unknown.contains(&Unknown::Id) {
            "*"
        } else {
            &self.conversation.id
        };
        format!("{} {}/{id}", self.conversation.kind, self.container())
    }

    fn person(&self, subjects: &AttestedSubject, unused: &str) -> String {
        let Some(number) = subjects.id_form() else {
            return subjects.to_string();
        };
        let known = |id| if id == unused { "*" } else { id };
        format!(
            "drn:github:repo:{}:{} + drn:github:repo-id::{}",
            self.container(),
            known(subjects.name().id()),
            known(number.id())
        )
    }

    fn sample(
        transport: &TransportConfig,
        kind: ConversationKind,
        subject: &Subject,
        unused: &str,
    ) -> Self {
        let chat = transport.chat_kind();
        let mut conversation = sample_conversation(chat, kind, subject);
        let mut unknown = Vec::new();
        match transport {
            TransportConfig::Fauxlack { server, .. } => {
                conversation.container = Some(server.clone())
            }
            TransportConfig::WhatsappCloudApi {
                waba_id,
                phone_number_id,
                ..
            } => {
                conversation.container = Some(format!("{waba_id}:{phone_number_id}"));
            }
            TransportConfig::GithubWebhook { .. } => {
                unknown.push(Unknown::Github);
                if subject.tenant() == Some(unused) {
                    unknown.push(Unknown::Container);
                }
                if subject.id() == unused || subject.tenant() == Some(unused) {
                    unknown.extend([Unknown::Id, Unknown::Subject]);
                }
            }
            TransportConfig::CheckWebhook { .. } => {
                conversation.container = None;
                "check".clone_into(&mut conversation.id);
                conversation.thread = None;
            }
            TransportConfig::SlackSocketMode { .. }
            | TransportConfig::DiscordGateway { .. }
            | TransportConfig::TelegramLongPoll { .. } => {}
        }
        if conversation.thread.is_some() {
            unknown.push(Unknown::Thread);
        }
        Self {
            conversation,
            unknown,
        }
    }
}

impl Listing<'_> {
    fn conversations(
        &self,
        route: &ResolvedRoute,
        transport: &TransportConfig,
        kind: ConversationKind,
        subject: &Subject,
        chats: &ChatPartition,
    ) -> Vec<Case> {
        let unused = self.unused;
        let chat = transport.chat_kind();
        let Case {
            mut conversation,
            mut unknown,
        } = Case::sample(transport, kind, subject, unused);
        let selector = &route.conversation;
        if matches!(transport, TransportConfig::CheckWebhook { .. }) {
            // A check runs only on its one fixed direct message.
            return if kind == ConversationKind::DirectMessage && selector.matches(&conversation) {
                vec![Case {
                    conversation,
                    unknown,
                }]
            } else {
                Vec::new()
            };
        }
        let mut cases = Vec::new();
        let variable_container = chat == ChatTransportKind::Local
            || (chat == ChatTransportKind::Discord && kind != ConversationKind::DirectMessage);
        if variable_container {
            if let Some(container) = &selector.container {
                conversation.container = Some(container.clone());
            } else if chat == ChatTransportKind::Discord {
                conversation.container = Some(unused.to_owned());
                unknown.push(Unknown::Container);
            }
        }
        if chat == ChatTransportKind::Whatsapp
            || chat == ChatTransportKind::Github
            || (chat == ChatTransportKind::Telegram && kind == ConversationKind::DirectMessage)
        {
            return vec![Case {
                conversation,
                unknown,
            }];
        }
        let mut ids = BTreeSet::new();
        if let Some(selected) = &selector.ids {
            ids.extend(selected.iter().map(String::as_str));
        } else {
            ids.extend(chats.ids.iter().map(String::as_str));
        }
        for space in self.snapshot.broker.spaces(chat, kind) {
            if unknown.contains(&Unknown::Container) {
                let mut mapped = conversation.clone();
                mapped.container = space.tenant().map(str::to_owned);
                mapped.id = space.id().to_owned();
                if selector.matches(&mapped) {
                    cases.push(Case {
                        conversation: mapped,
                        unknown: unknown
                            .iter()
                            .copied()
                            .filter(|field| *field != Unknown::Container)
                            .collect(),
                    });
                }
            } else if selector.ids.is_none() && space.tenant() == conversation.container.as_deref()
            {
                ids.insert(space.id());
            }
        }
        for id in ids
            .into_iter()
            .map(Some)
            .chain(selector.ids.is_none().then_some(None))
        {
            let mut base = conversation.clone();
            let mut unknown = unknown.clone();
            if let Some(id) = id {
                base.id = id.to_owned();
            } else {
                base.id = if chat == ChatTransportKind::Telegram {
                    format!("-{unused}")
                } else {
                    unused.to_owned()
                };
                unknown.push(Unknown::Id);
            }
            if chat == ChatTransportKind::Local && selector.container.is_none() {
                let mut with_container = base.clone();
                with_container.container = Some(unused.to_owned());
                let mut fields = unknown.clone();
                fields.push(Unknown::Container);
                cases.push(Case {
                    conversation: with_container,
                    unknown: fields,
                });
            }
            cases.push(Case {
                conversation: base,
                unknown,
            });
        }
        cases
    }
}

#[cfg(test)]
mod tests;
