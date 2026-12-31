mod github;

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Write},
    path::PathBuf,
};

use dekopon_broker::{
    Access, Attestation, ChatMemory, ChatPartition, ChatScopeClaim, ChatTransportKind,
    ClosedLogins, Conversation, ConversationKind, LoginProblem, SessionAccess, Trigger, Unknown,
};
use dekopon_brokerd::{AccessSnapshot, sample_conversation};
use dekopon_core::{
    AgentId, AttestedSubject, CapabilityId, Namespace, PrincipalKind, SecretDrn, Subject,
    github::GithubEventName,
};
use dekopon_gatewayd::{CheckedRoutes, MemoryLevel, ResolvedRoute, TransportConfig};
use thiserror::Error;

#[derive(Clone, Debug, clap::Args)]
pub(super) struct CheckArgs {
    /// Gateway configuration file or directory.
    gateway: PathBuf,
    /// Broker configuration file or directory.
    broker: PathBuf,
    /// Agent catalog, in place of the one the gateway configuration names.
    #[arg(long, value_name = "PATH")]
    catalog: Option<PathBuf>,
}

#[derive(Clone, Debug, clap::Args)]
pub(super) struct Args {
    #[command(flatten)]
    paths: CheckArgs,
    /// Directory `dekopon-brokerd check --store` filled. Without it, the providers come from the
    /// lock and store the broker configuration names. Nothing is downloaded; a provider that folder has
    /// no compiled copy of is compiled into it.
    #[arg(long, value_name = "DIR")]
    store: Option<PathBuf>,
}

#[derive(Debug, Error)]
pub(super) enum AccessError {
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

pub(super) async fn check(args: &CheckArgs) -> Result<(), AccessError> {
    let routes = CheckedRoutes::load(&args.gateway, args.catalog.as_deref()).await?;
    dekopon_brokerd::check_gateway_logins(&args.broker, &routes.aws_logins()).await?;
    Ok(())
}

pub(super) async fn run(args: &Args) -> Result<(), AccessError> {
    let routes = CheckedRoutes::load(&args.paths.gateway, args.paths.catalog.as_deref()).await?;
    let snapshot = dekopon_brokerd::check_access(&args.paths.broker, args.store.as_deref()).await?;
    let out = &mut io::stdout().lock();
    let gaps = report(&routes, &snapshot, out)?;
    gaps.write(out)?;
    if gaps.closed.is_empty() {
        Ok(())
    } else {
        Err(AccessError::ClosedLogins)
    }
}

// Wildcard rows must not accidentally select a named chat or a mapped space.
fn unused_part(routes: &CheckedRoutes, snapshot: &AccessSnapshot, chats: &ChatPartition) -> String {
    let mut used = BTreeSet::<&str>::new();
    for id in routes
        .routes()
        .filter_map(|(route, _)| route.id.as_ref())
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

fn write_route(out: &mut impl Write, route: &ResolvedRoute) -> io::Result<()> {
    writeln!(
        out,
        "{} -> {}  id={}",
        route.path,
        route.agent,
        route.id.as_deref().unwrap_or("*")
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
    writeln!(
        out,
        "An answer requires prompt permission and at least one allowed call at run time. Membership is unknown. Each * matches separate places."
    )?;
    let mut gaps = Gaps::default();
    for (route, transport) in routes.routes() {
        write_route(out, route)?;
        if let Some(events) = &route.github_events {
            for &event in events {
                listing.route(out, &mut gaps, (route, transport), Some(event))?;
            }
        } else {
            listing.route(out, &mut gaps, (route, transport), None)?;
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
        (route, transport): (&ResolvedRoute, &TransportConfig),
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
        let memory = broker.chat_memory();
        let unused = self.unused;
        let mut any = false;
        for (&uid, peer) in &self.snapshot.peers {
            let Some(grant) = &peer.attestor else {
                continue;
            };
            let mut visit =
                |subjects: AttestedSubject, pairing: Pairing| -> Result<(), AccessError> {
                    let subject = subjects.name();
                    if !grant.permits(&subjects) {
                        return Ok(());
                    }
                    for kind in ConversationKind::ALL {
                        if !route.path.holds(kind) {
                            continue;
                        }
                        for case in self.conversations(route, transport, kind, subject, chats) {
                            let chat = &case.conversation;
                            if !chat.is_canonical_for(transport.chat_kind(), subject)
                                || self.routes.selected(&route.transport, chat, subject)
                                    != Some(&route.path)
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
                            case.history.write(out, &session, route, memory)?;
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

#[derive(Clone, Copy)]
enum History {
    None,
    Sender,
    Channel,
    Thread,
    GroupDm,
    SharedGroup(MemoryLevel),
    PossiblyPrivateThread,
}

impl History {
    fn ordinary(route: &ResolvedRoute, chat: &Conversation) -> Self {
        let stored = route.memory_knobs.is_some();
        let Some(window) = route.memory.window() else {
            return Self::None;
        };
        if !stored
            && (window.limits.max_turns == 0
                || window.limits.max_bytes == 0
                || window.idle_timeout.is_zero())
        {
            return Self::None;
        }
        match chat.kind {
            ConversationKind::DirectMessage => Self::Sender,
            ConversationKind::GroupDirectMessage if chat.thread.is_none() => Self::GroupDm,
            ConversationKind::Channel if chat.thread.is_none() => Self::Channel,
            ConversationKind::GroupDirectMessage
            | ConversationKind::Channel
            | ConversationKind::Thread => Self::Thread,
        }
    }

    fn write(
        self,
        out: &mut impl Write,
        session: &SessionAccess,
        route: &ResolvedRoute,
        memory: ChatMemory,
    ) -> io::Result<()> {
        let contribution = if session.tools.is_empty() {
            Some(match self {
                Self::SharedGroup(MemoryLevel::Thread) => "in this group DM thread",
                Self::SharedGroup(MemoryLevel::Channel) => "in this group DM",
                Self::PossiblyPrivateThread => {
                    "if the agent is invited to or follows this thread in a private channel"
                }
                Self::None | Self::Sender | Self::Channel | Self::Thread | Self::GroupDm => {
                    return Ok(());
                }
            })
        } else {
            None
        };
        let stored = route.memory_knobs.is_some();
        if stored
            && route
                .memory
                .window()
                .is_some_and(|window| window.forget_after.is_zero())
        {
            writeln!(
                out,
                "    Only history saved in the current millisecond can carry over."
            )?;
        }
        if let Some(scope) = contribution {
            return writeln!(
                out,
                "    This speaker cannot ask, but their posts can shape answers to others {scope}."
            );
        }
        let ordinary = |out: &mut _, scope| write_ordinary(out, scope, stored, session, memory);
        let (room, where_shared) = match self {
            Self::None => {
                return writeln!(
                    out,
                    "    No conversation history carries over between turns. Earlier attachments may still be available."
                );
            }
            Self::Sender => {
                return writeln!(
                    out,
                    "    Only the sender can get answers based on this DM's history."
                );
            }
            Self::Channel => return ordinary(out, "channel"),
            Self::Thread => return ordinary(out, "thread"),
            Self::GroupDm => return ordinary(out, "group DM"),
            Self::SharedGroup(MemoryLevel::Thread) => (
                "Each thread in a group DM has its own history.",
                "Within each thread",
            ),
            Self::SharedGroup(MemoryLevel::Channel) => (
                "All threads in the same group DM share one history.",
                "Within that group DM",
            ),
            Self::PossiblyPrivateThread => {
                ordinary(out, "thread")?;
                (
                    "In private channels, each thread the agent is invited to or follows has a separate history.",
                    "In those threads",
                )
            }
        };
        writeln!(out, "    {room}")?;
        writeln!(
            out,
            "    {where_shared}, registered members who can ask share messages, replies and captured tool calls and results even when their tools differ."
        )?;
        writeln!(
            out,
            "    Private reasoning requires matching grants. Posts from registered members who cannot ask can still influence answers."
        )?;
        writeln!(
            out,
            "    Quoted posts from unregistered people can influence answers but do not let them ask."
        )
    }
}

fn write_ordinary(
    out: &mut impl Write,
    scope: &str,
    stored: bool,
    session: &SessionAccess,
    memory: ChatMemory,
) -> io::Result<()> {
    let shared = if stored {
        "messages, replies, saved tool results and files"
    } else {
        "messages, replies and attachments"
    };
    write!(
        out,
        "    Members who can ask in the same {scope} may get answers based on each other's {shared}"
    )?;
    if stored && !memory.continuity_policy.is_paranoid() {
        return writeln!(out, " even across different grants.");
    }
    let whose = if session.space.is_some() {
        "Everyone who can ask shares while the room's allowed call names stay the same, even if personal tools differ."
    } else {
        "The speakers' allowed call names must match."
    };
    let limits = if stored {
        " Tighter limits on the same calls can leave old results visible."
    } else {
        ""
    };
    writeln!(out, ".\n    {whose}{limits}")
}

struct Case {
    history: History,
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
        route: &ResolvedRoute,
        transport: &TransportConfig,
        kind: ConversationKind,
        subject: &Subject,
        unused: &str,
    ) -> Self {
        let chat = transport.chat_kind();
        let mut conversation = sample_conversation(chat, kind, subject);
        let mut unknown = Vec::new();
        let mut history = History::ordinary(route, &conversation);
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
            TransportConfig::SlackSocketMode { .. } => {
                if route.memory_knobs.is_some()
                    && let Some(window) = route.memory.window()
                {
                    history = match kind {
                        ConversationKind::GroupDirectMessage => History::SharedGroup(window.level),
                        ConversationKind::Channel | ConversationKind::Thread if route.follow => {
                            History::PossiblyPrivateThread
                        }
                        ConversationKind::DirectMessage
                        | ConversationKind::Channel
                        | ConversationKind::Thread => history,
                    };
                }
            }
            TransportConfig::DiscordGateway { .. } | TransportConfig::TelegramLongPoll { .. } => {}
        }
        if conversation.thread.is_some() {
            unknown.push(Unknown::Thread);
        }
        Self {
            history,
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
            history,
            mut conversation,
            mut unknown,
        } = Case::sample(route, transport, kind, subject, unused);
        if matches!(transport, TransportConfig::CheckWebhook { .. }) {
            return if kind == ConversationKind::DirectMessage {
                vec![Case {
                    history,
                    conversation,
                    unknown,
                }]
            } else {
                Vec::new()
            };
        }
        let mut cases = Vec::new();
        if chat == ChatTransportKind::Discord && kind != ConversationKind::DirectMessage {
            conversation.container = Some(unused.to_owned());
            unknown.push(Unknown::Container);
        }
        if chat == ChatTransportKind::Whatsapp
            || chat == ChatTransportKind::Github
            || (chat == ChatTransportKind::Telegram && kind == ConversationKind::DirectMessage)
        {
            return vec![Case {
                history,
                conversation,
                unknown,
            }];
        }
        let mut ids = BTreeSet::new();
        let claimed = route
            .id
            .as_deref()
            .filter(|_| kind != ConversationKind::DirectMessage);
        if let Some(id) = claimed {
            ids.insert(id);
        } else {
            ids.extend(chats.ids.iter().map(String::as_str));
        }
        for space in self.snapshot.broker.spaces(chat, kind) {
            if unknown.contains(&Unknown::Container) {
                let mut mapped = conversation.clone();
                mapped.container = space.tenant().map(str::to_owned);
                mapped.id = space.id().to_owned();
                if claimed.is_none_or(|id| id == mapped.id) {
                    cases.push(Case {
                        history,
                        conversation: mapped,
                        unknown: unknown
                            .iter()
                            .copied()
                            .filter(|field| *field != Unknown::Container)
                            .collect(),
                    });
                }
            } else if claimed.is_none() && space.tenant() == conversation.container.as_deref() {
                ids.insert(space.id());
            }
        }
        for id in ids
            .into_iter()
            .map(Some)
            .chain(claimed.is_none().then_some(None))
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
            if chat == ChatTransportKind::Local {
                let mut with_container = base.clone();
                with_container.container = Some(unused.to_owned());
                let mut fields = unknown.clone();
                fields.push(Unknown::Container);
                cases.push(Case {
                    history,
                    conversation: with_container,
                    unknown: fields,
                });
            }
            cases.push(Case {
                history,
                conversation: base,
                unknown,
            });
        }
        cases
    }
}

#[cfg(test)]
mod tests;
