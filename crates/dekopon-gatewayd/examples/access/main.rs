#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        reason = "each Tokio test owns its runtime"
    )
)]

mod github;

use std::{
    collections::BTreeSet,
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
};

use clap::Parser;
use dekopon_broker::{
    Access, Attestation, ChatPartition, ChatScopeClaim, ChatTransportKind, Conversation,
    ConversationKind, ConversationKindMatch, SessionAccess, Trigger, Unknown,
};
use dekopon_brokerd::{AccessSnapshot, sample_conversation};
use dekopon_core::{AttestedSubject, Namespace, PrincipalKind, Subject, error_chain};
use dekopon_gatewayd::{CheckedRoutes, ResolvedRoute, SlackExperience, TransportConfig};
use thiserror::Error;

#[derive(Parser)]
#[command(about = "Show prompt and capability access for each gateway route and broker attestor")]
struct Args {
    gateway: PathBuf,
    broker: PathBuf,
    #[arg(long)]
    catalog: Option<PathBuf>,
}

#[derive(Debug, Error)]
enum Error {
    #[error("could not start access check")]
    Runtime(#[source] io::Error),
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
}

#[expect(
    clippy::disallowed_methods,
    reason = "owner: main drops the runtime after both checks; bound: one worker and eight blocking threads"
)]
fn main() -> ExitCode {
    let args = Args::parse();
    let result = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(8)
        .enable_all()
        .build()
        .map_err(Error::Runtime)
        .and_then(|runtime| runtime.block_on(run(args)));
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}", error_chain(&error));
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<(), Error> {
    let routes = CheckedRoutes::load(&args.gateway, args.catalog.as_deref()).await?;
    let snapshot = dekopon_brokerd::check_access(&args.broker).await?;
    report(&routes, &snapshot, &mut io::stdout().lock())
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
) -> Result<(), Error> {
    let broker = &snapshot.broker;
    let chats = broker.chat_partition()?;
    let unused = unused_part(routes, snapshot, &chats);
    let listing = Listing {
        routes,
        snapshot,
        unused: &unused,
    };
    for (index, (route, transport)) in routes.routes().enumerate() {
        write_route(out, index, route)?;
        if let Some(events) = &route.github_events {
            for &event in events {
                writeln!(out, "  event={}", serde_json::to_string(&event)?)?;
                listing.route(
                    out,
                    index,
                    route,
                    transport,
                    &chats.for_github_event(event)?,
                )?;
            }
        } else {
            listing.route(out, index, route, transport, &chats)?;
        }
    }
    Ok(())
}

struct Listing<'a> {
    routes: &'a CheckedRoutes,
    snapshot: &'a AccessSnapshot,
    unused: &'a str,
}

impl Listing<'_> {
    fn route(
        &self,
        out: &mut impl Write,
        index: usize,
        route: &ResolvedRoute,
        transport: &TransportConfig,
        chats: &ChatPartition,
    ) -> Result<(), Error> {
        let broker = &self.snapshot.broker;
        let unused = self.unused;
        let mut any = false;
        for (&uid, peer) in &self.snapshot.peers {
            let Some(grant) = &peer.attestor else {
                continue;
            };
            let mut visit = |subjects: AttestedSubject, pairing: Pairing| -> Result<(), Error> {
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
                        write_chat(out, &case, &subjects, unused)?;
                        write!(
                            out,
                            " -> {} via {} (uid {uid})",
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

fn write_chat(
    out: &mut impl Write,
    case: &Case,
    subjects: &AttestedSubject,
    unused: &str,
) -> io::Result<()> {
    let chat = &case.conversation;
    let container = if case.unknown.contains(&Unknown::Container) {
        "*"
    } else {
        chat.container.as_deref().unwrap_or("-")
    };
    let id = if case.unknown.contains(&Unknown::Id) {
        "*"
    } else {
        &chat.id
    };
    write!(out, "  {} {container}/{id}  ", chat.kind)?;
    if let Some(number) = subjects.id_form() {
        let repo = if subjects.name().id() == unused {
            "*"
        } else {
            subjects.name().id()
        };
        let number = if number.id() == unused {
            "*"
        } else {
            number.id()
        };
        write!(
            out,
            "drn:github:repo:{container}:{repo} + drn:github:repo-id::{number}"
        )?;
    } else {
        write!(out, "{subjects}")?;
    }
    Ok(())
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
            TransportConfig::SlackSocketMode { experience, .. } => {
                if kind == ConversationKind::DirectMessage
                    && *experience == SlackExperience::Classic
                {
                    conversation.thread = None;
                }
            }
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
            TransportConfig::DiscordGateway { .. }
            | TransportConfig::TelegramLongPoll { .. }
            | TransportConfig::Local { .. } => {}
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
