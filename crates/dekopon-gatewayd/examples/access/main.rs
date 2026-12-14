#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        reason = "each Tokio test owns its runtime"
    )
)]

use std::{
    collections::BTreeSet,
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
};

use clap::Parser;
use dekopon_broker::{
    Access, Attestation, ChatScopeClaim, ChatTransportKind, Conversation, ConversationKind,
    ConversationKindMatch, SessionAccess, Trigger, Unknown,
};
use dekopon_brokerd::{AccessSnapshot, sample_conversation};
use dekopon_core::{AttestedSubject, Namespace, PrincipalKind, Subject, SubjectKind, error_chain};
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
fn unused_part(routes: &CheckedRoutes, snapshot: &AccessSnapshot) -> String {
    let mut used = BTreeSet::new();
    for (route, _) in routes.routes() {
        used.extend(route.conversation.container.as_deref());
        used.extend(route.conversation.ids.iter().flatten().map(String::as_str));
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
    )?;
    if route.github_events.is_some() {
        writeln!(
            out,
            "  GitHub access also depends on the event and the repository name/ID pair."
        )?;
    }
    Ok(())
}

fn report(
    routes: &CheckedRoutes,
    snapshot: &AccessSnapshot,
    out: &mut impl Write,
) -> Result<(), Error> {
    let broker = &snapshot.broker;
    let unused = unused_part(routes, snapshot);
    for (index, (route, transport)) in routes.routes().enumerate() {
        let selector = &route.conversation;
        write_route(out, index, route)?;
        let mut any = false;
        for (&uid, peer) in &snapshot.peers {
            let Some(grant) = &peer.attestor else {
                continue;
            };
            for (subject, principal) in broker.subjects() {
                if subject.principal_kind() == PrincipalKind::Space {
                    continue;
                }
                let subjects = AttestedSubject::configured(subject.clone());
                if !grant.permits(&subjects) {
                    continue;
                }
                if transport.chat_kind() == ChatTransportKind::Github
                    && subject.kind() == SubjectKind::GithubRepoId
                {
                    writeln!(
                        out,
                        "  {subject} -> {principal} via {} (uid {uid})  prompt and tools depend on repository name",
                        peer.context.principal()
                    )?;
                    any = true;
                    continue;
                }
                for kind in ConversationKind::ALL {
                    if !selector.kind.contains(kind) || !transport.chat_kind().produces(kind) {
                        continue;
                    }
                    for case in conversations(route, transport, kind, subject, snapshot, &unused) {
                        let chat = &case.conversation;
                        if !chat.is_canonical_for(transport.chat_kind(), subject)
                            || routes.selected(&route.transport, chat, subject) != Some(index)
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
                        let session =
                            broker.preview_session(&peer.context, grant, &claim, &case.unknown)?;
                        write!(
                            out,
                            "  {kind} {}/{}  {subject} -> {principal} via {} (uid {uid})",
                            if case.unknown.contains(&Unknown::Container) {
                                "*"
                            } else {
                                chat.container.as_deref().unwrap_or("-")
                            },
                            if case.unknown.contains(&Unknown::Id) {
                                "*"
                            } else {
                                &chat.id
                            },
                            peer.context.principal()
                        )?;
                        write_session(out, &session)?;
                        any = true;
                    }
                }
            }
        }
        if !any {
            writeln!(out, "  no matching attested subjects")?;
        }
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
            Unknown::Github => "GitHub event",
            Unknown::Request => "request",
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn write_session(out: &mut impl Write, session: &SessionAccess) -> io::Result<()> {
    if let Some(space) = &session.space {
        write!(out, " space={space}")?;
    }
    match &session.prompt {
        Access::Denied => return writeln!(out, "  prompt=denied"),
        Access::Conditional(fields) => write!(out, "  prompt=conditional({})", condition(fields))?,
        Access::Allowed => write!(out, "  prompt=allowed")?,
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
            Some(Access::Conditional(fields)) if fields.contains(&Unknown::Request) => {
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

fn conversations(
    route: &ResolvedRoute,
    transport: &TransportConfig,
    kind: ConversationKind,
    subject: &Subject,
    snapshot: &AccessSnapshot,
    unused: &str,
) -> Vec<Case> {
    let chat = transport.chat_kind();
    let mut conversation = sample_conversation(chat, kind, subject);
    let mut unknown = Vec::new();
    match transport {
        TransportConfig::SlackSocketMode { experience, .. } => {
            if kind == ConversationKind::DirectMessage && *experience == SlackExperience::Classic {
                conversation.thread = None;
            }
        }
        TransportConfig::Fauxlack { server, .. } => conversation.container = Some(server.clone()),
        TransportConfig::WhatsappCloudApi {
            waba_id,
            phone_number_id,
            ..
        } => {
            conversation.container = Some(format!("{waba_id}:{phone_number_id}"));
        }
        TransportConfig::GithubWebhook { .. } => unknown.push(Unknown::Github),
        TransportConfig::Local { .. } if subject.namespace() == Namespace::Github => {
            return Vec::new();
        }
        TransportConfig::DiscordGateway { .. }
        | TransportConfig::TelegramLongPoll { .. }
        | TransportConfig::Local { .. } => {}
    }
    if conversation.thread.is_some() {
        unknown.push(Unknown::Thread);
    }
    let selector = &route.conversation;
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
    if selector.ids.is_none() || unknown.contains(&Unknown::Container) {
        for space in snapshot.broker.spaces(chat, kind) {
            if !unknown.contains(&Unknown::Container)
                && space.tenant() != conversation.container.as_deref()
            {
                continue;
            }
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
        }
    }
    if selector.ids.is_none() {
        conversation.id = if chat == ChatTransportKind::Telegram {
            format!("-{unused}")
        } else {
            unused.to_owned()
        };
        unknown.push(Unknown::Id);
    }
    let ids = selector
        .ids
        .as_deref()
        .unwrap_or_else(|| std::slice::from_ref(&conversation.id));
    for id in ids {
        let mut base = conversation.clone();
        base.id.clone_from(id);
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
            unknown: unknown.clone(),
        });
    }
    cases
}

#[cfg(test)]
mod tests;
