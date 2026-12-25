use std::collections::BTreeMap;

use dekopon_broker_protocol::ConversationKind;
use thiserror::Error;

use super::{
    Fauxlack, Server, wire,
    world::{Container, KEPT_BYTES, Person, number},
};
use crate::{
    asset::MAX_ASSETS_PER_MESSAGE,
    transport::local::{
        upload::{Upload, UploadError},
        wire::MAX_TEXT_BYTES,
    },
};

const THREADS_NAMED: usize = 10;

#[derive(Debug, Error)]
pub(super) enum Problem {
    #[error("{}--server takes one of: {servers}", unknown(.asked.as_deref(), "server"))]
    Server {
        asked: Option<String>,
        servers: String,
    },
    #[error("{}--from takes one of: {people}", unknown(.asked.as_deref(), "person"))]
    Person {
        asked: Option<String>,
        people: String,
    },
    #[error(
        "{agent} is an agent's account, and an agent never answers one; --from takes one of: {people}"
    )]
    Agent { agent: String, people: String },
    #[error("{}--in takes one of: {places}", unknown(.asked.as_deref(), "place"))]
    Place {
        asked: Option<String>,
        places: String,
    },
    #[error("{person} is not in {place}, whose people are {people}")]
    Outsider {
        person: String,
        place: String,
        people: String,
    },
    #[error("{place} has no threads, so leave out --thread")]
    NoThreads { place: String },
    #[error("there is no thread {asked} in {place}; {threads}")]
    Thread {
        asked: String,
        place: String,
        threads: String,
    },
    #[error("there is nothing to post: give a text or --file")]
    Empty,
    #[error("the text is {actual} bytes and may be at most {MAX_TEXT_BYTES}; send it with --file")]
    TextTooLong { actual: usize },
    #[error("there are {actual} files and a message may carry at most {MAX_ASSETS_PER_MESSAGE}")]
    TooManyFiles { actual: usize },
    #[error(
        "the files are {actual} bytes and the pretend chat keeps at most {KEPT_BYTES}; send less"
    )]
    TooManyBytes { actual: u64 },
    #[error(transparent)]
    File(UploadError),
}

fn unknown(asked: Option<&str>, kind: &str) -> String {
    asked.map_or_else(String::new, |asked| format!("there is no {kind} {asked}; "))
}

pub(super) struct Spot {
    pub(super) server: Server,
    pub(super) container: String,
    pub(super) thread: Option<String>,
}

pub(super) struct Checked {
    pub(super) spot: Spot,
    pub(super) person: String,
    pub(super) text: String,
    pub(super) upload: Upload,
}

#[derive(Debug, Error)]
#[error("{}", render(.problems, .mention.as_deref()))]
pub(super) struct Invalid {
    problems: Vec<Problem>,
    mention: Option<String>,
}

fn render(problems: &[Problem], mention: Option<&str>) -> String {
    let mut lines: Vec<_> = problems.iter().map(ToString::to_string).collect();
    lines.extend(mention.map(ToOwned::to_owned));
    lines.join("\n")
}

pub(super) fn read(world: &Fauxlack, place: &wire::Place) -> Result<Spot, Invalid> {
    let server = server(world, place.server.as_deref())?;
    let mut problems = Vec::new();
    match spot(&server, place, &mut problems) {
        Some(spot) if problems.is_empty() => Ok(spot),
        Some(_) | None => Err(invalid(&server, problems)),
    }
}

pub(super) fn post(world: &Fauxlack, post: wire::Post) -> Result<Checked, Invalid> {
    let wire::Post {
        from,
        place,
        text,
        files,
        contents: _,
    } = post;
    let server = server(world, place.server.as_deref())?;
    let mut problems = Vec::new();
    let person = person(&server, from, &mut problems);
    let spot = spot(&server, &place, &mut problems);
    if let (Some(person), Some(spot)) = (&person, &spot)
        && let Some(container) = server.container(&spot.container)
        && !container.members.contains(person)
    {
        problems.push(Problem::Outsider {
            person: person.clone(),
            place: spot.container.clone(),
            people: members(&server, container),
        });
    }
    if text.trim().is_empty() && files.is_empty() {
        problems.push(Problem::Empty);
    }
    if text.len() > MAX_TEXT_BYTES {
        problems.push(Problem::TextTooLong { actual: text.len() });
    }
    if files.len() > MAX_ASSETS_PER_MESSAGE {
        problems.push(Problem::TooManyFiles {
            actual: files.len(),
        });
    }
    let actual = files
        .iter()
        .fold(0_u64, |total, file| total.saturating_add(file.bytes));
    if actual > KEPT_BYTES as u64 {
        problems.push(Problem::TooManyBytes { actual });
    }
    let upload = Upload::new(files)
        .map_err(|oversized| problems.extend(oversized.into_iter().map(Problem::File)));
    match (person, spot, upload) {
        (Some(person), Some(spot), Ok(upload)) if problems.is_empty() => Ok(Checked {
            spot,
            person,
            text,
            upload,
        }),
        _ => Err(invalid(&server, problems)),
    }
}

fn invalid(server: &Server, problems: Vec<Problem>) -> Invalid {
    Invalid {
        problems,
        mention: mention(server, &server.agents()),
    }
}

pub(super) fn mention(server: &Server, agents: &[String]) -> Option<String> {
    let named: Vec<_> = agents
        .iter()
        .filter_map(|agent| Some(format!("@{} (or <@{agent}>)", server.person(agent)?.name)))
        .collect();
    (!named.is_empty()).then(|| {
        format!(
            "In a channel, thread or group an agent answers only a text that mentions it: {}",
            named.join(", ")
        )
    })
}

fn server(world: &Fauxlack, asked: Option<&str>) -> Result<Server, Invalid> {
    let servers = world.servers();
    let found = match asked {
        Some(asked) => named(servers, asked, |_| None),
        None => servers.iter().next().filter(|_| servers.len() == 1),
    };
    found.map(|(_, server)| server.clone()).ok_or_else(|| {
        let names: Vec<_> = servers.keys().map(String::as_str).collect();
        Invalid {
            problems: vec![Problem::Server {
                asked: asked.map(ToOwned::to_owned),
                servers: names.join(", "),
            }],
            mention: None,
        }
    })
}

// By id first, then by a name only one of them has.
fn named<'a, T>(
    entries: &'a BTreeMap<String, T>,
    asked: &str,
    name: impl Fn(&T) -> Option<&str>,
) -> Option<(&'a String, &'a T)> {
    let asked = asked.trim_start_matches(['@', '#']);
    if let Some(found) = entries
        .iter()
        .find(|(id, _)| id.eq_ignore_ascii_case(asked))
    {
        return Some(found);
    }
    let mut same = entries
        .iter()
        .filter(|(_, entry)| name(entry).is_some_and(|name| name.eq_ignore_ascii_case(asked)));
    let found = same.next();
    found.filter(|_| same.next().is_none())
}

fn person(server: &Server, asked: Option<String>, problems: &mut Vec<Problem>) -> Option<String> {
    let people = || {
        let people: Vec<_> = server
            .people()
            .iter()
            .filter(|(_, person)| !person.bot)
            .map(shown)
            .collect();
        people.join(", ")
    };
    let found = asked
        .as_deref()
        .and_then(|asked| named(server.people(), asked, |person| Some(&person.name)));
    match found {
        Some((id, person)) if !person.bot => return Some(id.clone()),
        Some((id, _)) => problems.push(Problem::Agent {
            agent: id.clone(),
            people: people(),
        }),
        None => problems.push(Problem::Person {
            asked,
            people: people(),
        }),
    }
    None
}

fn shown((id, person): (&String, &Person)) -> String {
    format!("{id} ({})", person.name)
}

fn members(server: &Server, container: &Container) -> String {
    let names: Vec<_> = container
        .members
        .iter()
        .filter_map(|member| Some(server.person(member)?.name.as_str()))
        .collect();
    names.join(", ")
}

fn spot(server: &Server, place: &wire::Place, problems: &mut Vec<Problem>) -> Option<Spot> {
    let found = place
        .id
        .as_deref()
        .and_then(|asked| named(server.containers(), asked, |place| place.name.as_deref()));
    let Some((id, container)) = found else {
        let places: Vec<_> = server
            .containers()
            .iter()
            .map(|(id, container)| {
                let kind = match container.kind {
                    ConversationKind::Channel | ConversationKind::Thread => "channel",
                    ConversationKind::GroupDirectMessage => "group",
                    ConversationKind::DirectMessage => "direct message",
                };
                let name = container
                    .name
                    .as_ref()
                    .map_or_else(String::new, |name| format!(" #{name}"));
                format!("{id} ({kind}{name}: {})", members(server, container))
            })
            .collect();
        problems.push(Problem::Place {
            asked: place.id.clone(),
            places: places.join(", "),
        });
        return None;
    };
    let thread = match (&place.thread, container.kind) {
        (None, _) => None,
        (Some(_), ConversationKind::DirectMessage | ConversationKind::GroupDirectMessage) => {
            problems.push(Problem::NoThreads { place: id.clone() });
            None
        }
        (Some(asked), ConversationKind::Channel | ConversationKind::Thread) => {
            let messages = server.snapshot(|message| message.container == *id).messages;
            // Any message of a thread names it, and its first may already be gone.
            let known = messages
                .iter()
                .find(|message| message.id == *asked || message.thread.as_deref() == Some(asked))
                .and_then(|message| message.thread.clone());
            if known.is_none() {
                problems.push(Problem::Thread {
                    asked: asked.clone(),
                    place: id.clone(),
                    threads: threads(
                        messages
                            .iter()
                            .filter_map(|message| message.thread.as_deref()),
                    ),
                });
            }
            known
        }
    };
    Some(Spot {
        server: server.clone(),
        container: id.clone(),
        thread,
    })
}

fn threads<'a>(threads: impl Iterator<Item = &'a str>) -> String {
    let mut newest: Vec<_> = threads.collect();
    newest.sort_by_key(|thread| std::cmp::Reverse(number(thread)));
    newest.dedup();
    newest.truncate(THREADS_NAMED);
    if newest.is_empty() {
        "it has none yet, and a post without --thread starts one".to_owned()
    } else {
        format!("its newest are {}", newest.join(", "))
    }
}
