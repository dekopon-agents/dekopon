use std::{collections::BTreeMap, fmt, str::FromStr};

use dekopon_core::{IdentifierError, RoomName, Subject, TransportId};
use serde::Deserialize;
use thiserror::Error;

use crate::{ChatTransportKind, Conversation, ConversationKind, RouteKind};

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(try_from = "String")]
pub enum FolderPath {
    Root,
    Service(ChatTransportKind),
    Connection(Connection),
    Chats(Chats),
    Chat(Chats, RoomName),
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Connection {
    service: ChatTransportKind,
    name: TransportId,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Chats {
    connection: Connection,
    kind: RouteKind,
}

impl FolderPath {
    #[must_use]
    pub fn parent(&self) -> Option<Self> {
        match self {
            Self::Root => None,
            Self::Service(_) => Some(Self::Root),
            Self::Connection(connection) => Some(Self::Service(connection.service)),
            Self::Chats(chats) => Some(Self::Connection(chats.connection.clone())),
            Self::Chat(chats, _) => Some(Self::Chats(chats.clone())),
        }
    }

    pub fn upward(&self) -> impl Iterator<Item = Self> + use<> {
        std::iter::successors(Some(self.clone()), Self::parent)
    }

    #[must_use]
    pub const fn connection(&self) -> Option<&Connection> {
        match self {
            Self::Root | Self::Service(_) => None,
            Self::Connection(connection) => Some(connection),
            Self::Chats(chats) | Self::Chat(chats, _) => Some(&chats.connection),
        }
    }

    #[must_use]
    pub const fn service(&self) -> Option<ChatTransportKind> {
        match self {
            Self::Root => None,
            Self::Service(service) => Some(*service),
            Self::Connection(connection) => Some(connection.service),
            Self::Chats(chats) | Self::Chat(chats, _) => Some(chats.connection.service),
        }
    }
    #[must_use]
    pub fn holds(&self, kind: ConversationKind) -> bool {
        match self {
            Self::Root => true,
            Self::Service(service) => service.produces(kind),
            Self::Connection(connection) => connection.service.produces(kind),
            Self::Chats(chats) | Self::Chat(chats, _) => {
                chats.connection.service.produces(kind) && chats.kind == kind.route_kind()
            }
        }
    }
}

impl Connection {
    #[must_use]
    pub const fn new(service: ChatTransportKind, name: TransportId) -> Self {
        Self { service, name }
    }

    #[must_use]
    pub const fn service(&self) -> ChatTransportKind {
        self.service
    }

    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    pub fn chats(&self, kind: RouteKind) -> Result<Chats, FolderPathError> {
        if self.service.routes(kind) {
            Ok(Chats {
                connection: self.clone(),
                kind,
            })
        } else {
            Err(FolderPathError::NoSuchChats {
                service: self.service,
                kind,
            })
        }
    }
}

impl fmt::Display for FolderPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Root => formatter.write_str("/"),
            Self::Service(service) => write!(formatter, "/{service}"),
            Self::Connection(connection) => {
                write!(formatter, "/{}/{}", connection.service, connection.name)
            }
            Self::Chats(chats) | Self::Chat(chats, _) => {
                write!(
                    formatter,
                    "/{}/{}/{}",
                    chats.connection.service, chats.connection.name, chats.kind
                )?;
                if let Self::Chat(_, label) = self {
                    write!(formatter, "/{label}")?;
                }
                Ok(())
            }
        }
    }
}

impl FromStr for FolderPath {
    type Err = FolderPathError;

    fn from_str(path: &str) -> Result<Self, Self::Err> {
        if path == "/" {
            return Ok(Self::Root);
        }
        let mut parts = path
            .strip_prefix('/')
            .ok_or(FolderPathError::Slashes)?
            .split('/');
        if parts.clone().any(str::is_empty) {
            return Err(FolderPathError::Slashes);
        }
        let word = parts.next().ok_or(FolderPathError::Slashes)?;
        let service = ChatTransportKind::ALL
            .into_iter()
            .find(|s| s.to_string() == word)
            .ok_or_else(|| FolderPathError::UnknownService {
                word: word.to_owned(),
            })?;
        let Some(name) = parts.next() else {
            return Ok(Self::Service(service));
        };
        let connection = Connection::new(service, name.parse()?);
        let Some(word) = parts.next() else {
            return Ok(Self::Connection(connection));
        };
        let kind = ConversationKind::ALL
            .into_iter()
            .map(ConversationKind::route_kind)
            .find(|kind| kind.as_str() == word)
            .ok_or_else(|| FolderPathError::UnknownKind {
                word: word.to_owned(),
            })?;
        let chats = connection.chats(kind)?;
        let Some(label) = parts.next() else {
            return Ok(Self::Chats(chats));
        };
        if parts.next().is_some() {
            return Err(FolderPathError::TooDeep);
        }
        Ok(Self::Chat(chats, label.parse()?))
    }
}

impl TryFrom<String> for FolderPath {
    type Error = FolderPathError;

    fn try_from(path: String) -> Result<Self, Self::Error> {
        path.parse()
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum FolderPathError {
    #[error("a folder starts with `/` and has no empty part")]
    Slashes,
    #[error("no service is called {word:?}")]
    UnknownService { word: String },
    #[error("a connection holds `dm`, `group` and `channel`, not {word:?}")]
    UnknownKind { word: String },
    #[error("{service} has no {kind}")]
    NoSuchChats {
        service: ChatTransportKind,
        kind: RouteKind,
    },
    #[error("nothing goes below one chat; a thread takes its channel's folder")]
    TooDeep,
    #[error(transparent)]
    Name(#[from] IdentifierError),
}

#[derive(Clone, Debug, Default)]
pub struct ChatIds(BTreeMap<(Chats, String), FolderPath>);

impl ChatIds {
    pub fn read<'a>(
        folders: impl IntoIterator<Item = (&'a FolderPath, Option<&'a str>)>,
    ) -> Result<Self, Vec<ChatIdProblem>> {
        let mut ids = Self::default();
        let mut problems = Vec::new();
        for (folder, id) in folders {
            if let FolderPath::Chat(chats, _) = folder {
                let Some(id) = id else {
                    problems.push(ChatIdProblem::Missing {
                        folder: folder.clone(),
                    });
                    continue;
                };
                if !crate::conversation::canonical_id_for(chats.connection.service, chats.kind, id)
                {
                    problems.push(ChatIdProblem::NotCanonical {
                        folder: folder.clone(),
                        id: id.to_owned(),
                    });
                }
                if let Some(first) = ids.0.insert((chats.clone(), id.to_owned()), folder.clone()) {
                    problems.push(ChatIdProblem::Shared {
                        first: Box::new(first),
                        second: folder.clone(),
                    });
                }
            }
        }
        if problems.is_empty() {
            Ok(ids)
        } else {
            Err(problems)
        }
    }

    #[must_use]
    pub fn deepest(
        &self,
        connection: &Connection,
        conversation: &Conversation,
        person: Option<&Subject>,
    ) -> Option<FolderPath> {
        let kind = conversation.kind.route_kind();
        if !connection.service.routes(kind) {
            return None;
        }
        let chats = Chats {
            connection: connection.clone(),
            kind,
        };
        let id = match kind {
            RouteKind::DirectMessage => person.map(Subject::id),
            RouteKind::GroupDirectMessage | RouteKind::Channel => Some(conversation.id.as_str()),
        };
        let claimed = id.and_then(|id| self.0.get(&(chats.clone(), id.to_owned())));
        Some(claimed.cloned().unwrap_or(FolderPath::Chats(chats)))
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum ChatIdProblem {
    #[error("{folder} names one chat, so it needs that chat's `id`")]
    Missing { folder: FolderPath },
    #[error("{folder}: {id:?} isn't an id as this service writes them, in lower case")]
    NotCanonical { folder: FolderPath, id: String },
    #[error("{first} and {second} claim the same chat")]
    Shared {
        first: Box<FolderPath>,
        second: FolderPath,
    },
}
