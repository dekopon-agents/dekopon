use std::{
    fmt,
    net::{IpAddr, Ipv6Addr, SocketAddr},
};

use super::{ConfigProblem, TransportConfig};
use crate::transport::github;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ListenerOwner {
    GithubWebhook { name: String },
    WhatsappCloudApi { name: String, callback_path: String },
    CheckWebhook { name: String },
    Proxy,
    ControlApi,
}

impl fmt::Display for ListenerOwner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::GithubWebhook { name } => write!(formatter, "githubWebhook transport {name:?}"),
            Self::WhatsappCloudApi { name, .. } => {
                write!(formatter, "whatsappCloudApi transport {name:?}")
            }
            Self::CheckWebhook { name } => write!(formatter, "checkWebhook transport {name:?}"),
            Self::Proxy => formatter.write_str("proxy"),
            Self::ControlApi => formatter.write_str("controlApi"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Listener {
    pub owner: ListenerOwner,
    pub bind: SocketAddr,
}

impl fmt::Display for Listener {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} on {}", self.owner, self.bind)
    }
}

impl Listener {
    pub(super) fn of_transport(transport: &TransportConfig) -> Option<Self> {
        let (owner, bind) = match transport {
            TransportConfig::GithubWebhook { name, bind, .. } => {
                (ListenerOwner::GithubWebhook { name: name.clone() }, *bind)
            }
            TransportConfig::WhatsappCloudApi {
                name,
                bind,
                callback_path,
                ..
            } => (
                ListenerOwner::WhatsappCloudApi {
                    name: name.clone(),
                    callback_path: callback_path.clone(),
                },
                *bind,
            ),
            TransportConfig::CheckWebhook { name, bind, .. } => {
                (ListenerOwner::CheckWebhook { name: name.clone() }, *bind)
            }
            TransportConfig::Fauxlack { .. }
            | TransportConfig::SlackSocketMode { .. }
            | TransportConfig::DiscordGateway { .. }
            | TransportConfig::TelegramLongPoll { .. }
            | TransportConfig::Local { .. } => return None,
        };
        Some(Self { owner, bind })
    }
}

pub(super) fn check(listeners: &[Listener], problems: &mut Vec<ConfigProblem>) {
    for (index, first) in listeners.iter().enumerate() {
        for second in &listeners[index + 1..] {
            match (&first.owner, &second.owner) {
                (
                    ListenerOwner::GithubWebhook { .. },
                    ListenerOwner::WhatsappCloudApi {
                        name,
                        callback_path,
                    },
                )
                | (
                    ListenerOwner::WhatsappCloudApi {
                        name,
                        callback_path,
                    },
                    ListenerOwner::GithubWebhook { .. },
                ) if first.bind == second.bind => {
                    if callback_path == github::CALLBACK {
                        problems
                            .push(ConfigProblem::ConflictingWebhookMount { name: name.clone() });
                    }
                }
                (
                    ListenerOwner::GithubWebhook { .. }
                    | ListenerOwner::WhatsappCloudApi { .. }
                    | ListenerOwner::CheckWebhook { .. }
                    | ListenerOwner::Proxy
                    | ListenerOwner::ControlApi,
                    _,
                ) => {
                    if overlap(first.bind, second.bind) {
                        problems.push(ConfigProblem::ListenerClash {
                            first: Box::new(first.clone()),
                            second: Box::new(second.clone()),
                        });
                    }
                }
            }
        }
    }
}

fn overlap(first: SocketAddr, second: SocketAddr) -> bool {
    if first.port() == 0 || first.port() != second.port() {
        return false;
    }
    let pair = [first.ip().to_canonical(), second.ip().to_canonical()];
    // Linux opens an IPv6 wildcard dual-stack, so it holds the port on every IPv4 address too.
    pair[0] == pair[1]
        || pair.contains(&IpAddr::V6(Ipv6Addr::UNSPECIFIED))
        || pair.iter().all(IpAddr::is_ipv4) && pair.iter().any(IpAddr::is_unspecified)
}
