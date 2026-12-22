use std::{collections::HashSet, path::PathBuf, time::SystemTime};

use dekopon_capability::ConversationLevel;
use dekopon_core::ProviderId;

use crate::workspace_path::{decode_component, encode_component};

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PoolIsolation {
    Shared,
    Provider(ProviderId),
}

// The gateway attests every field; guests never supply any of it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttestedConversation {
    pub transport_kind: String,
    pub transport: String,
    pub channel: String,
    pub thread: Option<String>,
}

// The broker takes the gateway's word that `from` is the source the chat platform moved to `to`.
#[derive(Clone, Copy, Debug)]
pub struct PoolCarry<'a> {
    pub agent: &'a str,
    pub level: ConversationLevel,
    pub transport_kind: &'a str,
    pub transport: &'a str,
    pub from: &'a str,
    pub to: &'a str,
    pub threads: &'a [String],
    pub moved_at: SystemTime,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ConversationKey {
    transport_kind: String,
    transport: String,
    channel: String,
    thread: Option<Option<String>>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct PoolIdentity {
    agent: String,
    level: ConversationLevel,
    isolation: PoolIsolation,
    conversation: ConversationKey,
}

// `%` alone is no valid encoding, so no attested thread id produces it.
const NO_THREAD: &str = "%";
// `encode_component` never writes `%2E` or `%%`, so these can't collide with an encoded id.
const DOT: &str = "%2E";
const DOT_DOT: &str = "%2E%2E";
const EMPTY: &str = "%%";

fn encode_key(part: &str) -> String {
    match part {
        "." => DOT.to_owned(),
        ".." => DOT_DOT.to_owned(),
        "" => EMPTY.to_owned(),
        part => encode_component(part),
    }
}

fn decode_key(encoded: &str) -> Option<String> {
    match encoded {
        DOT => Some(".".to_owned()),
        DOT_DOT => Some("..".to_owned()),
        EMPTY => Some(String::new()),
        encoded => decode_component(encoded),
    }
}
const CHANNEL: &str = "channel";
const THREAD: &str = "thread";
const SHARED: &str = "shared";
const PROVIDER: &str = "provider";

impl PoolIdentity {
    #[must_use]
    pub fn new(
        agent: &str,
        level: ConversationLevel,
        isolation: PoolIsolation,
        attested: &AttestedConversation,
    ) -> Self {
        let thread = match level {
            ConversationLevel::Channel => None,
            ConversationLevel::Thread => Some(attested.thread.clone()),
        };
        Self {
            agent: agent.to_owned(),
            level,
            isolation,
            conversation: ConversationKey {
                transport_kind: attested.transport_kind.clone(),
                transport: attested.transport.clone(),
                channel: attested.channel.clone(),
                thread,
            },
        }
    }

    #[must_use]
    pub fn agent(&self) -> &str {
        &self.agent
    }

    #[must_use]
    pub const fn isolation(&self) -> &PoolIsolation {
        &self.isolation
    }

    pub(crate) fn carried_to(
        &self,
        carry: &PoolCarry<'_>,
        threads: &HashSet<&str>,
    ) -> Option<Self> {
        let conversation = &self.conversation;
        let eligible = match &conversation.thread {
            None => true,
            Some(Some(thread)) => threads.contains(thread.as_str()),
            Some(None) => false,
        };
        (eligible
            && self.level == carry.level
            && self.agent == carry.agent
            && conversation.transport_kind == carry.transport_kind
            && conversation.transport == carry.transport
            && conversation.channel == carry.from)
            .then(|| Self {
                conversation: ConversationKey {
                    channel: carry.to.to_owned(),
                    ..conversation.clone()
                },
                ..self.clone()
            })
    }

    // Level and isolation come first and fix the depth, so the path parses back unambiguously.
    pub(crate) fn components(&self) -> Vec<String> {
        let mut parts = vec![
            encode_key(&self.agent),
            match self.level {
                ConversationLevel::Channel => CHANNEL,
                ConversationLevel::Thread => THREAD,
            }
            .to_owned(),
        ];
        match &self.isolation {
            PoolIsolation::Shared => parts.push(SHARED.to_owned()),
            PoolIsolation::Provider(provider) => {
                parts.push(PROVIDER.to_owned());
                parts.push(encode_key(provider.as_str()));
            }
        }
        let conversation = &self.conversation;
        parts.push(encode_key(&conversation.transport_kind));
        parts.push(encode_key(&conversation.transport));
        parts.push(encode_key(&conversation.channel));
        if let Some(thread) = &conversation.thread {
            parts.push(
                thread
                    .as_deref()
                    .map_or_else(|| NO_THREAD.to_owned(), encode_key),
            );
        }
        parts
    }

    pub(crate) fn channel(&self) -> &str {
        &self.conversation.channel
    }

    pub(crate) fn scope_values(&self) -> Vec<String> {
        std::iter::once(crate::WORKSPACE_SCOPE_VERSION.to_owned())
            .chain(self.components())
            .collect()
    }

    pub(crate) fn key_path(&self) -> PathBuf {
        self.components().into_iter().collect()
    }

    pub(crate) fn from_components(components: &[String]) -> Option<Self> {
        let mut rest = components.iter();
        let agent = decode_key(rest.next()?)?;
        let level = match rest.next()?.as_str() {
            CHANNEL => ConversationLevel::Channel,
            THREAD => ConversationLevel::Thread,
            _ => return None,
        };
        let isolation = match rest.next()?.as_str() {
            SHARED => PoolIsolation::Shared,
            PROVIDER => PoolIsolation::Provider(decode_key(rest.next()?)?.parse().ok()?),
            _ => return None,
        };
        let transport_kind = decode_key(rest.next()?)?;
        let transport = decode_key(rest.next()?)?;
        let channel = decode_key(rest.next()?)?;
        let thread = match level {
            ConversationLevel::Channel => None,
            ConversationLevel::Thread => Some(match rest.next()?.as_str() {
                NO_THREAD => None,
                encoded => Some(decode_key(encoded)?),
            }),
        };
        if rest.next().is_some() {
            return None;
        }
        Some(Self {
            agent,
            level,
            isolation,
            conversation: ConversationKey {
                transport_kind,
                transport,
                channel,
                thread,
            },
        })
    }

    pub(crate) fn depth(level: &str, isolation: &str) -> Option<usize> {
        let level = match level {
            CHANNEL => 0,
            THREAD => 1,
            _ => return None,
        };
        let isolation = match isolation {
            SHARED => 0,
            PROVIDER => 1,
            _ => return None,
        };
        Some(6 + level + isolation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dot_and_empty_components_keep_their_depth_and_round_trip() {
        for channel in [".", "..", "", "%2E", "x"] {
            for transport in ["transport-a", "transport-b"] {
                let identity = PoolIdentity::new(
                    "ergo",
                    ConversationLevel::Thread,
                    PoolIsolation::Shared,
                    &AttestedConversation {
                        transport_kind: "local".to_owned(),
                        transport: transport.to_owned(),
                        channel: channel.to_owned(),
                        thread: Some("..".to_owned()),
                    },
                );
                let components = identity.components();
                assert!(
                    components
                        .iter()
                        .all(|part| !matches!(part.as_str(), "" | "." | "..")),
                    "{components:?}"
                );
                assert_eq!(identity.key_path().components().count(), components.len());
                assert_eq!(
                    PoolIdentity::from_components(&components).as_ref(),
                    Some(&identity)
                );
            }
        }
    }
}
