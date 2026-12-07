//! One pool identity, `(agent, level, isolation, conversation key)`, plus the provider for an
//! `isolation: provider` pool. The same value names the pool's directory, so the storage key,
//! a sweeper walking the root and `usage` all read one identity.

use std::path::PathBuf;

use crate::path::{decode_component, encode_component};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Level {
    Channel,
    Thread,
}

/// The provider exists only inside `Provider`, so a provider-isolated pool cannot be built
/// without one and a shared pool cannot carry one.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum Isolation {
    Shared,
    Provider(String),
}

/// What the gateway attests for the conversation. Guests never supply any of it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttestedConversation {
    pub transport_kind: String,
    pub transport: String,
    pub channel: String,
    /// `None` for a DM, whose whole conversation is one thread.
    pub thread: Option<String>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ConversationKey {
    transport_kind: String,
    transport: String,
    channel: String,
    /// Present only at `Level::Thread`.
    thread: Option<Option<String>>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct PoolIdentity {
    agent: String,
    level: Level,
    isolation: Isolation,
    conversation: ConversationKey,
}

/// Reserved component for "no thread" (a DM at thread level). `%` alone is not a valid
/// encoding, so no attested id can produce it.
const NO_THREAD: &str = "%";

impl PoolIdentity {
    pub fn new(
        agent: &str,
        level: Level,
        isolation: Isolation,
        attested: &AttestedConversation,
    ) -> Self {
        let thread = match level {
            Level::Channel => None,
            Level::Thread => Some(attested.thread.clone()),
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

    pub fn agent(&self) -> &str {
        &self.agent
    }

    /// The pool's directory under `pools/`. Level and isolation come first and fix the depth,
    /// so the path parses back without a separator convention.
    pub fn key_path(&self) -> PathBuf {
        let mut parts = vec![encode_component(&self.agent)];
        parts.push(
            match self.level {
                Level::Channel => "channel",
                Level::Thread => "thread",
            }
            .to_owned(),
        );
        match &self.isolation {
            Isolation::Shared => parts.push("shared".to_owned()),
            Isolation::Provider(provider) => {
                parts.push("provider".to_owned());
                parts.push(encode_component(provider));
            }
        }
        let conversation = &self.conversation;
        parts.push(encode_component(&conversation.transport_kind));
        parts.push(encode_component(&conversation.transport));
        parts.push(encode_component(&conversation.channel));
        if let Some(thread) = &conversation.thread {
            parts.push(
                thread
                    .as_deref()
                    .map_or_else(|| NO_THREAD.to_owned(), encode_component),
            );
        }
        parts.into_iter().collect()
    }

    /// The inverse of `key_path`, which is what a sweeper or retention pass needs to apply a
    /// policy by pool identity.
    pub fn from_key_path(components: &[String]) -> Option<Self> {
        let mut rest = components.iter();
        let agent = decode_component(rest.next()?)?;
        let level = match rest.next()?.as_str() {
            "channel" => Level::Channel,
            "thread" => Level::Thread,
            _ => return None,
        };
        let isolation = match rest.next()?.as_str() {
            "shared" => Isolation::Shared,
            "provider" => Isolation::Provider(decode_component(rest.next()?)?),
            _ => return None,
        };
        let transport_kind = decode_component(rest.next()?)?;
        let transport = decode_component(rest.next()?)?;
        let channel = decode_component(rest.next()?)?;
        let thread = match level {
            Level::Channel => None,
            Level::Thread => Some(match rest.next()?.as_str() {
                NO_THREAD => None,
                encoded => Some(decode_component(encoded)?),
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

    /// Depth of the key path for a given level and isolation, read from its first components.
    pub fn depth(level: &str, isolation: &str) -> Option<usize> {
        let base = 6;
        let level = match level {
            "channel" => 0,
            "thread" => 1,
            _ => return None,
        };
        let isolation = match isolation {
            "shared" => 0,
            "provider" => 1,
            _ => return None,
        };
        Some(base + level + isolation)
    }
}
