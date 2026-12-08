//! One pool identity, `(agent, level, isolation, conversation key)`, plus the provider for an
//! `isolation: provider` pool. The same value names the pool's directory, so the grant, the
//! sweeper walking the root and `usage` all read one identity.

use std::path::PathBuf;

use dekopon_capability::ConversationLevel;
use dekopon_core::ProviderId;

use crate::workspace_path::{decode_component, encode_component};

/// The provider exists only inside `Provider`, so a provider-isolated pool can't be built
/// without one and a shared pool can't carry one. Retention policies key workspace pools by it.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum PoolIsolation {
    Shared,
    Provider(ProviderId),
}

/// What the gateway attested for the conversation; guests never supply any of it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttestedConversation {
    pub transport_kind: String,
    pub transport: String,
    pub channel: String,
    /// `None` outside a thread, such as a DM, whose whole conversation is one thread.
    pub thread: Option<String>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ConversationKey {
    transport_kind: String,
    transport: String,
    channel: String,
    /// Present only at `Thread` level.
    thread: Option<Option<String>>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct PoolIdentity {
    agent: String,
    level: ConversationLevel,
    isolation: PoolIsolation,
    conversation: ConversationKey,
}

/// "No thread" at thread level. `%` alone is no valid encoding, so no attested id produces it.
const NO_THREAD: &str = "%";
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

    /// Level and isolation come first and fix the depth, so the path parses back without a
    /// separator convention.
    pub(crate) fn components(&self) -> Vec<String> {
        let mut parts = vec![
            encode_component(&self.agent),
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
                parts.push(encode_component(provider.as_str()));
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
        parts
    }

    pub(crate) fn key_path(&self) -> PathBuf {
        self.components().into_iter().collect()
    }

    pub(crate) fn from_components(components: &[String]) -> Option<Self> {
        let mut rest = components.iter();
        let agent = decode_component(rest.next()?)?;
        let level = match rest.next()?.as_str() {
            CHANNEL => ConversationLevel::Channel,
            THREAD => ConversationLevel::Thread,
            _ => return None,
        };
        let isolation = match rest.next()?.as_str() {
            SHARED => PoolIsolation::Shared,
            PROVIDER => PoolIsolation::Provider(decode_component(rest.next()?)?.parse().ok()?),
            _ => return None,
        };
        let transport_kind = decode_component(rest.next()?)?;
        let transport = decode_component(rest.next()?)?;
        let channel = decode_component(rest.next()?)?;
        let thread = match level {
            ConversationLevel::Channel => None,
            ConversationLevel::Thread => Some(match rest.next()?.as_str() {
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

    /// The key path's depth, read from its second and third components.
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
