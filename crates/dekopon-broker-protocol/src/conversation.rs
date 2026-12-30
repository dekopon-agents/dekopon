use std::fmt;

use dekopon_core::{Namespace, Subject, SubjectKind};
use serde::{Deserialize, Serialize};

use crate::ChatTransportKind;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ConversationKind {
    DirectMessage,
    GroupDirectMessage,
    Channel,
    Thread,
}

impl ConversationKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DirectMessage => "directMessage",
            Self::GroupDirectMessage => "groupDirectMessage",
            Self::Channel => "channel",
            Self::Thread => "thread",
        }
    }
}

impl ConversationKind {
    pub const ALL: [Self; 4] = [
        Self::DirectMessage,
        Self::GroupDirectMessage,
        Self::Channel,
        Self::Thread,
    ];

    #[must_use]
    pub const fn route_kind(self) -> RouteKind {
        match self {
            Self::DirectMessage => RouteKind::DirectMessage,
            Self::GroupDirectMessage => RouteKind::GroupDirectMessage,
            Self::Channel | Self::Thread => RouteKind::Channel,
        }
    }
}

impl fmt::Display for ConversationKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum RouteKind {
    DirectMessage,
    GroupDirectMessage,
    Channel,
}

impl RouteKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DirectMessage => "dm",
            Self::GroupDirectMessage => "group",
            Self::Channel => "channel",
        }
    }
}

impl fmt::Display for RouteKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Conversation {
    pub kind: ConversationKind,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_part",
        skip_serializing_if = "Option::is_none"
    )]
    pub container: Option<String>,
    #[serde(deserialize_with = "deserialize_part")]
    pub id: String,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_part",
        skip_serializing_if = "Option::is_none"
    )]
    pub thread: Option<String>,
}

impl fmt::Debug for Conversation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Conversation([REDACTED])")
    }
}

impl Conversation {
    #[must_use]
    pub fn possible_id(value: &str) -> bool {
        bounded_scope_part(value) && lowercase_scope_value(value)
    }

    #[must_use]
    pub fn key(&self) -> String {
        match &self.thread {
            Some(thread) => format!("{}:{thread}", self.id),
            None => self.id.clone(),
        }
    }

    #[must_use]
    pub fn api_channel(&self, kind: ChatTransportKind) -> &str {
        match (kind, &self.thread) {
            (ChatTransportKind::Discord, Some(thread)) => thread.as_str(),
            _ => self.id.as_str(),
        }
    }

    #[must_use]
    pub fn is_bounded(&self) -> bool {
        bounded_scope_part(&self.id)
            && self.container.as_deref().is_none_or(bounded_scope_part)
            && self.thread.as_deref().is_none_or(bounded_scope_part)
    }

    #[must_use]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub fn is_canonical_for(&self, kind: ChatTransportKind, subject: &Subject) -> bool {
        if !self.is_bounded() || !kind.produces(self.kind) {
            return false;
        }
        let container = self.container.as_deref();
        let thread = self.thread.as_deref();
        match kind {
            ChatTransportKind::Fauxlack => {
                subject.namespace() == Namespace::Fauxlack
                    && container == subject.tenant()
                    && lowercase_token(&self.id)
                    && match self.kind {
                        ConversationKind::DirectMessage | ConversationKind::GroupDirectMessage => {
                            thread.is_none()
                        }
                        ConversationKind::Channel | ConversationKind::Thread => {
                            thread.is_some_and(canonical_fauxlack_message)
                        }
                    }
            }
            ChatTransportKind::Slack => {
                subject.namespace() == Namespace::Slack
                    && container.is_some_and(lowercase_token)
                    && lowercase_token(&self.id)
                    && match self.kind {
                        ConversationKind::DirectMessage => {
                            thread.is_none_or(canonical_slack_timestamp)
                        }
                        _ => thread.is_some_and(canonical_slack_timestamp),
                    }
            }
            ChatTransportKind::Discord => {
                subject.namespace() == Namespace::Discord
                    && canonical_unsigned_decimal(&self.id)
                    && match self.kind {
                        ConversationKind::DirectMessage => container.is_none() && thread.is_none(),
                        ConversationKind::Channel => {
                            container.is_some_and(canonical_unsigned_decimal) && thread.is_none()
                        }
                        ConversationKind::Thread => {
                            container.is_some_and(canonical_unsigned_decimal)
                                && thread.is_some_and(canonical_unsigned_decimal)
                        }
                        ConversationKind::GroupDirectMessage => false,
                    }
            }
            ChatTransportKind::Telegram => {
                subject.namespace() == Namespace::Telegram
                    && container.is_none()
                    && thread.is_none_or(canonical_positive_service_decimal)
                    && match self.kind {
                        // A Telegram private chat id is the sender's own user id, so a direct
                        // message claiming a different chat id is claiming someone else's
                        // conversation.
                        ConversationKind::DirectMessage => {
                            canonical_positive_service_decimal(&self.id) && self.id == subject.id()
                        }
                        ConversationKind::Channel => canonical_negative_decimal(&self.id),
                        ConversationKind::Thread => {
                            canonical_negative_decimal(&self.id) && thread.is_some()
                        }
                        ConversationKind::GroupDirectMessage => false,
                    }
            }
            ChatTransportKind::Whatsapp => {
                subject.namespace() == Namespace::Whatsapp
                    && self.kind == ConversationKind::DirectMessage
                    && container.is_some_and(canonical_whatsapp_container)
                    && canonical_meta_decimal(&self.id)
                    // For WhatsApp, the sender is the conversation; an individual message can't be
                    // addressed to anything else.
                    && self.id == subject.id()
                    && thread.is_none()
            }
            ChatTransportKind::Github => {
                subject.kind() == SubjectKind::GithubRepo
                    && self.kind == ConversationKind::Thread
                    && container == subject.tenant()
                    && self.id
                        == format!("{}.{}", subject.tenant().unwrap_or_default(), subject.id())
                    && thread.is_some_and(|value| {
                        value.parse::<dekopon_core::github::GithubThread>().is_ok()
                    })
            }
            ChatTransportKind::Local => {
                container.is_none_or(lowercase_scope_value)
                    && lowercase_scope_value(&self.id)
                    && thread.is_none()
            }
        }
    }
}

impl ChatTransportKind {
    #[must_use]
    pub fn routes(self, kind: RouteKind) -> bool {
        ConversationKind::ALL
            .into_iter()
            .any(|produced| self.produces(produced) && produced.route_kind() == kind)
    }

    #[must_use]
    pub const fn produces(self, kind: ConversationKind) -> bool {
        match (self, kind) {
            (
                Self::Fauxlack | Self::Slack | Self::Local,
                ConversationKind::DirectMessage
                | ConversationKind::GroupDirectMessage
                | ConversationKind::Channel
                | ConversationKind::Thread,
            ) => true,
            (
                Self::Discord,
                ConversationKind::DirectMessage
                | ConversationKind::Channel
                | ConversationKind::Thread,
            ) => true,
            (
                Self::Telegram,
                ConversationKind::DirectMessage
                | ConversationKind::Channel
                | ConversationKind::Thread,
            ) => true,
            (Self::Whatsapp, ConversationKind::DirectMessage)
            | (Self::Github, ConversationKind::Thread) => true,
            (
                Self::Github,
                ConversationKind::DirectMessage
                | ConversationKind::GroupDirectMessage
                | ConversationKind::Channel,
            )
            | (Self::Discord | Self::Telegram, ConversationKind::GroupDirectMessage)
            | (
                Self::Whatsapp,
                ConversationKind::GroupDirectMessage
                | ConversationKind::Channel
                | ConversationKind::Thread,
            ) => false,
        }
    }

    pub const ALL: [Self; 7] = [
        Self::Fauxlack,
        Self::Slack,
        Self::Discord,
        Self::Telegram,
        Self::Whatsapp,
        Self::Github,
        Self::Local,
    ];
}

pub(crate) fn canonical_id_for(transport: ChatTransportKind, kind: RouteKind, value: &str) -> bool {
    bounded_scope_part(value)
        && match transport {
            ChatTransportKind::Fauxlack if kind == RouteKind::DirectMessage => {
                SubjectKind::FauxlackUser.admits_id(value)
            }
            ChatTransportKind::Slack if kind == RouteKind::DirectMessage => {
                SubjectKind::SlackUser.admits_id(value)
            }
            ChatTransportKind::Fauxlack | ChatTransportKind::Slack => lowercase_token(value),
            ChatTransportKind::Discord => canonical_unsigned_decimal(value),
            ChatTransportKind::Telegram => match kind {
                RouteKind::DirectMessage => canonical_positive_service_decimal(value),
                RouteKind::Channel => canonical_negative_decimal(value),
                RouteKind::GroupDirectMessage => false,
            },
            ChatTransportKind::Whatsapp => SubjectKind::WhatsappNumber.admits_id(value),
            ChatTransportKind::Github => canonical_github_id(value),
            ChatTransportKind::Local => lowercase_scope_value(value),
        }
}

fn canonical_github_id(value: &str) -> bool {
    value.split_once('.').is_some_and(|(owner, repo)| {
        SubjectKind::GithubRepo.admits_tenant(owner) && SubjectKind::GithubRepo.admits_id(repo)
    })
}

pub(crate) fn canonical_whatsapp_container(value: &str) -> bool {
    let mut parts = value.split(':');
    parts.next().is_some_and(canonical_meta_decimal)
        && parts.next().is_some_and(canonical_meta_decimal)
        && parts.next().is_none()
}

pub(crate) fn lowercase_token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
}

pub(crate) fn lowercase_scope_value(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'.' | b'-' | b'_' | b':')
        })
}

pub(crate) fn bounded_scope_part(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.bytes().any(|byte| byte.is_ascii_control())
        && !value.contains(['/', '\\'])
}

pub(crate) fn canonical_slack_timestamp(value: &str) -> bool {
    value.split_once('.').is_some_and(|(seconds, fraction)| {
        seconds.len() == 10
            && fraction.len() == 6
            && !seconds.starts_with('0')
            && seconds.bytes().all(|byte| byte.is_ascii_digit())
            && fraction.bytes().all(|byte| byte.is_ascii_digit())
    })
}

pub(crate) fn canonical_fauxlack_message(value: &str) -> bool {
    value
        .strip_prefix('m')
        .is_some_and(canonical_unsigned_decimal)
}

pub(crate) fn canonical_unsigned_decimal(value: &str) -> bool {
    value
        .parse::<u64>()
        .is_ok_and(|number| number != 0 && number.to_string() == value)
}

pub(crate) fn canonical_positive_service_decimal(value: &str) -> bool {
    value
        .parse::<i64>()
        .is_ok_and(|number| number > 0 && number.to_string() == value)
}

pub(crate) fn canonical_negative_decimal(value: &str) -> bool {
    value
        .parse::<i64>()
        .is_ok_and(|number| number < 0 && number.to_string() == value)
}

pub(crate) fn canonical_meta_decimal(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && !value.starts_with('0')
        && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn deserialize_part<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = crate::deserialize_bounded_string::<D, 256>(deserializer)?;
    bounded_scope_part(&value)
        .then_some(value)
        .ok_or_else(|| serde::de::Error::custom("conversation part is not canonical"))
}

fn deserialize_optional_part<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct OptionalPart;

    impl<'de> serde::de::Visitor<'de> for OptionalPart {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("null or a bounded conversation part")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }

        fn visit_some<Inner>(self, deserializer: Inner) -> Result<Self::Value, Inner::Error>
        where
            Inner: serde::Deserializer<'de>,
        {
            deserialize_part(deserializer).map(Some)
        }
    }

    deserializer.deserialize_option(OptionalPart)
}

#[cfg(test)]
mod tests {
    use super::{ChatTransportKind, Conversation, ConversationKind};

    #[test]
    fn github_thread_is_bound_to_its_subject_owner_and_repo() {
        use dekopon_core::Subject;
        let subject = Subject::github_repo("a", "x").unwrap();
        let conversation = Conversation {
            kind: ConversationKind::Thread,
            container: Some("a".into()),
            id: "a.x".into(),
            thread: Some("7".into()),
        };
        assert!(conversation.is_canonical_for(ChatTransportKind::Github, &subject));
        assert!(!conversation.is_canonical_for(
            ChatTransportKind::Github,
            &Subject::github_repo("b", "x").unwrap()
        ));
        assert_ne!(
            conversation.key(),
            Conversation {
                container: Some("b".into()),
                id: "b.x".into(),
                ..conversation.clone()
            }
            .key()
        );
    }
}
