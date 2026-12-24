use dekopon_broker_protocol::{Conversation, ConversationKind};
use dekopon_core::Subject;
use serde::{Deserialize, Serialize};

use crate::transport::MAX_INBOUND_TEXT_BYTES;

pub(crate) const MAX_LINE_BYTES: usize = 64 * 1024;
// The gateway writes the sender and the file list into the same prompt allowance.
pub(crate) const MAX_TEXT_BYTES: usize = MAX_INBOUND_TEXT_BYTES - 1024;
// A multiple of three encodes without padding and leaves room for the JSON around it.
pub(crate) const FILE_CHUNK_BYTES: usize = 45 * 1024;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) subject: Option<Subject>,
    #[serde(default = "default_conversation")]
    pub(crate) conversation: Conversation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) text: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) files: Vec<FileHeader>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) stop: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) listen: bool,
}

impl Request {
    pub(crate) fn asks(&self) -> bool {
        !self.files.is_empty()
            || self
                .text
                .as_deref()
                .is_some_and(|text| !text.trim().is_empty())
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileHeader {
    pub(crate) name: String,
    pub(crate) bytes: u64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileChunk<'a> {
    #[serde(borrow)]
    pub(crate) data: std::borrow::Cow<'a, str>,
}

pub(crate) fn default_conversation() -> Conversation {
    conversation("dev".to_owned())
}

pub(crate) fn conversation(id: String) -> Conversation {
    Conversation {
        kind: ConversationKind::DirectMessage,
        container: None,
        id,
        thread: None,
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) enum Outcome {
    #[serde(rename = "answered")]
    Answered,
    #[serde(rename = "steered")]
    Steered,
    #[serde(rename = "failed")]
    Failed,
    #[serde(rename = "refused")]
    Refused,
    #[serde(rename = "busy")]
    Busy,
    #[serde(rename = "stopped")]
    Stopped,
    #[serde(rename = "timed-out")]
    TimedOut,
}
