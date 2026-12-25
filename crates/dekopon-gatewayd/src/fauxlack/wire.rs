use serde::{Deserialize, Serialize};

use crate::transport::local::wire::{FileHeader, Outcome};

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) enum Request {
    Post(Post),
    Read(Read),
    Stop,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Post {
    pub(crate) from: Option<String>,
    pub(crate) place: Place,
    pub(crate) text: String,
    pub(crate) files: Vec<FileHeader>,
    // Whether the files an agent sends come back whole or only by name.
    pub(crate) contents: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Read {
    pub(crate) place: Place,
    pub(crate) contents: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Place {
    pub(crate) server: Option<String>,
    pub(crate) id: Option<String>,
    pub(crate) thread: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Line {
    Posted {
        id: String,
        place: String,
        thread: Option<String>,
        turns: Vec<Turn>,
        note: Option<String>,
    },
    Call {
        agent: String,
        call: serde_json::Value,
    },
    // With contents, FileChunk lines for each file in turn follow this one.
    Message(Message),
    Ended {
        outcome: Outcome,
        reason: Option<String>,
    },
    Refused {
        reason: String,
        outcome: Outcome,
    },
    Shown,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct Turn {
    pub(crate) agent: String,
    pub(crate) trace: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct Message {
    pub(crate) id: String,
    pub(crate) thread: Option<String>,
    pub(crate) author: String,
    pub(crate) name: String,
    pub(crate) text: String,
    pub(crate) context: Option<String>,
    pub(crate) files: Vec<File>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct File {
    pub(crate) name: String,
    pub(crate) mime: String,
    pub(crate) bytes: u64,
}
