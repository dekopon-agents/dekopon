use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, Eq, PartialEq, Ord, PartialOrd)]
#[serde(rename_all = "lowercase")]
pub enum Unit {
    Bytes,
    Chars,
    Lines,
    Tokens,
}

impl Unit {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Bytes => "bytes",
            Self::Chars => "chars",
            Self::Lines => "lines",
            Self::Tokens => "tokens",
        }
    }

    pub fn byte_width(self) -> Option<u64> {
        match self {
            Self::Bytes => Some(1),
            Self::Chars | Self::Tokens => Some(4),
            Self::Lines => None,
        }
    }
}

pub type Amounts = BTreeMap<Unit, u64>;

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(untagged, deny_unknown_fields)]
pub enum Form {
    Always(String),
    Conditional { whole: String, otherwise: String },
}

#[derive(Clone, Default, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct Text {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub header: Option<Form>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elision: Option<Form>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub footer: Option<Form>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub long_line: Option<Form>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_bound: Option<Form>,
}

#[derive(Clone, Default, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Keep {
    #[serde(skip_serializing_if = "Amounts::is_empty")]
    pub head: Amounts,
    #[serde(skip_serializing_if = "Amounts::is_empty")]
    pub tail: Amounts,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Strategy {
    pub budget: Amounts,
    pub keep: Keep,
    pub whole_lines: bool,
    #[serde(default = "spool")]
    pub spool: bool,
    #[serde(default)]
    pub text: Text,
}

fn spool() -> bool {
    true
}

impl Default for Strategy {
    fn default() -> Self {
        Self {
            budget: [(Unit::Tokens, 10_000)].into(),
            keep: Keep {
                head: [(Unit::Tokens, 5_000)].into(),
                tail: [(Unit::Tokens, 5_000)].into(),
            },
            whole_lines: false,
            spool: true,
            text: Text {
                header: Some(Form::Always("Warning: truncated output (original token count: {tokens})\nTotal output lines: {lines}".into())),
                elision: Some(Form::Always("…{omittedTokens} tokens truncated…".into())),
                ..Text::default()
            },
        }
    }
}

pub const DEFAULT_NAME: &str = "codex";

pub fn builtins() -> BTreeMap<&'static str, Strategy> {
    let tail = Amounts::from([(Unit::Lines, 2_000), (Unit::Bytes, 51_200)]);
    let pi = Strategy {
        budget: tail.clone(),
        keep: Keep { tail, ..Keep::default() },
        whole_lines: true,
        spool: true,
        text: Text {
            footer: Some(Form::Conditional {
                whole: "[Showing lines {shownFirst}-{shownLast} of {lines}{bytesBound}. Full output: {path}]".into(),
                otherwise: "[Showing lines {shownFirst}-{shownLast} of {lines}{bytesBound}]".into(),
            }),
            long_line: Some(Form::Conditional {
                whole: "[Showing last {keptSize} of line {lineNumber} (line is {lineBytes}). Full output: {path}]".into(),
                otherwise: "[Showing last {keptSize} of line {lineNumber} (line is {lineBytes})]".into(),
            }),
            bytes_bound: Some(Form::Always(" ({byteLimit} limit)".into())),
            ..Text::default()
        },
    };
    let claude = Strategy {
        budget: [(Unit::Chars, 30_000)].into(),
        keep: Keep { head: [(Unit::Chars, 2_000)].into(), ..Keep::default() },
        whole_lines: false,
        spool: true,
        text: Text {
            header: Some(Form::Conditional {
                whole: "<persisted-output>\nOutput too large ({size}). Full output saved to: {path}\n\nPreview (first {keptSize}):".into(),
                otherwise: "<persisted-output>\nOutput too large ({size}).\n\nPreview (first {keptSize}):".into(),
            }),
            footer: Some(Form::Always("...\n</persisted-output>".into())),
            ..Text::default()
        },
    };
    [
        (DEFAULT_NAME, Strategy::default()),
        ("pi", pi),
        ("claude", claude),
    ]
    .into()
}
