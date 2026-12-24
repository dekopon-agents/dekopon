use serde_json::Value;

use super::{OPAQUE, OpaqueBody, json_object, opaque_body};

const MAX_ADDRESS_BYTES: usize = 254;
const LOOKUP_FIELDS: [&str; 17] = [
    "accountId",
    "ids",
    "#ids",
    "properties",
    "bodyProperties",
    "fetchTextBodyValues",
    "fetchHTMLBodyValues",
    "fetchAllBodyValues",
    "maxBodyValueBytes",
    "filter",
    "sort",
    "position",
    "anchor",
    "anchorOffset",
    "limit",
    "calculateTotal",
    "collapseThreads",
];

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MailFact {
    To {
        address: String,
        bytes: usize,
        from: String,
        envelope_from: String,
    },
    Opaque(OpaqueMail),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OpaqueMail {
    Body(OpaqueBody),
    NotOnePlainMail,
}

impl OpaqueMail {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Body(body) => body.label(),
            Self::NotOnePlainMail => "not-one-plain-mail",
        }
    }
}

impl MailFact {
    #[must_use]
    pub fn to(&self) -> &str {
        match self {
            Self::To { address, .. } => address,
            Self::Opaque(_) => OPAQUE,
        }
    }

    #[must_use]
    pub fn bytes(&self) -> Option<usize> {
        match self {
            Self::To { bytes, .. } => Some(*bytes),
            Self::Opaque(_) => None,
        }
    }

    #[must_use]
    pub fn opaque(&self) -> Option<OpaqueMail> {
        match self {
            Self::To { .. } => None,
            Self::Opaque(reason) => Some(*reason),
        }
    }

    #[must_use]
    pub fn posted(content_type: Option<&str>, body: &[u8]) -> Option<Self> {
        let request = json_object(body, content_type)
            .and_then(|_| serde_json::from_slice(body).map_err(|error| opaque_body(&error)));
        match request {
            Ok(request) => Self::sent_by(&request),
            Err(kind) => Some(Self::Opaque(OpaqueMail::Body(kind))),
        }
    }

    fn sent_by(request: &Value) -> Option<Self> {
        let Some(calls) = calls(request) else {
            return Some(Self::Opaque(OpaqueMail::NotOnePlainMail));
        };
        if !calls.iter().any(Call::sends) {
            return None;
        }
        Some(match calls.as_slice() {
            [Call::Drafts(draft), Call::Submits(submission)]
                if draft.account == submission.account
                    && draft.id == submission.draft
                    && draft.to == submission.to =>
            {
                Self::To {
                    address: draft.to.clone(),
                    bytes: draft.bytes,
                    from: draft.from.clone(),
                    envelope_from: submission.from.clone(),
                }
            }
            _ => Self::Opaque(OpaqueMail::NotOnePlainMail),
        })
    }
}

enum Call<'a> {
    MarksRead,
    Drafts(Draft<'a>),
    Submits(Submission<'a>),
}

struct Draft<'a> {
    account: &'a str,
    id: &'a str,
    from: String,
    to: String,
    bytes: usize,
}

struct Submission<'a> {
    account: &'a str,
    draft: &'a str,
    from: String,
    to: String,
}

impl Call<'_> {
    fn sends(&self) -> bool {
        match self {
            Self::MarksRead => false,
            Self::Drafts(_) | Self::Submits(_) => true,
        }
    }
}

// A server ignores the path's empty segments and whatever follows them, so any path under `/jmap`
// may reach its one API endpoint.
pub(super) fn posts_to_jmap(method: &str, path: &str) -> bool {
    method == "POST"
        && percent_encoding::percent_decode_str(path)
            .decode_utf8_lossy()
            .split('/')
            .find(|segment| !segment.is_empty())
            .is_some_and(|segment| segment.eq_ignore_ascii_case("jmap"))
}

fn calls(request: &Value) -> Option<Vec<Call<'_>>> {
    let [_using, calls] = fields(request, ["using", "methodCalls"])?;
    let mut changes = Vec::new();
    for call in calls.as_array()? {
        let [method, arguments, _id] = call.as_array()?.as_slice() else {
            return None;
        };
        match method.as_str()? {
            "Mailbox/get"
            | "Identity/get"
            | "Email/query"
            | "Email/get"
            | "EmailSubmission/get" => {
                fields(arguments, LOOKUP_FIELDS)?;
            }
            "Email/set" => changes.push(email_set(arguments)?),
            "EmailSubmission/set" => changes.push(Call::Submits(submission(arguments)?)),
            _ => return None,
        }
    }
    Some(changes)
}

fn email_set(arguments: &Value) -> Option<Call<'_>> {
    let [account, create, update] = fields(arguments, ["accountId", "create", "update"])?;
    if create.is_null() {
        return update
            .as_object()?
            .values()
            .all(|patch| {
                fields(patch, ["keywords/$seen"]).is_some_and(|[seen]| *seen == Value::Bool(true))
            })
            .then_some(Call::MarksRead);
    }
    if !update.is_null() {
        return None;
    }
    let (id, draft) = only_entry(create)?;
    let [_mailboxes, _keywords, from, to, subject, text, values] = fields(
        draft,
        [
            "mailboxIds",
            "keywords",
            "from",
            "to",
            "subject",
            "textBody",
            "bodyValues",
        ],
    )?;
    // A line break here could write a header of its own into the mail.
    if subject.as_str()?.contains(['\r', '\n']) {
        return None;
    }
    let [part, kind] = fields(only_item(text)?, ["partId", "type"])?;
    let (value_id, value) = only_entry(values)?;
    let [body] = fields(value, ["value"])?;
    if part.as_str()? != value_id || kind.as_str()? != "text/plain" {
        return None;
    }
    Some(Call::Drafts(Draft {
        account: account.as_str()?,
        id,
        from: only_address(from)?,
        to: only_address(to)?,
        bytes: body.as_str()?.len(),
    }))
}

fn submission(arguments: &Value) -> Option<Submission<'_>> {
    let [account, create] = fields(arguments, ["accountId", "create"])?;
    let (_id, created) = only_entry(create)?;
    let [email, _identity, envelope] = fields(created, ["emailId", "identityId", "envelope"])?;
    let [from, to] = fields(envelope, ["mailFrom", "rcptTo"])?;
    Some(Submission {
        account: account.as_str()?,
        draft: email.as_str()?.strip_prefix('#')?,
        from: address(from)?,
        to: only_address(to)?,
    })
}

// JMAP lets a header be set by any name, so this refuses every key it was not given.
fn fields<'a, const N: usize>(value: &'a Value, allowed: [&str; N]) -> Option<[&'a Value; N]> {
    let object = value.as_object()?;
    object
        .keys()
        .all(|key| allowed.contains(&key.as_str()))
        .then(|| allowed.map(|key| object.get(key).unwrap_or(&Value::Null)))
}

fn only_entry(value: &Value) -> Option<(&str, &Value)> {
    let object = value.as_object()?;
    let (key, value) = object.iter().next()?;
    (object.len() == 1).then_some((key, value))
}

fn only_item(value: &Value) -> Option<&Value> {
    match value.as_array()?.as_slice() {
        [item] => Some(item),
        _ => None,
    }
}

fn only_address(value: &Value) -> Option<String> {
    address(only_item(value)?)
}

fn address(value: &Value) -> Option<String> {
    let [email] = fields(value, ["email"])?;
    let email = email.as_str()?;
    let (local, domain) = email.split_once('@')?;
    let plain = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"+-._".contains(&byte))
    };
    (email.len() <= MAX_ADDRESS_BYTES && plain(local) && plain(domain))
        .then(|| email.to_ascii_lowercase())
}
