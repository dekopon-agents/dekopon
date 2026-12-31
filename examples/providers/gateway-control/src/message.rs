use std::{
    num::{NonZeroU64, ParseIntError},
    str::FromStr,
};

use dekopon_provider_sdk::clap::Args;

use super::*;

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
enum Address {
    Parent,
    Subagent(NonZeroU64),
    ObsoleteJob(NonZeroU64),
}

#[derive(Debug)]
enum AddressError {
    Number(ParseIntError),
    Respelled,
    Zero,
}

impl std::error::Error for AddressError {}

impl fmt::Display for AddressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(error) => write!(f, "{error}; ")?,
            Self::Zero => {
                return f.write_str("to ask the agent that started you, use `parent`");
            }
            Self::Respelled => {}
        }
        f.write_str("use the subagent ID from `jobs` or the question, such as s7, or use `parent`")
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub(super) struct Helper(String);

#[derive(Debug)]
pub(super) struct HelperError(AddressError);

impl std::error::Error for HelperError {}

impl fmt::Display for HelperError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let AddressError::Number(error) = &self.0 {
            write!(f, "{error}; ")?;
        }
        f.write_str("copy a subagent ID such as s7 from the answer")
    }
}

impl FromStr for Helper {
    type Err = HelperError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        text.to_owned().try_into()
    }
}

impl TryFrom<String> for Helper {
    type Error = HelperError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        match text.parse().map_err(HelperError)? {
            Address::Subagent(_) => Ok(Self(text)),
            Address::Parent | Address::ObsoleteJob(_) => Err(HelperError(AddressError::Respelled)),
        }
    }
}

impl FromStr for Address {
    type Err = AddressError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let number = |text: &str| text.parse().map_err(AddressError::Number);
        let address = match text {
            "parent" => Self::Parent,
            "0" => return Err(AddressError::Zero),
            _ => match text.strip_prefix('s') {
                Some(id) => Self::Subagent(number(id)?),
                None => Self::ObsoleteJob(number(text)?),
            },
        };
        if address.to_string() == text {
            Ok(address)
        } else {
            Err(AddressError::Respelled)
        }
    }
}

impl TryFrom<String> for Address {
    type Error = AddressError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl From<Address> for String {
    fn from(address: Address) -> Self {
        address.to_string()
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parent => f.write_str("parent"),
            Self::Subagent(id) => write!(f, "s{id}"),
            Self::ObsoleteJob(job) => write!(f, "{job}"),
        }
    }
}

#[derive(Args, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MessageInput {
    /// A subagent ID from `jobs`, its answer or its question, such as s7. Use parent for the agent that started you
    #[schemars(with = "String")]
    #[arg(value_name = "TARGET")]
    job: Address,
    /// Text to send, up to 8 KiB as a JSON string
    text: String,
    /// Continue a finished subagent on this model for this and later messages
    #[arg(long, value_parser = |name: &str| spawn::Model::try_from(name.to_owned()))]
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<spawn::Model>,
    /// Stop the reply it is writing. It hears you seconds sooner, and that reply's tokens are lost
    #[arg(long)]
    #[serde(default)]
    steer: bool,
    /// Share a file from `asset ls` with the subagent. Repeat for more files. Reading them uses the subagent's context
    #[arg(long = "asset", value_name = "chat-asset:N")]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    assets: Vec<String>,
}

#[derive(Serialize)]
struct Body {
    text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<spawn::Model>,
    steer: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    assets: Vec<String>,
}

impl Body {
    const MAX_JSON_BYTES: usize = 8 * 1024;

    fn encode(self) -> Result<Vec<u8>, ControlError> {
        if self.text.trim().is_empty() {
            return Err(ControlError::EmptyMessage);
        }
        if self.text.len() > Self::MAX_JSON_BYTES
            || serde_json::to_string(&self.text)
                .map_err(ControlError::Encode)?
                .len()
                > Self::MAX_JSON_BYTES
        {
            return Err(ControlError::LongMessage);
        }
        serde_json::to_vec(&self).map_err(ControlError::Encode)
    }
}

pub(super) struct Message;

impl Capability for Message {
    type Provider = Control;
    const NAME: &'static str = "agent.message";
    const DESCRIPTION: &'static str = "Message a running or ended subagent or your parent";
    type Input = MessageInput;
    type Needs = (Http, Settings<Endpoint>);
    type Error = ControlError;

    fn run(
        MessageInput {
            job,
            text,
            model,
            steer,
            assets,
        }: MessageInput,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), Self::Error> {
        let path = format!("/v1/arrivals/message/{job}");
        let request = json_request(
            "POST",
            &path,
            settings,
            Body {
                text,
                model,
                steer,
                assets,
            }
            .encode()?,
        )?;
        let reply = match job {
            Address::Subagent(_) => Reply::Pickup,
            Address::Parent => Reply::Question,
            Address::ObsoleteJob(_) => Reply::JobHint,
        };
        send(&http, request, reply, out)
    }
}

#[test]
fn the_message_limit_counts_json_escapes_and_quotes() {
    let encode = |text| {
        Body {
            text,
            model: None,
            steer: false,
            assets: vec![],
        }
        .encode()
    };
    assert!(matches!(
        encode(" \n".into()),
        Err(ControlError::EmptyMessage)
    ));
    let quoted = "\"".repeat(4095);
    assert!(encode(quoted.clone()).is_ok());
    assert!(matches!(
        encode(quoted + "a"),
        Err(ControlError::LongMessage)
    ));
}
