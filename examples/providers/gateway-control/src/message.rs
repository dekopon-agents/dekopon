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
    Helper(NonZeroU64),
    Job(NonZeroU64),
    Subagent(NonZeroU64, NonZeroU64),
}

#[derive(Debug)]
enum AddressError {
    Number(ParseIntError),
    Respelled,
}

impl std::error::Error for AddressError {}

impl fmt::Display for AddressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(error) => write!(f, "{error}; ")?,
            Self::Respelled => {}
        }
        f.write_str("copy the target as shown, such as s7, 3, 3.482913 or 0")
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
        f.write_str("copy a subagent ID such as s7 from dekopon agent list")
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
            Address::Helper(_) => Ok(Self(text)),
            Address::Parent | Address::Job(_) | Address::Subagent(..) => {
                Err(HelperError(AddressError::Respelled))
            }
        }
    }
}

impl FromStr for Address {
    type Err = AddressError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let number = |text: &str| text.parse().map_err(AddressError::Number);
        let address = match text.split_once('.') {
            None if text == "0" => Self::Parent,
            None if text.starts_with('s') => Self::Helper(number(&text[1..])?),
            None => Self::Job(number(text)?),
            Some((job, subagent)) => Self::Subagent(number(job)?, number(subagent)?),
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
            Self::Parent => f.write_str("0"),
            Self::Helper(id) => write!(f, "s{id}"),
            Self::Job(job) => write!(f, "{job}"),
            Self::Subagent(job, subagent) => write!(f, "{job}.{subagent}"),
        }
    }
}

#[derive(Args, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MessageInput {
    /// s7 reaches a running or ended subagent. 3 is every running subagent in job 3; `jobs` lists the jobs. 3.482913 is only the one whose question shows 3.482913. 0 is the agent that started you
    #[schemars(with = "String")]
    #[arg(value_name = "TARGET")]
    job: Address,
    /// Text to send, up to 8 KiB as a JSON string
    text: String,
    /// Stop the reply it is writing. It hears you seconds sooner, and that reply's tokens are lost
    #[arg(long)]
    #[serde(default)]
    steer: bool,
}

#[derive(Serialize)]
struct Body {
    text: String,
    steer: bool,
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
    const EFFECT: EffectKind = EffectKind::ExternalWrite;
    const RISK: RiskLevel = RiskLevel::Medium;
    type Input = MessageInput;
    type Needs = (Http, Settings<Endpoint>);
    type Error = ControlError;

    fn run(
        MessageInput { job, text, steer }: MessageInput,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), Self::Error> {
        let path = format!("/v1/arrivals/message/{job}");
        let request = json_request("POST", &path, settings, Body { text, steer }.encode()?)?;
        let reply = match job {
            Address::Helper(_) => Reply::Pickup,
            Address::Parent => Reply::Question,
            Address::Job(_) | Address::Subagent(..) => Reply::Message,
        };
        send(&http, request, reply, out)
    }
}

#[test]
fn the_message_limit_counts_json_escapes_and_quotes() {
    let encode = |text| Body { text, steer: false }.encode();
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
