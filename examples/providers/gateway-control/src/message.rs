use std::{num::ParseIntError, str::FromStr};

use dekopon_provider_sdk::clap::Args;

use super::*;

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
struct Address {
    job: u64,
    subagent: Option<u64>,
}

impl FromStr for Address {
    type Err = ParseIntError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (job, subagent) = match text.split_once('.') {
            Some((job, subagent)) => (job, Some(subagent.parse()?)),
            None => (text, None),
        };
        Ok(Self {
            job: job.parse()?,
            subagent,
        })
    }
}

impl TryFrom<String> for Address {
    type Error = ParseIntError;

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
        write!(f, "{}", self.job)?;
        match self.subagent {
            Some(subagent) => write!(f, ".{subagent}"),
            None => Ok(()),
        }
    }
}

#[derive(Args, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct MessageInput {
    /// 3 is every running subagent in job 3; `jobs` lists the jobs. 3.1 is only the one whose question shows 3.1. 0 is the agent that started you
    #[schemars(with = "String")]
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
    const DESCRIPTION: &'static str = "Send a message to every running subagent of a job, to one of them, or to the agent that started you";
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
        let reply = match job.job {
            0 => Reply::Question,
            _ => Reply::Message,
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
