use std::io::Read as _;

use dekopon_provider_sdk::{
    clap::Args,
    provider::{Response, Truncated, stdin},
};

use super::*;

#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "String")]
struct Model(String);

impl TryFrom<String> for Model {
    type Error = ControlError;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        let mut bytes = name.bytes();
        if name.len() <= 64
            && bytes
                .next()
                .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
            && bytes.all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
            })
        {
            Ok(Self(name))
        } else {
            Err(ControlError::InvalidModel)
        }
    }
}

#[derive(Args, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct SpawnInput {
    #[arg(long, value_parser = |name: &str| Model::try_from(name.to_owned()))]
    model: Model,
    task: String,
}

#[derive(Serialize)]
struct Body {
    task: String,
    input: String,
}

impl Body {
    const MAX_BYTES: usize = 1024 * 1024;

    fn encode(task: String, reader: impl io::Read) -> Result<Vec<u8>, ControlError> {
        let mut input = String::new();
        reader
            .take(Self::MAX_BYTES as u64 + 1)
            .read_to_string(&mut input)
            .map_err(|error| ControlError::Input(error.kind()))?;
        if task.len() + input.len() > Self::MAX_BYTES {
            return Err(ControlError::TooLarge);
        }
        let bytes = serde_json::to_vec(&Self { task, input }).map_err(ControlError::Encode)?;
        if bytes.len() > Self::MAX_BYTES {
            return Err(ControlError::TooLarge);
        }
        Ok(bytes)
    }
}

pub(super) struct Spawn;

impl Capability for Spawn {
    type Provider = Control;
    const NAME: &'static str = "agent.spawn";
    const DESCRIPTION: &'static str = "Run a task on a named model with optional piped input";
    const EFFECT: EffectKind = EffectKind::ExternalWrite;
    const RISK: RiskLevel = RiskLevel::Medium;
    type Input = SpawnInput;
    type Needs = (Http, Settings<Endpoint>);
    type Error = ControlError;

    fn run(
        SpawnInput { model, task }: SpawnInput,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), Self::Error> {
        let body = match stdin() {
            Some(reader) => Body::encode(task, reader)?,
            None => Body::encode(task, io::empty())?,
        };
        let path = format!("/v1/subagents/{}", model.0);
        let request = json_request("POST", &path, settings, body)?;
        send(&http, request, Reply::Answer, out)
    }
}

pub(super) fn refusal(response: Response) -> ControlError {
    let status = response.status;
    let reason = match status {
        401 => "gateway rejected the broker assertion".to_owned(),
        503 => "gateway verifier unavailable".to_owned(),
        400 | 403 | 404 | 409 | 429 | 502 | 504 => {
            let text = String::from_utf8_lossy(&response.body);
            let line = text.lines().next().unwrap_or_default().trim();
            if line.is_empty() {
                return ControlError::Refused(status);
            }
            Truncated::<512>::new(line).as_str().to_owned()
        }
        _ => return ControlError::Refused(status),
    };
    ControlError::OperationRefused(status, reason)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spawn_checks_utf8_and_the_encoded_size_before_sending() {
        assert!(matches!(
            Body::encode("review".into(), &[0xff][..]),
            Err(ControlError::Input(io::ErrorKind::InvalidData))
        ));
        let mut oversized = io::repeat(b'a').take(Body::MAX_BYTES as u64 + 100);
        assert!(matches!(
            Body::encode("review".into(), &mut oversized),
            Err(ControlError::TooLarge)
        ));
        assert_eq!(oversized.limit(), 99);
        let escaped = io::repeat(b'"').take(Body::MAX_BYTES as u64 / 2);
        assert!(matches!(
            Body::encode("review".into(), escaped),
            Err(ControlError::TooLarge)
        ));
    }
}
