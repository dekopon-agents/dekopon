use std::num::NonZeroU64;

use super::*;

#[derive(Args, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct Log {
    /// Copy the subagent ID from dekopon agent list
    #[schemars(with = "String")]
    id: message::Helper,
    /// End just before this step number
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    before: Option<NonZeroU64>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct Input {
    pub(super) read: Read,
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(tag = "view", rename_all = "lowercase", deny_unknown_fields)]
pub(super) enum Read {
    List {},
    Logs(Log),
}

pub(super) struct Logs;

impl Capability for Logs {
    type Provider = Control;
    const NAME: &'static str = "agent.logs";
    const DESCRIPTION: &'static str =
        "List subagents in this chat or read logs of runs you started, up to 64 KiB";
    const EFFECT: EffectKind = EffectKind::ReadOnly;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = Input;
    type Needs = (Http, Settings<Endpoint>);
    type Error = ControlError;

    fn run(
        input: Input,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), Self::Error> {
        let body = serde_json::to_vec(&input.read).map_err(ControlError::Encode)?;
        let request = json_request("POST", "/v1/subagent-logs", settings, body)?;
        send(&http, request, Reply::Logs, out)
    }
}
