use super::*;

pub(super) struct Models;

impl Capability for Models {
    type Provider = Control;
    const NAME: &'static str = "agent.models";
    const DESCRIPTION: &'static str = "List models available for subagents";
    const EFFECT: EffectKind = EffectKind::ReadOnly;
    const RISK: RiskLevel = RiskLevel::Low;
    type Input = Input;
    type Needs = (Http, Settings<Endpoint>);
    type Error = ControlError;

    fn run(
        _input: Input,
        (http, settings): Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), Self::Error> {
        let request = gateway_request("GET", "/v1/subagents", settings)?;
        send(&http, request, Reply::Models, out)
    }
}

#[derive(Deserialize)]
pub(super) struct Listing {
    you: Option<String>,
    models: Vec<Row>,
}

#[derive(Deserialize)]
struct Row {
    name: String,
    upstream: String,
    description: Option<String>,
}

impl fmt::Display for Listing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let width = self
            .models
            .iter()
            .map(|row| row.name.len())
            .max()
            .unwrap_or_default();
        if self.models.is_empty() {
            writeln!(f, "No models available, so do the work yourself.")?;
        }
        for row in &self.models {
            let upstream = row.upstream.replace(
                [
                    '\n', '\r', '\u{b}', '\u{c}', '\u{85}', '\u{2028}', '\u{2029}',
                ],
                " ",
            );
            write!(f, "{:width$}  {upstream}", row.name)?;
            if let Some(description) = &row.description {
                write!(f, ": {description}")?;
            }
            if self.you.as_ref() == Some(&row.name) {
                f.write_str(" [you]")?;
            }
            writeln!(f)?;
        }
        Ok(())
    }
}
