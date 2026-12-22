use super::*;

pub(super) struct Models;

impl Capability for Models {
    type Provider = Control;
    const NAME: &'static str = "agent.models";
    const DESCRIPTION: &'static str = "List subagent models, limits and shared budget";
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
    room: Room,
}

#[derive(Deserialize)]
struct Row {
    name: String,
    upstream: String,
    description: Option<String>,
    effort: Option<String>,
    standing: Standing,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Standing {
    Usable,
    OutsideBudget,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Room {
    seconds: u64,
    steps: u32,
    calls_left: u32,
    quota: Vec<Quota>,
}

#[derive(Deserialize)]
struct Quota {
    left: u64,
    limit: u64,
    window: String,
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
            let effort = row.effort.as_deref().unwrap_or("default");
            write!(f, "{:width$}  {effort:7}  {}", row.name, row.upstream)?;
            if let Some(description) = &row.description {
                write!(f, ": {description}")?;
            }
            if self.you.as_ref() == Some(&row.name) {
                f.write_str(" [you]")?;
            }
            f.write_str(match row.standing {
                Standing::Usable => "\n",
                Standing::OutsideBudget => " [not usable: outside your token budget]\n",
            })?;
        }
        let Room {
            seconds,
            steps,
            calls_left,
            quota,
        } = &self.room;
        write!(
            f,
            "\nEach subagent gets up to {seconds} s and {steps} steps, and shares your {calls_left} remaining capability calls. It resends your instructions and tools at every step, so do small jobs yourself."
        )?;
        for Quota {
            left,
            limit,
            window,
        } in quota
        {
            write!(
                f,
                "\nTokens left: {} of {} ({window}). Every subagent draws on this.",
                compact(*left),
                compact(*limit)
            )?;
        }
        Ok(())
    }
}

fn compact(tokens: u64) -> String {
    let (unit, suffix) = match tokens {
        0..1_000 => return tokens.to_string(),
        1_000..1_000_000 => (1_000, "k"),
        1_000_000.. => (1_000_000, "M"),
    };
    let whole = tokens / unit;
    match tokens % unit * 10 / unit {
        0 => format!("{whole}{suffix}"),
        tenth => format!("{whole}.{tenth}{suffix}"),
    }
}
