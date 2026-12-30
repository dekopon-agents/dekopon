use std::sync::Arc;

use dekopon_telemetry::EventStringArray;
use opentelemetry::KeyValue;

use crate::{
    progress::{Delivery, Tally},
    session::MessageOutcome,
};

tokio::task_local! {
    pub(crate) static CURRENT: Arc<Message>;
}

pub(crate) struct Message {
    pub(crate) span: tracing::Span,
    asked: String,
    tally: Arc<Tally>,
}

struct Reply {
    answered: Option<String>,
    delivered: bool,
    reply_id: Option<String>,
}

impl Message {
    pub(crate) fn new(span: tracing::Span, asked: &str) -> Arc<Self> {
        Arc::new(Self {
            span,
            asked: excerpt(asked),
            tally: Arc::default(),
        })
    }

    pub(crate) fn outcome(&self, outcome: MessageOutcome) {
        self.span.record("outcome", outcome.label());
        self.tally
            .update(|activity| activity.outcome = Some(outcome));
    }
}

pub(crate) fn outcome(outcome: MessageOutcome) {
    if let Ok(message) = CURRENT.try_with(Arc::clone) {
        message.outcome(outcome);
    }
}

pub(crate) fn tally() -> Arc<Tally> {
    CURRENT
        .try_with(|message| Arc::clone(&message.tally))
        .unwrap_or_default()
}

pub(crate) fn reply(answered: Option<String>, delivery: &Delivery) {
    if let Ok(message) = CURRENT.try_with(Arc::clone) {
        message.tally.reply(answered, delivery);
    }
}

impl Tally {
    pub(crate) fn reply(&self, answered: Option<String>, delivery: &Delivery) {
        self.update(|activity| {
            activity.reply.get_or_insert_with(|| Reply {
                answered,
                delivered: delivery.accepted(),
                reply_id: delivery.reply_id.as_deref().map(bounded),
            });
        });
    }
}

impl Drop for Message {
    fn drop(&mut self) {
        let activity = self.tally.summary();
        let outcome = activity.outcome.unwrap_or_else(|| {
            self.span
                .record("outcome", MessageOutcome::Cancelled.label());
            MessageOutcome::Cancelled
        });
        self.span
            .in_scope(|| emit(&self.asked, Kind::Message(outcome), activity));
    }
}

pub(crate) fn job(
    script: &str,
    last: Option<&str>,
    ending: dekopon_core::SpanOutcome,
    activity: Activity,
) {
    emit(
        &excerpt(script),
        Kind::Job(ending, last.map(excerpt)),
        activity,
    );
}

#[derive(Default)]
pub(crate) struct Activity {
    outcome: Option<MessageOutcome>,
    reply: Option<Reply>,
    pub steps: u32,
    pub tools: u64,
    pub failed_tools: u64,
    pub commands: dekopon_shell::CommandSummary,
    pub models: Vec<String>,
    pub child_traces: Vec<String>,
    pub tokens: Option<u64>,
    pub cost: Option<f64>,
    pub incomplete: bool,
}

impl Activity {
    pub(crate) fn model(&mut self, model: &str) {
        let model = bounded(model);
        if !self.models.contains(&model) {
            self.models.push(model);
        }
    }

    pub(crate) fn add_tokens(&mut self, tokens: Option<u64>) {
        if let Some(n) = tokens {
            self.tokens = Some(self.tokens.unwrap_or_default().saturating_add(n));
        }
    }
}

fn bounded(value: &str) -> String {
    const LIMIT: usize = dekopon_core::MAX_ATTRIBUTE_BYTES;
    if value.len() > LIMIT {
        format!(
            "{}…",
            &value[..value.floor_char_boundary(LIMIT - '…'.len_utf8())]
        )
    } else {
        value.to_owned()
    }
}

pub(crate) fn excerpt(text: &str) -> String {
    let mut chars = text.chars();
    let mut line: String = chars
        .by_ref()
        .take(200)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    if chars.next().is_some() {
        line.pop();
        line.push('…');
    }
    line
}

enum Kind {
    Message(MessageOutcome),
    Job(dekopon_core::SpanOutcome, Option<String>),
}

fn emit(asked: &str, kind: Kind, activity: Activity) {
    let mut commands = Vec::new();
    let mut reasons = Vec::new();
    let mut spans = Vec::new();
    for error in activity.commands.first {
        commands.push(excerpt(&error.command));
        reasons.push(excerpt(&error.reason));
        if let Some(id) = error.span_id {
            spans.push(format!("{:016x}", u64::from_be_bytes(id)));
        }
    }
    let arrays = [
        ("summary.failure.commands", commands),
        ("summary.failure.reasons", reasons),
        ("summary.failure.spans", spans),
        ("summary.models", activity.models),
        ("summary.child_traces", activity.child_traces),
    ]
    .map(|(name, values)| EventStringArray { name, values });
    let reply = activity.reply.as_ref();
    const MESSAGE: &str = "gateway.message.summary";
    const JOB: &str = "gateway.job.summary";
    const TARGET: &str = "dekopon_gatewayd::summary";
    let (name, outcome, answered) = match &kind {
        Kind::Message(outcome) => (
            MESSAGE,
            outcome.label(),
            reply.and_then(|r| r.answered.as_deref()),
        ),
        Kind::Job(outcome, last) => (JOB, outcome.label(), last.as_deref()),
    };
    macro_rules! summary {
        ($($field:literal = $value:expr,)*) => {{
            let mut fields = vec![KeyValue::new("level", "INFO"), KeyValue::new("target", TARGET)];
            $(if let Some(value) = $value {
                fields.push(KeyValue::new($field, value.to_owned()));
            })*
            // The native span event already includes the arrays, so only the log needs this event.
            dekopon_telemetry::event_with_arrays(name, fields, arrays, || match kind {
                Kind::Message(_) => tracing::info!(name: MESSAGE, target: TARGET, parent: None, { $($field = $value,)* }, "{}", MESSAGE),
                Kind::Job(..) => tracing::info!(name: JOB, target: TARGET, parent: None, { $($field = $value,)* }, "{}", JOB),
            });
        }};
    }
    summary!(
        "summary.outcome" = Some(outcome),
        "summary.asked" = Some(asked),
        "summary.answered" = answered,
        "summary.delivered" = reply.map(|r| r.delivered),
        "summary.reply_id" = reply.and_then(|r| r.reply_id.as_deref()),
        "summary.steps" = Some(i64::from(activity.steps)),
        "summary.tool_calls" = Some(activity.tools as i64),
        "summary.failed_tool_calls" = Some(activity.failed_tools as i64),
        "summary.failed_commands" = Some(activity.commands.failed as i64),
        "summary.exited_nonzero" = Some(activity.commands.exited_nonzero as i64),
        "summary.tokens" = activity.tokens.map(|n| n as i64),
        "summary.cost_usd" = activity.cost,
        "summary.cost_complete" = Some(!activity.incomplete),
    );
}
