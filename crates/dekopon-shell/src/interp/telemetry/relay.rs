use std::{collections::BTreeMap, fmt};

use dekopon_concurrency::Mutex;
use dekopon_process::{CommandError, CommandSummary};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tracing::{
    Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};
use tracing_subscriber::{Layer, layer::Context, registry::LookupSpan};

use super::{COMMAND_SPAN, SCRIPT_SPAN, labelled_command_span, next_pipeline, script_span};

const OUTCOME: &str = "outcome";
const CLOSE_REASON: &str = "shell.command.close_reason";
const PIPELINE: &str = "shell.command.pipeline_id";

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(transparent)]
pub(crate) struct Fields(Map<String, Value>);

impl Fields {
    fn text(&self, name: &str) -> &str {
        self.0.get(name).and_then(Value::as_str).unwrap_or_default()
    }

    fn number(&self, name: &str) -> u64 {
        self.0.get(name).and_then(Value::as_u64).unwrap_or_default()
    }

    fn record_on(&self, span: &tracing::Span) {
        for (name, value) in &self.0 {
            let name = name.as_str();
            match value {
                Value::Bool(value) => span.record(name, *value),
                Value::String(value) => span.record(name, value.as_str()),
                Value::Number(value) => match (value.as_u64(), value.as_i64()) {
                    (Some(value), _) => span.record(name, value),
                    (None, Some(value)) => span.record(name, value),
                    (None, None) => span,
                },
                Value::Null | Value::Array(_) | Value::Object(_) => span,
            };
        }
    }

    fn insert(&mut self, field: &Field, value: impl Into<Value>) {
        self.0.insert(field.name().to_owned(), value.into());
    }
}

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(
            field,
            dekopon_core::bounded_attribute(&format!("{value:?}")).into_owned(),
        );
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, dekopon_core::bounded_attribute(value).into_owned());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field, value);
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field, value);
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field, value);
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) enum Kind {
    Script,
    Command,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) enum TraceEvent {
    Open {
        id: u64,
        parent: Option<u64>,
        kind: Kind,
        fields: Fields,
    },
    Record {
        id: u64,
        fields: Fields,
    },
    Close {
        id: u64,
    },
    Log {
        span: Option<u64>,
        warning: bool,
        name: String,
        fields: Fields,
    },
}

pub(crate) struct RelayLayer<F>(pub(crate) F);

impl<S, F> Layer<S> for RelayLayer<F>
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    F: Fn(TraceEvent) + 'static,
{
    fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, S>) -> bool {
        metadata.target().starts_with("dekopon_shell") && *metadata.level() <= tracing::Level::DEBUG
    }

    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
        let kind = match attributes.metadata().name() {
            SCRIPT_SPAN => Kind::Script,
            COMMAND_SPAN => Kind::Command,
            _ => return,
        };
        let mut fields = Fields::default();
        attributes.record(&mut fields);
        (self.0)(TraceEvent::Open {
            id: id.into_u64(),
            parent: context.current_span().id().map(Id::into_u64),
            kind,
            fields,
        });
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        values.record(&mut fields);
        (self.0)(TraceEvent::Record {
            id: id.into_u64(),
            fields,
        });
    }

    fn on_event(&self, event: &tracing::Event<'_>, context: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        (self.0)(TraceEvent::Log {
            span: context.current_span().id().map(Id::into_u64),
            warning: *event.metadata().level() <= tracing::Level::WARN,
            name: event.metadata().name().to_owned(),
            fields,
        });
    }

    fn on_close(&self, id: Id, _: Context<'_, S>) {
        (self.0)(TraceEvent::Close { id: id.into_u64() });
    }
}

#[derive(Default)]
struct Command {
    name: String,
    arguments: Option<String>,
    status: u64,
    error: Option<String>,
}

impl Command {
    fn ended(self, span: &tracing::Span, commands: &Mutex<CommandSummary>) {
        if matches!(self.status, 0 | 130 | 141) {
            return;
        }
        let Some(reason) = self.error else {
            commands.lock().exited_nonzero += 1;
            return;
        };
        commands.lock().record_failure(|| {
            let mut command = self.name;
            if let Some(arguments) = self.arguments {
                match serde_json::from_str::<Vec<String>>(&arguments) {
                    Ok(args) => {
                        for arg in args {
                            command.push(' ');
                            command.push_str(&arg);
                        }
                    }
                    Err(error) => {
                        tracing::debug!(name: "shell.command.arguments.cut", %error, "shell.command.arguments.cut");
                        command.push(' ');
                        command.push_str(&arguments);
                    }
                }
            }
            CommandError {
                command,
                reason,
                span_id: dekopon_telemetry::span_trace_context(span).map(|parts| parts.span_id),
            }
        });
    }

    fn record(&mut self, fields: &mut Fields) {
        if let Some(Value::String(args)) = fields.0.remove("shell.command.arguments") {
            self.arguments = Some(args);
        }
        if fields.0.contains_key("shell.command.exit_code") {
            self.status = fields.number("shell.command.exit_code");
        }
        if let Some(Value::String(error)) = fields.0.remove("shell.command.error") {
            self.error = Some(error);
        }
    }
}

struct OpenSpan {
    command: Option<Command>,
    span: tracing::Span,
    unsettled: Vec<&'static str>,
}

impl Drop for OpenSpan {
    fn drop(&mut self) {
        // tracing-opentelemetry uses the last exit as the span's end time.
        drop(self.span.enter());
    }
}

pub(crate) struct Replay<'a> {
    open: IndexMap<u64, OpenSpan>,
    pipelines: BTreeMap<u64, u64>,
    commands: &'a Mutex<CommandSummary>,
}

impl<'a> Replay<'a> {
    pub(crate) fn new(commands: &'a Mutex<CommandSummary>) -> Self {
        Self {
            open: IndexMap::new(),
            pipelines: BTreeMap::new(),
            commands,
        }
    }

    pub(crate) fn span(&self, id: Option<u64>) -> tracing::Span {
        id.and_then(|id| self.open.get(&id))
            .map_or_else(tracing::Span::current, |open| open.span.clone())
    }

    pub(crate) fn apply(&mut self, event: TraceEvent) {
        match event {
            TraceEvent::Open {
                id,
                parent,
                kind,
                fields,
            } => {
                let open = self.span(parent).in_scope(|| match kind {
                    Kind::Script => OpenSpan {
                        command: None,
                        span: script_span(),
                        unsettled: vec![OUTCOME],
                    },
                    Kind::Command => OpenSpan {
                        command: Some(Command {
                            name: fields.text("shell.command.name").to_owned(),
                            ..Default::default()
                        }),
                        span: labelled_command_span(
                            fields.text("shell.command.name"),
                            fields.text("shell.command.kind"),
                            fields.number("shell.command.argument_count"),
                            fields.0.get("participant.handle").and_then(Value::as_str),
                        ),
                        unsettled: vec![OUTCOME, CLOSE_REASON],
                    },
                });
                self.open.insert(id, open);
            }
            TraceEvent::Record { id, mut fields } => {
                // Every process counts its pipelines from 1, and one trace can hold several.
                if let Some(theirs) = fields.0.get(PIPELINE).and_then(Value::as_u64) {
                    let ours = *self.pipelines.entry(theirs).or_insert_with(next_pipeline);
                    fields.0.insert(PIPELINE.to_owned(), ours.into());
                }
                if let Some(open) = self.open.get_mut(&id) {
                    open.unsettled.retain(|name| !fields.0.contains_key(*name));
                    fields.record_on(&open.span);
                    if let Some(command) = &mut open.command {
                        command.record(&mut fields);
                    }
                    if fields.0.contains_key(OUTCOME)
                        && let Some(command) = open.command.take()
                    {
                        command.ended(&open.span, self.commands);
                    }
                }
            }
            TraceEvent::Close { id } => {
                self.open.shift_remove(&id);
            }
            TraceEvent::Log {
                span,
                warning,
                name,
                fields,
            } => self.span(span).in_scope(|| log(warning, &name, &fields)),
        }
    }

    pub(crate) fn close_all(&mut self, fatal: &super::FatalError) {
        // Worker IDs can be reused, so close children first by reversing opening order.
        while let Some((_, mut open)) = self.open.pop() {
            if let Some(mut command) = open.command.take() {
                command.status = super::fatal_exit_code(fatal).get().into();
                command.error = super::fatal_reason(fatal);
                command.ended(&open.span, self.commands);
            }
            for &field in &open.unsettled {
                if field == OUTCOME {
                    super::record_fatal(&open.span, fatal);
                } else {
                    open.span.record(field, super::fatal_outcome(fatal));
                }
            }
        }
    }
}

fn log(warning: bool, name: &str, fields: &Fields) {
    let text = |key: &str| fields.0.get(key).and_then(Value::as_str);
    // Tracing requires a static callsite for each name a worker can send.
    macro_rules! replay {
        ($level:ident, $fields:tt, $($name:literal),+ $(,)?) => {
            match name {
                $($name => tracing::event!(name: $name, tracing::Level::$level, $fields, $name),)+
                _ => {}
            }
        };
    }
    if warning {
        replay!(WARN, {
            error.type = text("error.type"),
            error = text("error"),
            errno = fields.0.get("errno").and_then(serde_json::Value::as_i64),
            process.status = text("process.status"),
            process.stderr = text("process.stderr"),
        },
            "shell.command.stdout.failed",
            "shell.job.request.unserved",
            "shell.job.uncopied",
            "shell.output.invalid.placeholder",
            "shell.output.spool.lost",
            "shell.script.process.failed",
            "shell.stdin.feeder.unstarted",
            "shell.stream.open.failed",
        );
    } else {
        replay!(DEBUG, {
            error = text("error"),
            cause = text("cause"),
            job.id = text("job.id"),
            capability = text("capability"),
            failure = text("failure"),
        },
            "host.action.refused",
            "shell.command.arguments.cut",
            "shell.job.collection_failed",
            "shell.jobs.unrefreshed",
            "shell.pipeline.landing_failed",
            "shell.script_process.gone",
            "shell.script_process.kill_failed",
            "shell.script_process.unanswered",
            "shell.script_process.untold",
            "shell.script_process.wait_failed",
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::interp::FatalError;
    use dekopon_process::LimitExceeded;

    #[test]
    fn replay_keeps_each_worker_event_under_its_own_name_once() {
        use tracing_subscriber::prelude::*;

        let (send, receive) = std::sync::mpsc::sync_channel(2);
        let subscriber = tracing_subscriber::registry().with(RelayLayer(move |event| {
            send.try_send(event).unwrap();
        }));
        tracing::subscriber::with_default(subscriber, || {
            dekopon_core::warn_event!(event: "shell_job_uncopied", class: "unwritten", error = "lost");
            tracing::debug!(name: "shell.pipeline.landing_failed", error = "closed", "shell.pipeline.landing_failed");
            let commands = Mutex::new("shell.commands", CommandSummary::default());
            let mut replay = Replay::new(&commands);
            for event in receive.try_iter().collect::<Vec<_>>() {
                replay.apply(event);
            }
            for (expected, level, error) in [
                ("shell.job.uncopied", true, "lost"),
                ("shell.pipeline.landing_failed", false, "closed"),
            ] {
                let TraceEvent::Log {
                    name,
                    warning,
                    fields,
                    ..
                } = receive.try_recv().unwrap()
                else {
                    panic!("expected a replayed log");
                };
                assert_eq!(name, expected);
                assert_eq!(warning, level);
                assert_eq!(fields.text("message"), expected);
                assert_eq!(fields.text("error"), error);
                assert!(!fields.0.contains_key("shell.event"));
                assert!(!fields.0.contains_key("event"));
            }
            assert!(receive.try_recv().is_err());
        });
    }

    #[test]
    fn forced_commands_keep_the_shell_reason_except_on_cancellation() {
        for fatal in [
            FatalError::Limit(LimitExceeded::Steps { maximum: 3 }),
            FatalError::Limit(LimitExceeded::Deadline { timeout_ms: 10 }),
            FatalError::OutOfMemory,
            FatalError::Limit(LimitExceeded::Cancelled),
        ] {
            let commands = Mutex::new("shell.commands", CommandSummary::default());
            let mut replay = Replay::new(&commands);
            replay.apply(TraceEvent::Open {
                id: 1,
                parent: None,
                kind: Kind::Command,
                fields: Fields::default(),
            });
            replay.close_all(&fatal);
            let commands = commands.lock();
            assert_eq!(commands.exited_nonzero, 0);
            if matches!(fatal, FatalError::Limit(LimitExceeded::Cancelled)) {
                assert_eq!(commands.failed, 0);
            } else {
                assert_eq!(commands.failed, 1);
                assert_eq!(
                    commands.first[0].reason,
                    format!(
                        "exit {}: {}",
                        super::super::fatal_exit_code(&fatal),
                        crate::interp::fatal_message(&fatal)
                    )
                );
            }
        }
    }
}
