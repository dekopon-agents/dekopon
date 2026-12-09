#![cfg_attr(test, allow(clippy::unwrap_used))]

use dekopon_agent::prompt::{
    PromptError, PromptLimits, PromptOutcome, SCRIPT_TOOL_NAME, ScriptRuntime, SessionInputs,
    run_prompt_session,
};
use dekopon_core::offload;
use dekopon_model::{
    TurnEvent,
    blocking::BlockingModel,
    chatgpt::ChatGptError,
    codex::CodexClient,
    error::{AuthError, InferenceError, InferenceErrorKind, TransportFailure},
    inference::ModelClient,
    model::{AssistantTurn, ChatModel, CompletionOptions, ModelKey, ModelMessage, ModelTool},
    openrouter::{OpenRouterClient, settings::Settings},
};
use dekopon_model_token_governor::ModelUsage;
use dekopon_process::ExitCode;
use dekopon_shell::ScriptOutcome;
use parking_lot::Mutex;
use serde::Serialize;
use std::{
    ops::ControlFlow,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};
use thiserror::Error;

const CANARY: &str = "failover-canary-5c1e9a7d";
const PROMPT: &str = "Call the bash tool exactly once with the command `echo probe`. \
     Then, without calling any tool again, reply with one sentence that quotes the tool's output verbatim.";
const SYSTEM: &str = "This is a test. The bash tool returns fixed test data and executes nothing.";

struct Arguments {
    openrouter_model: String,
    codex_model: String,
    auth_file: PathBuf,
    out: PathBuf,
}

#[derive(Debug, Error)]
enum ProbeError {
    #[error(
        "usage: --openrouter-model <id> --codex-model <id> --auth-file <path> --out <path> (OPENROUTER_API_KEY in the environment)"
    )]
    Arguments,
    #[error("OPENROUTER_API_KEY must contain a nonblank Unicode credential")]
    Credential,
    #[error(transparent)]
    Inference(#[from] InferenceError),
    #[error("runtime could not start or the report could not be written")]
    Io(#[from] std::io::Error),
    #[error("report could not be serialized")]
    Report(#[from] serde_json::Error),
    #[error("blocking session did not finish")]
    Join(#[from] dekopon_core::TaskOutcome),
}

impl Arguments {
    fn parse_from(mut arguments: impl Iterator<Item = String>) -> Result<Self, ProbeError> {
        let (mut openrouter_model, mut codex_model, mut auth_file, mut out) =
            (None, None, None, None);
        while let Some(flag) = arguments.next() {
            let value = arguments.next().ok_or(ProbeError::Arguments)?;
            match flag.as_str() {
                "--openrouter-model" if openrouter_model.is_none() => {
                    openrouter_model = Some(value)
                }
                "--codex-model" if codex_model.is_none() => codex_model = Some(value),
                "--auth-file" if auth_file.is_none() => auth_file = Some(PathBuf::from(value)),
                "--out" if out.is_none() => out = Some(PathBuf::from(value)),
                _ => return Err(ProbeError::Arguments),
            }
        }
        Ok(Self {
            openrouter_model: openrouter_model.ok_or(ProbeError::Arguments)?,
            codex_model: codex_model.ok_or(ProbeError::Arguments)?,
            auth_file: auth_file.ok_or(ProbeError::Arguments)?,
            out: out.ok_or(ProbeError::Arguments)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Direction {
    OpenrouterToCodex,
    CodexToOpenrouter,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Step {
    A,
    B,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Ending {
    Passed,
    Unproven,
    Failed,
}

#[derive(Serialize)]
struct Usage {
    input_tokens: Option<u64>,
    cached_input_tokens: Option<u64>,
    cache_write_tokens: Option<u64>,
    output_tokens: Option<u64>,
    reasoning_output_tokens: Option<u64>,
    total_tokens: Option<u64>,
}

impl From<ModelUsage> for Usage {
    fn from(usage: ModelUsage) -> Self {
        Self {
            input_tokens: usage.input_tokens,
            cached_input_tokens: usage.cached_input_tokens,
            cache_write_tokens: usage.cache_write_tokens,
            output_tokens: usage.output_tokens,
            reasoning_output_tokens: usage.reasoning_output_tokens,
            total_tokens: usage.total_tokens,
        }
    }
}

#[derive(Clone, Serialize)]
struct Called {
    id: String,
    name: String,
}

#[derive(Clone, Serialize)]
struct Failure {
    #[serde(serialize_with = "kind_name")]
    kind: InferenceErrorKind,
    status: Option<u16>,
}

fn kind_name<S: serde::Serializer>(
    kind: &InferenceErrorKind,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(kind.as_str())
}

impl From<&InferenceError> for Failure {
    fn from(error: &InferenceError) -> Self {
        let status = match error {
            InferenceError::Provider(failure)
            | InferenceError::RateLimited(dekopon_model::error::RateLimitError(failure))
            | InferenceError::Authentication(AuthError::Provider(failure))
            | InferenceError::Transport(TransportFailure::Http {
                context: failure, ..
            }) => failure.status,
            InferenceError::Authentication(AuthError::Credential(source))
            | InferenceError::Transport(TransportFailure::Credential(source)) => {
                if let ChatGptError::TokenRefused { status, .. } = source {
                    Some(*status)
                } else {
                    None
                }
            }
            InferenceError::InvalidRequest(_)
            | InferenceError::Transport(
                TransportFailure::Body(_)
                | TransportFailure::Blocking(_)
                | TransportFailure::Encoding(_),
            )
            | InferenceError::Protocol(_)
            | InferenceError::Attachment(_)
            | InferenceError::DeadlineExceeded
            | InferenceError::Cancelled
            | InferenceError::OverBudget(_) => None,
        };
        Self {
            kind: error.kind(),
            status,
        }
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "lowercase")]
enum Reply {
    Turn {
        tool_calls: Vec<Called>,
        content: Option<String>,
        has_canary: bool,
    },
    Error(Failure),
}

#[derive(Serialize)]
struct Call {
    step: Step,
    model_key: Option<ModelKey>,
    opaque_reasoning: Option<usize>,
    reply: Reply,
    usage: Option<Usage>,
}

impl Call {
    fn new(step: Step, result: &Result<AssistantTurn, InferenceError>) -> Self {
        match result {
            Ok(turn) => Self {
                step,
                model_key: turn.model_key().cloned(),
                opaque_reasoning: turn.opaque_reasoning().ok().map(|items| items.len()),
                reply: Reply::Turn {
                    tool_calls: turn
                        .tool_calls
                        .iter()
                        .map(|call| Called {
                            id: call.id.as_str().to_owned(),
                            name: call.function.name.clone(),
                        })
                        .collect(),
                    has_canary: turn
                        .content
                        .as_deref()
                        .is_some_and(|content| content.contains(CANARY)),
                    content: turn.content.clone(),
                },
                usage: turn.usage.map(Usage::from),
            },
            Err(error) => Self {
                step,
                model_key: None,
                opaque_reasoning: None,
                reply: Reply::Error(Failure::from(error)),
                usage: None,
            },
        }
    }
}

struct Switch<A, B> {
    a: A,
    b: B,
    calls: Mutex<Vec<Call>>,
}

impl<A: ChatModel, B: ChatModel> ChatModel for Switch<A, B> {
    fn model_key(&self) -> ModelKey {
        self.a.model_key()
    }

    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let step = if self.calls.lock().is_empty() {
            Step::A
        } else {
            Step::B
        };
        let result = match step {
            Step::A => self.a.complete(messages, tools, options, on_event),
            Step::B => self.b.complete(messages, tools, options, on_event),
        };
        if let Err(error) = &result {
            eprintln!("{step:?}: {}", dekopon_core::error_chain(error));
        }
        self.calls.lock().push(Call::new(step, &result));
        result
    }
}

#[derive(Default)]
struct CanaryRuntime {
    runs: AtomicU32,
}

impl ScriptRuntime for CanaryRuntime {
    fn capability_calls_used(&self) -> u32 {
        0
    }

    fn run_script(&self, _script: &str, _participant: Option<&str>) -> ScriptOutcome {
        self.runs.fetch_add(1, Ordering::Relaxed);
        ScriptOutcome {
            output: CANARY.into(),
            exit_code: ExitCode::SUCCESS,
            truncated: false,
            capability_calls: 0,
            steps: 0,
        }
    }
}

#[derive(Serialize)]
struct Session {
    outcome: String,
    status: Option<u16>,
    model_turns: Option<u32>,
    script_calls: Option<u32>,
}

#[derive(Serialize)]
struct Side {
    model_key: Option<ModelKey>,
    calls: usize,
}

#[derive(Serialize)]
struct Report {
    direction: Direction,
    ending: Ending,
    a: Side,
    a_opaque_reasoning: Option<usize>,
    tool_call_id: Option<String>,
    script_count: u32,
    b: Side,
    b_outcome: Option<Reply>,
    session: Session,
    answer: Option<String>,
    answer_has_canary: bool,
    calls: Vec<Call>,
}

fn ending(
    calls: &[Call],
    script_count: u32,
    session: &Result<PromptOutcome, PromptError>,
) -> Ending {
    let Some(first) = calls.first() else {
        return Ending::Failed;
    };
    match &first.reply {
        Reply::Error(failure)
            if failure.kind == InferenceErrorKind::RateLimited || failure.status == Some(429) =>
        {
            return Ending::Unproven;
        }
        Reply::Error(_) => return Ending::Failed,
        Reply::Turn {
            tool_calls,
            content,
            ..
        } if tool_calls.is_empty() => {
            let answered = content
                .as_deref()
                .is_some_and(|content| !content.trim().is_empty());
            return if answered && session.is_ok() {
                Ending::Unproven
            } else {
                Ending::Failed
            };
        }
        Reply::Turn { tool_calls, .. } if !matches!(tool_calls.as_slice(), [call] if call.name == SCRIPT_TOOL_NAME) =>
        {
            return Ending::Failed;
        }
        Reply::Turn { .. } => {}
    }
    let b_answered = matches!(
        calls,
        [_, Call { step: Step::B, reply: Reply::Turn { tool_calls, has_canary: true, .. }, .. }]
            if tool_calls.is_empty()
    );
    let session_answered = matches!(
        session,
        Ok(outcome) if outcome.model_turns == 2
            && outcome.script_calls == 1
            && outcome.answer.contains(CANARY)
    );
    if b_answered && session_answered && script_count == 1 {
        Ending::Passed
    } else {
        Ending::Failed
    }
}

fn report(
    direction: Direction,
    calls: Vec<Call>,
    script_count: u32,
    session: Result<PromptOutcome, PromptError>,
) -> Report {
    let ending = ending(&calls, script_count, &session);
    let side = |step: Step| Side {
        model_key: calls
            .iter()
            .filter(|call| call.step == step)
            .find_map(|call| call.model_key.clone()),
        calls: calls.iter().filter(|call| call.step == step).count(),
    };
    let (a, b) = (side(Step::A), side(Step::B));
    let a_opaque_reasoning = calls.first().and_then(|call| call.opaque_reasoning);
    let tool_call_id = calls.first().and_then(|call| match &call.reply {
        Reply::Turn { tool_calls, .. } => tool_calls.first().map(|called| called.id.clone()),
        Reply::Error(_) => None,
    });
    let b_outcome = calls.get(1).map(|call| call.reply.clone());
    let (session, answer) = match session {
        Ok(outcome) => (
            Session {
                outcome: "answered".into(),
                status: None,
                model_turns: Some(outcome.model_turns),
                script_calls: Some(outcome.script_calls),
            },
            Some(outcome.answer),
        ),
        Err(error) => {
            eprintln!("{direction:?}: {}", dekopon_core::error_chain(&error));
            let status = if let PromptError::Model(error) = &error {
                Failure::from(error).status
            } else {
                None
            };
            (
                Session {
                    outcome: error.telemetry_kind().into(),
                    status,
                    model_turns: None,
                    script_calls: None,
                },
                None,
            )
        }
    };
    Report {
        direction,
        ending,
        a,
        a_opaque_reasoning,
        tool_call_id,
        script_count,
        b,
        b_outcome,
        answer_has_canary: answer.as_deref().is_some_and(|text| text.contains(CANARY)),
        answer,
        session,
        calls,
    }
}

fn probe<A, B>(direction: Direction, a: A, b: B) -> impl FnOnce() -> Report + Send + 'static
where
    A: ChatModel + 'static,
    B: ChatModel + 'static,
{
    move || {
        let switch = Switch {
            a,
            b,
            calls: Mutex::new(Vec::new()),
        };
        let runtime = CanaryRuntime::default();
        let session = run_prompt_session(
            &switch,
            &runtime,
            SessionInputs::new(
                PROMPT,
                PromptLimits {
                    max_steps: 4,
                    max_capability_calls: 4,
                },
            )
            .with_system(Some(SYSTEM)),
            &[],
        )
        .0;
        report(
            direction,
            switch.calls.into_inner(),
            runtime.runs.into_inner(),
            session,
        )
    }
}

fn main() -> Result<(), ProbeError> {
    dekopon_core::install_panic_hook();
    let arguments = Arguments::parse_from(std::env::args().skip(1))?;
    let timeout = Duration::from_secs(120);
    let token =
        std::env::var("OPENROUTER_API_KEY").map_err(|_credential_error| ProbeError::Credential)?;
    let openrouter = Arc::new(ModelClient::OpenRouter(
        OpenRouterClient::new(
            &arguments.openrouter_model,
            token,
            timeout,
            Settings::default(),
            &[],
        )?
        .with_name("failover-probe"),
    ));
    let codex = Arc::new(ModelClient::Codex(
        CodexClient::new(
            &arguments.codex_model,
            Some(&arguments.auth_file),
            timeout,
            &[],
        )?
        .with_name("failover-probe"),
    ));
    #[expect(
        clippy::disallowed_methods,
        reason = "owner: this probe run, which drops it on return; bound: the probe's one runtime"
    )]
    let runtime = tokio::runtime::Runtime::new()?;
    let (_cancel, receiver) = tokio::sync::watch::channel(false);
    let blocking = |client: &Arc<ModelClient>| {
        BlockingModel::new(
            Arc::clone(client),
            runtime.handle().clone(),
            receiver.clone(),
            timeout,
        )
    };
    let jobs = [
        probe(
            Direction::OpenrouterToCodex,
            blocking(&openrouter),
            blocking(&codex),
        ),
        probe(
            Direction::CodexToOpenrouter,
            blocking(&codex),
            blocking(&openrouter),
        ),
    ];
    let mut reports = Vec::with_capacity(jobs.len());
    let mut joined = Ok(());
    for job in jobs {
        let result = {
            let _entered = runtime.enter();
            runtime.block_on(offload(job))
        };
        match result {
            Ok(report) => reports.push(report),
            Err(error) => {
                joined = Err(dekopon_core::TaskOutcome::from(error));
                break;
            }
        }
    }
    runtime.block_on(async {
        openrouter.drain_credentials().await;
        codex.drain_credentials().await;
    });
    joined?;
    for report in &reports {
        println!("{:?}: {:?}", report.direction, report.ending);
    }
    std::fs::write(&arguments.out, serde_json::to_vec_pretty(&reports)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_model::{
        error::{ProviderFailure, RateLimitError},
        model::{ModelFunctionCall, ModelToolCall},
    };
    use std::collections::VecDeque;

    struct Scripted(Mutex<VecDeque<Result<AssistantTurn, InferenceError>>>);

    impl Scripted {
        fn new(replies: impl IntoIterator<Item = Result<AssistantTurn, InferenceError>>) -> Self {
            Self(Mutex::new(replies.into_iter().collect()))
        }
    }

    impl ChatModel for Scripted {
        fn complete(
            &self,
            _messages: &[ModelMessage],
            _tools: &[ModelTool],
            _options: &CompletionOptions,
            _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            self.0.lock().pop_front().unwrap()
        }
    }

    fn bash() -> Result<AssistantTurn, InferenceError> {
        Ok(AssistantTurn::new(
            None,
            vec![ModelToolCall {
                id: "call_1".into(),
                kind: "function".into(),
                function: ModelFunctionCall {
                    name: SCRIPT_TOOL_NAME.into(),
                    arguments: r#"{"command":"echo probe"}"#.into(),
                },
            }],
            None,
        ))
    }

    fn answer(text: &str) -> Result<AssistantTurn, InferenceError> {
        Ok(AssistantTurn::new(Some(text.into()), Vec::new(), None))
    }

    fn run(
        a: impl IntoIterator<Item = Result<AssistantTurn, InferenceError>>,
        b: impl IntoIterator<Item = Result<AssistantTurn, InferenceError>>,
    ) -> Report {
        probe(
            Direction::OpenrouterToCodex,
            Scripted::new(a),
            Scripted::new(b),
        )()
    }

    #[test]
    fn b_quoting_a_canary_on_call_two_passes() {
        let report = run([bash()], [answer(&format!("It printed {CANARY}."))]);
        assert_eq!(report.ending, Ending::Passed);
        assert_eq!(
            (report.a.calls, report.b.calls, report.script_count),
            (1, 1, 1)
        );
        assert_eq!(report.tool_call_id.as_deref(), Some("call_1"));
    }

    #[test]
    fn a_that_never_hands_over_is_unproven() {
        let limited = InferenceError::RateLimited(RateLimitError(ProviderFailure::new(429, "")));
        assert_eq!(run([Err(limited)], []).ending, Ending::Unproven);
        assert_eq!(run([answer("no tool")], []).ending, Ending::Unproven);
    }

    #[test]
    fn a_that_returns_an_empty_answer_fails() {
        let report = run([answer(" ")], []);
        assert_eq!(report.ending, Ending::Failed);
        assert_eq!(report.session.outcome, "empty-answer");
    }

    #[test]
    fn a_refused_token_refresh_keeps_its_status() {
        let refused =
            InferenceError::Authentication(AuthError::Credential(ChatGptError::TokenRefused {
                status: 401,
                code: None,
                detail: String::new(),
            }));
        let report = run([Err(refused)], []);
        assert_eq!(report.ending, Ending::Failed);
        assert_eq!(report.session.status, Some(401));
        assert!(matches!(
            report.calls[0].reply,
            Reply::Error(Failure {
                kind: InferenceErrorKind::Authentication,
                status: Some(401)
            })
        ));
    }

    #[test]
    fn b_that_errors_omits_the_canary_or_calls_again_fails() {
        let refused = InferenceError::Provider(ProviderFailure::new(400, "bad turn"));
        let report = run([bash()], [Err(refused)]);
        assert_eq!(report.ending, Ending::Failed);
        assert!(matches!(
            report.b_outcome,
            Some(Reply::Error(Failure {
                kind: InferenceErrorKind::Provider,
                status: Some(400)
            }))
        ));
        assert_eq!(run([bash()], [answer("done")]).ending, Ending::Failed);
        let again = run([bash()], [bash(), answer(CANARY)]);
        assert_eq!((again.ending, again.script_count), (Ending::Failed, 2));
    }
}
