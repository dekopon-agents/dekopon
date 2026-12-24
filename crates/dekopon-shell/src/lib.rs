//! ```standalone_crate
//! use std::{io::Write, process::ExitCode};
//!
//! use dekopon_shell::{
//!     CapabilityCallResult, CapabilityInvoker, Interpreter, Streams,
//! };
//! use dekopon_process::{Limits, ShellThreads};
//! use serde_json::json;
//!
//! /// One provider word, `probe`, whose `upper --text <s>` proposes `cli-probe.upper`.
//! struct Fixture;
//!
//! impl CapabilityInvoker for Fixture {
//!     fn granted(&self) -> Vec<String> {
//!         vec!["cli-probe.upper".to_owned()]
//!     }
//!
//!     fn command_words(&self) -> Vec<String> {
//!         vec!["probe".to_owned()]
//!     }
//!
//!     fn run(&self, call: dekopon_shell::RunCall, streams: Streams, tree: &dekopon_process::TreeContext) -> dekopon_shell::RunResult {
//!         let argv = call.argv.iter().map(ToString::to_string).collect::<Vec<_>>();
//!         match argv.as_slice() {
//!             [command, flag, text] if call.word == "probe" && command == "upper" && flag == "--text" => {
//!                 let capability = "cli-probe.upper".to_owned();
//!                 let input = json!({ "text": text });
//!                 let result = self.invoke(dekopon_shell::CommandProposal::new(capability.clone(), input.clone(), None), streams, tree);
//!                 dekopon_shell::RunResult::Invoked { capability, input, secret_use: None, result }
//!             }
//!             _ => dekopon_shell::render_command(streams, "", "usage: probe upper --text <text>".to_owned(), 2),
//!         }
//!     }
//!
//!     fn invoke(
//!         &self,
//!         proposal: dekopon_shell::CommandProposal,
//!         streams: Streams,
//!         _tree: &dekopon_process::TreeContext,
//!     ) -> CapabilityCallResult {
//!         let dekopon_shell::CommandProposal { capability, input, secret_use, .. } = proposal;
//!         if secret_use.is_some() {
//!             return dekopon_shell::secret_use_unsupported();
//!         }
//!         assert_eq!(capability, "cli-probe.upper");
//!         let text = input["text"].as_str().unwrap_or_default().to_uppercase();
//!         let mut stdout = std::os::unix::net::UnixStream::from(streams.stdout);
//!         match writeln!(stdout, "{text}") {
//!             Ok(()) => CapabilityCallResult::Succeeded,
//!             Err(_) => CapabilityCallResult::Exited {
//!                 status: std::num::NonZeroU8::new(141).unwrap(),
//!                 stderr: String::new(),
//!             },
//!         }
//!     }
//! }
//!
//! dekopon_shell::script_allocator!();
//!
//! // A script runs in a process of its own, which is this program started again.
//! fn main() -> ExitCode {
//!     let served = dekopon_shell::run_jq_worker_if_requested()
//!         .or_else(|| dekopon_shell::run_script_process_if_requested(limit_allocator));
//!     if let Some(code) = served {
//!         return code;
//!     }
//!     dekopon_shell::set_worker_executable(std::env::current_exe().unwrap()).unwrap();
//!     let runtime = tokio::runtime::Runtime::new().unwrap();
//!     let threads = ShellThreads::new(16, runtime.handle().clone());
//!     let outcome = Interpreter::new(Limits::default(), threads)
//!         .run("probe upper --text hi | cat", &Fixture);
//!     assert_eq!(outcome.exit_code.get(), 0);
//!     assert_eq!(outcome.output, "HI");
//!     ExitCode::SUCCESS
//! }
//! ```

#![cfg_attr(test, allow(clippy::unwrap_used))]
#![forbid(unsafe_code)]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn, join and drain freely; production sites carry their own expectation"
    )
)]
use crate::interp::telemetry::StageObservation;
use dekopon_process::{CallBudget, ExitCode, Limits, ShellThreads, TreeContext, pipe};
use std::{collections::BTreeMap, os::unix::net::UnixStream, sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[doc(hidden)]
pub mod allocator;
mod ast;
mod builtins;
pub use builtins::{BuiltinPage, builtin_pages};
mod interp;
mod job;
pub use job::{
    FINISHED_JOBS, JobCompletion, JobControl, JobOutput, JobRead, JobRefusal, JobResult, JobRoom,
    JobSeed, JobWait,
};
mod jq_worker;
mod lexer;
pub use jq_worker::{run_jq_worker_if_requested, set_worker_executable};
pub mod limits;
mod script_process;
mod window;
pub use limits::{JobProgress, Kept, WholeOutput};
pub use script_process::{StartedSeed, worker::run_script_process_if_requested};
pub use window::{NoRoom, TemplateError, context_slice, template_width};
mod parser;
mod proposal;
pub use proposal::CommandProposal;
mod question;
pub use question::{Asked, Question, Questions};
pub mod value;
pub mod wake;

use dekopon_core::{ProviderFailureDetail, SecretUseProposal};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapabilityDescription {
    pub capability: String,
    pub description: String,
}

#[derive(Debug)]
pub struct Streams {
    pub stdin: Option<std::os::fd::OwnedFd>,
    pub stdout: std::os::fd::OwnedFd,
}

impl Streams {
    pub fn socket_pair() -> std::io::Result<(UnixStream, UnixStream)> {
        #[cfg(target_os = "macos")]
        let _guard = dekopon_core::SPAWN_LOCK.lock();
        UnixStream::pair()
    }

    fn open_failed(error: &std::io::Error) {
        dekopon_core::warn_event!(
            event: "shell_stream_open_failed",
            class: error.kind(),
            error: error,
            errno = error.raw_os_error()
        );
    }

    #[must_use]
    pub fn reply(self, value: &Value) -> CapabilityCallResult {
        use std::io::Write;
        if value.is_null() {
            return CapabilityCallResult::Succeeded;
        }
        let mut stdout = std::os::unix::net::UnixStream::from(self.stdout);
        match writeln!(stdout, "{}", value::display(value)) {
            Ok(()) => CapabilityCallResult::Succeeded,
            Err(_closed) => CapabilityCallResult::Exited {
                status: std::num::NonZeroU8::new(141).unwrap_or(std::num::NonZeroU8::MIN),
                stderr: String::new(),
            },
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum CapabilityCallResult {
    Succeeded,
    SucceededWithStderr(String),
    Exited {
        status: std::num::NonZeroU8,
        stderr: String,
    },
    Denied {
        reason: String,
    },
    Unanswered {
        reason: String,
    },
    Failed {
        error: String,
        detail: Option<ProviderFailureDetail>,
    },
    NotFound,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HostActionAnswer {
    Allowed,
    Denied,
    Unanswered { cause: String },
}

#[derive(Debug)]
pub enum CommandRun {
    Rendered {
        stdout: String,
        stderr: String,
        status: u8,
    },
    Failed {
        message: String,
    },
    Errored {
        message: String,
    },
    Denied {
        reason: String,
    },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub enum Arg {
    Text(String),
    Asset(dekopon_core::AssetNumber),
}

impl std::fmt::Display for Arg {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Text(text) => formatter.write_str(text),
            Self::Asset(number) => number.fmt(formatter),
        }
    }
}

#[derive(Deserialize, Serialize)]
pub struct RunCall {
    pub word: String,
    pub argv: Vec<Arg>,
}

pub enum RunResult {
    Invoked {
        capability: String,
        input: Value,
        secret_use: Option<SecretUseProposal>,
        result: CapabilityCallResult,
    },
    Returned(CapabilityCallResult),
    Uncertain(CapabilityCallResult),
}

pub fn render_command(streams: Streams, stdout: &str, stderr: String, status: u8) -> RunResult {
    use std::io::Write as _;
    let mut output = std::os::unix::net::UnixStream::from(streams.stdout);
    if let Err(error) = output.write_all(stdout.as_bytes()) {
        dekopon_core::warn_event!(
            event: "shell_command_stdout_failed",
            class: error.kind(),
            error: &error,
            errno = error.raw_os_error()
        );
        return RunResult::Returned(CapabilityCallResult::Failed {
            error: "command stdout could not be written".to_owned(),
            detail: None,
        });
    }
    RunResult::Returned(match std::num::NonZeroU8::new(status) {
        Some(status) => CapabilityCallResult::Exited { status, stderr },
        None if stderr.is_empty() => CapabilityCallResult::Succeeded,
        None => CapabilityCallResult::SucceededWithStderr(stderr),
    })
}

pub fn render_run(call: RunCall, parsed: Option<CommandRun>, streams: Streams) -> RunResult {
    match parsed {
        Some(CommandRun::Rendered {
            stdout,
            stderr,
            status,
        }) => render_command(streams, &stdout, stderr, status),
        Some(CommandRun::Failed { message }) => render_command(streams, "", message, 2),
        Some(CommandRun::Errored { message }) => {
            RunResult::Returned(CapabilityCallResult::Failed {
                error: message,
                detail: None,
            })
        }
        Some(CommandRun::Denied { reason }) => {
            RunResult::Returned(CapabilityCallResult::Denied { reason })
        }
        None => render_command(
            streams,
            "",
            format!("{}\n", command_not_found(&call.word)),
            127,
        ),
    }
}

#[must_use]
pub fn command_not_found(word: &str) -> String {
    let hint = match word {
        "nl" => "; `cat -n FILE` numbers lines",
        _ => "",
    };
    format!("dekopon-shell: {word}: command not found{hint}")
}

/// Invoke an explicitly registered authorization capability before a host-owned action.
pub fn authorize_host_action(
    invoker: &dyn CapabilityInvoker,
    capability: &str,
    input: Value,
    tree: &TreeContext,
) -> HostActionAnswer {
    match interp::check_host_action(invoker, capability, input, tree) {
        Ok(()) => HostActionAnswer::Allowed,
        Err(interp::HostActionFailure::Denied(failure)) => {
            tracing::debug!(capability, ?failure, "host action refused");
            HostActionAnswer::Denied
        }
        Err(interp::HostActionFailure::Unanswered(failure)) => HostActionAnswer::Unanswered {
            cause: failure.cause(),
        },
    }
}

pub trait CapabilityInvoker: Send + Sync {
    fn participant_handle(&self) -> Option<&str> {
        None
    }

    fn cancel_signals(&self) -> Vec<dekopon_process::CancelSignal> {
        Vec::new()
    }

    fn granted(&self) -> Vec<String>;

    fn is_granted(&self, capability: &str) -> bool {
        self.granted().iter().any(|granted| granted == capability)
    }

    fn command_words(&self) -> Vec<String> {
        Vec::new()
    }

    fn command_word_help(&self) -> BTreeMap<String, String> {
        BTreeMap::new()
    }

    fn has_command_word(&self, word: &str) -> bool {
        self.command_words()
            .iter()
            .any(|candidate| candidate == word)
    }

    fn run(&self, call: RunCall, streams: Streams, _tree: &TreeContext) -> RunResult {
        render_run(call, None, streams)
    }

    fn describe(&self, capability: &str) -> Option<CapabilityDescription> {
        let _ = capability;
        None
    }

    fn has_local_progress(&self) -> bool {
        true
    }

    fn note(&self, text: &str, eta: Option<Duration>) {
        let _ = (text, eta);
    }

    fn script_started(&self, _tree: &mut TreeContext) {}

    fn script_finished(&self) {}

    fn spool_output(&self, _whole: &WholeOutput, _name: String) -> Kept {
        Kept::Nowhere
    }

    fn wakes(&self) -> Option<&dyn wake::WakeRegistrar> {
        None
    }

    fn questions(&self) -> Option<&Questions> {
        None
    }

    fn job_control(&self) -> Option<&dyn JobControl> {
        None
    }

    fn invoke(
        &self,
        proposal: CommandProposal,
        streams: Streams,
        tree: &TreeContext,
    ) -> CapabilityCallResult;
}

#[must_use]
pub fn secret_use_unsupported() -> CapabilityCallResult {
    CapabilityCallResult::Denied {
        reason: "secret references require a broker-backed capability".to_owned(),
    }
}

impl<T: CapabilityInvoker + ?Sized> CapabilityInvoker for Arc<T> {
    fn participant_handle(&self) -> Option<&str> {
        self.as_ref().participant_handle()
    }

    fn cancel_signals(&self) -> Vec<dekopon_process::CancelSignal> {
        self.as_ref().cancel_signals()
    }

    fn granted(&self) -> Vec<String> {
        self.as_ref().granted()
    }

    fn is_granted(&self, capability: &str) -> bool {
        self.as_ref().is_granted(capability)
    }

    fn command_words(&self) -> Vec<String> {
        self.as_ref().command_words()
    }

    fn command_word_help(&self) -> BTreeMap<String, String> {
        self.as_ref().command_word_help()
    }

    fn has_command_word(&self, word: &str) -> bool {
        self.as_ref().has_command_word(word)
    }

    fn run(&self, call: RunCall, streams: Streams, tree: &TreeContext) -> RunResult {
        self.as_ref().run(call, streams, tree)
    }

    fn describe(&self, capability: &str) -> Option<CapabilityDescription> {
        self.as_ref().describe(capability)
    }

    fn has_local_progress(&self) -> bool {
        self.as_ref().has_local_progress()
    }

    fn note(&self, text: &str, eta: Option<Duration>) {
        self.as_ref().note(text, eta);
    }

    fn script_started(&self, tree: &mut TreeContext) {
        self.as_ref().script_started(tree);
    }

    fn script_finished(&self) {
        self.as_ref().script_finished();
    }

    fn spool_output(&self, whole: &WholeOutput, name: String) -> Kept {
        self.as_ref().spool_output(whole, name)
    }

    fn wakes(&self) -> Option<&dyn wake::WakeRegistrar> {
        self.as_ref().wakes()
    }

    fn questions(&self) -> Option<&Questions> {
        self.as_ref().questions()
    }

    fn job_control(&self) -> Option<&dyn JobControl> {
        self.as_ref().job_control()
    }

    fn invoke(
        &self,
        proposal: CommandProposal,
        streams: Streams,
        tree: &TreeContext,
    ) -> CapabilityCallResult {
        self.as_ref().invoke(proposal, streams, tree)
    }
}

impl From<&CapabilityCallResult> for ExitCode {
    fn from(result: &CapabilityCallResult) -> Self {
        match result {
            CapabilityCallResult::Succeeded | CapabilityCallResult::SucceededWithStderr(_) => {
                Self::SUCCESS
            }
            CapabilityCallResult::Exited { status, .. } => Self::from(status.get()),
            CapabilityCallResult::Failed { .. } => Self::FAILURE,
            CapabilityCallResult::Denied { .. } | CapabilityCallResult::Unanswered { .. } => {
                Self::DENIED
            }
            CapabilityCallResult::NotFound => Self::NOT_FOUND,
        }
    }
}

#[derive(Debug)]
pub struct SeedOutcome {
    pub assets: Vec<u64>,
    pub exit_code: ExitCode,
    pub output: limits::OutputBuffer,
}

#[derive(Debug)]
pub struct ScriptOutcome {
    pub output: String,
    pub exit_code: ExitCode,
    pub truncated: bool,
    pub capability_calls: u32,
    pub steps: u64,
    pub whole: Option<WholeOutput>,
}

impl ScriptOutcome {
    #[must_use]
    pub fn refused(limit: dekopon_process::LimitExceeded) -> Self {
        let fatal = builtins::FatalError::Limit(limit);
        Self {
            output: interp::fatal_message(&fatal),
            exit_code: interp::telemetry::fatal_exit_code(&fatal),
            truncated: false,
            capability_calls: 0,
            steps: 0,
            whole: None,
        }
    }
}

#[derive(Debug)]
pub struct ChildOutcome {
    pub exit_code: ExitCode,
    pub output: Vec<u8>,
    pub dropped_bytes: u64,
}

#[derive(Debug)]
pub struct ChildStdin(pipe::PipeReader<StageObservation>);

impl ChildStdin {
    pub fn adopt(socket: UnixStream) -> std::io::Result<Self> {
        pipe::PipeReader::from_socket(socket, None, crate::interp::telemetry::stage_read).map(Self)
    }
}

#[derive(Clone, Debug)]
pub struct Interpreter {
    tool_output: Option<Arc<dekopon_core::tool_output::Strategy>>,
    limits: Limits,
    threads: ShellThreads,
}

pub enum ProbeRun<'a> {
    Initial(&'a TreeContext),
    Tick(&'a str),
}

impl Interpreter {
    #[must_use]
    pub fn new(limits: Limits, threads: ShellThreads) -> Self {
        Self {
            limits,
            threads,
            tool_output: None,
        }
    }

    #[must_use]
    pub fn with_tool_output(mut self, strategy: Arc<dekopon_core::tool_output::Strategy>) -> Self {
        self.tool_output = Some(strategy);
        self
    }

    #[must_use]
    pub fn limits(&self) -> Limits {
        self.limits
    }

    pub fn authorize_host_action(
        &self,
        invoker: &dyn CapabilityInvoker,
        capability: &str,
        input: Value,
    ) -> HostActionAnswer {
        let tree = TreeContext::new(self.limits, CallBudget::new(1), self.threads.clone())
            .with_cancel(invoker.cancel_signals());
        authorize_host_action(invoker, capability, input, &tree)
    }

    pub fn run(&self, script: &str, invoker: &dyn CapabilityInvoker) -> ScriptOutcome {
        self.run_with_tree(
            script,
            invoker,
            &TreeContext::new(
                self.limits,
                CallBudget::new(self.limits.max_capability_calls),
                self.threads.clone(),
            )
            .with_cancel(invoker.cancel_signals()),
        )
    }

    pub fn run_with_tree(
        &self,
        script: &str,
        invoker: &dyn CapabilityInvoker,
        tree: &TreeContext,
    ) -> ScriptOutcome {
        let mut tree = tree.clone();
        tree.tool_output = self.tool_output.clone();
        script_process::Script {
            text: script,
            invoker,
            budget: limits::Budget::start_tree(self.limits, tree),
        }
        .run(None)
    }

    pub fn run_child(
        &self,
        script: &str,
        stdin: Option<ChildStdin>,
        invoker: &dyn CapabilityInvoker,
        tree: &TreeContext,
    ) -> ChildOutcome {
        let child = script_process::Script {
            text: script,
            invoker,
            budget: limits::Budget::start_tree(self.limits, tree.clone())
                .read_by(limits::Audience::Child),
        };
        let stdin = stdin.and_then(|ChildStdin(reader)| reader.into_socket());
        let (output, exit_code) = match &tree.process {
            Some(process) => child.joining(process, stdin),
            None => child.in_a_process(None, stdin),
        };
        output.into_child(exit_code)
    }

    pub fn start_seed(&self, seed: JobSeed, tree: &TreeContext) -> Result<StartedSeed, JobRefusal> {
        StartedSeed::new(seed, self.limits, tree)
    }

    pub fn run_probe(
        &self,
        script: &str,
        run: ProbeRun<'_>,
        invoker: &dyn CapabilityInvoker,
    ) -> ScriptOutcome {
        let limits = Limits {
            max_output_lines: self.limits.max_output_bytes,
            ..self.limits
        };
        let (prev, mut tree) = match run {
            ProbeRun::Initial(parent) => (None, parent.clone().with_timeout(limits.timeout)),
            ProbeRun::Tick(prev) => (
                Some(prev),
                TreeContext::new(
                    limits,
                    CallBudget::new(limits.max_capability_calls),
                    self.threads.clone(),
                ),
            ),
        };
        for signal in invoker.cancel_signals() {
            tree = tree.with_parent_cancel(signal);
        }
        tree.tool_output = self.tool_output.clone();
        script_process::Script {
            text: script,
            invoker,
            budget: limits::Budget::start_tree(limits, tree).read_by(limits::Audience::Internal),
        }
        .run(prev)
    }
}

// These tests read the evaluator directly; what crosses to a script's process is tested in `tests/`.
#[cfg(test)]
pub(crate) mod in_place {
    use super::{
        CapabilityInvoker, ChildOutcome, ChildStdin, JobSeed, ScriptOutcome, SeedOutcome, interp,
        limits::{Audience, Budget},
    };
    use dekopon_process::{CallBudget, Limits, ShellThreads, TreeContext};

    pub(crate) struct Interpreter(super::Interpreter);

    impl Interpreter {
        pub(crate) fn new(limits: Limits, threads: ShellThreads) -> Self {
            Self(super::Interpreter::new(limits, threads))
        }

        pub(crate) fn with_tool_output(
            self,
            strategy: std::sync::Arc<dekopon_core::tool_output::Strategy>,
        ) -> Self {
            Self(self.0.with_tool_output(strategy))
        }

        pub(crate) fn run(&self, script: &str, invoker: &dyn CapabilityInvoker) -> ScriptOutcome {
            let calls = CallBudget::new(self.0.limits.max_capability_calls);
            let tree = TreeContext::new(self.0.limits, calls, self.0.threads.clone())
                .with_cancel(invoker.cancel_signals());
            self.run_with_tree(script, invoker, &tree)
        }

        pub(crate) fn run_with_tree(
            &self,
            script: &str,
            invoker: &dyn CapabilityInvoker,
            tree: &TreeContext,
        ) -> ScriptOutcome {
            let mut tree = tree.clone();
            tree.tool_output = self.0.tool_output.clone();
            let budget = Budget::start_tree(self.0.limits, tree);
            interp::run_with_tree(script, None, invoker, budget)
        }

        pub(crate) fn run_child(
            &self,
            script: &str,
            stdin: Option<ChildStdin>,
            invoker: &dyn CapabilityInvoker,
            tree: &TreeContext,
        ) -> ChildOutcome {
            let budget = Budget::start_tree(self.0.limits, tree.clone()).read_by(Audience::Child);
            interp::run_child(
                script,
                stdin.map(|ChildStdin(reader)| reader),
                invoker,
                budget,
            )
        }

        pub(crate) fn run_seed(
            &self,
            seed: JobSeed,
            invoker: &dyn CapabilityInvoker,
            tree: &TreeContext,
        ) -> SeedOutcome {
            let budget = Budget::start_tree(self.0.limits, tree.clone());
            let progress = seed.progress();
            let ran = interp::JobCopy::take(&seed.script, seed.part, &seed.variables)
                .unwrap()
                .run(progress, invoker, &budget);
            if let (Some(stored), Some(held)) = (ran.files, seed.files.upgrade()) {
                held.get_or_init(|| stored);
            }
            SeedOutcome {
                assets: ran.assets,
                exit_code: ran.exit_code,
                output: ran.output,
            }
        }
    }
}

#[cfg(test)]
#[global_allocator]
static ALLOCATOR: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

#[cfg(test)]
#[test]
fn serves_as_the_worker() {
    if let Some(code) = run_jq_worker_if_requested() {
        std::process::exit(i32::from(code != std::process::ExitCode::SUCCESS));
    }
}

#[cfg(test)]
pub(crate) fn supply_jq_worker() {
    let _already_set = set_worker_executable(dekopon_test_support::worker_program());
}

#[cfg(test)]
pub(crate) fn test_threads() -> ShellThreads {
    test_threads_up_to(16)
}

#[cfg(test)]
pub(crate) fn test_threads_up_to(maximum: u32) -> ShellThreads {
    static RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> = std::sync::LazyLock::new(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    });
    ShellThreads::new(maximum, RUNTIME.handle().clone())
}

#[cfg(test)]
mod tests {
    use parking_lot::Mutex;
    use std::{
        collections::BTreeMap,
        sync::{
            Arc,
            atomic::{AtomicU32, Ordering},
        },
        time::{Duration, Instant},
    };

    use dekopon_core::{SecretDrn, SecretUseProposal};
    use serde_json::{Value, json};

    use super::{
        CapabilityCallResult, CapabilityDescription, CapabilityInvoker, CommandRun, ExitCode,
        in_place::Interpreter,
    };
    use dekopon_process::{CallBudget, Limits, TreeContext};

    #[derive(Default)]
    enum Completion {
        #[default]
        Parsed,
        Uncertain,
        NotExecuted,
    }

    #[derive(Default)]
    struct RecordingInvoker {
        secret_uses: Mutex<Vec<Option<SecretUseProposal>>>,
        scripts_finished: AtomicU32,
        tree: Option<TreeContext>,
        retained: Mutex<Vec<u64>>,
        completion: Completion,
        admitted: Mutex<Vec<u32>>,
    }

    impl RecordingInvoker {
        fn parse_command(
            &self,
            word: &str,
            argv: &[String],
            stdin_piped: bool,
        ) -> Option<Result<crate::CommandProposal, CommandRun>> {
            if matches!(word, "retained" | "render") {
                let stdout = if word == "retained" {
                    self.retained.lock().push(self.tree.as_ref()?.value_bytes());
                    String::new()
                } else {
                    "abcdefgh".to_owned()
                };
                return Some(Err(CommandRun::Rendered {
                    stdout,
                    stderr: String::new(),
                    status: 0,
                }));
            }
            Some(Ok(crate::CommandProposal {
                capability: word.to_owned(),
                input: json!({ "argv": argv, "stdin": stdin_piped.then_some("") }),
                secret_use: None,
            }))
        }
    }

    impl CapabilityInvoker for RecordingInvoker {
        fn granted(&self) -> Vec<String> {
            vec!["cli-probe.upper".to_owned()]
        }

        fn is_granted(&self, capability: &str) -> bool {
            capability == "gh.pr-view" || capability == "gh-extra"
        }

        fn command_words(&self) -> Vec<String> {
            vec!["gh".to_owned()]
        }

        fn command_word_help(&self) -> BTreeMap<String, String> {
            BTreeMap::from([("gh".to_owned(), "gh: recorded help".to_owned())])
        }

        fn has_command_word(&self, word: &str) -> bool {
            matches!(word, "gh-extra" | "retained" | "render")
        }

        fn run(
            &self,
            call: crate::RunCall,
            streams: crate::Streams,
            tree: &dekopon_process::TreeContext,
        ) -> crate::RunResult {
            self.admitted.lock().push(tree.calls().used());
            match self.completion {
                Completion::Parsed => {}
                Completion::Uncertain => {
                    return crate::RunResult::Uncertain(CapabilityCallResult::Failed {
                        error: "execution outcome is unknown".to_owned(),
                        detail: None,
                    });
                }
                Completion::NotExecuted => {
                    return crate::RunResult::Returned(CapabilityCallResult::Denied {
                        reason: "not granted".to_owned(),
                    });
                }
            }
            let argv = call
                .argv
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            match self.parse_command(&call.word, &argv, streams.stdin.is_some()) {
                Some(Ok(proposal)) => {
                    let capability = proposal.capability.clone();
                    let input = proposal.input.clone();
                    let secret_use = proposal.secret_use.clone();
                    if !self.is_granted(&capability) {
                        return crate::render_command(
                            streams,
                            "",
                            format!(
                                "dekopon-shell: {}: requires capability {}, which is not granted in this session\n",
                                call.word, capability
                            ),
                            127,
                        );
                    }
                    let result = self.invoke(proposal, streams, tree);
                    crate::RunResult::Invoked {
                        capability,
                        input,
                        secret_use,
                        result,
                    }
                }
                Some(Err(rendered)) => crate::render_run(call, Some(rendered), streams),
                None => crate::render_run(call, None, streams),
            }
        }

        fn describe(&self, capability: &str) -> Option<CapabilityDescription> {
            Some(CapabilityDescription {
                capability: capability.to_owned(),
                description: "recorded".to_owned(),
            })
        }

        fn invoke(
            &self,
            proposal: super::CommandProposal,
            streams: super::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            let input = proposal.input;
            let secret_use = proposal.secret_use;
            self.secret_uses.lock().push(secret_use);
            streams.reply(&input)
        }

        fn script_finished(&self) {
            self.scripts_finished.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct Cancellation(dekopon_process::CancelSignal);

    impl CapabilityInvoker for Cancellation {
        fn cancel_signals(&self) -> Vec<dekopon_process::CancelSignal> {
            vec![self.0.clone()]
        }
        fn granted(&self) -> Vec<String> {
            Vec::new()
        }
        fn invoke(
            &self,
            _: super::CommandProposal,
            _streams: super::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            CapabilityCallResult::NotFound
        }
    }

    #[test]
    fn a_budget_of_n_never_executes_call_n_plus_one() {
        for maximum in [0, 1, 3] {
            let invoker = RecordingInvoker::default();
            let limits = Limits {
                max_capability_calls: maximum,
                ..Limits::default()
            };
            let script = (0..=maximum)
                .map(|_| "gh.pr-view")
                .collect::<Vec<_>>()
                .join("; ");
            let outcome = Interpreter::new(limits, crate::test_threads()).run(&script, &invoker);
            assert_eq!(
                invoker.secret_uses.lock().len(),
                usize::try_from(maximum).unwrap()
            );
            assert_eq!(outcome.capability_calls, maximum);
            assert_eq!(*invoker.admitted.lock(), (1..=maximum).collect::<Vec<_>>());
        }
    }

    #[test]
    fn an_uncertain_outcome_stays_charged() {
        let invoker = RecordingInvoker {
            completion: Completion::Uncertain,
            ..RecordingInvoker::default()
        };
        let limits = Limits {
            max_capability_calls: 1,
            ..Limits::default()
        };
        let outcome = Interpreter::new(limits, crate::test_threads()).run("late", &invoker);
        assert_eq!(*invoker.admitted.lock(), vec![1]);
        assert_eq!(outcome.capability_calls, 1);
    }

    #[test]
    fn a_definite_not_executed_outcome_is_refunded() {
        let invoker = RecordingInvoker {
            completion: Completion::NotExecuted,
            ..RecordingInvoker::default()
        };
        let limits = Limits {
            max_capability_calls: 1,
            ..Limits::default()
        };
        let outcome = Interpreter::new(limits, crate::test_threads()).run("late", &invoker);
        assert_eq!(*invoker.admitted.lock(), vec![1]);
        assert_eq!(outcome.capability_calls, 0);
    }

    #[test]
    fn a_capability_invoked_from_an_unresolved_word_still_spends_a_call() {
        let invoker = RecordingInvoker::default();
        let limits = Limits {
            max_capability_calls: 1,
            ..Limits::default()
        };
        let outcome = Interpreter::new(limits, crate::test_threads()).run("gh.pr-view", &invoker);
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
        assert_eq!(outcome.capability_calls, 1);
        assert_eq!(invoker.secret_uses.lock().len(), 1);
    }

    #[test]
    fn a_cancelled_loop_stops_before_exhausting_steps() {
        let (handle, cancelled) = dekopon_process::CancelSignal::pair();
        handle.cancel();
        let limits = Limits {
            max_steps: 100_000,
            ..Limits::default()
        };
        let outcome = Interpreter::new(limits, crate::test_threads())
            .run("while true; do :; done", &Cancellation(cancelled));
        assert_eq!(outcome.exit_code, ExitCode::CANCELLED);
        assert_eq!(
            super::interp::telemetry::fatal_outcome(&super::builtins::FatalError::Limit(
                dekopon_process::LimitExceeded::Cancelled
            )),
            "cancelled"
        );
        assert!(outcome.steps < 100);
    }

    #[test]
    fn run_probe_refuses_an_already_cancelled_invoker() {
        let (handle, signal) = dekopon_process::CancelSignal::pair();
        handle.cancel();
        let outcome = crate::Interpreter::new(Limits::default(), crate::test_threads()).run_probe(
            "echo ok",
            crate::ProbeRun::Tick(""),
            &Cancellation(signal),
        );
        assert_eq!(outcome.exit_code, ExitCode::CANCELLED);
    }

    #[test]
    fn a_stopped_sleep_ends_within_300_ms() {
        let (flip, cancelled) = dekopon_process::CancelSignal::pair();
        let worker = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            let stopped = Instant::now();
            flip.cancel();
            stopped
        });
        let outcome = Interpreter::new(
            Limits {
                timeout: Duration::from_secs(310),
                ..Limits::default()
            },
            crate::test_threads(),
        )
        .run("sleep 300", &Cancellation(cancelled));
        let ended = Instant::now();
        let stopped = worker.join().expect("cancel worker");
        assert_eq!(outcome.exit_code, ExitCode::CANCELLED);
        let late = ended.duration_since(stopped);
        assert!(late < Duration::from_millis(300), "{late:?}");
    }

    #[test]
    fn interpreters_in_one_tree_share_calls_and_deadline() {
        let limits = Limits {
            timeout: Duration::from_millis(80),
            max_capability_calls: 1,
            ..Limits::default()
        };
        let tree = TreeContext::new(limits, CallBudget::new(1), crate::test_threads());
        let invoker = RecordingInvoker::default();
        let interpreter = Interpreter::new(limits, crate::test_threads());
        assert_eq!(
            interpreter
                .run_with_tree("gh-extra one", &invoker, &tree)
                .capability_calls,
            1
        );
        let second_interpreter = Interpreter::new(limits, crate::test_threads());
        let second = second_interpreter.run_with_tree("gh-extra two", &invoker, &tree);
        assert_eq!(second.exit_code, ExitCode::SYNTAX);
        assert_eq!(tree.calls().used(), 1);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            second_interpreter
                .run_with_tree("echo late", &invoker, &tree)
                .exit_code,
            ExitCode::TIMEOUT
        );
    }

    #[test]
    fn replacements_and_scope_drops_refund_retained_bytes() {
        let limits = Limits {
            max_value_bytes: 128,
            ..Limits::default()
        };
        let tree = TreeContext::new(limits, CallBudget::new(1), crate::test_threads());
        let script = "f() { local y=abcdefgh; }; x=abcdefgh; ".to_owned()
            + &"x=ijklmnop; f; echo abcdefgh > buf; ".repeat(20);
        let outcome = Interpreter::new(limits, crate::test_threads()).run_with_tree(
            &script,
            &RecordingInvoker::default(),
            &tree,
        );
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
        assert_eq!(tree.value_bytes(), 0);
    }

    #[test]
    fn substitution_arguments_keep_their_charges_until_the_command_finishes() {
        let invoker = RecordingInvoker::default();
        let limits = Limits {
            max_value_bytes: 512,
            ..Limits::default()
        };
        let tree = TreeContext::new(limits, CallBudget::new(4), crate::test_threads());
        let word = format!("\"$(printf {})\"", "x".repeat(256));
        let interpreter = Interpreter::new(limits, crate::test_threads());
        let failed = interpreter.run_with_tree(&format!("gh-extra {word} {word}"), &invoker, &tree);
        assert_eq!(failed.exit_code, ExitCode::SYNTAX, "{}", failed.output);
        assert!(invoker.secret_uses.lock().is_empty());
        assert_eq!(tree.value_bytes(), 0);
        let script = format!("gh-extra {word} > /dev/null; gh-extra {word} > /dev/null");
        assert_eq!(tree.value_bytes(), 0);
        let next = interpreter.run_with_tree(&script, &invoker, &tree);
        assert_eq!(next.exit_code, ExitCode::SUCCESS, "{}", next.output);
        assert_eq!(tree.value_bytes(), 0);
    }

    #[test]
    fn substitution_refunds_trailing_line_feeds_before_the_next_capture() {
        let limits = Limits {
            max_value_bytes: 256,
            ..Limits::default()
        };
        let tree = TreeContext::new(limits, CallBudget::new(1), crate::test_threads());
        let invoker = RecordingInvoker {
            tree: Some(tree.clone()),
            ..RecordingInvoker::default()
        };
        let outcome = Interpreter::new(limits, crate::test_threads()).run_with_tree(
            "v=$(printf 'x\\n\\n'); retained; w=$(printf 12345678); retained",
            &invoker,
            &tree,
        );
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
        assert_eq!(*invoker.retained.lock(), vec![50, 74]);
        assert_eq!(tree.value_bytes(), 0);
    }

    #[test]
    fn local_assignment_in_a_snapshot_does_not_copy_uncharged_globals() {
        let limits = Limits {
            max_value_bytes: 2 * 1024 * 1024 + 96 * 1024,
            ..Limits::default()
        };
        let tree = TreeContext::new(limits, CallBudget::new(1), crate::test_threads());
        let script = format!(
            "big={}; f() {{ local n=0; n=1 sleep 1 | cat; }}; f",
            "x".repeat(64 * 1024)
        );
        let outcome = Interpreter::new(limits, crate::test_threads()).run_with_tree(
            &script,
            &RecordingInvoker::default(),
            &tree,
        );
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
        assert_eq!(tree.value_bytes(), 0);
    }

    #[test]
    fn four_kib_value_headroom_is_enforced_and_streaming_bytes_are_not_retained() {
        let limits = Limits {
            max_value_bytes: 2 * 1024 * 1024 + 4096,
            ..Limits::default()
        };
        let tree = TreeContext::new(limits, CallBudget::new(1), crate::test_threads());
        let interpreter = Interpreter::new(limits, crate::test_threads());
        let invoker = RecordingInvoker::default();
        for script in [
            "v=$(while true; do printf xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; done | cat)",
            "while true; do printf xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; done | sort",
            "while true; do printf xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; done | tail -n 200",
        ] {
            let outcome = interpreter.run_with_tree(script, &invoker, &tree);
            assert_ne!(
                outcome.exit_code,
                ExitCode::SUCCESS,
                "{script}: {outcome:?}"
            );
            assert!(
                outcome.output.contains("bytes of values"),
                "{script}: {outcome:?}"
            );
            assert_eq!(tree.value_bytes(), 0, "{script}");
        }
        let streaming_limits = Limits {
            max_value_bytes: 2 * 2 * 1024 * 1024 + 1024 * 1024 + 4096,
            ..limits
        };
        let streaming_tree =
            TreeContext::new(streaming_limits, CallBudget::new(1), crate::test_threads());
        let script = format!("printf '{}' | cat | wc -c", "x".repeat(1024 * 1024));
        let streamed = Interpreter::new(streaming_limits, crate::test_threads()).run_with_tree(
            &script,
            &invoker,
            &streaming_tree,
        );
        assert_eq!(streamed.exit_code, ExitCode::SUCCESS, "{streamed:?}");
        assert_eq!(streamed.output, "1048576");
        assert_eq!(streaming_tree.value_bytes(), 0);
    }

    #[test]
    fn redirect_keeps_source_charge_while_copying_to_a_buffer() {
        let limits = Limits {
            max_value_bytes: 15,
            ..Limits::default()
        };
        let tree = TreeContext::new(limits, CallBudget::new(1), crate::test_threads());
        let invoker = RecordingInvoker {
            tree: Some(tree.clone()),
            ..RecordingInvoker::default()
        };
        let outcome = Interpreter::new(limits, crate::test_threads()).run_with_tree(
            "render > buf",
            &invoker,
            &tree,
        );
        assert_ne!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
        assert!(outcome.output.contains("bytes of values"), "{outcome:?}");
        assert_eq!(tree.value_bytes(), 0);
    }

    #[test]
    fn storage_adopts_moved_charges_and_refunds_unset_and_replacement() {
        for (maximum, script, expected) in [
            (
                128,
                "x=$(printf abcdefgh); retained; x=a; retained; unset x; retained",
                vec![57, 50, 33],
            ),
            (
                128,
                "printf abcdefgh > buf; retained; : > buf; retained; render >> buf; retained; : > buf; retained",
                vec![41, 33, 41, 33],
            ),
            (
                128,
                "render > buf; retained; render >> buf; retained; : > buf; retained",
                vec![41, 49, 33],
            ),
            (
                128,
                "cat <<EOF\n$(printf abcdefgh)\nEOF\nretained",
                vec![33],
            ),
        ] {
            let limits = Limits {
                max_value_bytes: maximum,
                ..Limits::default()
            };
            let tree = TreeContext::new(limits, CallBudget::new(1), crate::test_threads());
            let invoker = RecordingInvoker {
                tree: Some(tree.clone()),
                ..RecordingInvoker::default()
            };
            let outcome = Interpreter::new(limits, crate::test_threads())
                .run_with_tree(script, &invoker, &tree);
            assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
            assert_eq!(*invoker.retained.lock(), expected, "{script}");
            assert_eq!(tree.value_bytes(), 0);
        }
    }

    fn streams() -> (super::Streams, std::os::unix::net::UnixStream) {
        let (stdout, reader) = std::os::unix::net::UnixStream::pair().expect("socketpair");
        let streams = super::Streams {
            stdin: None,
            stdout: stdout.into(),
        };
        (streams, reader)
    }

    fn proposal() -> SecretUseProposal {
        SecretUseProposal::HttpBearer {
            secret: "drn:secret:api/token"
                .parse::<SecretDrn>()
                .expect("canonical DRN"),
        }
    }

    #[test]
    fn an_arc_hands_a_secret_use_proposal_to_the_invoker_behind_it_unchanged() {
        let inner = Arc::new(RecordingInvoker::default());
        let shared: Arc<dyn CapabilityInvoker> = Arc::clone(&inner) as Arc<dyn CapabilityInvoker>;

        assert_eq!(
            shared.invoke(
                super::CommandProposal::new("http-probe.fetch", json!({"url": "https://x"}), None),
                streams().0,
                &dekopon_process::TreeContext::new(
                    dekopon_process::Limits::default(),
                    dekopon_process::CallBudget::new(64),
                    crate::test_threads()
                )
            ),
            CapabilityCallResult::Succeeded
        );
        assert_eq!(
            shared.invoke(
                super::CommandProposal::new("http-probe.fetch", json!({}), Some(proposal())),
                streams().0,
                &dekopon_process::TreeContext::new(
                    dekopon_process::Limits::default(),
                    dekopon_process::CallBudget::new(64),
                    crate::test_threads()
                )
            ),
            CapabilityCallResult::Succeeded
        );

        assert_eq!(
            *inner.secret_uses.lock(),
            vec![None, Some(proposal())],
            "the pointer altered a proposal on its way to the invoker behind it"
        );
    }

    #[test]
    fn an_arc_forwards_the_defaulted_methods_instead_of_inheriting_their_defaults() {
        let inner = Arc::new(RecordingInvoker::default());
        let shared: Arc<dyn CapabilityInvoker> = Arc::clone(&inner) as Arc<dyn CapabilityInvoker>;

        shared.script_finished();
        assert_eq!(inner.scripts_finished.load(Ordering::Relaxed), 1);

        assert_eq!(shared.granted(), vec!["cli-probe.upper".to_owned()]);
        assert!(shared.is_granted("gh.pr-view"));
        assert_eq!(shared.command_words(), vec!["gh".to_owned()]);
        assert_eq!(
            shared.command_word_help(),
            BTreeMap::from([("gh".to_owned(), "gh: recorded help".to_owned())])
        );
        assert!(shared.has_command_word("gh-extra"));
        assert_eq!(
            shared.describe("gh.pr-view").map(|it| it.description),
            Some("recorded".to_owned())
        );
    }

    struct ProposingInvoker {
        secret_use: Option<SecretUseProposal>,
        invocations: Mutex<Vec<(String, Value, Option<SecretUseProposal>)>>,
    }

    impl ProposingInvoker {
        fn proposing(secret_use: Option<SecretUseProposal>) -> Self {
            Self {
                secret_use,
                invocations: Mutex::new(Vec::new()),
            }
        }
    }

    impl ProposingInvoker {
        fn parse_command(
            &self,
            word: &str,
            argv: &[String],
            stdin_piped: bool,
        ) -> Option<Result<crate::CommandProposal, CommandRun>> {
            (word == "httpprobe").then(|| {
                Ok(crate::CommandProposal {
                    capability: "http-probe.fetch".to_owned(),
                    input: json!({ "argv": argv, "stdin": stdin_piped.then_some("") }),
                    secret_use: self.secret_use.clone(),
                })
            })
        }
    }

    impl CapabilityInvoker for ProposingInvoker {
        fn granted(&self) -> Vec<String> {
            vec!["http-probe.fetch".to_owned()]
        }

        fn command_words(&self) -> Vec<String> {
            vec!["httpprobe".to_owned()]
        }

        fn run(
            &self,
            call: crate::RunCall,
            streams: crate::Streams,
            tree: &dekopon_process::TreeContext,
        ) -> crate::RunResult {
            let argv = call
                .argv
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            match self.parse_command(&call.word, &argv, streams.stdin.is_some()) {
                Some(Ok(proposal)) => {
                    let capability = proposal.capability.clone();
                    let input = proposal.input.clone();
                    let secret_use = proposal.secret_use.clone();
                    if !self.is_granted(&capability) {
                        return crate::render_command(
                            streams,
                            "",
                            format!(
                                "dekopon-shell: {}: requires capability {}, which is not granted in this session\n",
                                call.word, capability
                            ),
                            127,
                        );
                    }
                    let result = self.invoke(proposal, streams, tree);
                    crate::RunResult::Invoked {
                        capability,
                        input,
                        secret_use,
                        result,
                    }
                }
                Some(Err(rendered)) => crate::render_run(call, Some(rendered), streams),
                None => crate::render_run(call, None, streams),
            }
        }

        fn invoke(
            &self,
            proposal: super::CommandProposal,
            streams: super::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            let capability = proposal.capability;
            let input = proposal.input;
            let secret_use = proposal.secret_use;
            self.invocations
                .lock()
                .push((capability.to_owned(), input, secret_use));
            streams.reply(&json!({"status": 200}))
        }
    }

    #[test]
    fn a_provider_proposal_hands_its_secret_use_to_invoke() {
        for secret_use in [Some(proposal()), None] {
            let invoker = ProposingInvoker::proposing(secret_use.clone());
            let outcome = Interpreter::new(Limits::default(), crate::test_threads())
                .run("httpprobe fetch --url https://x", &invoker);
            assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{}", outcome.output);
            assert_eq!(outcome.output, r#"{"status":200}"#);
            assert_eq!(outcome.capability_calls, 1);
            assert_eq!(
                *invoker.invocations.lock(),
                vec![(
                    "http-probe.fetch".to_owned(),
                    json!({"argv": ["fetch", "--url", "https://x"], "stdin": null}),
                    secret_use,
                )],
                "the proposal's secret use did not reach invoke unchanged"
            );
        }
    }

    struct ChildInputInvoker {
        seen: Mutex<Vec<bool>>,
        read: bool,
    }

    impl ChildInputInvoker {
        fn parse_command(
            &self,
            word: &str,
            _argv: &[String],
            stdin_piped: bool,
        ) -> Option<Result<crate::CommandProposal, CommandRun>> {
            self.seen.lock().push(stdin_piped);
            (word == "httpprobe").then(|| {
                Ok(crate::CommandProposal {
                    capability: "http-probe.fetch".to_owned(),
                    input: serde_json::Value::Null,
                    secret_use: None,
                })
            })
        }
    }

    impl CapabilityInvoker for ChildInputInvoker {
        fn granted(&self) -> Vec<String> {
            vec!["http-probe.fetch".to_owned()]
        }

        fn command_words(&self) -> Vec<String> {
            vec!["httpprobe".to_owned()]
        }

        fn run(
            &self,
            call: crate::RunCall,
            streams: crate::Streams,
            tree: &dekopon_process::TreeContext,
        ) -> crate::RunResult {
            let argv = call
                .argv
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            match self.parse_command(&call.word, &argv, streams.stdin.is_some()) {
                Some(Ok(proposal)) => {
                    let capability = proposal.capability.clone();
                    let input = proposal.input.clone();
                    let secret_use = proposal.secret_use.clone();
                    if !self.is_granted(&capability) {
                        return crate::render_command(
                            streams,
                            "",
                            format!(
                                "dekopon-shell: {}: requires capability {}, which is not granted in this session\n",
                                call.word, capability
                            ),
                            127,
                        );
                    }
                    let result = self.invoke(proposal, streams, tree);
                    crate::RunResult::Invoked {
                        capability,
                        input,
                        secret_use,
                        result,
                    }
                }
                Some(Err(rendered)) => crate::render_run(call, Some(rendered), streams),
                None => crate::render_run(call, None, streams),
            }
        }

        fn invoke(
            &self,
            _proposal: super::CommandProposal,
            streams: super::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            if self.read {
                let Some(fd) = streams.stdin else {
                    panic!("provider must receive its script stdin");
                };
                let mut stdin = std::os::unix::net::UnixStream::from(fd);
                use std::io::Read as _;
                let mut bytes = [0; 64];
                let _ = stdin.read(&mut bytes).expect("provider reads stdin");
            }
            CapabilityCallResult::Succeeded
        }
    }

    fn child_with_input(
        script: &str,
        invoker: &ChildInputInvoker,
        input: &[u8],
    ) -> super::ChildOutcome {
        use std::io::Write as _;
        let (read, mut write) = std::os::unix::net::UnixStream::pair().expect("script stdin");
        let stdin = super::ChildStdin::adopt(read).expect("child adopts stdin");
        write.write_all(input).expect("input bytes");
        drop(write);
        let limits = Limits::default();
        Interpreter::new(limits, crate::test_threads()).run_child(
            script,
            Some(stdin),
            invoker,
            &TreeContext::new(limits, CallBudget::new(16), crate::test_threads()),
        )
    }

    #[test]
    fn compound_and_function_pipes_do_not_pass_input_to_inner_provider() {
        let invoker = ChildInputInvoker {
            seen: Mutex::new(Vec::new()),
            read: false,
        };
        let output = child_with_input(
            "f() { httpprobe; }; printf pipe | f; printf pipe | { httpprobe; }",
            &invoker,
            b"script input",
        );
        assert_eq!(output.exit_code, ExitCode::SUCCESS, "{output:?}");
        assert_eq!(*invoker.seen.lock(), [false, false]);
    }

    #[test]
    fn sequential_provider_then_read_share_script_stdin() {
        let invoker = ChildInputInvoker {
            seen: Mutex::new(Vec::new()),
            read: true,
        };
        let output = child_with_input("httpprobe; read x; echo done", &invoker, b"first\nsecond\n");
        assert_eq!(output.exit_code, ExitCode::SUCCESS, "{output:?}");
        assert_eq!(*invoker.seen.lock(), [true]);
    }

    #[test]
    fn provider_that_never_reads_idle_script_stdin_returns_promptly() {
        let invoker = ChildInputInvoker {
            seen: Mutex::new(Vec::new()),
            read: false,
        };
        let (reader, _writer) = std::os::unix::net::UnixStream::pair().expect("idle stdin");
        let limits = Limits::default();
        let start = std::time::Instant::now();
        let outcome = Interpreter::new(limits, crate::test_threads()).run_child(
            "httpprobe",
            Some(super::ChildStdin::adopt(reader).expect("child adopts stdin")),
            &invoker,
            &TreeContext::new(limits, CallBudget::new(16), crate::test_threads()),
        );
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
        assert!(start.elapsed() < std::time::Duration::from_millis(1500));
        assert_eq!(*invoker.seen.lock(), [true]);
    }

    #[test]
    fn child_diagnostics_keep_blank_lines_and_cut_at_the_exact_byte() {
        let limits = Limits::default();
        let interpreter = Interpreter::new(limits, crate::test_threads());
        let tree = TreeContext::new(limits, CallBudget::new(1), crate::test_threads());
        let run = |script, bytes| {
            let input = dekopon_process::pipe::PipeReader::from_bytes(
                bytes,
                None,
                crate::interp::telemetry::stage_read,
            );
            interpreter.run_child(
                script,
                Some(super::ChildStdin(input)),
                &crate::builtins::test_support::NoCapabilities,
                &tree,
            )
        };
        const LIMIT: usize = 8 * 1024 * 1024;
        let whole = run("cat >&2", vec![b'\n'; LIMIT]);
        assert_eq!(whole.exit_code, ExitCode::SUCCESS);
        assert_eq!(whole.dropped_bytes, 0);
        assert_eq!(whole.output.len(), LIMIT);
        assert!(whole.output.iter().all(|&byte| byte == b'\n'));

        let mut bytes = vec![b'\n'; LIMIT - 1];
        bytes.extend_from_slice("é".as_bytes());
        let cut = run("cat >&2 | cat; printf end", bytes);
        assert_eq!(cut.exit_code, ExitCode::SUCCESS);
        assert_eq!(cut.dropped_bytes, 4);
        assert_eq!(cut.output.len(), LIMIT);
        assert_eq!(cut.output.last(), Some(&0xc3));
    }

    #[test]
    fn a_root_script_spools_its_output_and_a_child_script_never_does() {
        let invoker = ChildInputInvoker {
            seen: Mutex::new(Vec::new()),
            read: false,
        };
        let limits = Limits::default();
        let script = "x=0123456789abcdef; for _ in 1 2 3 4 5 6 7 8 9 10 11; do x=$x$x; done; printf %s \"$x\"";
        let tree = || TreeContext::new(limits, CallBudget::new(16), crate::test_threads());
        let interpreter = Interpreter::new(limits, crate::test_threads())
            .with_tool_output(std::sync::Arc::new(crate::limits::byte_strategy(16 * 1024)));

        let root = interpreter.run_with_tree(script, &invoker, &tree());
        let child = interpreter.run_child(script, None, &invoker, &tree());

        assert_eq!(
            root.whole
                .and_then(|whole| whole.copy().map(|(_, len)| len)),
            Some(32_768)
        );
        assert_eq!(child.output.len(), 32_768);
        assert_eq!(child.dropped_bytes, 0);
    }

    fn spooling_run(script: &str) -> crate::ScriptOutcome {
        let invoker = ChildInputInvoker {
            seen: Mutex::new(Vec::new()),
            read: false,
        };
        let limits = Limits::default();
        Interpreter::new(limits, crate::test_threads())
            .with_tool_output(std::sync::Arc::new(crate::limits::byte_strategy(16 * 1024)))
            .run(script, &invoker)
    }

    fn spooled_bytes(outcome: &crate::ScriptOutcome) -> Vec<u8> {
        use std::os::unix::fs::FileExt as _;
        let (file, len) = outcome
            .whole
            .as_ref()
            .and_then(crate::WholeOutput::copy)
            .expect("a spooled copy");
        let mut bytes = vec![0; usize::try_from(len).unwrap()];
        file.read_exact_at(&mut bytes, 0).unwrap();
        bytes
    }

    #[test]
    fn diagnostics_redirected_around_a_pipe_are_copied_whole() {
        let lines = "i=0; while [ $i -lt 3000 ]; do echo $((1000000000 + i)); i=$((i+1)); done";
        let printed = (0..3000)
            .map(|index| format!("{}\n", 1_000_000_000 + index))
            .collect::<String>();
        for script in [format!("{lines} | cat >&2"), format!("{lines} >&2 | cat")] {
            let outcome = spooling_run(&script);
            assert!(spooled_bytes(&outcome) == printed.as_bytes(), "{script}");
        }
    }

    #[test]
    fn a_merged_gap_survives_functions_flow_and_named_buffers() {
        use dekopon_core::spool::CopyStatus;
        let producer = r#"awk 'BEGIN { for (i=0; i<4200; i++) printf "%04095d\n", i }' >&2"#;
        let expected: String = (0..4096).map(|i| format!("{i:04095}\n")).collect();
        for (script, tail) in [
            (format!("f() {{ {producer}; }}; f 2>&1; printf tail"), 1),
            (format!("{{ {producer}; exit 0; }} 2>&1"), 0),
            (
                format!("{{ {producer}; }} >buf 2>&1; printf tail >>buf; cat buf"),
                1,
            ),
            (format!("{{ {producer}; }} 2>buf; cat buf"), 0),
        ] {
            let outcome = spooling_run(&script);
            assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{script}");
            let bytes = spooled_bytes(&outcome);
            assert_eq!(bytes.len(), expected.len(), "{script}");
            assert!(bytes == expected.as_bytes(), "{script}");
            let (_, receipt) = outcome.whole.unwrap().settle(crate::Kept::Spooled {
                id: "output".into(),
            });
            assert_eq!(receipt.bytes, 17_203_200 + 4 * tail, "{script}");
            assert_eq!(receipt.lines, 4200 + tail, "{script}");
            assert!(matches!(
                receipt.copy,
                CopyStatus::Prefix {
                    bytes: 16_777_216,
                    ..
                }
            ));
        }
        for lines in [4200, 4000] {
            let source =
                format!(r#"awk 'BEGIN {{ for (i=0; i<{lines}; i++) printf "%04095d\n", i }}'"#);
            for script in [
                format!("{{ {source} >&2; }} 2>&1 | cat"),
                format!("{{ {source} | cat >&2; }} 2>&1 | cat"),
                format!("{{ {source} >&2; }} 2>buf; cat buf | cat"),
                format!(r#"printf '%s\n' "$({{ {source} >&2; }} 2>&1)""#),
                format!(r#"{{ {source} >&2; }} 2>buf; printf '%s\n' "$(cat buf)""#),
                format!("{{ {source} >&2; }} 2>buf; grep 0 buf"),
            ] {
                let outcome = spooling_run(&script);
                if lines == 4200 {
                    assert_eq!(outcome.exit_code, ExitCode::FAILURE, "{script}");
                    assert_eq!(
                        outcome.output,
                        "dekopon-shell: incomplete input: capture cut short by 425984 bytes",
                        "{script}"
                    );
                    assert!(outcome.whole.is_none(), "{script}");
                } else {
                    assert_eq!(
                        outcome.exit_code,
                        ExitCode::SUCCESS,
                        "{script}: {}",
                        outcome.output
                    );
                    assert!(
                        spooled_bytes(&outcome) == expected.as_bytes()[..16_384_000],
                        "{script}"
                    );
                    let (_, receipt) = outcome.whole.unwrap().settle(crate::Kept::Spooled {
                        id: "output".into(),
                    });
                    assert_eq!((receipt.bytes, receipt.lines), (16_384_000, 4000));
                    assert!(matches!(receipt.copy, CopyStatus::Whole { .. }));
                }
            }
        }
    }

    #[test]
    fn diagnostics_after_a_gap_survive_spool_settlement_without_joining_the_prefix() {
        let producer = r#"awk 'BEGIN { for (i=0; i<4200; i++) printf "%04095d\n", i }'"#;
        let expected: String = (0..4096).map(|i| format!("{i:04095}\n")).collect();
        let cut = "dekopon-shell: incomplete input: capture cut short by 425984 bytes";
        let named = format!("{{ {producer} >&2; }} 2>buf; cat buf");
        for (script, status, diagnostic) in [
            (format!("{named}; grep 0 buf"), ExitCode::FAILURE, cut),
            (format!("{named}; cat buf | cat"), ExitCode::FAILURE, cut),
            (
                format!(r#"{named}; printf '%s\n' "$(cat buf)""#),
                ExitCode::FAILURE,
                cut,
            ),
            (
                format!("{producer} | cat >&2; no_such_command"),
                ExitCode::NOT_FOUND,
                "dekopon-shell: no_such_command: command not found",
            ),
        ] {
            let outcome = spooling_run(&script);
            assert_eq!(outcome.exit_code, status, "{script}");
            assert!(spooled_bytes(&outcome) == expected.as_bytes(), "{script}");
            let (preview, receipt) = outcome.whole.unwrap().settle(crate::Kept::Spooled {
                id: "output".into(),
            });
            assert_eq!(receipt.spool(), Some(("output", expected.len() as u64)));
            assert_eq!(receipt.bytes, 17_203_200 + diagnostic.len() as u64 + 1);
            assert_eq!(receipt.lines, 4201);
            assert!(
                preview.ends_with(&format!("\n...\n{diagnostic}")),
                "{script}"
            );
        }
    }

    #[test]
    fn a_value_budget_gap_cannot_turn_into_a_whole_copy_after_merging() {
        let outcome = spooling_run(
            r#"awk 'BEGIN { for (i=0; i<4400; i++) printf "%04095d\n", i }' >buf
{ awk 'BEGIN { for (i=0; i<4000; i++) printf "%04095d\n", i }' | cat >&2; } 2>&1
printf tail"#,
        );
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
        let bytes = spooled_bytes(&outcome);
        let expected: String = (0..4000).map(|i| format!("{i:04095}\n")).collect();
        assert!(!bytes.is_empty() && bytes.len() < expected.len());
        assert!(expected.as_bytes().starts_with(&bytes));
        let (_, receipt) = outcome.whole.unwrap().settle(crate::Kept::Spooled {
            id: "output".into(),
        });
        assert_eq!(receipt.bytes, 16_384_004);
        assert_eq!(receipt.lines, 4001);
        assert_eq!(receipt.spool(), Some(("output", bytes.len() as u64)));
    }

    #[test]
    fn bytes_that_are_not_utf8_are_copied_and_counted_as_written() {
        let outcome = spooling_run(
            "x=////; for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13; do x=$x$x; done; printf %s \"$x\" | base64 -d",
        );
        assert_eq!(spooled_bytes(&outcome), vec![0xff; 24_576]);
        let (preview, receipt) = outcome
            .whole
            .expect("spooled")
            .settle(crate::Kept::Spooled {
                id: "a.txt".to_owned(),
            });
        let text = format!("{preview}\n{receipt}");
        assert!(
            text.contains("[incomplete: 24,576 bytes, 1 lines; "),
            "{text}"
        );
    }

    struct PanickingInputInvoker {
        stop: dekopon_process::CancelSignal,
    }

    impl PanickingInputInvoker {
        fn parse_command(
            &self,
            word: &str,
            _argv: &[String],
            stdin_piped: bool,
        ) -> Option<Result<crate::CommandProposal, CommandRun>> {
            assert!(stdin_piped, "child stage inherits script stdin");
            (word == "httpprobe").then(|| {
                Ok(crate::CommandProposal {
                    capability: "http-probe.fetch".to_owned(),
                    input: serde_json::Value::Null,
                    secret_use: None,
                })
            })
        }
    }

    impl CapabilityInvoker for PanickingInputInvoker {
        fn cancel_signals(&self) -> Vec<dekopon_process::CancelSignal> {
            vec![self.stop.clone()]
        }

        fn granted(&self) -> Vec<String> {
            vec!["http-probe.fetch".to_owned()]
        }

        fn command_words(&self) -> Vec<String> {
            vec!["httpprobe".to_owned()]
        }

        fn run(
            &self,
            call: crate::RunCall,
            streams: crate::Streams,
            tree: &dekopon_process::TreeContext,
        ) -> crate::RunResult {
            let argv = call
                .argv
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            match self.parse_command(&call.word, &argv, streams.stdin.is_some()) {
                Some(Ok(proposal)) => {
                    let capability = proposal.capability.clone();
                    let input = proposal.input.clone();
                    let secret_use = proposal.secret_use.clone();
                    if !self.is_granted(&capability) {
                        return crate::render_command(
                            streams,
                            "",
                            format!(
                                "dekopon-shell: {}: requires capability {}, which is not granted in this session\n",
                                call.word, capability
                            ),
                            127,
                        );
                    }
                    let result = self.invoke(proposal, streams, tree);
                    crate::RunResult::Invoked {
                        capability,
                        input,
                        secret_use,
                        result,
                    }
                }
                Some(Err(rendered)) => crate::render_run(call, Some(rendered), streams),
                None => crate::render_run(call, None, streams),
            }
        }

        fn invoke(
            &self,
            _proposal: super::CommandProposal,
            _streams: super::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            panic!("the provider panicked with idle inherited stdin")
        }
    }

    #[test]
    fn panicking_provider_with_idle_inherited_stdin_releases_the_feeder() {
        let (stop, stop_for_worker) = dekopon_process::CancelSignal::pair();
        let (read, _idle_writer) = std::os::unix::net::UnixStream::pair().expect("idle stdin");
        let stdin = super::ChildStdin::adopt(read).expect("adopt before peer closes");
        let (finished, result) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let limits = Limits::default();
            let invoker = PanickingInputInvoker {
                stop: stop_for_worker,
            };
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                Interpreter::new(limits, crate::test_threads()).run_child(
                    "httpprobe",
                    Some(stdin),
                    &invoker,
                    &TreeContext::new(limits, CallBudget::new(16), crate::test_threads())
                        .with_cancel(invoker.cancel_signals()),
                )
            }))
            .is_err();
            finished.send(panicked).expect("test receives the panic");
        });
        let answer = result.recv_timeout(std::time::Duration::from_secs(3));
        stop.cancel();
        if answer.is_err() {
            result
                .recv_timeout(std::time::Duration::from_secs(3))
                .expect("worker cleans up after cancel");
        }
        worker.join().expect("worker joined before asserting");
        assert!(answer.expect("provider panic returns promptly"));
    }

    #[test]
    fn exit_codes_follow_the_documented_mapping() {
        assert_eq!(ExitCode::SUCCESS.get(), 0);
        assert_eq!(ExitCode::FAILURE.get(), 1);
        assert_eq!(ExitCode::SYNTAX.get(), 2);
        assert_eq!(ExitCode::TIMEOUT.get(), 124);
        assert_eq!(ExitCode::DENIED.get(), 126);
        assert_eq!(ExitCode::NOT_FOUND.get(), 127);
    }

    #[test]
    fn capability_results_map_onto_distinct_codes() {
        assert_eq!(
            ExitCode::from(&CapabilityCallResult::Succeeded),
            ExitCode::SUCCESS
        );
        assert_eq!(
            ExitCode::from(&CapabilityCallResult::Failed {
                error: "boom".to_owned(),
                detail: None
            }),
            ExitCode::FAILURE
        );
        assert_eq!(
            ExitCode::from(&CapabilityCallResult::Denied {
                reason: "policy".to_owned()
            }),
            ExitCode::DENIED
        );
        assert_eq!(
            ExitCode::from(&CapabilityCallResult::NotFound),
            ExitCode::NOT_FOUND
        );
    }

    #[test]
    fn script_exit_wraps_like_bash() {
        assert_eq!(ExitCode::from_script_exit(0).get(), 0);
        assert_eq!(ExitCode::from_script_exit(7).get(), 7);
        assert_eq!(ExitCode::from_script_exit(256).get(), 0);
        assert_eq!(ExitCode::from_script_exit(257).get(), 1);
        assert_eq!(ExitCode::from_script_exit(-1).get(), 255);
    }
}

#[cfg(test)]
mod asset_tests;
