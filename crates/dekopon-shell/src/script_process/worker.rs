use std::io::Write as _;
use std::os::fd::BorrowedFd;
use std::process::ExitCode as ProcessExitCode;
use std::sync::Arc;

use dekopon_broker_protocol::DEFAULT_MAX_FRAME_BYTES;
use dekopon_concurrency::{AsyncMutex, Backpressure};
use dekopon_process::{CallBudget, Lender, ShellThreads};
use tokio::{runtime::Handle, sync::oneshot};
use tracing_subscriber::layer::SubscriberExt as _;

use super::*;
use crate::{
    CapabilityDescription, CommandProposal, interp, interp::telemetry::relay::RelayLayer,
    limits::Budget,
};

const SCRIPT_THREAD: ThreadName = ThreadName::new("sh-script");
const PRINT_BYTES: usize = 64 * 1024;
const GATEWAY_FIRST: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct TooLarge {
    maximum: usize,
}

struct Control {
    stream: AsyncMutex<DescriptorStream, Backpressure>,
    runtime: Handle,
}

impl Control {
    fn send(&self, message: &Message, descriptors: &[BorrowedFd<'_>]) -> Result<(), TooLarge> {
        let sent = self.runtime.block_on(async {
            let mut stream = self.stream.lock().await;
            stream
                .write_frame(message, descriptors, FrameLimits::default())
                .await
        });
        match sent {
            Ok(()) => Ok(()),
            Err(ProtocolError::FrameTooLarge { maximum, .. }) => Err(TooLarge { maximum }),
            Err(error) => gateway_gone(&error),
        }
    }

    fn tell(&self, message: &Message) {
        if let Err(TooLarge { maximum }) = self.send(message, &[]) {
            eprintln!("a message over {maximum} bytes was not sent");
        }
    }

    fn ask<T: DeserializeOwned>(
        &self,
        message: &Message,
        streams: Option<&Streams>,
    ) -> std::io::Result<Result<T, TooLarge>> {
        let (ours, theirs) = Streams::socket_pair()?;
        let mut descriptors = vec![theirs.as_fd()];
        if let Some(streams) = streams {
            descriptors.push(streams.stdout.as_fd());
            descriptors.extend(streams.stdin.as_ref().map(|stdin| stdin.as_fd()));
        }
        if let Err(too_large) = self.send(message, &descriptors) {
            return Ok(Err(too_large));
        }
        // macOS can drop what a descriptor holds while it is in flight, so `theirs` and `streams`
        // stay open here until the answer.
        self.runtime.block_on(async {
            match framed(ours)?
                .read_frame_when_ready(FrameLimits::default())
                .await
            {
                Ok((answer, _)) => Ok(Ok(answer)),
                Err(error) => gateway_gone(&error),
            }
        })
    }
}

// This process leads its group, so a `jq` it started goes too. Its stderr went with the gateway, so
// only the exit status can carry a failure.
fn end_group() -> ! {
    match rustix::process::kill_current_process_group(rustix::process::Signal::KILL) {
        Ok(()) => std::process::exit(1),
        Err(error) => std::process::exit(error.raw_os_error()),
    }
}

fn gateway_gone(error: &ProtocolError) -> ! {
    let said = writeln!(
        std::io::stderr(),
        "the gateway stopped answering: {}",
        error_chain(error)
    );
    match said {
        Ok(()) => std::process::exit(1),
        Err(_unread) => end_group(),
    }
}

#[derive(Clone)]
pub(crate) struct Printer(Arc<Control>);

impl std::fmt::Debug for Printer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Printer")
    }
}

impl Printer {
    pub(crate) fn print(&self, mut text: &str) {
        while !text.is_empty() {
            let (part, rest) = text.split_at(text.floor_char_boundary(PRINT_BYTES));
            self.0.tell(&Message::Print(part.to_owned()));
            text = rest;
        }
    }
}

struct Gateway {
    control: Arc<Control>,
    participant: Option<String>,
    granted: Vec<String>,
    command_words: Vec<String>,
    local_progress: bool,
}

impl CapabilityInvoker for Gateway {
    fn participant_handle(&self) -> Option<&str> {
        self.participant.as_deref()
    }

    fn granted(&self) -> Vec<String> {
        self.granted.clone()
    }

    fn command_words(&self) -> Vec<String> {
        self.command_words.clone()
    }

    fn command_word_help(&self) -> BTreeMap<String, String> {
        match self.control.ask(&Message::Help, None) {
            Ok(Ok(pages)) => pages,
            Ok(Err(TooLarge { .. })) => BTreeMap::new(),
            Err(error) => {
                Streams::open_failed(&error);
                BTreeMap::new()
            }
        }
    }

    fn describe(&self, capability: &str) -> Option<CapabilityDescription> {
        let description = match self
            .control
            .ask(&Message::Describe(capability.to_owned()), None)
        {
            Ok(Ok(description)) => description,
            Ok(Err(TooLarge { .. })) => None,
            Err(error) => {
                Streams::open_failed(&error);
                None
            }
        };
        description.map(|description| CapabilityDescription {
            capability: capability.to_owned(),
            description,
        })
    }

    fn has_local_progress(&self) -> bool {
        self.local_progress
    }

    fn note(&self, text: &str, eta: Option<Duration>) {
        self.control.tell(&Message::Note {
            text: text.to_owned(),
            eta,
        });
    }

    fn run(&self, call: RunCall, streams: Streams, tree: &TreeContext) -> RunResult {
        let word = call.word.clone();
        let span = tracing::Span::current().id().map(|id| id.into_u64());
        // A script that this command's provider starts draws on the same turn.
        self.control.tell(&Message::Return(tree.take_unused()));
        let asked = self
            .control
            .ask(&Message::Run { span, call }, Some(&streams));
        match asked {
            Ok(Ok(Answer { ran, result })) => match ran {
                Ran::Invoked { capability } => RunResult::Invoked {
                    capability,
                    input: serde_json::Value::Null,
                    secret_use: None,
                    result,
                },
                Ran::Returned => RunResult::Returned(result),
                Ran::Uncertain => RunResult::Uncertain(result),
            },
            // Bash's status for an argument list that is too long; 1 would read as "not yet" in a check.
            Ok(Err(TooLarge { maximum })) => RunResult::Returned(CapabilityCallResult::Exited {
                status: std::num::NonZeroU8::MIN.saturating_add(125),
                stderr: format!(
                    "{word}: its arguments are over the {maximum}-byte limit for one command, so it did not run. Send long text through a pipe instead."
                ),
            }),
            Err(error) => {
                Streams::open_failed(&error);
                RunResult::Returned(CapabilityCallResult::Denied {
                    reason: "its answer stream could not be opened".to_owned(),
                })
            }
        }
    }

    // Only `wake` and `ask` invoke directly, and neither is offered to a script in its own process.
    fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

pub fn run_script_process_if_requested(
    limit_allocator: impl FnOnce(u64) -> Result<(), String>,
) -> Option<ProcessExitCode> {
    std::env::var_os(SCRIPT_PROCESS_MARKER)?;
    Some(match serve(limit_allocator) {
        Ok(()) => ProcessExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ProcessExitCode::FAILURE
        }
    })
}

#[cfg(target_os = "linux")]
fn limit_memory(_: impl FnOnce(u64) -> Result<(), String>) -> Result<(), String> {
    use rustix::process::{Resource, Rlimit, setrlimit};
    let none = Rlimit {
        current: Some(0),
        maximum: Some(0),
    };
    setrlimit(Resource::Core, none)
        .map_err(|error| format!("could not turn core dumps off: {error}"))?;
    // Each thread reserves addresses it never uses, so a limit on addresses would refuse them.
    jq_worker::limit_memory(Resource::Data, "VmData:")
}

#[cfg(not(target_os = "linux"))]
fn limit_memory(limit_allocator: impl FnOnce(u64) -> Result<(), String>) -> Result<(), String> {
    limit_allocator(jq_worker::MEMORY_HEADROOM)
}

fn serve(limit_allocator: impl FnOnce(u64) -> Result<(), String>) -> Result<(), String> {
    #[expect(
        clippy::disallowed_methods,
        reason = "owner: this process, which ends with it; bound: the main thread alone drives it"
    )]
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("could not start a runtime: {error}"))?;
    let socket = std::io::stdin()
        .as_fd()
        .try_clone_to_owned()
        .map_err(|error| format!("could not open the gateway's socket: {error}"))?;
    let gateway = socket
        .try_clone()
        .map_err(|error| format!("could not watch the gateway's socket: {error}"))?;
    let (start, stream) = runtime.block_on(async {
        let mut stream = framed(UnixStream::from(socket))
            .map_err(|error| format!("could not open the gateway's socket: {error}"))?;
        let (start, _) = stream
            .read_frame::<Start>(FrameLimits {
                max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
                ..FrameLimits::default()
            })
            .await
            .map_err(|error| format!("could not read the script: {}", error_chain(&error)))?;
        Ok::<_, String>((start, stream))
    })?;
    limit_memory(limit_allocator)?;
    jq_worker::set_worker_executable(start.executable.clone())
        .map_err(|_already| "a worker executable was already supplied".to_owned())?;
    let control = Arc::new(Control {
        stream: AsyncMutex::backpressure("shell.script_process", stream),
        runtime: runtime.handle().clone(),
    });
    let relay = Arc::clone(&control);
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry()
            .with(RelayLayer(move |event| relay.tell(&Message::Trace(event)))),
    )
    .map_err(|error| format!("could not trace the script: {error}"))?;

    // One thread more than the script may use, for the script itself.
    let threads = ShellThreads::new(
        start.shell_threads.saturating_add(1),
        runtime.handle().clone(),
    );
    let [permit] = threads
        .reserve()
        .map_err(|error| format!("could not start the script: {error:?}"))?;
    let (done, finished) = oneshot::channel::<()>();
    #[expect(
        clippy::disallowed_methods,
        reason = "owner: this process, which joins the script before it ends; bound: the script's one permit"
    )]
    thread::scope(|scope| {
        let script = permit
            .spawn(scope, SCRIPT_THREAD, || {
                let _done = done;
                interpret(start, &control, threads.clone());
            })
            .map_err(|error| format!("could not start the script: {error}"))?;
        // Every other thread's socket waits are driven from here.
        runtime.block_on(async {
            let gateway = framed(UnixStream::from(gateway))
                .map_err(|error| format!("could not watch the gateway's socket: {error}"))?;
            tokio::select! {
                _ = finished => Ok::<_, String>(()),
                // The gateway writes only the start, so nothing else makes this socket readable.
                () = gateway.peer_disconnected() => end_group(),
            }
        })?;
        script
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        Ok(())
    })
}

fn lender(control: &Arc<Control>, kind: Borrowed) -> Lender {
    let control = Arc::clone(control);
    Box::new(
        move |short| match control.ask(&Message::Borrow { kind, short }, None) {
            Ok(Ok(granted)) => granted,
            Ok(Err(TooLarge { .. })) => None,
            Err(error) => {
                Streams::open_failed(&error);
                None
            }
        },
    )
}

fn interpret(start: Start, control: &Arc<Control>, threads: ShellThreads) {
    // The gateway stops this process at the time limit and says so, so this deadline stays behind it.
    let limits = Limits {
        timeout: start.remaining.saturating_add(GATEWAY_FIRST),
        ..start.tree_limits
    };
    let mut tree = TreeContext::new(
        limits,
        CallBudget::resume(start.calls_used, start.calls_maximum),
        threads,
    )
    .borrowing(
        lender(control, Borrowed::Steps),
        lender(control, Borrowed::ValueBytes),
    );
    tree.tool_output = start.tool_output.map(Arc::new);
    let printer = Printer(Arc::clone(control));
    let budget = Budget::start_tree(start.limits, tree.clone())
        .internal()
        .printing_to(printer.clone());
    let gateway = Gateway {
        control: Arc::clone(control),
        participant: start.participant,
        granted: start.granted,
        command_words: start.command_words,
        local_progress: start.local_progress,
    };
    let exit = match interp::execute(&start.script, start.prev.as_deref(), None, &gateway, budget) {
        Ok(run) => run.exit_code,
        Err(error) => {
            printer.print(&interp::syntax_error(error));
            ExitCode::SYNTAX
        }
    };
    control.tell(&Message::Return(tree.take_unused()));
    control.tell(&Message::Ended { exit: exit.get() });
}
