use std::io::Write as _;
use std::process::ExitCode as ProcessExitCode;
use std::sync::atomic::{AtomicBool, Ordering};

use dekopon_concurrency::{Backpressure, Mutex};
use dekopon_process::{CallBudget, Lender, ShellThreads, Shortfall, StopNotice, pipe::PipeReader};
use tokio::{runtime::Handle, sync::oneshot, task::JoinSet};
use tracing_subscriber::layer::SubscriberExt as _;

use super::*;
use crate::{
    CapabilityDescription, CommandProposal, JobControl, JobProgress, interp,
    interp::{
        JobCopy, JobRan,
        telemetry::{relay::RelayLayer, stage_read},
    },
    parser,
};

const SCRIPT_THREAD: ThreadName = ThreadName::new("sh-script");

#[derive(Debug)]
struct TooLarge {
    maximum: usize,
}

pub(crate) struct Control {
    stream: AsyncMutex<DescriptorStream, Backpressure>,
    borrowing: AsyncMutex<(), Backpressure>,
    runtime: Handle,
    stop: StopNotice,
    ended: AtomicBool,
    // Sent with the end itself: a process killed between the two would have the gateway say it twice.
    closing: Mutex<Option<Vec<Printed>>>,
}

impl std::fmt::Debug for Control {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Control")
    }
}

fn current_span() -> Option<u64> {
    tracing::Span::current().id().map(|id| id.into_u64())
}

impl Control {
    fn new(socket: UnixStream, runtime: Handle) -> std::io::Result<Self> {
        Ok(Self {
            stream: AsyncMutex::backpressure("shell.script_process", framed(socket)?),
            borrowing: AsyncMutex::backpressure("shell.script_process.borrowing", ()),
            runtime,
            stop: StopNotice::default(),
            ended: AtomicBool::new(false),
            closing: Mutex::new("shell.script_process.closing", None),
        })
    }

    fn end(&self, exit: ExitCode) {
        self.ended.store(true, Ordering::Release);
        let closing = self.closing.lock().take().unwrap_or_default();
        let exit = exit.get();
        let ended = Message::Ended { closing, exit };
        let sent = self.runtime.block_on(self.send(&ended, &[]));
        if let (Err(TooLarge { .. }), Message::Ended { closing, .. }) = (sent, ended) {
            for printed in closing {
                self.tell(&Message::Print(printed));
            }
            let closing = Vec::new();
            self.tell(&Message::Ended { closing, exit });
        }
    }

    pub(crate) fn hold_closing(&self) {
        self.closing.lock().get_or_insert_default();
    }

    pub(crate) fn print(&self, printed: Printed) {
        if let Some(closing) = &mut *self.closing.lock() {
            return closing.push(printed);
        }
        self.tell(&Message::Print(printed));
    }

    pub(crate) fn act(
        &self,
        word: HostWord,
        argv: &[String],
        tree: &TreeContext,
    ) -> Result<CommandResult, CommandFailure> {
        let act = Message::Act {
            span: current_span(),
            in_job: tree.job_artifacts.is_some(),
            word,
            argv: argv.to_vec(),
        };
        // What it runs in the gateway draws on the same turn.
        self.tell(&Message::ReturnSteps(tree.take_unused_steps()));
        match self.ask::<Acted>(&act, &[]) {
            Ok(Ok((Acted::Said(text), _))) => Ok(CommandResult::value(text.into())),
            Ok(Ok((Acted::Asked, _))) => Err(CommandFailure::Fatal(FatalError::Asked)),
            Ok(Ok((Acted::Limit(limit), _))) => Err(limit.into()),
            Ok(Ok((Acted::Failed { message, status }, _))) => Err(CommandFailure::Status {
                message,
                status: status.into(),
            }),
            Ok(Err(TooLarge { maximum })) => Err(CommandFailure::usage(format!(
                "its arguments are over the {maximum}-byte limit for one command, so it did not run"
            ))),
            Err(error) => {
                Streams::open_failed(&error);
                Err(CommandFailure::failed(
                    "its answer stream could not be opened",
                ))
            }
        }
    }

    pub(super) fn jobs(
        &self,
        request: &Stored,
        attached: Option<&File>,
    ) -> std::io::Result<(jobs::Served, Option<OwnedFd>)> {
        let message = Message::Jobs {
            span: current_span(),
            bytes: request.bytes,
        };
        let files: Vec<_> = std::iter::once(&request.file)
            .chain(attached)
            .map(|file| file.as_fd())
            .collect();
        match self.ask(&message, &files)? {
            Ok((served, files)) => Ok((served, files.into_iter().next())),
            Err(TooLarge { maximum }) => Err(std::io::Error::other(format!(
                "a job request was over {maximum} bytes"
            ))),
        }
    }

    fn surface(&self) -> Surface {
        match self.ask(&Message::Copied, &[]) {
            Ok(Ok((surface, _))) => surface,
            Ok(Err(TooLarge { maximum })) => {
                uncopied(&format!("its first message was over {maximum} bytes"))
            }
            Err(error) => uncopied(&error),
        }
    }

    fn hand_back(&self, assets: Vec<u64>, files: Option<&Stored>) {
        if assets.is_empty() && files.is_none() {
            return;
        }
        let message = Message::HandBack {
            assets,
            files: files.map(|stored| stored.bytes),
        };
        let sending = files.map(|stored| stored.file.as_fd());
        match self.ask::<()>(&message, sending.as_slice()) {
            Ok(Ok(((), _))) => {}
            Ok(Err(TooLarge { maximum })) => {
                eprintln!("what a job hands back was over {maximum} bytes");
            }
            Err(error) => {
                Streams::open_failed(&error);
            }
        }
    }

    async fn send(
        &self,
        message: &Message,
        descriptors: &[BorrowedFd<'_>],
    ) -> Result<(), TooLarge> {
        let mut stream = self.stream.lock().await;
        let sent = stream
            .write_frame(message, descriptors, FrameLimits::default())
            .await;
        match sent {
            Ok(()) => Ok(()),
            Err(ProtocolError::FrameTooLarge { maximum, .. }) => Err(TooLarge { maximum }),
            Err(error) => gateway_gone(&error),
        }
    }

    fn tell(&self, message: &Message) {
        if let Err(TooLarge { maximum }) = self.runtime.block_on(self.send(message, &[])) {
            eprintln!("a message over {maximum} bytes was not sent");
        }
    }

    fn ask<T: DeserializeOwned>(
        &self,
        message: &Message,
        sending: &[BorrowedFd<'_>],
    ) -> std::io::Result<Result<(T, Vec<OwnedFd>), TooLarge>> {
        self.runtime.block_on(self.asked(message, sending))
    }

    async fn asked<T: DeserializeOwned>(
        &self,
        message: &Message,
        sending: &[BorrowedFd<'_>],
    ) -> std::io::Result<Result<(T, Vec<OwnedFd>), TooLarge>> {
        Ok(self
            .exchange(message, sending)
            .await?
            .map(|(reply, files)| {
                let Reply { stop, value } = reply;
                if let Some(limit) = stop {
                    self.stop.give(limit);
                }
                (value, files)
            }))
    }

    async fn exchange<T: DeserializeOwned>(
        &self,
        message: &Message,
        sending: &[BorrowedFd<'_>],
    ) -> std::io::Result<Result<(Reply<T>, Vec<OwnedFd>), TooLarge>> {
        let (ours, theirs) = Streams::socket_pair()?;
        let mut descriptors = vec![theirs.as_fd()];
        descriptors.extend(sending);
        if let Err(too_large) = self.send(message, &descriptors).await {
            return Ok(Err(too_large));
        }
        // macOS can drop what a descriptor holds while it is in flight, so `theirs` and what the
        // caller sent stay open here until the answer.
        match framed(ours)?
            .read_frame_when_ready::<Reply<T>>(FrameLimits::default())
            .await
        {
            Ok(reply) => Ok(Ok(reply)),
            Err(error) => gateway_gone(&error),
        }
    }

    async fn borrow_steps(&self, shortfall: Shortfall<'_>) -> bool {
        let _turn = self.borrowing.lock().await;
        let Some(short) = shortfall.now() else {
            return true;
        };
        let borrow = Message::BorrowSteps { short: short.get() };
        match self.asked::<Option<u64>>(&borrow, &[]).await {
            Ok(Ok((Some(granted), _))) => {
                shortfall.give(granted);
                true
            }
            Ok(Ok((None, _)) | Err(TooLarge { .. })) => false,
            Err(error) => {
                Streams::open_failed(&error);
                false
            }
        }
    }
}

// Its stderr went with the gateway, so only the exit status can carry a failure.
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

struct Gateway {
    control: Arc<Control>,
    surface: Surface,
    jobs: jobs::RemoteJobs,
}

impl CapabilityInvoker for Gateway {
    fn participant_handle(&self) -> Option<&str> {
        self.surface.participant.as_deref()
    }

    fn granted(&self) -> Vec<String> {
        self.surface.granted.clone()
    }

    fn command_words(&self) -> Vec<String> {
        self.surface.command_words.clone()
    }

    fn describe(&self, capability: &str) -> Option<CapabilityDescription> {
        let description = match self
            .control
            .ask(&Message::Describe(capability.to_owned()), &[])
        {
            Ok(Ok((description, _))) => description,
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
        self.surface.local_progress
    }

    fn note(&self, text: &str, eta: Option<Duration>) {
        self.control.tell(&Message::Note {
            text: text.to_owned(),
            eta,
        });
    }

    fn job_control(&self) -> Option<&dyn JobControl> {
        Some(&self.jobs)
    }

    // Only `wake` and `ask` invoke directly, and the gateway runs those whole.
    fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

impl Control {
    pub(crate) fn run(
        &self,
        call: RunCall,
        streams: Streams,
        tree: &TreeContext,
    ) -> Result<RunResult, LimitExceeded> {
        let word = call.word.clone();
        // A script that this command's provider starts draws on the same turn.
        self.tell(&Message::ReturnSteps(tree.take_unused_steps()));
        let message = Message::Run {
            span: current_span(),
            in_job: tree.job_artifacts.is_some(),
            call,
        };
        let mut sending = vec![streams.stdout.as_fd()];
        sending.extend(streams.stdin.as_ref().map(|stdin| stdin.as_fd()));
        let answer = self
            .runtime
            .block_on(self.exchange::<Answer>(&message, &sending));
        Ok(match answer {
            Ok(Ok((Reply { stop, value }, _))) => {
                match stop {
                    Some(limit @ LimitExceeded::CapabilityCalls { .. }) => return Err(limit),
                    Some(limit) => self.stop.give(limit),
                    None => {}
                }
                let Answer {
                    subagents,
                    ran,
                    result,
                    assets,
                } = value;
                if let Some(job) = &tree.job_artifacts {
                    job.apply(assets, subagents);
                }
                match ran {
                    Ran::Invoked { capability } => RunResult::Invoked {
                        capability,
                        input: serde_json::Value::Null,
                        secret_use: None,
                        result,
                    },
                    Ran::Returned => RunResult::Returned(result),
                    Ran::NotRun => RunResult::NotRun(result),
                    Ran::Uncertain => RunResult::Uncertain(result),
                }
            }
            // Bash's status for an argument list that is too long; 1 would read as "not yet" in a check.
            Ok(Err(TooLarge { maximum })) => RunResult::NotRun(CapabilityCallResult::Exited {
                status: std::num::NonZeroU8::MIN.saturating_add(125),
                stderr: format!(
                    "{word}: its arguments are over the {maximum}-byte limit for one command, so it did not run. Send long text through a pipe instead."
                ),
            }),
            Err(error) => {
                Streams::open_failed(&error);
                RunResult::NotRun(CapabilityCallResult::Denied {
                    reason: "its answer stream could not be opened".to_owned(),
                })
            }
        })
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
    std::fs::write("/proc/self/oom_score_adj", "1000")
        .map_err(|error| format!("could not adjust its OOM score: {error}"))?;
    let status = std::fs::read_to_string("/proc/self/status")
        .map_err(|error| format!("could not read its memory: {error}"))?;
    let ceiling = status
        .lines()
        .find_map(|line| line.strip_prefix("VmData:").map(str::trim))
        .and_then(|value| value.split_whitespace().next())
        .and_then(|value| value.parse::<u64>().ok())
        .and_then(|kib| kib.checked_mul(1024))
        .and_then(|held| held.checked_add(MEMORY_HEADROOM))
        .ok_or_else(|| "could not parse its VmData".to_owned())?;
    let ceiling = Rlimit {
        current: Some(ceiling),
        maximum: Some(ceiling),
    };
    // Each thread reserves addresses it never uses, so a limit on addresses would refuse them.
    setrlimit(Resource::Data, ceiling)
        .map_err(|error| format!("could not limit its memory: {error}"))
}

#[cfg(not(target_os = "linux"))]
fn limit_memory(limit_allocator: impl FnOnce(u64) -> Result<(), String>) -> Result<(), String> {
    limit_allocator(MEMORY_HEADROOM)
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
    let _reactor = runtime.enter();
    let mut incoming = framed(UnixStream::from(gateway))
        .map_err(|error| format!("could not watch the gateway's socket: {error}"))?;
    let (start, sent) = runtime
        .block_on(incoming.read_frame::<Start>(to_process()))
        .map_err(|error| format!("could not read the script: {}", error_chain(&error)))?;
    limit_memory(limit_allocator)?;
    let control = Control::new(UnixStream::from(socket), runtime.handle().clone())
        .map_err(|error| format!("could not open the gateway's socket: {error}"))?;

    // One thread more than the scripts may use, for the first script itself.
    let threads = ShellThreads::new(
        start.shell_threads.saturating_add(1),
        runtime.handle().clone(),
    );
    #[expect(
        clippy::disallowed_methods,
        reason = "owner: this process, which joins its scripts before it ends; bound: one ShellThreads permit each"
    )]
    thread::scope(|scope| {
        let first = Script {
            start,
            control: Arc::new(control),
            sent: sent.into_iter().next(),
        };
        let stop = first.control.stop.clone();
        let mut finished = first
            .spawn(scope, &threads)
            .map_err(|(_, cause)| interp::fatal_message(&cause))?;
        // Every other thread's socket waits are driven from here.
        runtime.block_on(async {
            let mut children = JoinSet::new();
            loop {
                while children.try_join_next().is_some() {}
                let told = tokio::select! {
                    _ = &mut finished => return Ok(()),
                    told = incoming.read_frame_when_ready::<ToProcess>(to_process()) => told,
                };
                match told {
                    Ok((ToProcess::Stop(limit), _)) => stop.give(limit),
                    Ok((ToProcess::Child(start), sockets)) => {
                        let child = Script::child(*start, sockets, runtime.handle())
                            .map_err(|error| format!("could not open a child's socket: {error}"))?;
                        let (script, listening) = child;
                        let control = Arc::clone(&script.control);
                        match script.spawn(scope, &threads) {
                            Ok(finished) => {
                                children.spawn(listen(listening, control, finished));
                            }
                            Err((control, cause)) => {
                                children.spawn(refuse(control, cause));
                            }
                        }
                    }
                    Err(_gone) => end_group(),
                }
            }
        })
    })
}

async fn listen(
    mut gateway: DescriptorStream,
    control: Arc<Control>,
    mut finished: oneshot::Receiver<()>,
) {
    loop {
        let told = tokio::select! {
            _ = &mut finished => return,
            told = gateway.read_frame_when_ready::<ToProcess>(to_process()) => told,
        };
        match told {
            Ok((ToProcess::Stop(limit), _)) => control.stop.give(limit),
            // The gateway also hangs up once the script has said that it ended.
            Err(_gone) if control.ended.load(Ordering::Acquire) => return,
            Ok((ToProcess::Child(_), _)) | Err(_) => end_group(),
        }
    }
}

async fn refuse(control: Arc<Control>, cause: FatalError) {
    let message = format!("{}\n", interp::fatal_message(&cause)).into_bytes();
    let ended = Message::Ended {
        closing: vec![Printed::Bytes(crate::limits::OutputStream::Stderr, message)],
        exit: fatal_exit_code(&cause).get(),
    };
    let mut stream = control.stream.lock().await;
    sent(
        stream
            .write_frame(&ended, &[], FrameLimits::default())
            .await,
    );
}

fn step_lender(control: &Arc<Control>) -> Lender {
    let control = Arc::clone(control);
    Box::new(move |shortfall| control.runtime.block_on(control.borrow_steps(shortfall)))
}

struct Script {
    start: Start,
    control: Arc<Control>,
    // A script's stdin, or a job's variables.
    sent: Option<OwnedFd>,
}

enum Ready {
    Script {
        text: String,
        prev: Option<String>,
        stdin: Option<UnixStream>,
    },
    Job(Box<JobCopy>),
}

// The gateway reads why from this process's stderr and has the script run the job itself.
fn uncopied(cause: &dyn std::fmt::Display) -> ! {
    eprintln!("this job's copy could not be taken: {cause}");
    end_group()
}

impl Script {
    fn child(
        start: Start,
        sockets: Vec<OwnedFd>,
        runtime: &Handle,
    ) -> std::io::Result<(Self, DescriptorStream)> {
        let mut sockets = sockets.into_iter();
        let socket = sockets
            .next()
            .map(UnixStream::from)
            .ok_or_else(|| std::io::Error::other("it came without one"))?;
        let listening = framed(socket.try_clone()?)?;
        let control = Arc::new(Control::new(socket, runtime.clone())?);
        let sent = sockets.next();
        Ok((
            Self {
                start,
                control,
                sent,
            },
            listening,
        ))
    }

    fn spawn<'scope>(
        self,
        scope: &'scope Scope<'scope, '_>,
        threads: &ShellThreads,
    ) -> Result<oneshot::Receiver<()>, (Arc<Control>, FatalError)> {
        let control = Arc::clone(&self.control);
        let [permit] = match threads.reserve() {
            Ok(permit) => permit,
            Err(limit) => return Err((control, FatalError::Limit(limit))),
        };
        let (done, finished) = oneshot::channel();
        let threads = threads.clone();
        let started = permit.spawn(scope, SCRIPT_THREAD, move || {
            let _done = done;
            self.interpret(threads);
        });
        match started {
            Ok(_joined_by_the_scope) => Ok(finished),
            Err(error) => {
                let cause = ProcessError::Unstarted(error_chain(&error));
                Err((control, FatalError::Process(cause)))
            }
        }
    }

    fn interpret(self, threads: ShellThreads) {
        let Self {
            start,
            control,
            sent,
        } = self;
        let mut tree = TreeContext::new(
            start.tree_limits,
            CallBudget::resume(start.calls_used, start.calls_maximum),
            threads,
        )
        .ending_after(start.remaining, control.stop.clone())
        .borrowing(step_lender(&control));
        tree.tool_output = start.tool_output.map(Arc::new);
        let budget = Budget::start_tree(start.limits, tree.clone())
            .read_by(start.audience)
            .through(Arc::clone(&control));
        let (ready, surface) = match start.work {
            Work::Script {
                text,
                prev,
                surface,
            } => {
                let stdin = sent.map(UnixStream::from);
                (Ready::Script { text, prev, stdin }, surface)
            }
            Work::Job { part, variables } => {
                let copy = copied(part, variables, sent);
                (Ready::Job(Box::new(copy)), control.surface())
            }
        };
        let gateway = Gateway {
            jobs: jobs::RemoteJobs::new(Arc::clone(&control)),
            control: Arc::clone(&control),
            surface,
        };
        // A job reads its copy before this, as nothing it traces can precede its first message.
        let relay = Arc::clone(&control);
        let relayed = tracing_subscriber::registry()
            .with(RelayLayer(move |event| relay.tell(&Message::Trace(event))));
        let exit = tracing::subscriber::with_default(relayed, || match ready {
            Ready::Script { text, prev, stdin } => {
                let stdin =
                    stdin.map(|socket| PipeReader::from_timed_socket(socket, None, stage_read));
                match parser::Script::parse(&text) {
                    Ok(script) => {
                        interp::execute(script, prev.as_deref(), stdin, &gateway, budget).1
                    }
                    Err(error) => {
                        budget.output().push_fragment(&interp::syntax_error(error));
                        ExitCode::SYNTAX
                    }
                }
            }
            Ready::Job(copy) => {
                let progress = JobProgress::for_job(&tree, &budget.limits);
                let JobRan {
                    assets,
                    files,
                    exit_code,
                    ..
                } = copy.run(progress, &gateway, &budget);
                control.hand_back(assets, files.as_ref());
                exit_code
            }
        });
        control.tell(&Message::ReturnSteps(tree.take_unused_steps()));
        control.end(exit);
    }
}

fn copied(part: JobPart, bytes: u64, sent: Option<OwnedFd>) -> JobCopy {
    let Some(file) = sent else {
        uncopied(&"it came without its variables");
    };
    JobCopy::take(part, &Stored::received((bytes, file))).unwrap_or_else(|error| uncopied(&error))
}
