use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use dekopon_core::{
    base64::{DecoderReader, Engine as _, STANDARD},
    error_chain,
};
use serde::Deserialize;
use tokio::{
    io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    signal::unix::{SignalKind, signal},
    sync::watch,
};

use crate::{
    cli::ChatArgs,
    transport::local::wire::{
        FILE_CHUNK_BYTES, FileChunk, FileHeader, MAX_LINE_BYTES, Outcome, Request, conversation,
    },
};

pub mod fauxlack;
pub(crate) mod gateways;

const STOP_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
enum ChatError {
    #[error(
        "found no running gateway with a `local` transport for this user; start one, or name its socket with --socket PATH"
    )]
    NoGateway,
    #[error(
        "found no running gateway with a pretend chat for this user; its settings declare one under the key fauxlack. Start one, or name its socket with --socket PATH"
    )]
    NoFauxlack,
    #[error("several gateways are running; choose one with {}", choices(.0))]
    SeveralGateways(Vec<PathBuf>),
    #[error("could not look for a running gateway")]
    Search(#[source] io::Error),
    #[error("could not connect to {}; is the gateway running?", path.display())]
    Connect { path: PathBuf, source: io::Error },
    #[error("could not read {}", path.display())]
    File { path: PathBuf, source: io::Error },
    #[error("{} is not a regular file; save it to one and send that", path.display())]
    NotAFile { path: PathBuf },
    #[error("could not read the message from stdin")]
    Stdin(#[source] io::Error),
    #[error("the message on stdin is over {} KiB; send it with --file", MAX_LINE_BYTES / 1024)]
    LongStdin,
    #[error("could not create {}", path.display())]
    Out { path: PathBuf, source: io::Error },
    #[error("could not write the request")]
    Encode(#[from] serde_json::Error),
    #[error("the connection to the gateway broke")]
    Connection(#[source] io::Error),
    #[error("could not listen for Ctrl-C; the turn runs on, and --stop ends it")]
    Interrupts(#[source] io::Error),
    #[error("could not relay every request")]
    Requests(#[source] io::Error),
    #[error(
        "the gateway closed the connection before the turn ended; look for the trace id in its log"
    )]
    Unfinished,
    #[error(
        "the gateway closed the connection while this conversation was still owed something; if it stopped, the jobs, reminders and results it held are gone"
    )]
    Unheard,
    #[error("the gateway sent a line this command cannot read")]
    Line(#[source] serde_json::Error),
    #[error("could not write to stdout")]
    Stdout(#[source] io::Error),
}

fn choices(sockets: &[PathBuf]) -> String {
    let choices: Vec<_> = sockets
        .iter()
        .map(|socket| format!("--socket {}", socket.display()))
        .collect();
    choices.join(" or ")
}

impl ChatError {
    const fn code(&self) -> u8 {
        match self {
            Self::NoGateway
            | Self::NoFauxlack
            | Self::SeveralGateways(_)
            | Self::Search(_)
            | Self::Connect { .. }
            | Self::File { .. }
            | Self::NotAFile { .. }
            | Self::Stdin(_)
            | Self::LongStdin
            | Self::Out { .. }
            | Self::Encode(_) => 2,
            Self::Connection(_)
            | Self::Interrupts(_)
            | Self::Requests(_)
            | Self::Unfinished
            | Self::Unheard
            | Self::Line(_)
            | Self::Stdout(_) => 1,
        }
    }
}

const fn exit_code(outcome: Outcome) -> u8 {
    match outcome {
        Outcome::Answered | Outcome::Steered => 0,
        Outcome::Failed => 1,
        Outcome::Refused => 2,
        Outcome::Busy => 3,
        Outcome::Stopped => 4,
        Outcome::TimedOut => 5,
    }
}

pub async fn run(args: &ChatArgs) -> u8 {
    let ended = if args.pipe {
        pipe(args).await
    } else {
        send(args).await
    };
    ended.unwrap_or_else(|error| {
        eprintln!("dekopon-gatewayd: {}", error_chain(&error));
        error.code()
    })
}

async fn connect(socket: Option<&Path>) -> Result<UnixStream, ChatError> {
    if let Some(path) = socket {
        return UnixStream::connect(path)
            .await
            .map_err(|source| ChatError::Connect {
                path: path.to_owned(),
                source,
            });
    }
    let found = gateways::chats(Path::new(gateways::GATEWAYS))
        .await
        .map_err(ChatError::Search)?;
    only(found)?.ok_or(ChatError::NoGateway)
}

fn only(mut found: BTreeMap<PathBuf, UnixStream>) -> Result<Option<UnixStream>, ChatError> {
    if found.len() > 1 {
        return Err(ChatError::SeveralGateways(found.into_keys().collect()));
    }
    Ok(found.pop_first().map(|(_, stream)| stream))
}

async fn pipe(args: &ChatArgs) -> Result<u8, ChatError> {
    let (from_gateway, mut to_gateway) = connect(args.socket.as_deref()).await?.into_split();
    let requests = async {
        let sent = tokio::io::copy(&mut tokio::io::stdin(), &mut to_gateway).await;
        // The half-close tells the gateway that no more requests come; answers still do.
        let closed = to_gateway.shutdown().await;
        sent.and(closed)
    };
    let mut relayed = std::pin::pin!(relay(from_gateway));
    tokio::select! {
        sent = requests => {
            let code = relayed.await?;
            sent.map_err(ChatError::Requests)?;
            Ok(code)
        }
        // The gateway closes first only when it stops or drops this connection.
        ended = &mut relayed => ended.and(Err(ChatError::Unfinished)),
    }
}

async fn relay(from_gateway: OwnedReadHalf) -> Result<u8, ChatError> {
    let mut lines = tokio::io::BufReader::new(from_gateway);
    let mut line = Vec::new();
    let mut code = None;
    loop {
        line.clear();
        let read = lines
            .read_until(b'\n', &mut line)
            .await
            .map_err(ChatError::Connection)?;
        if read == 0 {
            return code.ok_or(ChatError::Unfinished);
        }
        print(&line).await?;
        let line: Ending = serde_json::from_slice(&line).map_err(ChatError::Line)?;
        code = match line.outcome {
            Some(outcome) => Some(exit_code(outcome)),
            None if line.cancel.is_some_and(|cancel| cancel.acked) => Some(0),
            None if line.listen.is_some_and(|listen| listen.ended) => code.or(Some(0)),
            None => code,
        };
    }
}

#[derive(Deserialize)]
struct Ending {
    outcome: Option<Outcome>,
    cancel: Option<Cancel>,
    listen: Option<Listen>,
}

struct Attachment {
    path: PathBuf,
    file: tokio::fs::File,
    bytes: u64,
}

async fn attach(path: &Path) -> Result<Attachment, ChatError> {
    let failed = |source| ChatError::File {
        path: path.to_owned(),
        source,
    };
    // Opening a pipe with no writer never returns, so the kind is checked first.
    let metadata = tokio::fs::metadata(path).await.map_err(failed)?;
    if !metadata.is_file() {
        return Err(ChatError::NotAFile {
            path: path.to_owned(),
        });
    }
    Ok(Attachment {
        path: path.to_owned(),
        file: tokio::fs::File::open(path).await.map_err(failed)?,
        bytes: metadata.len(),
    })
}

async fn text(args: &ChatArgs) -> Result<Option<String>, ChatError> {
    let message = args.message.as_deref();
    if args.stop || (message.is_none() && (args.listen || !args.files.is_empty())) {
        return Ok(None);
    }
    if let Some(message) = message
        && message != "-"
    {
        return Ok(Some(message.to_owned()));
    }
    typed().await.map(Some)
}

async fn typed() -> Result<String, ChatError> {
    let mut text = Vec::new();
    let read = tokio::io::stdin()
        .take(MAX_LINE_BYTES as u64 + 1)
        .read_to_end(&mut text)
        .await
        .map_err(ChatError::Stdin)?;
    if read > MAX_LINE_BYTES {
        return Err(ChatError::LongStdin);
    }
    let text = String::from_utf8(text)
        .map_err(|error| ChatError::Stdin(io::Error::new(io::ErrorKind::InvalidData, error)))?;
    Ok(text.trim_end_matches(['\r', '\n']).to_owned())
}

async fn send(args: &ChatArgs) -> Result<u8, ChatError> {
    let mut attachments = Vec::with_capacity(args.files.len());
    for path in &args.files {
        attachments.push(attach(path).await?);
    }
    let text = text(args).await?;
    make(args.out.as_deref()).await?;
    let (reader, mut writer) = connect(args.socket.as_deref()).await?.into_split();
    let request = request(args, text, &attachments);
    let asks = request.asks();
    let (wait, waiting) = watch::channel(if args.listen {
        Wait::NothingOwed
    } else {
        Wait::Outcome
    });
    let interrupted = async {
        // A gateway that hung up may have said why first, so a failed write leaves the reading be.
        let sent = write(&mut writer, &request, attachments).await?;
        // Until the whole message is sent no turn exists, and Ctrl-C needs only to end this process.
        let interrupts = asks
            .then(|| signal(SignalKind::interrupt()))
            .transpose()
            .map_err(ChatError::Interrupts)?;
        // An open side tells the gateway that this command still listens after its answer. The
        // reply to a stop is lost if the side closes first.
        let closed = if args.listen || args.stop {
            Ok(())
        } else {
            writer.shutdown().await
        };
        if let Err(error) = sent.and(closed) {
            eprintln!("dekopon-gatewayd: could not send the whole message: {error}");
        }
        match interrupts {
            Some(mut interrupts) => {
                interrupts.recv().await;
                Ok::<_, ChatError>(interrupts)
            }
            None => std::future::pending().await,
        }
    };
    let mut answers = std::pin::pin!(
        Listener {
            out: args.out.as_deref(),
            code: (args.listen && !asks).then_some(0),
            ..Listener::new(args.json, waiting)
        }
        .listen(reader)
    );
    // Reading while sending ends a refused upload at the refusal.
    let mut interrupts = tokio::select! {
        interrupts = interrupted => interrupts?,
        code = &mut answers => return code,
    };
    wait.send_replace(Wait::Stopped);
    let stopping = async {
        if let Err(error) = stop(args).await {
            eprintln!(
                "dekopon-gatewayd: could not send the stop: {}",
                error_chain(&error)
            );
        }
    };
    let ending = async { tokio::join!(stopping, answers).1 };
    tokio::select! {
        ended = tokio::time::timeout(STOP_WAIT, ending) => ended.unwrap_or_else(|_elapsed| {
            eprintln!(
                "The gateway has not said that the work ended, so some may still run; --listen waits for it."
            );
            Ok(exit_code(Outcome::Stopped))
        }),
        _ = interrupts.recv() => Ok(exit_code(Outcome::Stopped)),
    }
}

async fn make(out: Option<&Path>) -> Result<(), ChatError> {
    let Some(out) = out else { return Ok(()) };
    tokio::fs::create_dir_all(out)
        .await
        .map_err(|source| ChatError::Out {
            path: out.to_owned(),
            source,
        })
}

// The message's own connection takes no more requests unless it listens, so a stop has its own.
async fn stop(args: &ChatArgs) -> Result<u8, ChatError> {
    let (reader, mut writer) = connect(args.socket.as_deref()).await?.into_split();
    let request = Request {
        stop: true,
        listen: false,
        ..request(args, None, &[])
    };
    write(&mut writer, &request, Vec::new())
        .await?
        .map_err(ChatError::Connection)?;
    Listener::new(args.json, watch::channel(Wait::Outcome).1)
        .listen(reader)
        .await
}

fn request(args: &ChatArgs, text: Option<String>, attachments: &[Attachment]) -> Request {
    Request {
        subject: args.subject.clone(),
        conversation: conversation(args.conversation.to_ascii_lowercase()),
        text,
        files: headers(attachments),
        stop: args.stop,
        listen: args.listen,
    }
}

fn headers(attachments: &[Attachment]) -> Vec<FileHeader> {
    attachments
        .iter()
        .map(|attachment| FileHeader {
            name: attachment.path.file_name().map_or_else(
                || "attachment".to_owned(),
                |name| name.to_string_lossy().into_owned(),
            ),
            bytes: attachment.bytes,
        })
        .collect()
}

async fn write(
    writer: &mut OwnedWriteHalf,
    request: &impl serde::Serialize,
    attachments: Vec<Attachment>,
) -> Result<io::Result<()>, ChatError> {
    let mut line = serde_json::to_vec(request)?;
    line.push(b'\n');
    if let Err(error) = writer.write_all(&line).await {
        return Ok(Err(error));
    }
    let mut chunk = vec![0; FILE_CHUNK_BYTES];
    for Attachment {
        path,
        mut file,
        bytes,
    } in attachments
    {
        let mut left = bytes;
        while left > 0 {
            let size = left.min(FILE_CHUNK_BYTES as u64);
            let chunk = &mut chunk[..size as usize];
            file.read_exact(chunk)
                .await
                .map_err(|source| ChatError::File {
                    path: path.clone(),
                    source,
                })?;
            left -= size;
            let mut line = serde_json::to_vec(&FileChunk {
                data: STANDARD.encode(chunk).into(),
            })?;
            line.push(b'\n');
            if let Err(error) = writer.write_all(&line).await {
                return Ok(Err(error));
            }
        }
    }
    Ok(Ok(()))
}

#[derive(Deserialize)]
struct GatewayLine {
    #[serde(rename = "traceId")]
    trace_id: Option<String>,
    progress: Option<Progress>,
    cancel: Option<Cancel>,
    reply: Option<String>,
    #[serde(default)]
    images: Vec<ReturnedFile>,
    outcome: Option<Outcome>,
    listen: Option<Listen>,
    call: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    late: bool,
}

#[derive(Deserialize)]
struct Listen {
    ended: bool,
}

#[derive(Deserialize)]
struct Progress {
    text: Option<String>,
}

#[derive(Deserialize)]
struct Cancel {
    acked: bool,
}

#[derive(Deserialize)]
struct ReturnedFile {
    filename: String,
    data: String,
}

#[derive(Clone, Copy)]
enum Wait {
    Outcome,
    NothingOwed,
    Stopped,
}

struct Listener<'a> {
    json: bool,
    out: Option<&'a Path>,
    trace: Option<String>,
    progress: String,
    replies: Vec<String>,
    unsaved: bool,
    wait: watch::Receiver<Wait>,
    // The exit code this command's own message earned, once known.
    code: Option<u8>,
}

impl Listener<'_> {
    const fn new(json: bool, wait: watch::Receiver<Wait>) -> Self {
        Self {
            json,
            out: None,
            trace: None,
            progress: String::new(),
            replies: Vec::new(),
            unsaved: false,
            wait,
            code: None,
        }
    }

    async fn listen(mut self, reader: OwnedReadHalf) -> Result<u8, ChatError> {
        let mut reader = tokio::io::BufReader::new(reader);
        let mut line = Vec::new();
        loop {
            line.clear();
            let read = reader.read_until(b'\n', &mut line).await;
            let ended = match read {
                Ok(0) if self.code.is_some() => Err(ChatError::Unheard),
                Ok(0) => Err(ChatError::Unfinished),
                Err(error) => Err(ChatError::Connection(error)),
                Ok(_) => self.take(&line).await,
            };
            match ended {
                Ok(None) => {}
                Ok(Some(code)) => return Ok(code),
                Err(error) => {
                    for reply in &self.replies {
                        eprintln!("{reply}");
                    }
                    return Err(error);
                }
            }
        }
    }

    async fn take(&mut self, line: &[u8]) -> Result<Option<u8>, ChatError> {
        if self.json {
            print(line).await?;
        }
        let line: GatewayLine = serde_json::from_slice(line).map_err(ChatError::Line)?;
        // A trace is named beside what it explains, and neither of these prints anything.
        if !self.json && line.call.is_none() && line.listen.is_none() {
            let progress = line.progress.and_then(|shown| shown.text);
            self.show(line.trace_id, line.late, progress);
        }
        for file in line.images {
            self.keep(file).await;
        }
        if line.cancel.is_some_and(|cancel| cancel.acked) {
            if !self.json {
                eprintln!("Asked the gateway to stop this conversation's turn.");
            }
            return Ok(Some(0));
        }
        if line.listen.is_some_and(|listen| listen.ended) {
            let code = match *self.wait.borrow() {
                Wait::Outcome | Wait::NothingOwed => self.code.unwrap_or(0),
                Wait::Stopped => exit_code(Outcome::Stopped),
            };
            return Ok(Some(code.max(self.unsaved.into())));
        }
        let Some(outcome) = line.outcome else {
            match line.reply {
                Some(_) if self.json => {}
                Some(reply) if line.late || self.code.is_some() => {
                    print(format!("{reply}\n").as_bytes()).await?;
                }
                reply => self.replies.extend(reply),
            }
            return Ok(None);
        };
        if !self.json {
            self.finish(outcome, line.reply).await?;
        }
        let code = exit_code(outcome).max(self.unsaved.into());
        let over = match outcome {
            Outcome::Refused | Outcome::Busy => true,
            Outcome::Answered
            | Outcome::Steered
            | Outcome::Failed
            | Outcome::Stopped
            | Outcome::TimedOut => match *self.wait.borrow() {
                Wait::Outcome | Wait::Stopped => true,
                Wait::NothingOwed => false,
            },
        };
        self.code = Some(code);
        Ok(over.then_some(code))
    }

    fn show(&mut self, trace: Option<String>, late: bool, progress: Option<String>) {
        if let Some(trace) = trace
            && self.trace.as_ref() != Some(&trace)
        {
            let whose = if late { "another turn's " } else { "" };
            eprintln!("{whose}trace {trace}");
            self.trace = Some(trace);
        }
        if let Some(progress) = progress
            && progress != self.progress
        {
            eprintln!("{progress}");
            self.progress = progress;
        }
    }

    fn explain(&self, outcome: Outcome) -> Option<&'static str> {
        match outcome {
            Outcome::Answered => None,
            Outcome::Steered => Some(match *self.wait.borrow() {
                Wait::Outcome | Wait::Stopped => {
                    "Joined the turn already running in this conversation. Its answer goes to the command that started it or, if nobody waits, to the next chat here; --listen waits for it."
                }
                Wait::NothingOwed => {
                    "Joined the turn already running in this conversation; waiting for its answer."
                }
            }),
            Outcome::Failed => {
                Some("The turn failed. Its trace id finds the cause in the gateway log.")
            }
            Outcome::Refused => Some(
                "The gateway refused this message. Its trace id finds the reason in the gateway log.",
            ),
            Outcome::Busy => Some("The gateway is full. Try again when a running turn has ended."),
            Outcome::Stopped => Some("The turn was stopped."),
            Outcome::TimedOut => {
                Some("The turn ran out of time. Ask for less, or raise the route's time limit.")
            }
        }
    }

    async fn finish(&mut self, outcome: Outcome, reason: Option<String>) -> Result<(), ChatError> {
        let replies = std::mem::take(&mut self.replies);
        if outcome == Outcome::Answered {
            for reply in replies {
                print(format!("{reply}\n").as_bytes()).await?;
            }
            return Ok(());
        }
        let explained = replies.is_empty() || outcome == Outcome::Steered;
        for reply in replies.into_iter().chain(reason.clone()) {
            eprintln!("{reply}");
        }
        if explained
            && reason.is_none()
            && let Some(explanation) = self.explain(outcome)
        {
            eprintln!("{explanation}");
        }
        Ok(())
    }

    // The turn is paid for and its answer may still come, so a file that cannot be kept is reported
    // and the wait goes on.
    async fn keep(&mut self, file: ReturnedFile) {
        let ReturnedFile { filename, data } = file;
        let name = safe_name(&filename);
        let Some(out) = self.out else {
            if !self.json {
                eprintln!("The agent sent {name}. Give --out DIR to save the files it sends.");
            }
            return;
        };
        match save(out.to_owned(), name.clone(), data).await {
            Ok(path) => eprintln!("saved {}", path.display()),
            Err(error) => {
                eprintln!("dekopon-gatewayd: could not save {name}: {error}");
                self.unsaved = true;
            }
        }
    }
}

async fn print(bytes: &[u8]) -> Result<(), ChatError> {
    let mut stdout = tokio::io::stdout();
    stdout.write_all(bytes).await.map_err(ChatError::Stdout)?;
    stdout.flush().await.map_err(ChatError::Stdout)
}

fn safe_name(filename: &str) -> String {
    let base = filename.rsplit(['/', '\\']).next().unwrap_or_default();
    let name: String = base.chars().filter(|c| !c.is_control()).collect();
    if name.trim_matches('.').is_empty() {
        return "file".to_owned();
    }
    name
}

async fn save(directory: PathBuf, name: String, data: String) -> io::Result<PathBuf> {
    dekopon_concurrency::offload(move || {
        let (path, mut file) = create(&directory, &name)?;
        let copied = io::copy(
            &mut DecoderReader::new(data.as_bytes(), &STANDARD),
            &mut file,
        );
        match copied {
            Ok(_) => Ok(path),
            Err(error) => Err(match std::fs::remove_file(&path) {
                Ok(()) => error,
                Err(left) => io::Error::other(format!(
                    "{error}; {} is incomplete and could not be removed: {left}",
                    path.display()
                )),
            }),
        }
    })
    .await
    .map_err(io::Error::other)?
}

fn create(directory: &Path, name: &str) -> io::Result<(PathBuf, std::fs::File)> {
    let shown = Path::new(name);
    let stem = shown.file_stem().unwrap_or_default().to_string_lossy();
    let suffix = shown.extension().map_or_else(String::new, |suffix| {
        format!(".{}", suffix.to_string_lossy())
    });
    let mut copy = 1_u32;
    loop {
        let path = if copy == 1 {
            directory.join(name)
        } else {
            directory.join(format!("{stem}-{copy}{suffix}"))
        };
        match std::fs::File::create_new(&path) {
            Ok(file) => return Ok((path, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => copy += 1,
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{safe_name, save};
    use dekopon_core::base64::{Engine as _, STANDARD};

    #[test]
    fn a_returned_name_cannot_leave_the_directory_it_is_saved_in() {
        for (sent, kept) in [
            ("../../.ssh/config", "config"),
            ("..", "file"),
            ("a/..", "file"),
            ("..\\x.png", "x.png"),
            ("", "file"),
            ("plot\u{1b}[2J.png", "plot[2J.png"),
        ] {
            assert_eq!(safe_name(sent), kept);
        }
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_saved_whole_leaves_nothing() {
        let out = crate::tests::temporary();
        let mut data = STANDARD.encode([7; 30_000]);
        data.push('!');
        assert!(
            save(out.path().to_owned(), "plot.png".to_owned(), data)
                .await
                .is_err()
        );
        assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn a_second_file_of_the_same_name_keeps_the_first() {
        let out = crate::tests::temporary();
        let mut saved = Vec::new();
        for bytes in [&b"one"[..], b"two"] {
            let path = save(
                out.path().to_owned(),
                "plot.png".to_owned(),
                STANDARD.encode(bytes),
            )
            .await
            .unwrap();
            saved.push((
                path.file_name().unwrap().to_owned(),
                std::fs::read(path).unwrap(),
            ));
        }
        assert_eq!(
            saved,
            [
                ("plot.png".into(), b"one".to_vec()),
                ("plot-2.png".into(), b"two".to_vec())
            ]
        );
    }
}
