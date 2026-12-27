use std::{
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use dekopon_core::{
    base64::{Engine as _, STANDARD},
    error_chain,
};
use serde::Deserialize;
use tokio::{
    io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    signal::unix::{SignalKind, signal},
};

use super::{
    gateways,
    wire::{
        FILE_CHUNK_BYTES, File, FileChunk, FileHeader, Line, MAX_LINE_BYTES, Message, Outcome,
        Place, Post, Read, Request,
    },
};
use crate::cli::{FauxlackCommand, FauxlackPlace, FauxlackPostArgs, FauxlackReadArgs};

const STOP_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
enum ClientError {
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
    #[error("the gateway sent an oversized line")]
    LongReply,
    #[error("the gateway sent more file bytes than it announced")]
    Overrun,
    #[error("could not create {}", path.display())]
    Out { path: PathBuf, source: io::Error },
    #[error("could not write the request")]
    Encode(#[from] serde_json::Error),
    #[error("the connection to the gateway broke")]
    Connection(#[source] io::Error),
    #[error("could not listen for Ctrl-C; the turn runs on")]
    Interrupts(#[source] io::Error),
    #[error(
        "the gateway closed the connection before the turn ended; look for the trace id in its log"
    )]
    Unfinished,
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

impl ClientError {
    const fn code(&self) -> u8 {
        match self {
            Self::NoFauxlack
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
            | Self::Unfinished
            | Self::LongReply
            | Self::Overrun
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

async fn connect(socket: Option<&Path>) -> Result<UnixStream, ClientError> {
    if let Some(path) = socket {
        return UnixStream::connect(path)
            .await
            .map_err(|source| ClientError::Connect {
                path: path.to_owned(),
                source,
            });
    }
    let mut found = gateways::fauxlacks(Path::new(gateways::GATEWAYS))
        .await
        .map_err(ClientError::Search)?;
    if found.len() > 1 {
        return Err(ClientError::SeveralGateways(found.into_keys().collect()));
    }
    found
        .pop_first()
        .map(|(_, stream)| stream)
        .ok_or(ClientError::NoFauxlack)
}

struct Attachment {
    path: PathBuf,
    file: tokio::fs::File,
    bytes: u64,
}

async fn attach(path: &Path) -> Result<Attachment, ClientError> {
    let failed = |source| ClientError::File {
        path: path.to_owned(),
        source,
    };
    // Opening a pipe with no writer never returns, so the kind is checked first.
    let metadata = tokio::fs::metadata(path).await.map_err(failed)?;
    if !metadata.is_file() {
        return Err(ClientError::NotAFile {
            path: path.to_owned(),
        });
    }
    Ok(Attachment {
        path: path.to_owned(),
        file: tokio::fs::File::open(path).await.map_err(failed)?,
        bytes: metadata.len(),
    })
}

async fn typed() -> Result<String, ClientError> {
    let mut text = Vec::new();
    let read = tokio::io::stdin()
        .take(MAX_LINE_BYTES as u64 + 1)
        .read_to_end(&mut text)
        .await
        .map_err(ClientError::Stdin)?;
    if read > MAX_LINE_BYTES {
        return Err(ClientError::LongStdin);
    }
    let text = String::from_utf8(text)
        .map_err(|error| ClientError::Stdin(io::Error::new(io::ErrorKind::InvalidData, error)))?;
    Ok(text.trim_end_matches(['\r', '\n']).to_owned())
}

async fn make(out: Option<&Path>) -> Result<(), ClientError> {
    let Some(out) = out else { return Ok(()) };
    tokio::fs::create_dir_all(out)
        .await
        .map_err(|source| ClientError::Out {
            path: out.to_owned(),
            source,
        })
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
    request: &Request,
    attachments: Vec<Attachment>,
) -> Result<io::Result<()>, ClientError> {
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
                .map_err(|source| ClientError::File {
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

async fn print(bytes: &[u8]) -> Result<(), ClientError> {
    let mut stdout = tokio::io::stdout();
    stdout.write_all(bytes).await.map_err(ClientError::Stdout)?;
    stdout.flush().await.map_err(ClientError::Stdout)
}

fn safe_name(filename: &str) -> String {
    let base = filename.rsplit(['/', '\\']).next().unwrap_or_default();
    let name: String = base.chars().filter(|c| !c.is_control()).collect();
    if name.trim_matches('.').is_empty() {
        return "file".to_owned();
    }
    name
}

fn publish(mut staged: tempfile::TempPath, directory: &Path, name: &str) -> io::Result<PathBuf> {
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
        match staged.persist_noclobber(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => {
                staged = error.path;
                copy += 1;
            }
            Err(error) => return Err(error.error),
        }
    }
}

pub async fn run(command: &FauxlackCommand) -> u8 {
    let ended = match command {
        FauxlackCommand::Post(args) => post(args).await,
        FauxlackCommand::Read(args) => read(args).await,
    };
    ended.unwrap_or_else(|error| {
        eprintln!("dekopon-gatewayd: {}", error_chain(&error));
        error.code()
    })
}

fn place(place: &FauxlackPlace) -> Place {
    Place {
        server: place.server.clone(),
        id: place.place.clone(),
        thread: place.thread.clone(),
    }
}

async fn read(args: &FauxlackReadArgs) -> Result<u8, ClientError> {
    let out = args.place.out.as_deref();
    make(out).await?;
    let (reader, mut writer) = connect(args.place.socket.as_deref()).await?.into_split();
    let request = Request::Read(Read {
        place: place(&args.place),
        contents: out.is_some(),
    });
    write(&mut writer, &request, Vec::new())
        .await?
        .map_err(ClientError::Connection)?;
    let mut lines = Lines::new(reader, out);
    let mut shown = 0;
    loop {
        match lines.next().await? {
            Line::Message(message) => {
                shown += 1;
                print(rendered(&message).as_bytes()).await?;
                if out.is_some() {
                    lines.files(message.files, &message.name).await?;
                }
            }
            Line::Refused { reason, outcome } => {
                eprintln!("{reason}");
                return Ok(exit_code(outcome));
            }
            Line::Shown => {
                if shown == 0 {
                    eprintln!("Nothing has been posted here since the gateway started.");
                }
                return Ok(lines.unsaved.into());
            }
            Line::Posted { .. } | Line::Call { .. } | Line::Ended { .. } => {}
        }
    }
}

fn rendered(message: &Message) -> String {
    let begins = message
        .thread
        .as_ref()
        .is_none_or(|thread| *thread == message.id);
    let indent = if begins { "" } else { "  " };
    let mut lines = message.text.lines();
    let mut text = format!(
        "{indent}{} {} ({}): {}\n",
        message.id,
        message.name,
        message.author,
        lines.next().unwrap_or_default()
    );
    let files = message
        .files
        .iter()
        .map(|file| format!("[file {}, {}, {} bytes]", file.name, file.mime, file.bytes));
    let context = message.context.iter().map(|context| format!("[{context}]"));
    for line in lines.map(ToOwned::to_owned).chain(files).chain(context) {
        text.push_str(&format!("{indent}    {line}\n"));
    }
    text
}

async fn post(args: &FauxlackPostArgs) -> Result<u8, ClientError> {
    let mut attachments = Vec::with_capacity(args.files.len());
    for path in &args.files {
        attachments.push(attach(path).await?);
    }
    let text = match args.message.as_deref() {
        Some(message) if message != "-" => message.to_owned(),
        // Without a person or a place the gateway only lists them, so no text is waited for.
        None if !args.files.is_empty() || args.from.is_none() || args.place.place.is_none() => {
            String::new()
        }
        Some(_) | None => typed().await?,
    };
    let out = args.place.out.as_deref();
    make(out).await?;
    let (reader, mut writer) = connect(args.place.socket.as_deref()).await?.into_split();
    let request = Request::Post(Post {
        from: args.from.clone(),
        place: place(&args.place),
        text,
        files: headers(&attachments),
        contents: out.is_some(),
    });
    // A gateway that hung up may have said why first, so a failed write leaves the reading be.
    let sent = write(&mut writer, &request, attachments).await?;
    // Until the whole message is sent no turn exists, and Ctrl-C needs only to end this process.
    let mut interrupts = signal(SignalKind::interrupt()).map_err(ClientError::Interrupts)?;
    let mut traces = Vec::new();
    let ended = {
        let mut answers = std::pin::pin!(answers(Lines::new(reader, out), &mut traces));
        tokio::select! {
            ended = &mut answers => ended,
            _ = interrupts.recv() => {
                let stop = async {
                    let mut line = serde_json::to_vec(&Request::Stop)?;
                    line.push(b'\n');
                    writer.write_all(&line).await.map_err(ClientError::Connection)
                };
                match stop.await {
                    Ok(()) => eprintln!("Asked the gateway to stop this turn."),
                    Err(error) => eprintln!(
                        "dekopon-gatewayd: could not send the stop: {}",
                        error_chain(&error)
                    ),
                }
                tokio::select! {
                    ended = tokio::time::timeout(STOP_WAIT, answers) => {
                        ended.unwrap_or_else(|_elapsed| {
                            eprintln!(
                                "The gateway has not said that the turn ended, so it may still run."
                            );
                            Ok(exit_code(Outcome::Stopped))
                        })
                    }
                    _ = interrupts.recv() => Ok(exit_code(Outcome::Stopped)),
                }
            }
        }
    };
    for trace in traces {
        eprintln!("trace {trace}");
    }
    match (ended, sent) {
        (Err(ClientError::Unfinished), Err(error)) => Err(ClientError::Connection(error)),
        (ended, _) => ended,
    }
}

async fn answers(mut lines: Lines<'_>, traces: &mut Vec<String>) -> Result<u8, ClientError> {
    let mut code = 0;
    let mut running = 0;
    loop {
        match lines.next().await? {
            Line::Posted {
                id,
                place,
                thread,
                turns,
                note,
            } => {
                match thread {
                    Some(thread) => eprintln!("posted {id} in {place}, thread {thread}"),
                    None => eprintln!("posted {id} in {place}"),
                }
                if let Some(note) = note {
                    eprintln!("{note}");
                }
                running = turns.len();
                traces.extend(turns.into_iter().map(|turn| turn.trace));
            }
            Line::Call { agent, call } => {
                let step = Step::deserialize(call).map_err(ClientError::Line)?;
                eprintln!("{agent} {step}");
            }
            Line::Message(message) => {
                print(format!("{}\n", message.text).as_bytes()).await?;
                lines.files(message.files, &message.name).await?;
            }
            Line::Ended { outcome, reason } => {
                if let Some(said) = reason.as_deref().or(explained(outcome)) {
                    eprintln!("{said}");
                }
                code = code.max(exit_code(outcome));
                running -= 1;
            }
            Line::Refused { reason, outcome } => {
                eprintln!("{reason}");
                return Ok(exit_code(outcome));
            }
            Line::Shown => {}
        }
        if running == 0 {
            return Ok(code.max(lines.unsaved.into()));
        }
    }
}

const fn explained(outcome: Outcome) -> Option<&'static str> {
    match outcome {
        Outcome::Answered => None,
        Outcome::Steered => Some(
            "Joined the turn already running here. Its answer goes to the command that started it, and `fauxlack read` shows it.",
        ),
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

#[derive(Deserialize)]
#[serde(tag = "state", rename_all = "lowercase")]
enum Step {
    Started { id: u32, command: String },
    Done { id: u32, exit: u8, ms: u64 },
    Cancelled { id: u32, ms: u64 },
}

impl std::fmt::Display for Step {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Started { id, command } => write!(formatter, "runs [{id}] {command}"),
            Self::Done { id, exit, ms } => write!(formatter, "ended [{id}] exit {exit}, {ms} ms"),
            Self::Cancelled { id, ms } => write!(formatter, "cancelled [{id}], {ms} ms"),
        }
    }
}

struct Lines<'a> {
    reader: BufReader<OwnedReadHalf>,
    out: Option<&'a Path>,
    unsaved: bool,
}

impl<'a> Lines<'a> {
    fn new(reader: OwnedReadHalf, out: Option<&'a Path>) -> Self {
        Self {
            reader: BufReader::new(reader),
            out,
            unsaved: false,
        }
    }

    async fn line(&mut self) -> Result<Vec<u8>, ClientError> {
        let mut line = Vec::new();
        let limit = 6 * MAX_LINE_BYTES;
        match (&mut self.reader)
            .take(limit as u64 + 1)
            .read_until(b'\n', &mut line)
            .await
        {
            Ok(n) if n > limit => Err(ClientError::LongReply),
            Ok(0) => Err(ClientError::Unfinished),
            Ok(_) => Ok(line),
            Err(error) => Err(ClientError::Connection(error)),
        }
    }

    async fn next(&mut self) -> Result<Line, ClientError> {
        serde_json::from_slice(&self.line().await?).map_err(ClientError::Line)
    }

    async fn files(&mut self, files: Vec<File>, from: &str) -> Result<(), ClientError> {
        for file in files {
            let name = safe_name(&file.name);
            let Some(out) = self.out else {
                eprintln!("{from} sent {name}. Give --out DIR to save the files.");
                continue;
            };
            match self.save(out, &name, file.bytes).await? {
                Ok(path) => eprintln!("saved {}", path.display()),
                Err(error) => {
                    eprintln!("dekopon-gatewayd: could not save {name}: {error}");
                    self.unsaved = true;
                }
            }
        }
        Ok(())
    }

    // The bytes of a file that cannot be kept are still read, so the lines after them are too.
    async fn save(
        &mut self,
        out: &Path,
        name: &str,
        bytes: u64,
    ) -> Result<io::Result<PathBuf>, ClientError> {
        let directory = out.to_owned();
        let mut saved =
            dekopon_concurrency::offload(move || tempfile::NamedTempFile::new_in(directory))
                .await
                .map_err(io::Error::other)
                .flatten()
                .map(|file| {
                    let (file, path) = file.into_parts();
                    (path, tokio::fs::File::from_std(file))
                });
        self.copy(&mut saved, bytes).await?;
        let (path, file) = match saved {
            Ok(pair) => pair,
            Err(error) => return Ok(Err(error)),
        };
        drop(file);
        let (directory, name) = (out.to_owned(), name.to_owned());
        Ok(
            dekopon_concurrency::offload(move || publish(path, &directory, &name))
                .await
                .map_err(io::Error::other)
                .flatten(),
        )
    }

    async fn copy(
        &mut self,
        saved: &mut io::Result<(tempfile::TempPath, tokio::fs::File)>,
        bytes: u64,
    ) -> Result<(), ClientError> {
        let mut left = bytes;
        while left > 0 {
            let line = self.line().await?;
            let chunk: FileChunk<'_> = serde_json::from_slice(&line).map_err(ClientError::Line)?;
            let chunk = STANDARD
                .decode(chunk.data.as_ref())
                .map_err(|error| ClientError::Connection(io::Error::other(error)))?;
            left = left
                .checked_sub(chunk.len() as u64)
                .ok_or(ClientError::Overrun)?;
            if let Ok((_, file)) = saved
                && let Err(error) = file.write_all(&chunk).await
            {
                *saved = Err(error);
            }
        }
        if let Ok((_, file)) = saved
            && let Err(error) = file.flush().await
        {
            *saved = Err(error);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{ClientError, File, Lines, safe_name};
    use tokio::{io::AsyncWriteExt as _, net::UnixStream};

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
    async fn an_oversized_reply_is_refused_before_the_newline() {
        let (ours, mut gateway) = UnixStream::pair().unwrap();
        let mut lines = Lines::new(ours.into_split().0, None);
        let bytes = vec![b'x'; 6 * super::MAX_LINE_BYTES + 1];
        let (sent, reply) = tokio::join!(gateway.write_all(&bytes), async {
            tokio::time::timeout(std::time::Duration::from_secs(5), lines.line())
                .await
                .unwrap()
        });
        sent.unwrap();
        assert!(matches!(reply, Err(ClientError::LongReply)));
    }

    #[tokio::test]
    async fn a_file_the_gateway_stops_sending_halfway_leaves_nothing() {
        let out = crate::tests::temporary();
        let (ours, mut gateway) = UnixStream::pair().unwrap();
        gateway.write_all(b"{\"data\":\"YQ==\"}\n").await.unwrap();
        drop(gateway);
        let mut lines = Lines::new(ours.into_split().0, Some(out.path()));
        let file = File {
            name: "plot.png".to_owned(),
            mime: "image/png".to_owned(),
            bytes: 2,
        };
        assert!(matches!(
            lines.files(vec![file], "dekopon").await,
            Err(ClientError::Unfinished)
        ));
        assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn a_bad_last_chunk_leaves_no_file_inside_or_outside_the_destination() {
        let root = crate::tests::temporary();
        let out = root.path().join("saved");
        std::fs::create_dir(&out).unwrap();
        for last in ["!", "YmM="] {
            let (ours, mut gateway) = UnixStream::pair().unwrap();
            for data in ["YQ==", last] {
                gateway
                    .write_all(format!("{{\"data\":\"{data}\"}}\n").as_bytes())
                    .await
                    .unwrap();
            }
            drop(gateway);
            let mut lines = Lines::new(ours.into_split().0, Some(&out));
            let file = File {
                name: "../plot.png".into(),
                mime: "image/png".into(),
                bytes: 2,
            };
            let error = lines.files(vec![file], "dekopon").await.unwrap_err();
            if last == "!" {
                assert!(matches!(error, ClientError::Connection(_)));
            } else {
                assert!(matches!(error, ClientError::Overrun));
            }
            assert!(!root.path().join("plot.png").exists());
            assert_eq!(std::fs::read_dir(&out).unwrap().count(), 0);
        }
    }
}
