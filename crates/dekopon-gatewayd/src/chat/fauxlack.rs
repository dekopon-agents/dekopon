use std::{
    io,
    path::{Path, PathBuf},
};

use dekopon_core::{
    base64::{Engine as _, STANDARD},
    error_chain,
};
use serde::Deserialize;
use tokio::{
    io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader},
    net::{UnixStream, unix::OwnedReadHalf},
    signal::unix::{SignalKind, signal},
};

use super::{
    ChatError, STOP_WAIT, attach, create, exit_code, gateways, headers, make, only, print,
    safe_name, typed, write,
};
use crate::{
    cli::{FauxlackCommand, FauxlackPlace, FauxlackPostArgs, FauxlackReadArgs},
    fauxlack::wire::{File, Line, Message, Place, Post, Read, Request},
    transport::local::wire::{FileChunk, Outcome},
};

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

async fn connect(socket: Option<&Path>) -> Result<UnixStream, ChatError> {
    if socket.is_some() {
        return super::connect(socket).await;
    }
    let found = gateways::fauxlacks(Path::new(gateways::GATEWAYS))
        .await
        .map_err(ChatError::Search)?;
    only(found)?.ok_or(ChatError::NoFauxlack)
}

fn place(place: &FauxlackPlace) -> Place {
    Place {
        server: place.server.clone(),
        id: place.place.clone(),
        thread: place.thread.clone(),
    }
}

async fn read(args: &FauxlackReadArgs) -> Result<u8, ChatError> {
    let out = args.place.out.as_deref();
    make(out).await?;
    let (reader, mut writer) = connect(args.place.socket.as_deref()).await?.into_split();
    let request = Request::Read(Read {
        place: place(&args.place),
        contents: out.is_some(),
    });
    write(&mut writer, &request, Vec::new())
        .await?
        .map_err(ChatError::Connection)?;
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

async fn post(args: &FauxlackPostArgs) -> Result<u8, ChatError> {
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
    let mut interrupts = signal(SignalKind::interrupt()).map_err(ChatError::Interrupts)?;
    let mut traces = Vec::new();
    let ended = {
        let mut answers = std::pin::pin!(answers(Lines::new(reader, out), &mut traces));
        tokio::select! {
            ended = &mut answers => ended,
            _ = interrupts.recv() => {
                let stop = async {
                    let mut line = serde_json::to_vec(&Request::Stop)?;
                    line.push(b'\n');
                    writer.write_all(&line).await.map_err(ChatError::Connection)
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
        (Err(ChatError::Unfinished), Err(error)) => Err(ChatError::Connection(error)),
        (ended, _) => ended,
    }
}

async fn answers(mut lines: Lines<'_>, traces: &mut Vec<String>) -> Result<u8, ChatError> {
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
                let step = Step::deserialize(call).map_err(ChatError::Line)?;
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

    async fn line(&mut self) -> Result<Vec<u8>, ChatError> {
        let mut line = Vec::new();
        match self.reader.read_until(b'\n', &mut line).await {
            Ok(0) => Err(ChatError::Unfinished),
            Ok(_) => Ok(line),
            Err(error) => Err(ChatError::Connection(error)),
        }
    }

    async fn next(&mut self) -> Result<Line, ChatError> {
        serde_json::from_slice(&self.line().await?).map_err(ChatError::Line)
    }

    async fn files(&mut self, files: Vec<File>, from: &str) -> Result<(), ChatError> {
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
    ) -> Result<io::Result<PathBuf>, ChatError> {
        let (directory, name) = (out.to_owned(), name.to_owned());
        let created = dekopon_concurrency::offload(move || create(&directory, &name)).await;
        let mut saved = created
            .map_err(io::Error::other)
            .flatten()
            .map(|(path, file)| (path, tokio::fs::File::from_std(file)));
        let begun = saved.as_ref().ok().map(|(path, _)| path.clone());
        let copied = self.copy(&mut saved, bytes).await;
        if let Some(path) = begun
            && (copied.is_err() || saved.is_err())
            && let Err(error) = tokio::fs::remove_file(&path).await
        {
            eprintln!(
                "dekopon-gatewayd: {} is incomplete and could not be removed: {error}",
                path.display()
            );
        }
        copied?;
        Ok(saved.map(|(path, _)| path))
    }

    async fn copy(
        &mut self,
        saved: &mut io::Result<(PathBuf, tokio::fs::File)>,
        bytes: u64,
    ) -> Result<(), ChatError> {
        let mut left = bytes;
        while left > 0 {
            let line = self.line().await?;
            let chunk: FileChunk<'_> = serde_json::from_slice(&line).map_err(ChatError::Line)?;
            let chunk = STANDARD
                .decode(chunk.data.as_ref())
                .map_err(|error| ChatError::Connection(io::Error::other(error)))?;
            left = left.saturating_sub(chunk.len() as u64);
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
    use super::Lines;
    use crate::{chat::ChatError, fauxlack::wire::File};
    use tokio::{io::AsyncWriteExt as _, net::UnixStream};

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
            Err(ChatError::Unfinished)
        ));
        assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
    }
}
