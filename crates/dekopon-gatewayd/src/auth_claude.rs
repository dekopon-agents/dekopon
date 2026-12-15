use std::{
    fs::{self, Permissions},
    io::{self, PipeReader, Write as _},
    os::{fd::OwnedFd, unix::fs::PermissionsExt as _},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus},
};

use dekopon_core::{OffloadError, Redacted, offload};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fs::{Mode, OFlags},
    io::{Errno, FdFlags},
    pty::OpenptFlags,
    termios::Winsize,
};
use tempfile::{NamedTempFile, TempDir};
use thiserror::Error;

use crate::auth_result::ModelAuthStatus;

const TOKEN_PREFIX: &str = "sk-ant-oat01-";
// The broker refuses a secureFile token over 16 KiB (MAX_BOOTSTRAP_TOKEN_BYTES in dekopon-brokerd).
const MAX_TOKEN_BYTES: usize = 16 * 1024;
const MAX_ADDRESSES: usize = 8;
// Wide enough that the CLI's renderer never wraps the address or the token across lines.
const TERMINAL: Winsize = Winsize {
    ws_row: 48,
    ws_col: 1024,
    ws_xpixel: 0,
    ws_ypixel: 0,
};
const TICK: Timespec = Timespec {
    tv_sec: 0,
    tv_nsec: 100_000_000,
};
const CODE_PROMPT: &str = "If the browser shows a code, paste it here and press Enter.";

#[derive(Debug, Error)]
pub enum ClaudeLoginError {
    #[error("the token file's directory {} does not exist", .path.display())]
    MissingDirectory { path: PathBuf },
    #[error("could not prepare a private file in {}", .path.display())]
    Stage {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("could not create a private CLAUDE_CONFIG_DIR")]
    ConfigDirectory(#[source] io::Error),
    #[error("could not set up a terminal for `claude setup-token`")]
    Terminal(#[source] io::Error),
    #[error("could not start `claude setup-token`; is Claude Code's `claude` on PATH?")]
    Start(#[source] io::Error),
    #[error("lost contact with `claude setup-token`")]
    Relay(#[source] io::Error),
    #[error("the `claude setup-token` session stopped unexpectedly")]
    Session(#[source] OffloadError),
    #[error("interrupted: `claude setup-token` was stopped and nothing was written")]
    Interrupted,
    #[error("`claude setup-token` ended with {status}; nothing was written")]
    Exited { status: ExitStatus },
    #[error("no token found in what `claude setup-token` printed; nothing was written")]
    NoToken,
    #[error("more than one token found in what `claude setup-token` printed; nothing was written")]
    SeveralTokens,
    #[error(
        "the token `claude setup-token` printed is over {MAX_TOKEN_BYTES} bytes, which the broker refuses; nothing was written"
    )]
    TokenTooLarge,
    #[error("could not write the token to {}", .path.display())]
    Write {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

pub(crate) async fn login(token_file: &Path) -> Result<ModelAuthStatus, ClaudeLoginError> {
    let staged = stage(token_file)?;
    let config = tempfile::Builder::new()
        .prefix("dekopon-claude-")
        .tempdir()
        .map_err(ClaudeLoginError::ConfigDirectory)?;
    let (cancel, mut interrupt) = io::pipe().map_err(ClaudeLoginError::Terminal)?;
    let config_path = config.path().to_path_buf();
    let mut session = offload(move || converse(&config_path, &cancel));
    let joined = tokio::select! {
        joined = &mut session => joined,
        signal = tokio::signal::ctrl_c() => {
            match signal {
                Ok(()) => {
                    if let Err(error) = interrupt.write_all(b"\0") {
                        tracing::warn!(error = %error, "could not stop `claude setup-token`");
                    }
                }
                Err(error) => tracing::warn!(error = %error, "could not listen for Ctrl-C"),
            }
            session.await
        }
    };
    remove_config(config);
    let token = joined.map_err(ClaudeLoginError::Session)??.token()?;
    commit(staged, &token, token_file)?;
    Ok(ModelAuthStatus::claude(token_file))
}

fn stage(token_file: &Path) -> Result<NamedTempFile, ClaudeLoginError> {
    let directory = match token_file.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        Some(_) | None => Path::new("."),
    };
    tempfile::Builder::new()
        .prefix(".dekopon-claude-token-")
        .permissions(Permissions::from_mode(0o600))
        .tempfile_in(directory)
        .map_err(|source| {
            let path = directory.to_path_buf();
            if source.kind() == io::ErrorKind::NotFound {
                ClaudeLoginError::MissingDirectory { path }
            } else {
                ClaudeLoginError::Stage { path, source }
            }
        })
}

fn commit(
    mut staged: NamedTempFile,
    token: &Redacted<String>,
    token_file: &Path,
) -> Result<(), ClaudeLoginError> {
    let failed = |source| ClaudeLoginError::Write {
        path: token_file.to_path_buf(),
        source,
    };
    staged
        .write_all(token.expose().as_bytes())
        .and_then(|()| staged.as_file().sync_all())
        .map_err(failed)?;
    staged
        .persist(token_file)
        .map(drop)
        .map_err(|error| failed(error.error))
}

fn remove_config(config: TempDir) {
    let mut left = Vec::new();
    if let Err(error) = list_files(config.path(), Path::new(""), &mut left) {
        tracing::warn!(error = %error, "could not list what `claude` left in its CLAUDE_CONFIG_DIR");
    }
    if !left.is_empty() {
        left.sort();
        let names = left
            .iter()
            .map(|name| format!("{:?}", name.display().to_string()))
            .collect::<Vec<_>>()
            .join(", ");
        if let Err(error) = writeln!(
            io::stderr(),
            "`claude` left files in its private CLAUDE_CONFIG_DIR, now removed: {names}"
        ) {
            tracing::warn!(error = %error, "could not name the files `claude` left");
        }
    }
    let path = config.path().to_path_buf();
    if let Err(error) = config.close() {
        tracing::warn!(
            directory = %path.display(),
            error = %error,
            "could not remove the private CLAUDE_CONFIG_DIR"
        );
    }
}

fn list_files(root: &Path, relative: &Path, left: &mut Vec<PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(root.join(relative))? {
        let entry = entry?;
        let name = relative.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            list_files(root, &name, left)?;
        } else {
            left.push(name);
        }
    }
    Ok(())
}

struct Transcript {
    status: ExitStatus,
    tokens: Tokens,
}

impl Transcript {
    fn token(self) -> Result<Redacted<String>, ClaudeLoginError> {
        if !self.status.success() {
            return Err(ClaudeLoginError::Exited {
                status: self.status,
            });
        }
        match self.tokens {
            Tokens::None => Err(ClaudeLoginError::NoToken),
            Tokens::One(token) => Ok(token),
            Tokens::Oversized => Err(ClaudeLoginError::TokenTooLarge),
            Tokens::Several => Err(ClaudeLoginError::SeveralTokens),
        }
    }
}

fn converse(config: &Path, cancel: &PipeReader) -> Result<Transcript, ClaudeLoginError> {
    let (controller, terminal) = open_terminal().map_err(ClaudeLoginError::Terminal)?;
    let mut child = start(config, terminal)?;
    let mut scanner = Scanner::default();
    match relay(&mut child, &controller, cancel, &mut scanner) {
        Ok(Ending::Exited(status)) => Ok(Transcript {
            status,
            tokens: scanner.tokens,
        }),
        Ok(Ending::Cancelled) => {
            stop(&mut child);
            Err(ClaudeLoginError::Interrupted)
        }
        Err(error) => {
            stop(&mut child);
            Err(error)
        }
    }
}

fn open_terminal() -> io::Result<(OwnedFd, OwnedFd)> {
    let controller = rustix::pty::openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY)?;
    rustix::io::fcntl_setfd(&controller, FdFlags::CLOEXEC)?;
    rustix::pty::grantpt(&controller)?;
    rustix::pty::unlockpt(&controller)?;
    let name = rustix::pty::ptsname(&controller, Vec::new())?;
    let terminal = rustix::fs::open(
        name.as_c_str(),
        OFlags::RDWR | OFlags::NOCTTY | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    rustix::termios::tcsetwinsize(&terminal, TERMINAL)?;
    Ok((controller, terminal))
}

fn start(config: &Path, terminal: OwnedFd) -> Result<Child, ClaudeLoginError> {
    let input = terminal.try_clone().map_err(ClaudeLoginError::Terminal)?;
    let output = terminal.try_clone().map_err(ClaudeLoginError::Terminal)?;
    Command::new("claude")
        .arg("setup-token")
        .env("CLAUDE_CONFIG_DIR", config)
        .stdin(input)
        .stdout(output)
        .stderr(terminal)
        .spawn()
        .map_err(ClaudeLoginError::Start)
}

fn stop(child: &mut Child) {
    if let Err(error) = child.kill() {
        tracing::debug!(error = %error, "`claude setup-token` had already ended");
    }
    if let Err(error) = child.wait() {
        tracing::warn!(error = %error, "could not reap `claude setup-token`");
    }
}

enum Ending {
    Exited(ExitStatus),
    Cancelled,
}

fn relay(
    child: &mut Child,
    controller: &OwnedFd,
    cancel: &PipeReader,
    scanner: &mut Scanner,
) -> Result<Ending, ClaudeLoginError> {
    let stdin = io::stdin();
    let mut reading_child = true;
    let mut reading_stdin = true;
    let mut buffer = [0_u8; 4096];
    loop {
        let exited = child.try_wait().map_err(ClaudeLoginError::Relay)?;
        let timeout = match exited {
            Some(_) => Timespec::default(),
            None => TICK,
        };
        let mut fds = vec![PollFd::new(cancel, PollFlags::IN)];
        if reading_child {
            fds.push(PollFd::new(controller, PollFlags::IN));
        }
        if reading_stdin {
            fds.push(PollFd::new(&stdin, PollFlags::IN));
        }
        match poll(&mut fds, Some(&timeout)) {
            Ok(_) => {}
            Err(Errno::INTR) => continue,
            Err(error) => return Err(ClaudeLoginError::Relay(error.into())),
        }
        let mut ready = fds.iter().map(|fd| !fd.revents().is_empty());
        let cancelled = ready.next().unwrap_or(false);
        let child_ready = reading_child && ready.next().unwrap_or(false);
        let stdin_ready = reading_stdin && ready.next().unwrap_or(false);
        drop(fds);
        if cancelled {
            return Ok(Ending::Cancelled);
        }
        if child_ready {
            match rustix::io::read(controller, &mut buffer) {
                Ok(0) | Err(Errno::IO) => reading_child = false,
                Ok(read) => show(scanner.feed(buffer.get(..read).unwrap_or_default()))?,
                Err(Errno::INTR | Errno::AGAIN) => {}
                Err(error) => return Err(ClaudeLoginError::Relay(error.into())),
            }
        }
        if stdin_ready {
            match rustix::io::read(&stdin, &mut buffer) {
                Ok(0) => reading_stdin = false,
                Ok(read) => forward(controller, buffer.get_mut(..read).unwrap_or_default())?,
                Err(Errno::INTR | Errno::AGAIN) => {}
                Err(error) => return Err(ClaudeLoginError::Relay(error.into())),
            }
        }
        if let Some(status) = exited
            && !child_ready
        {
            return Ok(Ending::Exited(status));
        }
    }
}

fn show(addresses: Vec<String>) -> Result<(), ClaudeLoginError> {
    let mut stderr = io::stderr().lock();
    for address in addresses {
        writeln!(stderr, "Sign in to Claude at {address}\n{CODE_PROMPT}")
            .map_err(ClaudeLoginError::Relay)?;
    }
    Ok(())
}

// The child's terminal may be in raw mode, where Enter arrives as a carriage return.
fn forward(controller: &OwnedFd, typed: &mut [u8]) -> Result<(), ClaudeLoginError> {
    for byte in typed.iter_mut() {
        if *byte == b'\n' {
            *byte = b'\r';
        }
    }
    let mut rest: &[u8] = typed;
    while !rest.is_empty() {
        match rustix::io::write(controller, rest) {
            Ok(written) => rest = rest.get(written..).unwrap_or_default(),
            Err(Errno::INTR) => {}
            Err(error) => return Err(ClaudeLoginError::Relay(error.into())),
        }
    }
    Ok(())
}

#[derive(Debug, Default)]
enum Tokens {
    #[default]
    None,
    One(Redacted<String>),
    Oversized,
    Several,
}

#[derive(Debug, Default)]
enum Escape {
    #[default]
    Text,
    Started,
    Control,
    String,
    StringEnding,
}

#[derive(Debug, Default)]
struct Scanner {
    escape: Escape,
    word: String,
    overlong: bool,
    addresses: Vec<String>,
    tokens: Tokens,
}

impl Scanner {
    fn feed(&mut self, bytes: &[u8]) -> Vec<String> {
        let mut fresh = Vec::new();
        for &byte in bytes {
            self.escape = match self.escape {
                Escape::Text if byte == 0x1b => {
                    self.end_word(&mut fresh);
                    Escape::Started
                }
                Escape::Text if byte.is_ascii_graphic() => {
                    if self.word.len() < MAX_TOKEN_BYTES {
                        self.word.push(char::from(byte));
                    } else {
                        self.overlong = true;
                    }
                    Escape::Text
                }
                Escape::Text => {
                    self.end_word(&mut fresh);
                    Escape::Text
                }
                Escape::Started => match byte {
                    b'[' => Escape::Control,
                    b']' | b'P' | b'X' | b'^' | b'_' => Escape::String,
                    _ => Escape::Text,
                },
                Escape::Control => match byte {
                    0x20..=0x3f => Escape::Control,
                    _ => Escape::Text,
                },
                Escape::String => match byte {
                    0x07 => Escape::Text,
                    0x1b => Escape::StringEnding,
                    _ => Escape::String,
                },
                Escape::StringEnding => match byte {
                    b'\\' => Escape::Text,
                    _ => Escape::String,
                },
            };
        }
        fresh
    }

    fn end_word(&mut self, fresh: &mut Vec<String>) {
        let word = std::mem::take(&mut self.word);
        let overlong = std::mem::replace(&mut self.overlong, false);
        if word.starts_with(TOKEN_PREFIX) {
            self.tokens = match (std::mem::take(&mut self.tokens), overlong) {
                (Tokens::None, false) => Tokens::One(Redacted::new(word)),
                (Tokens::None, true) => Tokens::Oversized,
                (Tokens::One(seen), false) if *seen.expose() == word => Tokens::One(seen),
                (Tokens::Oversized, true) => Tokens::Oversized,
                (Tokens::One(_) | Tokens::Oversized | Tokens::Several, _) => Tokens::Several,
            };
        } else if word.starts_with("https://")
            && !overlong
            && self.addresses.len() < MAX_ADDRESSES
            && !self.addresses.contains(&word)
        {
            self.addresses.push(word.clone());
            fresh.push(word);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ClaudeLoginError, MAX_TOKEN_BYTES, Scanner, Tokens, Transcript};
    use std::{os::unix::process::ExitStatusExt as _, process::ExitStatus};

    const TOKEN: &str = "sk-ant-oat01-made-up-token-do-not-use";

    fn scan(chunks: &[&[u8]]) -> (Scanner, Vec<String>) {
        let mut scanner = Scanner::default();
        let mut shown = Vec::new();
        for chunk in chunks {
            shown.extend(scanner.feed(chunk));
        }
        shown.extend(scanner.feed(b"\n"));
        (scanner, shown)
    }

    fn outcome(chunks: &[&[u8]]) -> Result<String, ClaudeLoginError> {
        let (scanner, _) = scan(chunks);
        Transcript {
            status: ExitStatus::from_raw(0),
            tokens: scanner.tokens,
        }
        .token()
        .map(dekopon_core::Redacted::into_inner)
    }

    #[test]
    fn a_hyperlinked_address_is_shown_once_without_its_escapes() {
        let frame: &[u8] = b"Use the URL\x1b[35Gbelow\r\r\n\x1b]8;id=1;https://sign-in.example.test/target?state=x\x07\x1b[38;5;246mhttps://sign-in.example.test/a?b=c\x1b[39m\x1b]8;;\x07\r\n";
        let (_, shown) = scan(&[frame, frame]);
        assert_eq!(shown, ["https://sign-in.example.test/a?b=c"]);
    }

    #[test]
    fn a_token_split_across_reads_and_redrawn_is_one_token() {
        let (first, second) = TOKEN.split_at(20);
        let redraw = format!("\x1b[2G{TOKEN}\x1b[39m\r\n");
        assert_eq!(
            outcome(&[
                b"token:\r\n",
                first.as_bytes(),
                second.as_bytes(),
                redraw.as_bytes()
            ])
            .unwrap(),
            TOKEN
        );
    }

    #[test]
    fn two_different_tokens_are_refused() {
        let output = format!("{TOKEN}\n{TOKEN}2\n");
        assert!(matches!(
            outcome(&[output.as_bytes()]),
            Err(ClaudeLoginError::SeveralTokens)
        ));
    }

    #[test]
    fn output_without_a_token_is_refused() {
        assert!(matches!(
            outcome(&[b"sk-ant-api03-other-form\n token: \x1b[1msk-ant-oat01\x1b[0m"]),
            Err(ClaudeLoginError::NoToken)
        ));
    }

    #[test]
    fn a_token_the_broker_would_refuse_as_too_large_is_refused() {
        let token = format!("{TOKEN}{}", "a".repeat(MAX_TOKEN_BYTES));
        assert!(matches!(
            outcome(&[token.as_bytes()]),
            Err(ClaudeLoginError::TokenTooLarge)
        ));
    }

    #[test]
    fn a_failed_exit_is_refused_even_with_a_token() {
        let result = Transcript {
            status: ExitStatus::from_raw(1 << 8),
            tokens: Tokens::One(dekopon_core::Redacted::new(TOKEN.to_owned())),
        }
        .token();
        assert!(matches!(result, Err(ClaudeLoginError::Exited { .. })));
    }
}
