use std::{
    fs::{self, Permissions},
    io::{self, PipeReader, Write as _},
    os::{fd::OwnedFd, unix::fs::PermissionsExt as _},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus},
};

use dekopon_core::{
    OffloadError, Redacted, offload,
    private_file::{PrivateFileError, replace_private_file},
};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fs::{Mode, OFlags},
    io::{Errno, FdFlags},
    pty::OpenptFlags,
    termios::Winsize,
};
use tempfile::TempDir;
use thiserror::Error;

use crate::auth_result::ModelAuthStatus;

const TOKEN_PREFIX: &str = "sk-ant-oat01-";
// Nothing holding this is ever shown: an address, a file name.
const SECRET_MARK: &str = "sk-ant-";
// Where Claude Code 2.1.347 sends the browser; any other `https://` word stays hidden.
const ADDRESSES: [&str; 2] = [
    "https://claude.ai/oauth/authorize?",
    "https://claude.com/cai/oauth/authorize?",
];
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
    #[error("could not use {} for the token file", .path.display())]
    Directory {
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
    #[error(
        "a token-like word in what `claude setup-token` printed is not one printable ASCII word; nothing was written"
    )]
    MalformedToken,
    #[error("more than one token found in what `claude setup-token` printed; nothing was written")]
    SeveralTokens,
    #[error(
        "the token `claude setup-token` printed is over {MAX_TOKEN_BYTES} bytes, which the broker refuses; nothing was written"
    )]
    TokenTooLarge,
    #[error("could not write the token file")]
    Write(#[source] PrivateFileError),
}

pub(crate) async fn login(token_file: &Path) -> Result<ModelAuthStatus, ClaudeLoginError> {
    check_directory(token_file)?;
    let config = tempfile::Builder::new()
        .prefix("dekopon-claude-")
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .map_err(ClaudeLoginError::ConfigDirectory)?;
    // The umask trims the mode given at creation; this sets it whatever the umask.
    fs::set_permissions(config.path(), Permissions::from_mode(0o700))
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
                        dekopon_core::warn_event!(
                            event: "claude_login_stop_failed",
                            class: "io",
                            error: &error
                        );
                    }
                }
                Err(error) => dekopon_core::warn_event!(
                    event: "claude_login_interrupt_unavailable",
                    class: "io",
                    error: &error
                ),
            }
            session.await
        }
    };
    remove_config(config);
    let token = joined.map_err(ClaudeLoginError::Session)??.token()?;
    replace_private_file(token_file, token.expose().as_bytes()).map_err(ClaudeLoginError::Write)?;
    Ok(ModelAuthStatus::claude(token_file))
}

// Checked before `claude` starts so the operator does not sign in for nothing.
fn check_directory(token_file: &Path) -> Result<(), ClaudeLoginError> {
    let directory = match token_file.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        Some(_) | None => Path::new("."),
    };
    let path = directory.to_path_buf();
    match fs::metadata(directory) {
        Ok(metadata) if metadata.is_dir() => Ok(()),
        Ok(_) => Err(ClaudeLoginError::Directory {
            path,
            source: io::ErrorKind::NotADirectory.into(),
        }),
        Err(source) if source.kind() == io::ErrorKind::NotFound => {
            Err(ClaudeLoginError::MissingDirectory { path })
        }
        Err(source) => Err(ClaudeLoginError::Directory { path, source }),
    }
}

fn remove_config(config: TempDir) {
    let mut left = Vec::new();
    if let Err(error) = list_files(config.path(), Path::new(""), &mut left) {
        dekopon_core::warn_event!(
            event: "claude_login_config_unlisted",
            class: "io",
            error: &error
        );
    }
    let path = config.path().to_path_buf();
    let removed = config.close();
    if let Err(error) = &removed {
        dekopon_core::warn_event!(
            event: "claude_login_config_kept",
            class: "io",
            error: error,
            directory = %path.display()
        );
    }
    if left.is_empty() {
        return;
    }
    left.sort();
    let names = left
        .iter()
        .map(|name| format!("{:?}", shown_name(name)))
        .collect::<Vec<_>>()
        .join(", ");
    let line = match removed {
        Ok(()) => {
            format!("`claude` left files in its private CLAUDE_CONFIG_DIR, now removed: {names}")
        }
        Err(_) => format!(
            "`claude` left files in its private CLAUDE_CONFIG_DIR {}, which could not be removed: {names}",
            path.display()
        ),
    };
    if let Err(error) = writeln!(io::stderr(), "{line}") {
        dekopon_core::warn_event!(
            event: "claude_login_leftovers_unreported",
            class: "io",
            error: &error
        );
    }
}

// A file name can carry a secret as well as its contents can.
fn shown_name(name: &Path) -> String {
    name.components()
        .map(|component| {
            let component = component.as_os_str().to_string_lossy();
            if component.contains(SECRET_MARK) {
                "[name holding a key, hidden]".into()
            } else {
                component
            }
        })
        .collect::<Vec<_>>()
        .join("/")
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
            Tokens::Malformed => Err(ClaudeLoginError::MalformedToken),
            Tokens::Several => Err(ClaudeLoginError::SeveralTokens),
        }
    }
}

fn converse(config: &Path, cancel: &PipeReader) -> Result<Transcript, ClaudeLoginError> {
    let (controller, terminal) = open_terminal().map_err(ClaudeLoginError::Terminal)?;
    let mut child = start(config, terminal)?;
    let mut scanner = Scanner::default();
    match relay(&mut child, &controller, cancel, &mut scanner) {
        Ok(Ending::Exited(status)) => {
            show(scanner.finish())?;
            Ok(Transcript {
                status,
                tokens: scanner.tokens,
            })
        }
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
        dekopon_core::warn_event!(
            event: "claude_login_reap_failed",
            class: "io",
            error: &error
        );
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
    Malformed,
    Several,
}

enum Candidate {
    Token(Redacted<String>),
    Oversized,
    Malformed,
}

impl Tokens {
    fn add(self, candidate: Candidate) -> Self {
        match (self, candidate) {
            (Self::None, Candidate::Token(token)) => Self::One(token),
            (Self::None, Candidate::Oversized) => Self::Oversized,
            (Self::One(seen), Candidate::Token(token)) if seen.expose() == token.expose() => {
                Self::One(seen)
            }
            (Self::Malformed, _) | (_, Candidate::Malformed) => Self::Malformed,
            (Self::Oversized, Candidate::Oversized) => Self::Oversized,
            (Self::One(_) | Self::Oversized | Self::Several, _) => Self::Several,
        }
    }
}

// Words are what a reader sees: whitespace and anything that moves the cursor end one; styling
// (SGR) and invisible strings (OSC hyperlinks) do not, so a recoloured token stays whole.
#[derive(Debug, Default)]
enum Escape {
    #[default]
    Text,
    Started,
    Intermediate,
    Control,
    String,
    StringEnding,
}

#[derive(Debug, Default)]
struct Scanner {
    escape: Escape,
    word: Vec<u8>,
    overlong: bool,
    addresses: Vec<String>,
    tokens: Tokens,
}

impl Scanner {
    fn feed(&mut self, bytes: &[u8]) -> Vec<String> {
        let mut fresh = Vec::new();
        for &byte in bytes {
            self.escape = match self.escape {
                Escape::Text => match byte {
                    0x1b => Escape::Started,
                    b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => {
                        self.end_word(&mut fresh);
                        Escape::Text
                    }
                    _ => {
                        self.push(byte);
                        Escape::Text
                    }
                },
                Escape::Started => match byte {
                    b'[' => Escape::Control,
                    b']' | b'P' | b'X' | b'^' | b'_' => Escape::String,
                    0x20..=0x2f => Escape::Intermediate,
                    _ => {
                        self.end_word(&mut fresh);
                        Escape::Text
                    }
                },
                Escape::Intermediate => match byte {
                    0x20..=0x2f => Escape::Intermediate,
                    _ => {
                        self.end_word(&mut fresh);
                        Escape::Text
                    }
                },
                Escape::Control => match byte {
                    0x20..=0x3f => Escape::Control,
                    b'm' => Escape::Text,
                    _ => {
                        self.end_word(&mut fresh);
                        Escape::Text
                    }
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

    // The child's output can end mid-word, without a newline.
    fn finish(&mut self) -> Vec<String> {
        let mut fresh = Vec::new();
        self.end_word(&mut fresh);
        self.escape = Escape::Text;
        fresh
    }

    fn push(&mut self, byte: u8) {
        if self.word.len() < MAX_TOKEN_BYTES {
            self.word.push(byte);
        } else {
            self.overlong = true;
        }
    }

    fn end_word(&mut self, fresh: &mut Vec<String>) {
        let word = std::mem::take(&mut self.word);
        let overlong = std::mem::replace(&mut self.overlong, false);
        let holds = |needle: &str| {
            word.windows(needle.len())
                .any(|part| part == needle.as_bytes())
        };
        if holds(TOKEN_PREFIX) {
            let tokens = std::mem::take(&mut self.tokens);
            self.tokens = tokens.add(candidate(word, overlong));
            return;
        }
        if overlong || holds(SECRET_MARK) || !word.iter().all(u8::is_ascii_graphic) {
            return;
        }
        if !ADDRESSES
            .iter()
            .any(|address| word.starts_with(address.as_bytes()))
        {
            return;
        }
        let Ok(word) = String::from_utf8(word) else {
            return;
        };
        if self.addresses.len() < MAX_ADDRESSES && !self.addresses.contains(&word) {
            self.addresses.push(word.clone());
            fresh.push(word);
        }
    }
}

fn candidate(word: Vec<u8>, overlong: bool) -> Candidate {
    if overlong {
        return Candidate::Oversized;
    }
    if !word.starts_with(TOKEN_PREFIX.as_bytes()) || !word.iter().all(u8::is_ascii_graphic) {
        return Candidate::Malformed;
    }
    String::from_utf8(word).map_or(Candidate::Malformed, |token| {
        Candidate::Token(Redacted::new(token))
    })
}

#[cfg(test)]
mod tests {
    use super::{ClaudeLoginError, MAX_TOKEN_BYTES, Scanner, Tokens, Transcript, shown_name};
    use std::{os::unix::process::ExitStatusExt as _, path::Path, process::ExitStatus};

    const TOKEN: &str = "sk-ant-oat01-made-up-token-do-not-use";
    const ADDRESS: &str = "https://claude.ai/oauth/authorize?code=true&state=made-up";

    fn scan(chunks: &[&[u8]]) -> (Scanner, Vec<String>) {
        let mut scanner = Scanner::default();
        let mut shown = Vec::new();
        for chunk in chunks {
            shown.extend(scanner.feed(chunk));
        }
        shown.extend(scanner.finish());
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
        let frame = format!(
            "Use the URL\x1b[35Gbelow\r\r\n\x1b]8;id=1;{ADDRESS}&x=y\x07\x1b[38;5;246m{ADDRESS}\x1b[39m\x1b]8;;\x07\r\n"
        );
        let (_, shown) = scan(&[frame.as_bytes(), frame.as_bytes()]);
        assert_eq!(shown, [ADDRESS]);
    }

    #[test]
    fn only_the_claude_sign_in_address_is_shown() {
        let output = format!(
            "https://docs.example.test/help\nhttps://claude.ai/settings\n{ADDRESS}&k=sk-ant-api03-x\n{ADDRESS}\n"
        );
        let (_, shown) = scan(&[output.as_bytes()]);
        assert_eq!(shown, [ADDRESS]);
    }

    #[test]
    fn a_token_inside_an_address_hides_the_address_and_writes_nothing() {
        let output = format!("https://docs.example.test/help?t={TOKEN}\n{TOKEN}\n");
        let (scanner, shown) = scan(&[output.as_bytes()]);
        assert!(shown.is_empty(), "{shown:?}");
        assert!(matches!(scanner.tokens, Tokens::Malformed));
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
    fn styling_inside_a_token_keeps_it_whole() {
        let (first, second) = TOKEN.split_at(18);
        let output = format!("\x1b[1m{first}\x1b[38;5;246m{second}\x1b[0m\r\n");
        assert_eq!(outcome(&[output.as_bytes()]).unwrap(), TOKEN);
    }

    #[test]
    fn a_token_at_the_end_of_the_output_is_found() {
        assert_eq!(outcome(&[TOKEN.as_bytes()]).unwrap(), TOKEN);
        let two = format!("{TOKEN}\n{TOKEN}2");
        assert!(matches!(
            outcome(&[two.as_bytes()]),
            Err(ClaudeLoginError::SeveralTokens)
        ));
    }

    #[test]
    fn a_token_glued_to_other_characters_is_refused_whole() {
        for output in [
            format!("{TOKEN}\u{2026}\n"),
            format!("{}\u{2026}{}\n", &TOKEN[..18], &TOKEN[18..]),
            format!("token:{TOKEN}\n"),
            format!("{TOKEN}\x07\n"),
        ] {
            assert!(
                matches!(
                    outcome(&[output.as_bytes()]),
                    Err(ClaudeLoginError::MalformedToken)
                ),
                "{output:?}"
            );
        }
    }

    #[test]
    fn a_cursor_move_ends_a_word() {
        let output = format!("{TOKEN}\x1b[1C{ADDRESS}\x1b[2;1H");
        let (scanner, shown) = scan(&[output.as_bytes()]);
        assert_eq!(shown, [ADDRESS]);
        assert!(matches!(scanner.tokens, Tokens::One(_)));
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
            outcome(&[b"sk-ant-api03-other-form\n token: \x1b[1msk-ant-oat01"]),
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

    #[test]
    fn a_leftover_file_name_holding_a_key_is_hidden() {
        let name = format!("backups/{TOKEN}/token-{TOKEN}.json");
        let shown = shown_name(Path::new(&name));
        assert_eq!(
            shown,
            "backups/[name holding a key, hidden]/[name holding a key, hidden]"
        );
        assert_eq!(
            shown_name(Path::new("backups/.claude.json")),
            "backups/.claude.json"
        );
    }
}
