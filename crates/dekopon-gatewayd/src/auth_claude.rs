use std::{
    collections::HashSet,
    fs::{self, Permissions},
    io::{self, PipeReader, Write as _},
    num::NonZeroU16,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    process::{Child, ExitStatus},
};

use dekopon_core::{
    OffloadError, Redacted, offload,
    private_file::{PrivateFileError, replace_private_file},
};
use pty_process::blocking::Pty;
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::Errno,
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
// Wide enough that the CLI's renderer never wraps the address or the token across lines.
const ROWS: NonZeroU16 = match NonZeroU16::new(48) {
    Some(rows) => rows,
    None => NonZeroU16::MIN,
};
const COLUMNS: NonZeroU16 = match NonZeroU16::new(1024) {
    Some(columns) => columns,
    None => NonZeroU16::MIN,
};
// A token scrolled further above the screen than this is not found, and nothing is written.
const SCROLLBACK: usize = 256;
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
    #[error(
        "the token `claude setup-token` printed runs into the end of its output, so it may be cut short; nothing was written"
    )]
    UnfinishedToken,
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
    let (cancel, mut interrupt) = io::pipe().map_err(ClaudeLoginError::Terminal)?;
    let path = token_file.to_path_buf();
    let mut session = offload(move || store(&path, &cancel));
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
    joined.map_err(ClaudeLoginError::Session)??;
    Ok(ModelAuthStatus::claude(token_file))
}

fn store(token_file: &Path, cancel: &PipeReader) -> Result<(), ClaudeLoginError> {
    check_directory(token_file)?;
    let config = tempfile::Builder::new()
        .prefix("dekopon-claude-")
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .map_err(ClaudeLoginError::ConfigDirectory)?;
    // The umask trims the mode given at creation; this sets it whatever the umask.
    fs::set_permissions(config.path(), Permissions::from_mode(0o700))
        .map_err(ClaudeLoginError::ConfigDirectory)?;
    let tokens = converse(config.path(), cancel);
    remove_config(config);
    let token = tokens?.token()?;
    replace_private_file(token_file, token.expose().as_bytes()).map_err(ClaudeLoginError::Write)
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

fn converse(config: &Path, cancel: &PipeReader) -> Result<Tokens, ClaudeLoginError> {
    let (controller, mut child) = start(config)?;
    let mut screen = Screen::new();
    match relay(&mut child, &controller, cancel, &mut screen) {
        Ok(Ending::Exited(status)) if status.success() => Ok(screen.tokens()),
        Ok(Ending::Exited(status)) => Err(ClaudeLoginError::Exited { status }),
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

// The child leads its own session with this pseudo-terminal as its controlling terminal, so even
// what it writes to /dev/tty comes to the relay and never reaches the operator unread.
fn start(config: &Path) -> Result<(Pty, Child), ClaudeLoginError> {
    let (controller, terminal) = pty_process::blocking::open()
        .map_err(|error| ClaudeLoginError::Terminal(io_error(error)))?;
    controller
        .resize(pty_process::Size::new(ROWS.get(), COLUMNS.get()))
        .map_err(|error| ClaudeLoginError::Terminal(io_error(error)))?;
    let child = pty_process::blocking::Command::new("claude")
        .arg("setup-token")
        .env("CLAUDE_CONFIG_DIR", config)
        .spawn(terminal)
        .map_err(|error| ClaudeLoginError::Start(io_error(error)))?;
    Ok((controller, child))
}

fn io_error(error: pty_process::Error) -> io::Error {
    match error {
        pty_process::Error::Io(error) => error,
        pty_process::Error::Rustix(errno) => errno.into(),
    }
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
    controller: &Pty,
    cancel: &PipeReader,
    screen: &mut Screen,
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
                Ok(read) => show(screen.feed(buffer.get(..read).unwrap_or_default()))?,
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

fn show(address: Option<String>) -> Result<(), ClaudeLoginError> {
    match address {
        Some(address) => writeln!(
            io::stderr().lock(),
            "Sign in to Claude at {address}\n{CODE_PROMPT}"
        )
        .map_err(ClaudeLoginError::Relay),
        None => Ok(()),
    }
}

// The child's terminal may be in raw mode, where Enter arrives as a carriage return.
fn forward(controller: &Pty, typed: &mut [u8]) -> Result<(), ClaudeLoginError> {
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
    Unfinished,
    Several,
}

enum Candidate {
    Token(Redacted<String>),
    Oversized,
    Malformed,
    Unfinished,
}

impl Tokens {
    fn add(self, candidate: Candidate) -> Self {
        match (self, candidate) {
            (Self::Malformed, _) | (_, Candidate::Malformed) => Self::Malformed,
            (Self::Unfinished, _) | (_, Candidate::Unfinished) => Self::Unfinished,
            (Self::None, Candidate::Token(token)) => Self::One(token),
            (Self::None | Self::Oversized, Candidate::Oversized) => Self::Oversized,
            (Self::One(seen), Candidate::Token(token)) if seen.expose() == token.expose() => {
                Self::One(seen)
            }
            (Self::One(_) | Self::Oversized | Self::Several, _) => Self::Several,
        }
    }

    fn token(self) -> Result<Redacted<String>, ClaudeLoginError> {
        match self {
            Self::None => Err(ClaudeLoginError::NoToken),
            Self::One(token) => Ok(token),
            Self::Oversized => Err(ClaudeLoginError::TokenTooLarge),
            Self::Malformed => Err(ClaudeLoginError::MalformedToken),
            Self::Unfinished => Err(ClaudeLoginError::UnfinishedToken),
            Self::Several => Err(ClaudeLoginError::SeveralTokens),
        }
    }
}

// The token is read once, from the screen and scrollback the child leaves when it exits 0:
// mid-draw a word can be a provisional reading that a later frame finishes or erases.
struct Screen {
    parser: vt100::Parser,
    shown: Option<String>,
    // Token-like words the child followed with a printed space or a line break, by text. A later
    // frame that cuts, erases or rewrites such a word leaves a text that is not in here.
    ended: HashSet<String>,
}

enum Break {
    Space,
    Line,
}

impl Screen {
    fn new() -> Self {
        Self {
            parser: vt100::Parser::new(ROWS, COLUMNS, SCROLLBACK),
            shown: None,
            ended: HashSet::new(),
        }
    }

    fn feed(&mut self, bytes: &[u8]) -> Option<String> {
        for piece in bytes.split_inclusive(|byte| matches!(byte, b' ' | b'\n')) {
            self.draw(piece);
        }
        let screen = self.parser.screen();
        let rows = (0..ROWS.get()).map(|row| read_row(screen, row)).collect();
        let page = Page::new(rows, 0, screen.cursor_position());
        let mut found = page
            .words()
            .into_iter()
            .filter(|word| page.is_address(word))
            .map(|word| word.text)
            .collect::<Vec<_>>();
        found.sort();
        found.dedup();
        match found.pop() {
            Some(address) if found.is_empty() && self.shown.as_ref() != Some(&address) => {
                self.shown = Some(address.clone());
                Some(address)
            }
            Some(_) | None => None,
        }
    }

    // Draws a piece holding at most one space or line feed, at its end, and notes what that ends.
    fn draw(&mut self, piece: &[u8]) {
        let Some((&last, rest)) = piece.split_last() else {
            return;
        };
        self.parser.process(rest);
        let (row, col) = self.parser.screen().cursor_position();
        if last == b'\n' {
            self.note(row, col, &Break::Line);
        }
        self.parser.process(&[last]);
        let screen = self.parser.screen();
        // A space inside an escape sequence draws nothing and leaves the cursor where it was.
        let printed = last == b' ' && screen.cursor_position() == (row, col.saturating_add(1));
        let after_text = col
            .checked_sub(1)
            .and_then(|left| screen.cell(row, left))
            .is_none_or(|cell| !cell.contents().trim().is_empty());
        if printed && after_text {
            self.note(row, col, &Break::Space);
        }
    }

    // A line break ends every word on the cursor's line; a space ends the word right before it.
    fn note(&mut self, row: u16, col: u16, end: &Break) {
        let line = line_at(self.parser.screen(), row, col);
        self.ended.extend(
            line.words()
                .into_iter()
                .filter(|word| match end {
                    Break::Line => true,
                    Break::Space => (word.line, word.end) == line.cursor,
                })
                .map(|word| word.text)
                .filter(|text| text.contains(TOKEN_PREFIX)),
        );
    }

    fn tokens(mut self) -> Tokens {
        let page = self.history();
        page.words()
            .into_iter()
            .filter(|word| word.text.contains(TOKEN_PREFIX))
            .fold(Tokens::None, |tokens, word| {
                let candidate = match candidate(word.text) {
                    Candidate::Token(token) if !self.ended.contains(token.expose()) => {
                        Candidate::Unfinished
                    }
                    Candidate::Token(token) => Candidate::Token(token),
                    Candidate::Oversized => Candidate::Oversized,
                    Candidate::Malformed => Candidate::Malformed,
                    Candidate::Unfinished => Candidate::Unfinished,
                };
                tokens.add(candidate)
            })
    }

    // The scrollback, oldest row first, then the screen.
    fn history(&mut self) -> Page {
        let cursor = self.parser.screen().cursor_position();
        let screen = self.parser.screen_mut();
        screen.set_scrollback(usize::MAX);
        let held = screen.scrollback();
        let mut rows = Vec::new();
        for back in (1..=held).rev() {
            screen.set_scrollback(back);
            rows.push(read_row(screen, 0));
        }
        screen.set_scrollback(0);
        rows.extend((0..ROWS.get()).map(|row| read_row(screen, row)));
        Page::new(rows, held, cursor)
    }
}

enum Slot {
    // Never drawn, erased, or a drawn space.
    Blank,
    Text(String),
    // The second half of a wide character.
    Tail,
}

struct Row {
    slots: Vec<Slot>,
    wrapped: bool,
}

// The line holding the screen's `row`, joined across soft wraps, with (`row`, `col`) its cursor.
fn line_at(screen: &vt100::Screen, row: u16, col: u16) -> Page {
    let mut first = row;
    while let Some(above) = first.checked_sub(1)
        && screen.row_wrapped(above)
    {
        first = above;
    }
    let mut last = row;
    while screen.row_wrapped(last)
        && let Some(below) = last.checked_add(1)
        && below < ROWS.get()
    {
        last = below;
    }
    let rows = (first..=last).map(|at| read_row(screen, at)).collect();
    Page::new(rows, 0, (row.saturating_sub(first), col))
}

fn read_row(screen: &vt100::Screen, row: u16) -> Row {
    let slots = (0..COLUMNS.get())
        .map(|col| match screen.cell(row, col) {
            Some(cell) if cell.is_wide_continuation() => Slot::Tail,
            Some(cell) if cell.contents().chars().all(char::is_whitespace) => Slot::Blank,
            Some(cell) => Slot::Text(cell.contents().to_owned()),
            None => Slot::Blank,
        })
        .collect();
    Row {
        slots,
        wrapped: screen.row_wrapped(row),
    }
}

// Rows joined into lines across soft wraps; a place is (line, slot).
struct Page {
    lines: Vec<Vec<Slot>>,
    cursor: (usize, usize),
}

struct Word {
    line: usize,
    start: usize,
    // The slot after its last.
    end: usize,
    text: String,
}

impl Page {
    // `cursor` is the screen's, below `above` rows read from the scrollback.
    fn new(rows: Vec<Row>, above: usize, (row, col): (u16, u16)) -> Self {
        let cursor_row = above + usize::from(row);
        let mut lines: Vec<Vec<Slot>> = Vec::new();
        let mut cursor = (0, 0);
        let mut open = false;
        for (index, row) in rows.into_iter().enumerate() {
            let base = match lines.last_mut() {
                Some(line) if open => {
                    let base = line.len();
                    line.extend(row.slots);
                    base
                }
                Some(_) | None => {
                    lines.push(row.slots);
                    0
                }
            };
            if index == cursor_row {
                cursor = (lines.len().saturating_sub(1), base + usize::from(col));
            }
            open = row.wrapped;
        }
        Self { lines, cursor }
    }

    fn words(&self) -> Vec<Word> {
        let mut words = Vec::new();
        for (index, line) in self.lines.iter().enumerate() {
            let mut open: Option<Word> = None;
            for (at, slot) in line.iter().enumerate() {
                match (slot, &mut open) {
                    (Slot::Text(text), Some(word)) => {
                        word.text.push_str(text);
                        word.end = at + 1;
                    }
                    (Slot::Tail, Some(word)) => word.end = at + 1,
                    (Slot::Text(text), None) => {
                        open = Some(Word {
                            line: index,
                            start: at,
                            end: at + 1,
                            text: text.clone(),
                        });
                    }
                    (Slot::Blank | Slot::Tail, _) => words.extend(open.take()),
                }
            }
            words.extend(open);
        }
        words
    }

    fn holds_cursor(&self, word: &Word) -> bool {
        (word.line, word.start) < self.cursor && self.cursor <= (word.line, word.end)
    }

    fn is_address(&self, word: &Word) -> bool {
        ADDRESSES
            .iter()
            .any(|address| word.text.starts_with(address))
            && !word.text.contains(SECRET_MARK)
            && word.text.bytes().all(|byte| byte.is_ascii_graphic())
            && !self.holds_cursor(word)
            && self.lines.get(word.line).is_some_and(|line| {
                !line
                    .iter()
                    .skip(word.end)
                    .any(|slot| matches!(slot, Slot::Text(_) | Slot::Tail))
            })
    }
}

fn candidate(word: String) -> Candidate {
    if word.len() > MAX_TOKEN_BYTES {
        return Candidate::Oversized;
    }
    if !word.starts_with(TOKEN_PREFIX) || !word.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Candidate::Malformed;
    }
    Candidate::Token(Redacted::new(word))
}

#[cfg(test)]
mod tests {
    use super::{ClaudeLoginError, MAX_TOKEN_BYTES, Screen, Tokens, shown_name};
    use std::path::Path;

    const TOKEN: &str = "sk-ant-oat01-made-up-token-do-not-use";
    const ADDRESS: &str = "https://claude.ai/oauth/authorize?code=true&state=made-up";

    fn read(chunks: &[&[u8]]) -> (Tokens, Vec<String>) {
        let mut screen = Screen::new();
        let shown = chunks
            .iter()
            .filter_map(|chunk| screen.feed(chunk))
            .collect();
        (screen.tokens(), shown)
    }

    fn outcome(chunks: &[&[u8]]) -> Result<String, ClaudeLoginError> {
        read(chunks)
            .0
            .token()
            .map(dekopon_core::Redacted::into_inner)
    }

    #[test]
    fn a_hyperlinked_address_is_shown_once_without_its_escapes() {
        let frame = format!(
            "Use the URL\x1b[35Gbelow\r\r\n\x1b]8;id=1;{ADDRESS}&x=y\x07\x1b[38;5;246m{ADDRESS}\x1b[39m\x1b]8;;\x07\r\n"
        );
        let (_, shown) = read(&[frame.as_bytes(), frame.as_bytes()]);
        assert_eq!(shown, [ADDRESS]);
    }

    #[test]
    fn only_the_claude_sign_in_address_is_shown() {
        let output = format!(
            "https://docs.example.test/help\r\nhttps://claude.ai/settings\r\n{ADDRESS}&k=sk-ant-api03-x\r\n{ADDRESS}\r\n"
        );
        let (_, shown) = read(&[output.as_bytes()]);
        assert_eq!(shown, [ADDRESS]);
    }

    #[test]
    fn an_address_is_shown_only_once_the_cursor_leaves_it() {
        let mut screen = Screen::new();
        assert_eq!(screen.feed(ADDRESS.as_bytes()), None);
        assert_eq!(screen.feed(b"\r\n").as_deref(), Some(ADDRESS));
        assert_eq!(screen.feed(b"Paste code here > ").as_deref(), None);
    }

    #[test]
    fn an_address_with_text_after_it_or_beside_another_is_not_shown() {
        let other = format!("{ADDRESS}-other");
        let trailed = format!("{ADDRESS} (c to copy)\r\n");
        let two = format!("{ADDRESS}\r\n{other}\r\n");
        assert_eq!(read(&[trailed.as_bytes()]).1, Vec::<String>::new());
        assert_eq!(read(&[two.as_bytes()]).1, Vec::<String>::new());
    }

    #[test]
    fn an_address_a_later_frame_changes_is_shown_again() {
        let other = format!("{ADDRESS}-other");
        let first = format!("\x1b[H\x1b[2JSign in:\r\n{ADDRESS}\r\n> ");
        let second = format!("\x1b[H\x1b[2JSign in:\r\n{other}\r\n> ");
        let (_, shown) = read(&[first.as_bytes(), first.as_bytes(), second.as_bytes()]);
        assert_eq!(shown, [ADDRESS, other.as_str()]);
    }

    #[test]
    fn a_token_inside_an_address_hides_the_address_and_writes_nothing() {
        let output = format!("https://docs.example.test/help?t={TOKEN}\r\n{TOKEN}\r\n");
        let (tokens, shown) = read(&[output.as_bytes()]);
        assert!(shown.is_empty(), "{shown:?}");
        assert!(matches!(tokens, Tokens::Malformed));
    }

    #[test]
    fn a_token_drawn_in_pieces_by_a_terminal_ui_is_read_whole() {
        let (first, second) = TOKEN.split_at(18);
        let styled = format!("token:\r\n{first}\x1b[1m{second}\x1b[0m\r\nStore it.\r\n");
        let loading = format!("{}{TOKEN}\r\n", "Loading...\r\x1b[2K".repeat(3));
        let repainted = format!("old frame\r\nmore\r\n\x1b[H\x1b[2Jtoken:\r\n{TOKEN}\r\n");
        let redrawn = format!("\r\x1b[2K{TOKEN}\x1b[39m\r\n");
        let blanks = format!("{}\r", " ".repeat(80));
        let homed = format!("{TOKEN}\r\n\x1b[H");
        let spaced = format!("token:\x1b[1C{TOKEN}\x1b[1C(valid\r\n");
        // The final frame redraws a word an earlier one ended, unchanged.
        let again = format!("{TOKEN}\r\n\x1b[H{TOKEN}");
        for chunks in [
            &[styled.as_bytes()][..],
            &[
                styled.as_bytes().split_at(30).0,
                styled.as_bytes().split_at(30).1,
            ],
            &[loading.as_bytes()],
            &[repainted.as_bytes()],
            &[
                b"token:\r\n",
                first.as_bytes(),
                second.as_bytes(),
                redrawn.as_bytes(),
            ],
            &[
                blanks.as_bytes(),
                first.as_bytes(),
                b"\x1b[31m",
                second.as_bytes(),
                b"\r\n",
            ],
            &[TOKEN.as_bytes(), b" \r"],
            &[TOKEN.as_bytes(), b"\r\n"],
            &[homed.as_bytes()],
            &[spaced.as_bytes()],
            &[again.as_bytes()],
        ] {
            assert_eq!(outcome(chunks).unwrap(), TOKEN, "{chunks:?}");
        }
    }

    #[test]
    fn a_token_that_runs_into_the_end_of_the_output_is_refused() {
        let styled = format!("token:\r\n\x1b[1m{TOKEN}\x1b[0m\x1b[?25h");
        let cut = &TOKEN[..18];
        let homed = format!("token:\r\n{cut}\x1b[H");
        let backed = format!("token:\r\n{cut}\x1b[1D");
        let returned = format!("token:\r\n{cut}\r");
        // An earlier frame's blanks and footer are still on the screen.
        let over_blanks = format!("{}\r{cut}", " ".repeat(80));
        let over_loading = format!("Loading...{}\r{cut}\r", " ".repeat(70));
        let over_footer = format!("Loading...\r\nfooter\r\n\x1b[2A\r\x1b[2K{cut}\r");
        let erased = format!("{TOKEN}\r\n\x1b[H\x1b[2J{cut}\r");
        let titled = format!("{}\r{cut}\x1b]0;a title\x07\r", " ".repeat(80));
        for output in [
            cut,
            TOKEN,
            styled.as_str(),
            homed.as_str(),
            backed.as_str(),
            returned.as_str(),
            over_blanks.as_str(),
            over_loading.as_str(),
            over_footer.as_str(),
            erased.as_str(),
            titled.as_str(),
        ] {
            assert!(
                matches!(
                    outcome(&[output.as_bytes()]),
                    Err(ClaudeLoginError::UnfinishedToken)
                ),
                "{output:?}"
            );
        }
    }

    #[test]
    fn a_token_only_on_a_closed_alternate_screen_is_not_found() {
        let output = format!("\x1b[?1049h\x1b[H\x1b[2J{TOKEN}\r\n\x1b[?1049l");
        assert!(matches!(
            outcome(&[output.as_bytes()]),
            Err(ClaudeLoginError::NoToken)
        ));
    }

    #[test]
    fn a_token_glued_to_other_characters_is_refused_whole() {
        for output in [
            format!("{TOKEN}\u{2026}\r\n"),
            format!("{}\u{2026}{}\r\n", &TOKEN[..18], &TOKEN[18..]),
            format!("token:{TOKEN}\r\n"),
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
    fn a_token_on_the_bottom_row_survives_the_scroll_its_line_feed_makes() {
        let output = format!("{}{TOKEN}\r\n", "line\r\n".repeat(47));
        assert_eq!(outcome(&[output.as_bytes()]).unwrap(), TOKEN);
    }

    #[test]
    fn a_token_scrolled_into_the_scrollback_is_found() {
        let output = format!("{TOKEN}\r\n{}", "line\r\n".repeat(200));
        assert_eq!(outcome(&[output.as_bytes()]).unwrap(), TOKEN);
    }

    #[test]
    fn two_different_tokens_are_refused() {
        let output = format!("{TOKEN}\r\n{TOKEN}2\r\n");
        assert!(matches!(
            outcome(&[output.as_bytes()]),
            Err(ClaudeLoginError::SeveralTokens)
        ));
    }

    #[test]
    fn output_without_a_token_is_refused() {
        assert!(matches!(
            outcome(&[b"sk-ant-api03-other-form\r\n token: \x1b[1msk-ant-oat01"]),
            Err(ClaudeLoginError::NoToken)
        ));
    }

    #[test]
    fn a_token_the_broker_would_refuse_as_too_large_is_refused() {
        let token = format!("{TOKEN}{}\r\n", "a".repeat(MAX_TOKEN_BYTES));
        assert!(matches!(
            outcome(&[token.as_bytes()]),
            Err(ClaudeLoginError::TokenTooLarge)
        ));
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
