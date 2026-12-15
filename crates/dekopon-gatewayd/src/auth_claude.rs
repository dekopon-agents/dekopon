use std::{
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
const MAX_ADDRESSES: usize = 8;
// Wide enough that the CLI's renderer never wraps the address or the token across lines.
const ROWS: NonZeroU16 = match NonZeroU16::new(48) {
    Some(rows) => rows,
    None => NonZeroU16::MIN,
};
const COLUMNS: NonZeroU16 = match NonZeroU16::new(1024) {
    Some(columns) => columns,
    None => NonZeroU16::MIN,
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
    let transcript = converse(config.path(), cancel);
    remove_config(config);
    let token = transcript?.token()?;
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
            Tokens::Unfinished => Err(ClaudeLoginError::UnfinishedToken),
            Tokens::Several => Err(ClaudeLoginError::SeveralTokens),
        }
    }
}

fn converse(config: &Path, cancel: &PipeReader) -> Result<Transcript, ClaudeLoginError> {
    let (controller, mut child) = start(config)?;
    let mut screen = Screen::new();
    match relay(&mut child, &controller, cancel, &mut screen) {
        Ok(Ending::Exited(status)) => Ok(Transcript {
            status,
            tokens: screen.finish(),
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

fn show(addresses: Vec<String>) -> Result<(), ClaudeLoginError> {
    let mut stderr = io::stderr().lock();
    for address in addresses {
        writeln!(stderr, "Sign in to Claude at {address}\n{CODE_PROMPT}")
            .map_err(ClaudeLoginError::Relay)?;
    }
    Ok(())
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
}

// The screen is read just before each control, escape or string the child sends takes effect,
// so a word is seen before it can be erased, scrolled away or overwritten.
struct Screen {
    parser: vt100::Parser,
    events: vte::Parser,
    pending: Pending,
    // Where the cursor stood when the text printed since the last look began.
    mark: (u16, u16),
    seen: Vec<Seen>,
    addresses: Vec<String>,
    tokens: Tokens,
}

#[derive(Default)]
struct Pending {
    dispatch: Option<Dispatch>,
    printed: bool,
}

#[derive(Clone, Copy)]
enum Dispatch {
    LineFeed,
    Repeat,
    Other,
}

impl vte::Perform for Pending {
    fn print(&mut self, _: char) {
        self.printed = true;
    }

    fn execute(&mut self, byte: u8) {
        self.dispatch = Some(match byte {
            b'\n' | 0x0b | 0x0c => Dispatch::LineFeed,
            _ => Dispatch::Other,
        });
    }

    fn hook(&mut self, _: &vte::Params, _: &[u8], _: bool, _: char) {
        self.dispatch = Some(Dispatch::Other);
    }

    fn unhook(&mut self) {
        self.dispatch = Some(Dispatch::Other);
    }

    fn osc_dispatch(&mut self, _: &[&[u8]], _: bool) {
        self.dispatch = Some(Dispatch::Other);
    }

    fn csi_dispatch(&mut self, _: &vte::Params, _: &[u8], _: bool, action: char) {
        self.dispatch = Some(match action {
            'b' => Dispatch::Repeat,
            _ => Dispatch::Other,
        });
    }

    fn esc_dispatch(&mut self, _: &[u8], _: bool, _: u8) {
        self.dispatch = Some(Dispatch::Other);
    }
}

// `ended`: the screen has shown this word, as it now reads, followed by a drawn cell or a line feed.
struct Seen {
    word: Word,
    ended: bool,
}

struct Word {
    start: (u16, u16),
    end: (u16, u16),
    text: String,
}

impl Word {
    fn is_token(&self) -> bool {
        self.text.contains(TOKEN_PREFIX)
    }

    fn is_watched(&self) -> bool {
        self.is_token()
            || ADDRESSES
                .iter()
                .any(|address| self.text.starts_with(address))
    }

    // The cursor is in the word or where its next character would land.
    fn holds(&self, cursor: (u16, u16)) -> bool {
        self.start <= cursor && cursor <= self.after()
    }

    fn after(&self) -> (u16, u16) {
        (self.end.0, self.end.1 + 1)
    }
}

impl Screen {
    fn new() -> Self {
        Self {
            parser: vt100::Parser::new(ROWS, COLUMNS, 0),
            events: vte::Parser::new(),
            pending: Pending::default(),
            mark: (0, 0),
            seen: Vec::new(),
            addresses: Vec::new(),
            tokens: Tokens::None,
        }
    }

    // Returns the sign-in addresses this read settled: ended, not yet shown, and with the cursor
    // gone from them, so one still being painted over blanks is not shown cut short.
    fn feed(&mut self, bytes: &[u8]) -> Vec<String> {
        let mut from = 0;
        for (at, byte) in bytes.iter().enumerate() {
            self.events
                .advance(&mut self.pending, std::slice::from_ref(byte));
            let Some(dispatch) = self.pending.dispatch.take() else {
                continue;
            };
            self.parser.process(bytes.get(from..at).unwrap_or_default());
            self.look();
            if let Dispatch::LineFeed = dispatch {
                self.end_line();
            }
            self.parser.process(std::slice::from_ref(byte));
            from = at + 1;
            match dispatch {
                Dispatch::Repeat => self.pending.printed = true,
                Dispatch::LineFeed | Dispatch::Other => {
                    self.mark = self.parser.screen().cursor_position();
                }
            }
        }
        self.parser.process(bytes.get(from..).unwrap_or_default());
        self.look();
        self.settled()
    }

    fn finish(mut self) -> Tokens {
        self.look();
        let screen = self.parser.screen();
        let found = (0..ROWS.get())
            .filter(|row| *row == 0 || !screen.row_wrapped(row - 1))
            .flat_map(|row| words_between(screen, (row, 0), (ROWS.get(), 0)))
            .collect();
        self.watch(found);
        for mut seen in std::mem::take(&mut self.seen) {
            if seen.word.is_token() {
                seen.ended = seen.ended || followed(self.parser.screen(), &seen.word);
                self.count(seen);
            }
        }
        self.tokens
    }

    fn look(&mut self) {
        let screen = self.parser.screen();
        let cursor = screen.cursor_position();
        let printed = std::mem::take(&mut self.pending.printed).then_some(cursor);
        let rechecked = std::mem::take(&mut self.seen)
            .into_iter()
            .map(|seen| recheck(screen, seen, printed))
            .collect::<Vec<_>>();
        let found = match printed {
            Some(_) if self.mark <= cursor => words_between(screen, self.mark, cursor),
            Some(_) => words_between(screen, (line_start(screen, cursor.0), 0), cursor),
            None => Vec::new(),
        };
        for result in rechecked {
            match result {
                Ok(seen) => self.keep(seen),
                Err(lost) if lost.ended && lost.word.is_token() => self.count(lost),
                Err(_) => {}
            }
        }
        self.watch(found);
        self.mark = cursor;
    }

    fn watch(&mut self, found: Vec<Word>) {
        for word in found {
            if word.is_watched() && !self.seen.iter().any(|seen| seen.word.start == word.start) {
                let ended = followed(self.parser.screen(), &word);
                self.seen.push(Seen { word, ended });
            }
        }
    }

    fn keep(&mut self, seen: Seen) {
        match self
            .seen
            .iter_mut()
            .find(|kept| kept.word.start == seen.word.start)
        {
            Some(kept) if kept.word.text == seen.word.text => kept.ended |= seen.ended,
            Some(_) => {}
            None => self.seen.push(seen),
        }
    }

    // The child sent a line feed: every word ending on the cursor's row has seen its line end.
    fn end_line(&mut self) {
        let row = self.parser.screen().cursor_position().0;
        for seen in &mut self.seen {
            if seen.word.end.0 == row {
                seen.ended = true;
            }
        }
    }

    fn count(&mut self, seen: Seen) {
        let candidate = if seen.ended {
            candidate(seen.word.text)
        } else {
            Candidate::Unfinished
        };
        let tokens = std::mem::take(&mut self.tokens);
        self.tokens = tokens.add(candidate);
    }

    fn settled(&mut self) -> Vec<String> {
        let cursor = self.parser.screen().cursor_position();
        let mut fresh = Vec::new();
        for seen in &self.seen {
            let text = &seen.word.text;
            if !seen.ended
                || seen.word.is_token()
                || seen.word.holds(cursor)
                || text.contains(SECRET_MARK)
                || !text.bytes().all(|byte| byte.is_ascii_graphic())
                || self.addresses.len() >= MAX_ADDRESSES
                || self.addresses.contains(text)
            {
                continue;
            }
            self.addresses.push(text.clone());
            fresh.push(text.clone());
        }
        fresh
    }
}

// The word still at its start, grown in place, or moved up a row by a scroll; else it is lost.
// A word that grew is a new reading: what it was never counts, so a word painted over blanks,
// or around a cursor trip elsewhere, counts once, whole. Text printed since the last look ends
// where the cursor now is; ending past the word, it drew something after it.
fn recheck(screen: &vt100::Screen, seen: Seen, printed: Option<(u16, u16)>) -> Result<Seen, Seen> {
    let (row, col) = seen.word.start;
    match word_at(screen, (row, col)) {
        Some(word) if word.text == seen.word.text => Ok(Seen {
            ended: seen.ended || printed.is_some_and(|cursor| cursor > word.after()),
            word,
        }),
        Some(word) if word.text.starts_with(&seen.word.text) => Ok(Seen {
            ended: followed(screen, &word),
            word,
        }),
        Some(_) | None => match row
            .checked_sub(1)
            .and_then(|up| word_at(screen, (up, col)))
            .filter(|word| word.text == seen.word.text)
        {
            Some(word) => Ok(Seen {
                ended: seen.ended || followed(screen, &word),
                word,
            }),
            None => Err(seen),
        },
    }
}

fn is_word_cell(cell: &vt100::Cell) -> bool {
    cell.has_contents() && !cell.contents().chars().all(char::is_whitespace)
}

fn next_cell(
    screen: &vt100::Screen,
    (row, col): (u16, u16),
    across_lines: bool,
) -> Option<(u16, u16)> {
    if col + 1 < COLUMNS.get() {
        Some((row, col + 1))
    } else if row + 1 < ROWS.get() && (across_lines || screen.row_wrapped(row)) {
        Some((row + 1, 0))
    } else {
        None
    }
}

fn previous_cell(screen: &vt100::Screen, (row, col): (u16, u16)) -> Option<(u16, u16)> {
    match (row, col) {
        (_, 1..) => Some((row, col.min(COLUMNS.get()) - 1)),
        (1.., 0) if screen.row_wrapped(row - 1) => Some((row - 1, COLUMNS.get() - 1)),
        _ => None,
    }
}

// The cell before `at` when it belongs to the same word, a wide character's second half included.
fn joins_previous(screen: &vt100::Screen, at: (u16, u16)) -> Option<(u16, u16)> {
    let before = previous_cell(screen, at)?;
    screen
        .cell(before.0, before.1)
        .filter(|cell| cell.is_wide_continuation() || is_word_cell(cell))
        .map(|_| before)
}

fn line_start(screen: &vt100::Screen, mut row: u16) -> u16 {
    while row > 0 && screen.row_wrapped(row - 1) {
        row -= 1;
    }
    row
}

fn word_at(screen: &vt100::Screen, start: (u16, u16)) -> Option<Word> {
    if !screen
        .cell(start.0, start.1)
        .is_some_and(|cell| !cell.is_wide_continuation() && is_word_cell(cell))
        || joins_previous(screen, start).is_some()
    {
        return None;
    }
    let mut text = String::new();
    let mut end = start;
    let mut at = Some(start);
    while let Some(position) = at {
        match screen.cell(position.0, position.1) {
            Some(cell) if cell.is_wide_continuation() => {}
            Some(cell) if is_word_cell(cell) => {
                text.push_str(cell.contents());
                end = position;
            }
            Some(_) | None => break,
        }
        at = next_cell(screen, position, false);
    }
    Some(Word { start, end, text })
}

// The words on the line from the one `from` is in, up to the one `to` is in, across soft wraps.
fn words_between(screen: &vt100::Screen, mut from: (u16, u16), to: (u16, u16)) -> Vec<Word> {
    while let Some(before) = joins_previous(screen, from) {
        from = before;
    }
    let mut words = Vec::new();
    let mut at = Some(from);
    while let Some(position) = at
        && position <= to
    {
        match word_at(screen, position) {
            Some(word) => {
                at = next_cell(screen, word.end, false);
                words.push(word);
            }
            None => at = next_cell(screen, position, false),
        }
    }
    words
}

// Anything drawn after the word, a blank included, shows that it ended.
fn followed(screen: &vt100::Screen, word: &Word) -> bool {
    let mut at = next_cell(screen, word.end, true);
    while let Some(position) = at {
        if screen
            .cell(position.0, position.1)
            .is_some_and(|cell| cell.has_contents() && !cell.is_wide_continuation())
        {
            return true;
        }
        at = next_cell(screen, position, true);
    }
    false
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
    use super::{ClaudeLoginError, MAX_TOKEN_BYTES, Screen, Tokens, Transcript, shown_name};
    use std::{os::unix::process::ExitStatusExt as _, path::Path, process::ExitStatus};

    const TOKEN: &str = "sk-ant-oat01-made-up-token-do-not-use";
    const ADDRESS: &str = "https://claude.ai/oauth/authorize?code=true&state=made-up";

    fn read(chunks: &[&[u8]]) -> (Tokens, Vec<String>) {
        let mut screen = Screen::new();
        let mut shown = Vec::new();
        for chunk in chunks {
            shown.extend(screen.feed(chunk));
        }
        (screen.finish(), shown)
    }

    fn outcome(chunks: &[&[u8]]) -> Result<String, ClaudeLoginError> {
        let (tokens, _) = read(chunks);
        Transcript {
            status: ExitStatus::from_raw(0),
            tokens,
        }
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
    fn an_address_is_shown_only_once_the_screen_ends_it() {
        let mut screen = Screen::new();
        assert!(screen.feed(ADDRESS.as_bytes()).is_empty());
        assert_eq!(screen.feed(b"\r\n"), [ADDRESS]);
    }

    #[test]
    fn a_token_inside_an_address_hides_the_address_and_writes_nothing() {
        let output = format!("https://docs.example.test/help?t={TOKEN}\r\n{TOKEN}\r\n");
        let (tokens, shown) = read(&[output.as_bytes()]);
        assert!(shown.is_empty(), "{shown:?}");
        assert!(matches!(tokens, Tokens::Malformed));
    }

    #[test]
    fn a_token_split_across_reads_and_redrawn_is_one_token() {
        let (first, second) = TOKEN.split_at(20);
        let redraw = format!("\r\x1b[2K{TOKEN}\x1b[39m\r\n");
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
    fn a_token_split_by_escapes_and_spaced_by_cursor_moves_is_whole() {
        let (first, second) = TOKEN.split_at(18);
        let output = format!(
            "Your\x1b[1COAuth\x1b[1Ctoken:\x1b[2C\x1b[1m{first}\x1b[?25l\x1b(B\x1b[38;5;246m{second}\x1b[0m\x1b[?25h\x1b[1CStore\x1b[1Cit.\r\n"
        );
        assert_eq!(outcome(&[output.as_bytes()]).unwrap(), TOKEN);
    }

    #[test]
    fn a_token_drawn_on_the_alternate_screen_is_found_after_it_closes() {
        let output = format!("\x1b[?1049h\x1b[H\x1b[2J{TOKEN}\r\n\x1b[?1049l");
        assert_eq!(outcome(&[output.as_bytes()]).unwrap(), TOKEN);
    }

    #[test]
    fn a_token_that_runs_into_the_end_of_the_output_is_refused() {
        let styled = format!("token:\r\n\x1b[1m{TOKEN}\x1b[0m\x1b[?25h");
        let cut = &TOKEN[..18];
        let homed = format!("token:\r\n{cut}\x1b[H");
        let backed = format!("token:\r\n{cut}\x1b[1D");
        let returned = format!("token:\r\n{cut}\r");
        for output in [
            cut,
            TOKEN,
            styled.as_str(),
            homed.as_str(),
            backed.as_str(),
            returned.as_str(),
        ] {
            assert!(
                matches!(
                    outcome(&[output.as_bytes()]),
                    Err(ClaudeLoginError::UnfinishedToken)
                ),
                "{output:?}"
            );
        }
        let redrawn = format!("{TOKEN}\r\n{TOKEN}");
        assert!(matches!(
            outcome(&[redrawn.as_bytes()]),
            Err(ClaudeLoginError::UnfinishedToken)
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
    fn a_later_drawn_cell_ends_a_word_wherever_the_cursor_is_left() {
        let output = format!("{TOKEN}\x1b[1C{ADDRESS}\x1b[3C.\x1b[2;1H");
        let (tokens, shown) = read(&[output.as_bytes()]);
        assert_eq!(shown, [ADDRESS]);
        assert!(matches!(tokens, Tokens::One(_)));
        let parked = format!("{TOKEN}\x1b[3CStore\x1b[{}G", TOKEN.len() + 1);
        assert_eq!(outcome(&[parked.as_bytes()]).unwrap(), TOKEN);
    }

    #[test]
    fn a_word_painted_over_blanks_counts_and_shows_once_whole() {
        let (first, second) = TOKEN.split_at(18);
        let (start, rest) = ADDRESS.split_at(40);
        let blanks = format!("{}\r", " ".repeat(80));
        let (tokens, shown) = read(&[
            blanks.as_bytes(),
            start.as_bytes(),
            b"\x1b[31m",
            rest.as_bytes(),
            b"\r\n",
            blanks.as_bytes(),
            first.as_bytes(),
            b"\x1b[31m",
            second.as_bytes(),
            b"\x1b[0m\r\n",
        ]);
        assert_eq!(shown, [ADDRESS]);
        assert!(
            matches!(&tokens, Tokens::One(token) if token.expose() == TOKEN),
            "{tokens:?}"
        );
    }

    #[test]
    fn a_word_finished_after_a_trip_to_the_top_counts_and_shows_once_whole() {
        let (first, second) = TOKEN.split_at(18);
        let (start, rest) = ADDRESS.split_at(40);
        let trip: &[u8] = b"\x1b7\x1b[H\x1b[1m*\x1b[0m\x1b8";
        let (tokens, shown) = read(&[
            b"Sign in: ",
            start.as_bytes(),
            trip,
            rest.as_bytes(),
            b"\r\ntoken: ",
            first.as_bytes(),
            trip,
            second.as_bytes(),
            b"\r\n",
        ]);
        assert_eq!(shown, [ADDRESS]);
        assert!(
            matches!(&tokens, Tokens::One(token) if token.expose() == TOKEN),
            "{tokens:?}"
        );
    }

    #[test]
    fn a_token_on_the_bottom_row_survives_the_scroll_its_line_feed_makes() {
        let output = format!("{}{TOKEN}\r\n", "line\r\n".repeat(47));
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
    fn a_token_scrolled_off_the_screen_in_one_read_is_still_found() {
        let output = format!("{TOKEN}\r\n{}", "line\r\n".repeat(200));
        assert_eq!(outcome(&[output.as_bytes()]).unwrap(), TOKEN);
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
