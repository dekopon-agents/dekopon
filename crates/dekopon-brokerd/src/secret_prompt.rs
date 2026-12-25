use std::io::{self, IsTerminal as _, Read as _, Stdin, Write as _};

use dekopon_brokerd::HARD_MAX_SOURCE_RESPONSE_BYTES;
use dekopon_core::SecretBytes;
use rustix::{
    io::retry_on_intr,
    termios::{LocalModes, OptionalActions, SpecialCodeIndex, Termios, tcgetattr, tcsetattr},
};

const ASK_FOR_PASTE_MARKS: &str = "\x1b[?2004h";
const STOP_PASTE_MARKS: &str = "\x1b[?2004l";
const PASTE_START: &[u8] = b"\x1b[200~";
const PASTE_END: &[u8] = b"\x1b[201~";
const CTRL_C: u8 = 0x03;
const CTRL_D: u8 = 0x04;
const CTRL_U: u8 = 0x15;
const BACKSPACE: u8 = 0x08;
const DELETE: u8 = 0x7f;
const QUIET_TENTHS: u8 = 5;

pub(crate) fn read_key(prompt: &str) -> io::Result<SecretBytes> {
    let stdin = io::stdin();
    if !stdin.is_terminal() {
        let mut key = Vec::new();
        // One byte past the limit, so the slot refuses a longer key instead of saving part of it.
        let mut input = stdin.lock().take(HARD_MAX_SOURCE_RESPONSE_BYTES as u64 + 1);
        input.read_to_end(&mut key)?;
        return Ok(SecretBytes::new(key));
    }
    let shown = tcgetattr(&stdin)?;
    let mut hidden = shown.clone();
    // Without ISIG, Ctrl-C arrives as a byte, so the terminal is restored before the command ends.
    hidden
        .local_modes
        .remove(LocalModes::ECHO | LocalModes::ICANON | LocalModes::ISIG | LocalModes::IEXTEN);
    hidden.special_codes[SpecialCodeIndex::VMIN] = 1;
    hidden.special_codes[SpecialCodeIndex::VTIME] = 0;
    // Echo goes off before the prompt, or a key pasted at once would be on the screen.
    tcsetattr(&stdin, OptionalActions::Flush, &hidden)?;
    let typed = read_typed(&stdin, hidden, prompt);
    let stopped = show(&format!("{STOP_PASTE_MARKS}\n"));
    tcsetattr(&stdin, OptionalActions::Flush, &shown)?;
    let typed = typed?;
    stopped?;
    Ok(typed)
}

fn read_typed(stdin: &Stdin, mut mode: Termios, prompt: &str) -> io::Result<SecretBytes> {
    show(&format!("{ASK_FOR_PASTE_MARKS}{prompt}"))?;
    let mut typed = Typed {
        key: Vec::new(),
        state: State::Typing,
    };
    let mut chunk = [0; 4096];
    while matches!(typed.state, State::Typing | State::Pasting) {
        match retry_on_intr(|| rustix::io::read(stdin, &mut chunk))? {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            count => chunk.iter().take(count).for_each(|byte| typed.push(*byte)),
        }
    }
    // A terminal that doesn't mark a paste sends the lines after the first one late, and the shell
    // would show, run and keep them. A read now ends empty only once the terminal is quiet.
    mode.special_codes[SpecialCodeIndex::VMIN] = 0;
    mode.special_codes[SpecialCodeIndex::VTIME] = QUIET_TENTHS;
    tcsetattr(stdin, OptionalActions::Now, &mode)?;
    loop {
        match retry_on_intr(|| rustix::io::read(stdin, &mut chunk))? {
            0 => break,
            count => chunk.iter().take(count).for_each(|byte| typed.push(*byte)),
        }
    }
    match typed.state {
        State::Cancelled => Err(io::ErrorKind::Interrupted.into()),
        State::Typing | State::Pasting | State::Ended => Ok(SecretBytes::new(typed.key)),
    }
}

fn show(text: &str) -> io::Result<()> {
    let mut stderr = io::stderr();
    stderr.write_all(text.as_bytes())?;
    stderr.flush()
}

struct Typed {
    key: Vec<u8>,
    state: State,
}

enum State {
    Typing,
    Pasting,
    Ended,
    Cancelled,
}

impl Typed {
    fn push(&mut self, byte: u8) {
        match (&self.state, byte) {
            (State::Cancelled, _) => {}
            (_, CTRL_C) => self.state = State::Cancelled,
            _ if self.key.len() > HARD_MAX_SOURCE_RESPONSE_BYTES => self.state = State::Ended,
            (State::Typing, b'\n' | b'\r' | CTRL_D) => {
                self.key.push(b'\n');
                self.state = State::Ended;
            }
            (State::Typing, BACKSPACE | DELETE) => {
                self.key.pop();
            }
            (State::Typing, CTRL_U) => self.key.clear(),
            (State::Typing, _) => self.push_until(byte, PASTE_START, State::Pasting),
            (State::Pasting, _) => self.push_until(byte, PASTE_END, State::Typing),
            (State::Ended, _) => self.key.push(byte),
        }
    }

    fn push_until(&mut self, byte: u8, mark: &[u8], next: State) {
        self.key.push(byte);
        if self.key.ends_with(mark) {
            self.key.truncate(self.key.len() - mark.len());
            self.state = next;
        }
    }
}
