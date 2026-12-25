use std::io::{self, BufRead as _, IsTerminal as _, Read as _, Write as _};

use dekopon_brokerd::HARD_MAX_SOURCE_RESPONSE_BYTES;
use dekopon_core::{SecretBytes, SecretDrn};
use rustix::termios::{LocalModes, OptionalActions, tcgetattr, tcsetattr};

pub(crate) fn read_key(drn: &SecretDrn, hosts: &str) -> io::Result<SecretBytes> {
    let stdin = io::stdin();
    let mut key = Vec::new();
    // One byte past the limit, so the slot refuses a longer key instead of saving part of it.
    let mut input = stdin.lock().take(HARD_MAX_SOURCE_RESPONSE_BYTES as u64 + 1);
    if !stdin.is_terminal() {
        input.read_to_end(&mut key)?;
        return Ok(SecretBytes::new(key));
    }
    let shown = tcgetattr(&stdin)?;
    let mut hidden = shown.clone();
    hidden.local_modes.remove(LocalModes::ECHO);
    // Echo goes off before the prompt, or a key pasted at once would be on the screen.
    tcsetattr(&stdin, OptionalActions::Flush, &hidden)?;
    let read = prompt(drn, hosts).and_then(|()| input.read_until(b'\n', &mut key));
    // Flushing drops the rest of a pasted key of several lines, which the shell would run and keep.
    tcsetattr(&stdin, OptionalActions::Flush, &shown)?;
    eprintln!();
    read?;
    Ok(SecretBytes::new(key))
}

fn prompt(drn: &SecretDrn, hosts: &str) -> io::Result<()> {
    let mut stderr = io::stderr();
    write!(stderr, "Key for {drn}, sent to {hosts} (hidden): ")?;
    stderr.flush()
}
