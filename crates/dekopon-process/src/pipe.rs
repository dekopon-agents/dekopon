use std::{
    collections::VecDeque,
    io::Read,
    os::unix::net::UnixStream,
    sync::{
        Arc,
        atomic::{self, AtomicBool},
        mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel},
    },
    time::Duration,
};

use crate::{LimitExceeded, RetainedBytes, TreeContext};

pub struct ChargedBytes {
    pub bytes: Vec<u8>,
    charges: Vec<RetainedBytes>,
}

impl ChargedBytes {
    pub fn into_parts(self) -> (Vec<u8>, Vec<RetainedBytes>) {
        (self.bytes, self.charges)
    }

    fn new() -> Self {
        Self {
            bytes: Vec::new(),
            charges: Vec::new(),
        }
    }

    fn extend(
        &mut self,
        chunk: impl IntoIterator<Item = u8>,
        len: usize,
        budget: &TreeContext,
    ) -> Result<(), LimitExceeded> {
        self.charges.push(budget.retain(len as u64)?);
        self.bytes.extend(chunk);
        Ok(())
    }
}

pub const CHUNK_BYTES: usize = 4 * 1024;

const CAPACITY_CHUNKS: usize = 16;

pub const POLL: Duration = Duration::from_secs(1);

#[derive(Debug, Eq, PartialEq)]
pub enum ReadOutcome {
    Bytes(Vec<u8>),
    End,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub enum WriteOutcome {
    Accepted,
    ReaderGone,
}

#[derive(Debug)]
pub struct PipeWriter<C = ()> {
    sender: SyncSender<Vec<u8>>,
    context: C,
    observe: fn(usize, bool, &C),
}

impl<C> PipeWriter<C> {
    pub fn write(&mut self, bytes: &[u8]) -> WriteOutcome {
        for chunk in bytes.chunks(CHUNK_BYTES) {
            if self.sender.send(chunk.to_vec()).is_err() {
                (self.observe)(0, false, &self.context);
                return WriteOutcome::ReaderGone;
            }
            (self.observe)(chunk.len(), true, &self.context);
        }
        WriteOutcome::Accepted
    }
}

#[derive(Debug)]
enum Source {
    Channel(Receiver<Vec<u8>>),
    Socket(UnixStream),
    Fixed,
}

#[derive(Debug)]
pub struct PipeReader<C = ()> {
    source: Source,
    pending: VecDeque<u8>,
    ended: Arc<AtomicBool>,
    context: C,
    observe: fn(usize, &C),
}

impl<C: Default> Default for PipeReader<C> {
    fn default() -> Self {
        Self::from_bytes(Vec::new(), C::default(), |_, _| {})
    }
}

impl<C> PipeReader<C> {
    pub fn from_socket(
        socket: UnixStream,
        context: C,
        observe: fn(usize, &C),
    ) -> std::io::Result<Self> {
        // The timeout belongs to the socket, so it crosses to another process with it. macOS
        // refuses to set one after the writer has gone.
        socket.set_read_timeout(Some(POLL))?;
        Ok(Self::from_timed_socket(socket, context, observe))
    }

    pub fn from_timed_socket(socket: UnixStream, context: C, observe: fn(usize, &C)) -> Self {
        Self {
            source: Source::Socket(socket),
            pending: VecDeque::new(),
            ended: Arc::default(),
            context,
            observe,
        }
    }

    pub fn from_bytes(bytes: Vec<u8>, context: C, observe: fn(usize, &C)) -> Self {
        Self {
            source: Source::Fixed,
            pending: bytes.into(),
            ended: Arc::new(AtomicBool::new(true)),
            context,
            observe,
        }
    }

    pub fn into_socket(self) -> Option<UnixStream> {
        match self.source {
            Source::Socket(socket) => Some(socket),
            Source::Channel(_) | Source::Fixed => None,
        }
    }

    pub fn ended(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.ended)
    }

    pub fn read(&mut self, budget: &TreeContext) -> Result<ReadOutcome, LimitExceeded> {
        self.read_unless(budget, &AtomicBool::new(false))
    }

    pub fn read_unless(
        &mut self,
        budget: &TreeContext,

        stopped: &AtomicBool,
    ) -> Result<ReadOutcome, LimitExceeded> {
        let outcome = if self.pending.is_empty() {
            self.fetch(budget, stopped)?
        } else {
            ReadOutcome::Bytes(
                self.pending
                    .drain(..self.pending.len().min(CHUNK_BYTES))
                    .collect(),
            )
        };
        if let ReadOutcome::Bytes(bytes) = &outcome {
            self.observe(bytes.len());
        }
        Ok(outcome)
    }

    fn observe(&self, bytes: usize) {
        match self.source {
            Source::Channel(_) | Source::Fixed => (self.observe)(bytes, &self.context),
            Source::Socket(_) => {}
        }
    }

    fn fetch(
        &mut self,
        budget: &TreeContext,
        stopped: &AtomicBool,
    ) -> Result<ReadOutcome, LimitExceeded> {
        loop {
            if self.ended.load(atomic::Ordering::Relaxed) {
                return Ok(ReadOutcome::End);
            }
            if stopped.load(atomic::Ordering::Relaxed) {
                return Ok(ReadOutcome::End);
            }
            if budget.is_cancelled() {
                return Err(LimitExceeded::Cancelled);
            }
            budget.check_deadline()?;
            let bytes = match &mut self.source {
                Source::Fixed => continue,
                Source::Channel(receiver) => {
                    match receiver.recv_timeout(budget.remaining().min(POLL)) {
                        Ok(bytes) => bytes,
                        Err(RecvTimeoutError::Timeout) => continue,
                        Err(RecvTimeoutError::Disconnected) => {
                            self.ended.store(true, atomic::Ordering::Relaxed);
                            continue;
                        }
                    }
                }
                Source::Socket(socket) => {
                    let mut bytes = vec![0; CHUNK_BYTES];
                    match socket.read(&mut bytes) {
                        Ok(0) => {
                            self.ended.store(true, atomic::Ordering::Relaxed);
                            continue;
                        }
                        Ok(count) => {
                            bytes.truncate(count);
                            bytes
                        }
                        Err(error)
                            if matches!(
                                error.kind(),
                                std::io::ErrorKind::WouldBlock
                                    | std::io::ErrorKind::TimedOut
                                    | std::io::ErrorKind::Interrupted
                            ) =>
                        {
                            continue;
                        }
                        Err(_) => {
                            self.ended.store(true, atomic::Ordering::Relaxed);
                            continue;
                        }
                    }
                }
            };
            if !bytes.is_empty() {
                return Ok(ReadOutcome::Bytes(bytes));
            }
        }
    }

    pub fn read_line(
        &mut self,
        budget: &TreeContext,
    ) -> Result<Option<ChargedBytes>, LimitExceeded> {
        let mut line = ChargedBytes::new();
        loop {
            if let Some(offset) = self.pending.iter().position(|byte| *byte == b'\n') {
                line.extend(self.pending.drain(..=offset), offset + 1, budget)?;
                self.observe(line.bytes.len());
                return Ok(Some(line));
            }
            let len = self.pending.len();
            line.extend(self.pending.drain(..), len, budget)?;
            match self.fetch(budget, &AtomicBool::new(false))? {
                ReadOutcome::Bytes(chunk) => self.pending.extend(chunk),
                ReadOutcome::End if line.bytes.is_empty() => return Ok(None),
                ReadOutcome::End => {
                    self.observe(line.bytes.len());
                    return Ok(Some(line));
                }
            }
        }
    }
}

pub fn pipe<R, W>(
    reader_context: R,
    writer_context: W,
    read: fn(usize, &R),
    write: fn(usize, bool, &W),
) -> (PipeWriter<W>, PipeReader<R>) {
    #[expect(
        clippy::disallowed_methods,
        reason = "owner: shell pipe; bound: CAPACITY_CHUNKS and the reader polls against the turn budget"
    )]
    let (sender, receiver) = sync_channel(CAPACITY_CHUNKS);
    (
        PipeWriter {
            sender,
            context: writer_context,
            observe: write,
        },
        PipeReader {
            source: Source::Channel(receiver),
            pending: VecDeque::new(),
            ended: Arc::default(),
            context: reader_context,
            observe: read,
        },
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::{CallBudget, Limits};

    #[test]
    fn a_line_read_leaves_the_rest_of_the_chunk_for_the_next_reader() {
        let budget = TreeContext::new(
            Limits::default(),
            CallBudget::new(32),
            crate::tests::threads(),
        );
        let (mut writer, mut reader) = pipe((), (), |_, _| {}, |_, _, _| {});
        assert_eq!(writer.write(b"a\nbc"), WriteOutcome::Accepted);
        drop(writer);
        assert_eq!(
            reader
                .read_line(&budget)
                .expect("reads")
                .map(|line| line.bytes),
            Some(b"a\n".to_vec())
        );
        assert_eq!(
            reader.read(&budget).expect("reads"),
            ReadOutcome::Bytes(b"bc".to_vec())
        );
        assert_eq!(reader.read(&budget).expect("reads"), ReadOutcome::End);
    }

    fn count(bytes: usize, observed: &Arc<AtomicUsize>) {
        observed.fetch_add(bytes, atomic::Ordering::Relaxed);
    }

    fn drain_lines_then_reads(reader: &mut PipeReader<Arc<AtomicUsize>>) -> Vec<u8> {
        let budget = TreeContext::new(
            Limits::default(),
            CallBudget::new(32),
            crate::tests::threads(),
        );
        let mut seen = reader
            .read_line(&budget)
            .expect("reads")
            .expect("a line")
            .bytes;
        while let ReadOutcome::Bytes(chunk) = reader.read(&budget).expect("reads") {
            seen.extend(chunk);
        }
        seen
    }

    #[test]
    fn a_line_read_then_a_read_observes_each_byte_once() {
        let observed = Arc::new(AtomicUsize::new(0));
        let (mut writer, mut reader) = pipe(Arc::clone(&observed), (), count, |_, _, _| {});
        assert_eq!(writer.write(b"a\nbc"), WriteOutcome::Accepted);
        drop(writer);
        assert_eq!(drain_lines_then_reads(&mut reader), b"a\nbc".to_vec());
        assert_eq!(observed.load(atomic::Ordering::Relaxed), 4);
    }

    #[test]
    fn a_from_bytes_line_read_is_observed() {
        let observed = Arc::new(AtomicUsize::new(0));
        let mut reader = PipeReader::from_bytes(b"a\nbc".to_vec(), Arc::clone(&observed), count);
        assert_eq!(drain_lines_then_reads(&mut reader), b"a\nbc".to_vec());
        assert_eq!(observed.load(atomic::Ordering::Relaxed), 4);
    }

    #[test]
    fn a_growing_line_and_drain_are_charged_before_appending() {
        let budget = TreeContext::new(
            Limits {
                max_value_bytes: 12,
                ..Limits::default()
            },
            CallBudget::new(32),
            crate::tests::threads(),
        );
        let (mut writer, mut reader) = pipe((), (), |_, _| {}, |_, _, _| {});
        assert_eq!(writer.write(b"1234567890123456"), WriteOutcome::Accepted);
        drop(writer);
        assert!(matches!(
            reader.read_line(&budget),
            Err(LimitExceeded::ValueBytes { maximum: 12 })
        ));
        assert_eq!(budget.value_bytes(), 0);
    }

    #[test]
    fn a_read_past_the_deadline_fails_without_waiting() {
        let budget = TreeContext::new(
            Limits {
                timeout: Duration::ZERO,
                ..Limits::default()
            },
            CallBudget::new(32),
            crate::tests::threads(),
        );
        let (_writer, mut reader) = pipe((), (), |_, _| {}, |_, _, _| {});
        assert!(matches!(
            reader.read(&budget),
            Err(LimitExceeded::Deadline { .. })
        ));
    }

    #[test]
    fn a_writer_learns_the_reader_is_gone_instead_of_blocking() {
        let (mut writer, reader) = pipe((), (), |_, _| {}, |_, _, _| {});
        drop(reader);
        assert_eq!(writer.write(b"x"), WriteOutcome::ReaderGone);
    }
}
