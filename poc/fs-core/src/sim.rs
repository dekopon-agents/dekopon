//! A stand-in for the shell's pipeline: stages on threads joined by bounded pipes of
//! 16 × 4 KiB, the in-process interpreter's shape (deko-fs PLAN Facts).

#![allow(
    clippy::disallowed_methods,
    reason = "PoC pipeline stages and test workers; the real shell admits threads through ShellThreads"
)]

use std::{
    path::PathBuf,
    sync::{
        Arc,
        mpsc::{Receiver, SyncSender, sync_channel},
    },
    thread,
    time::{Duration, Instant},
};

use crate::{
    Broker, Invocation, Pool, StageStart, WorkspaceError,
    identity::{AttestedConversation, Isolation, Level, PoolIdentity},
    lock::LockSnapshot,
};

pub const PIPE_CHUNK: usize = 4096;
pub const PIPE_SLOTS: usize = 16;
pub const PIPE_BYTES: usize = PIPE_CHUNK * PIPE_SLOTS;

pub fn pipe() -> (SyncSender<Vec<u8>>, Receiver<Vec<u8>>) {
    sync_channel(PIPE_SLOTS)
}

/// `fs cat PATH`: streams a committed file into the pipe.
pub fn fs_cat(pool: &Pool, path: &str, out: &SyncSender<Vec<u8>>) -> Result<u64, WorkspaceError> {
    let reader = pool.open(path)?;
    let mut offset = 0;
    loop {
        let chunk = reader.read_at(offset, PIPE_CHUNK as u32)?;
        if chunk.is_empty() {
            return Ok(offset);
        }
        offset += chunk.len() as u64;
        if out.send(chunk).is_err() {
            return Ok(offset);
        }
    }
}

/// A middle stage such as `tr a-z A-Z`.
pub fn transform(input: &Receiver<Vec<u8>>, out: &SyncSender<Vec<u8>>, map: fn(&mut [u8])) {
    for mut chunk in input {
        map(&mut chunk);
        if out.send(chunk).is_err() {
            return;
        }
    }
}

pub fn uppercase(chunk: &mut [u8]) {
    chunk.make_ascii_uppercase();
}

pub struct PutRun {
    pub bytes: u64,
    /// Lock counters just before the invocation's finish: streaming must not have moved them.
    pub before_finish: LockSnapshot,
}

/// `fs put PATH`: stages stdin, commits at EOF, publishes at the invocation's finish.
pub fn fs_put(
    broker: &Broker,
    pool: &Arc<Pool>,
    path: &str,
    input: &Receiver<Vec<u8>>,
) -> Result<PutRun, WorkspaceError> {
    let mut staged = pool.stage(path, StageStart::Empty)?;
    let mut offset = 0;
    for chunk in input {
        staged.write_at(offset, &chunk)?;
        offset += chunk.len() as u64;
    }
    let mut invocation = Invocation::new();
    staged.commit(&mut invocation);
    let before_finish = broker.lock_stats();
    let finished = invocation.finish(true);
    if let Some((_, error)) = finished.failed.into_iter().next() {
        return Err(error);
    }
    Ok(PutRun {
        bytes: offset,
        before_finish,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StartOrder {
    ReaderFirst,
    WriterFirst,
}

pub struct PipelineRun {
    pub bytes: u64,
    pub elapsed: Duration,
    pub locks_before: LockSnapshot,
    pub locks_before_finish: LockSnapshot,
    pub locks_after: LockSnapshot,
}

/// How long the first-started stage runs alone: long enough to fill the pipe and block (reader
/// first) or to stage its file and block on an empty pipe (writer first).
pub const STAGGER: Duration = Duration::from_millis(50);

/// `fs cat SRC [| tr a-z A-Z] | fs put DST`, the first-started stage running alone for
/// `STAGGER`.
pub fn run_pipeline(
    broker: &Broker,
    pool: &Arc<Pool>,
    src: &str,
    dst: &str,
    order: StartOrder,
    map: Option<fn(&mut [u8])>,
) -> Result<PipelineRun, WorkspaceError> {
    let locks_before = broker.lock_stats();
    let started = Instant::now();
    let (cat_tx, cat_rx) = pipe();
    let (mid_tx, mid_rx) = pipe();
    let result = thread::scope(|scope| {
        let start_cat = || {
            scope.spawn(move || {
                let sent = fs_cat(pool, src, &cat_tx);
                drop(cat_tx);
                sent
            })
        };
        let start_rest = || {
            scope.spawn(move || {
                let put_input = match map {
                    Some(map) => {
                        let mid = scope.spawn(move || transform(&cat_rx, &mid_tx, map));
                        let run = fs_put(broker, pool, dst, &mid_rx);
                        let _ = mid.join();
                        return run;
                    }
                    None => cat_rx,
                };
                drop(mid_tx);
                drop(mid_rx);
                fs_put(broker, pool, dst, &put_input)
            })
        };
        let (cat, put) = match order {
            StartOrder::ReaderFirst => {
                let cat = start_cat();
                thread::sleep(STAGGER);
                (cat, start_rest())
            }
            StartOrder::WriterFirst => {
                let put = start_rest();
                thread::sleep(STAGGER);
                (start_cat(), put)
            }
        };
        let sent = cat.join().unwrap_or(Err(WorkspaceError::NotFound))?;
        let put = put.join().unwrap_or(Err(WorkspaceError::NotFound))?;
        debug_assert_eq!(sent, put.bytes);
        Ok::<_, WorkspaceError>(put)
    })?;
    Ok(PipelineRun {
        bytes: result.bytes,
        elapsed: started.elapsed(),
        locks_before,
        locks_before_finish: result.before_finish,
        locks_after: broker.lock_stats(),
    })
}

/// Writes `bytes` to `path` in one committed, published invocation.
pub fn put_bytes(pool: &Arc<Pool>, path: &str, bytes: &[u8]) -> Result<(), WorkspaceError> {
    let mut staged = pool.stage(path, StageStart::Empty)?;
    for (index, chunk) in bytes.chunks(1024 * 1024).enumerate() {
        staged.write_at((index * 1024 * 1024) as u64, chunk)?;
    }
    let mut invocation = Invocation::new();
    staged.commit(&mut invocation);
    match invocation.finish(true).failed.into_iter().next() {
        Some((_, error)) => Err(error),
        None => Ok(()),
    }
}

pub fn read_all(pool: &Pool, path: &str) -> Result<Vec<u8>, WorkspaceError> {
    let reader = pool.open(path)?;
    let mut out = Vec::new();
    loop {
        let chunk = reader.read_at(out.len() as u64, crate::MAX_READ_BYTES)?;
        if chunk.is_empty() {
            return Ok(out);
        }
        out.extend_from_slice(&chunk);
    }
}

pub fn slack(channel: &str, thread: Option<&str>) -> AttestedConversation {
    AttestedConversation {
        transport_kind: "slack".to_owned(),
        transport: "T0BREHNAYHW".to_owned(),
        channel: channel.to_owned(),
        thread: thread.map(str::to_owned),
    }
}

pub fn thread_pool(agent: &str) -> PoolIdentity {
    PoolIdentity::new(
        agent,
        Level::Thread,
        Isolation::Shared,
        &slack("C0CDH8PFHKK", Some("1765100000.000100")),
    )
}

/// A fresh directory under the system temp dir; the caller removes it.
pub fn scratch(tag: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let dir =
        std::env::temp_dir().join(format!("fs-core-poc-{tag}-{}-{nanos}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    dir
}

/// Deterministic test content: `len` bytes of lowercase text with newlines.
pub fn text(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|index| match index % 64 {
            63 => b'\n',
            column => b'a' + ((column as u8).wrapping_add(seed)) % 26,
        })
        .collect()
}
