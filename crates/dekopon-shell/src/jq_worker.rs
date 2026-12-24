use std::{
    path::{Path, PathBuf},
    process::{Child, Command, ExitCode, Stdio},
    sync::OnceLock,
};

use jaq_json::Val;

use dekopon_core::env_file::JQ_WORKER_MARKER;
static EXECUTABLE: OnceLock<PathBuf> = OnceLock::new();

pub fn set_worker_executable(path: PathBuf) -> Result<(), PathBuf> {
    EXECUTABLE.set(path)
}

pub(crate) fn executable() -> Option<&'static PathBuf> {
    EXECUTABLE.get()
}

pub fn run_jq_worker_if_requested() -> Option<ExitCode> {
    std::env::var_os(JQ_WORKER_MARKER)?;
    Some(match serve() {
        Ok(()) => ExitCode::SUCCESS,
        Err(super::builtins::jq::WorkerFailure::InvalidInput(message)) => {
            eprintln!("{message}");
            ExitCode::from(2)
        }
        Err(super::builtins::jq::WorkerFailure::Failed(message)) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    })
}

fn serve() -> Result<(), super::builtins::jq::WorkerFailure> {
    use super::builtins::jq::WorkerFailure;
    #[cfg(target_os = "linux")]
    limit_memory(rustix::process::Resource::As, "VmSize:")
        .map_err(|error| WorkerFailure::Failed(format!("jq: {error}")))?;

    let mut stdin = std::io::stdin().lock();
    let mut header = String::new();
    std::io::BufRead::read_line(&mut stdin, &mut header)
        .map_err(|error| WorkerFailure::Failed(format!("jq: invalid worker request: {error}")))?;
    let (filter, slurp, bindings): (String, bool, Vec<(String, String)>) =
        serde_json::from_str(&header).map_err(|error| {
            WorkerFailure::Failed(format!("jq: invalid worker request: {error}"))
        })?;
    let documents = serde_json::Deserializer::from_reader(stdin).into_iter::<Val>();
    let input: Box<dyn Iterator<Item = Result<Val, serde_json::Error>>> = if slurp {
        Box::new(std::iter::once(documents.collect()))
    } else {
        Box::new(documents)
    };
    super::builtins::jq::run_filter(&filter, &bindings, input, &mut std::io::stdout().lock())
}

pub(crate) const MEMORY_HEADROOM: u64 = 256 * 1024 * 1024;

#[cfg(target_os = "linux")]
pub(crate) fn limit_memory(resource: rustix::process::Resource, held: &str) -> Result<(), String> {
    use rustix::process::{Rlimit, setrlimit};

    std::fs::write("/proc/self/oom_score_adj", "1000")
        .map_err(|error| format!("could not adjust worker OOM score: {error}"))?;
    let status = std::fs::read_to_string("/proc/self/status")
        .map_err(|error| format!("could not read worker memory: {error}"))?;
    let baseline = status
        .lines()
        .find_map(|line| line.strip_prefix(held).map(str::trim))
        .and_then(|value| value.split_whitespace().next())
        .and_then(|value| value.parse::<u64>().ok())
        .and_then(|kib| kib.checked_mul(1024))
        .ok_or_else(|| format!("could not parse worker {held}"))?;
    let ceiling = baseline
        .checked_add(MEMORY_HEADROOM)
        .ok_or_else(|| "worker memory limit overflowed".to_owned())?;
    setrlimit(
        resource,
        Rlimit {
            current: Some(ceiling),
            maximum: Some(ceiling),
        },
    )
    .map_err(|error| format!("could not limit worker memory: {error}"))
}

pub(crate) struct WorkerChild(pub(crate) Child);

impl WorkerChild {
    pub(crate) fn spawn(path: &Path) -> std::io::Result<Self> {
        let mut command = Command::new(path);
        command
            .env_clear()
            .env(JQ_WORKER_MARKER, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(target_os = "macos")]
        let _guard = dekopon_core::SPAWN_LOCK.lock();
        command.spawn().map(Self)
    }
}

impl Drop for WorkerChild {
    fn drop(&mut self) {
        let _kill_result = self.0.kill();
        let _wait_result = self.0.wait();
    }
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use std::{
        collections::VecDeque,
        io::{ErrorKind, Read as _},
        os::{fd::AsFd as _, unix::net::UnixStream},
        path::Path,
    };

    use dekopon_broker_protocol::{DescriptorStream, FrameLimits};

    use super::WorkerChild;
    use crate::Streams;

    const LIVING_WORKERS: usize = 16;

    fn held_open_beside(starts: usize, mut open: impl FnMut() -> Vec<UnixStream>) -> usize {
        std::thread::scope(|scope| {
            let workers = scope.spawn(|| {
                let mut living = VecDeque::new();
                for _ in 0..starts {
                    living.push_back(WorkerChild::spawn(Path::new("/bin/cat")).unwrap());
                    if living.len() > LIVING_WORKERS {
                        living.pop_front();
                    }
                }
            });
            let mut held = 0;
            while !workers.is_finished() {
                let readers = open();
                // A worker halfway through its start holds every descriptor until it execs.
                let _no_start_is_halfway = dekopon_core::SPAWN_LOCK.lock();
                for mut reader in readers {
                    reader.set_nonblocking(true).unwrap();
                    match reader.read(&mut [0]) {
                        Ok(0) => {}
                        Err(error) if error.kind() == ErrorKind::WouldBlock => held += 1,
                        other => panic!("expected the end of the stream: {other:?}"),
                    }
                }
            }
            workers.join().unwrap();
            held
        })
    }

    #[test]
    fn a_stream_ends_once_its_writer_closes_while_workers_start() {
        let made = held_open_beside(1200, || {
            (0..64)
                .map(|_| {
                    let (reader, _closed) = Streams::socket_pair().unwrap();
                    reader
                })
                .collect()
        });

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (mut sender, mut receiver) = runtime.block_on(async {
            let (sender, receiver) = tokio::net::UnixStream::pair().unwrap();
            (
                DescriptorStream::new(sender),
                DescriptorStream::new(receiver),
            )
        });
        let received = held_open_beside(3000, || {
            let (reader, writer) = Streams::socket_pair().unwrap();
            runtime.block_on(async {
                sender
                    .write_frame(&(), &[writer.as_fd()], FrameLimits::default())
                    .await
                    .unwrap();
                let ((), descriptors) = receiver.read_frame(FrameLimits::default()).await.unwrap();
                assert_eq!(descriptors.len(), 1);
            });
            drop(writer);
            vec![reader]
        });

        assert_eq!(
            (made, received),
            (0, 0),
            "streams held open (made, received)"
        );
    }
}
