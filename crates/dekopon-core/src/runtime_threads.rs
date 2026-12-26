use std::{
    env::{self, VarError},
    num::NonZeroUsize,
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::Duration,
};

use clap::{Command, error::ErrorKind};
use tokio::runtime::Builder;

pub const MAX_RUNTIME_THREADS: usize = 4096;

#[derive(Debug, Eq, PartialEq)]
pub enum Workers {
    Pool(Option<NonZeroUsize>),
    CurrentThread,
}

#[derive(Debug, Eq, PartialEq)]
pub struct RuntimeThreads {
    pub workers: Workers,
    pub blocking: usize,
    pub keep_alive: Option<Duration>,
    pub name: &'static str,
}

impl RuntimeThreads {
    #[expect(
        clippy::disallowed_methods,
        reason = "owner: the calling program, which shuts it down through the gateway's bounded_runtime, the broker's observed::finish or the console's shutdown_console_runtime, or drops it when idle or access ends; bound: one runtime, at most MAX_RUNTIME_THREADS workers and as many blocking threads"
    )]
    pub fn builder(self, command: fn() -> Command) -> Result<Builder, clap::Error> {
        let refuse = |words: String| command().error(ErrorKind::ValueValidation, words);
        let workers = match self.workers {
            Workers::CurrentThread => None,
            Workers::Pool(Some(workers)) => Some(workers.get()),
            Workers::Pool(None) => Some(match env::var("TOKIO_WORKER_THREADS") {
                Ok(value) => value
                    .parse::<NonZeroUsize>()
                    .map_err(|error| refuse(format!("invalid TOKIO_WORKER_THREADS: {error}")))?
                    .get(),
                Err(VarError::NotPresent) => {
                    thread::available_parallelism().map_or(1, NonZeroUsize::get)
                }
                Err(error @ VarError::NotUnicode(_)) => return Err(refuse(error.to_string())),
            }),
        };
        if workers.unwrap_or(1).max(self.blocking) > MAX_RUNTIME_THREADS {
            return Err(refuse(format!(
                "worker and blocking thread counts must each be at most {MAX_RUNTIME_THREADS}"
            )));
        }

        let mut builder = match workers {
            Some(workers) => {
                let mut builder = Builder::new_multi_thread();
                builder.worker_threads(workers);
                builder
            }
            None => Builder::new_current_thread(),
        };
        let next = AtomicUsize::new(0);
        builder
            .enable_all()
            .max_blocking_threads(self.blocking)
            .thread_name_fn(move || {
                let index = next.fetch_add(1, Ordering::Relaxed) % 100_000_000;
                format!("{}-{index}", self.name)
            });
        if let Some(keep_alive) = self.keep_alive {
            builder.thread_keep_alive(keep_alive);
        }
        Ok(builder)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        process,
        sync::{Arc, Barrier},
    };

    use tokio::task::{JoinSet, spawn_blocking};

    use super::*;

    fn program() -> Command {
        Command::new("program")
    }

    fn threads(workers: Workers, blocking: usize) -> RuntimeThreads {
        RuntimeThreads {
            workers,
            blocking,
            keep_alive: None,
            name: "test-rt",
        }
    }

    #[test]
    fn an_option_wins_over_the_variable_over_the_cores_and_a_bad_count_is_refused() {
        const ROW: &str = "DEKOPON_TEST_RUNTIME_THREADS_ROW";
        const TOO_MANY: &str = "worker and blocking thread counts must each be at most 4096";
        let cores = thread::available_parallelism().unwrap().get();
        let pool = |workers| Workers::Pool(NonZeroUsize::new(workers));
        let unset = || Workers::Pool(None);
        let above_cores = (cores + 1).to_string();
        let rows = [
            (pool(cores + 2), 1, Some(&*above_cores), Ok(cores + 2)),
            (pool(cores + 2), 1, Some("many"), Ok(cores + 2)),
            (unset(), 1, Some(&*above_cores), Ok(cores + 1)),
            (unset(), 1, None, Ok(cores)),
            (Workers::CurrentThread, 1, Some("many"), Ok(1)),
            (
                unset(),
                1,
                Some("many"),
                Err("invalid TOKIO_WORKER_THREADS: invalid digit found in string"),
            ),
            (
                unset(),
                1,
                Some("0"),
                Err("invalid TOKIO_WORKER_THREADS: number would be zero for non-zero type"),
            ),
            (unset(), 1, Some("4097"), Err(TOO_MANY)),
            (pool(4097), 1, None, Err(TOO_MANY)),
            (pool(1), 4097, None, Err(TOO_MANY)),
            (Workers::CurrentThread, 4097, None, Err(TOO_MANY)),
            (pool(usize::MAX), usize::MAX, None, Err(TOO_MANY)),
        ];
        let chosen = env::var(ROW).ok().map(|row| row.parse::<usize>().unwrap());
        for (row, (workers, blocking, variable, expected)) in rows.into_iter().enumerate() {
            let Some(chosen) = chosen else {
                let mut child = process::Command::new(env::current_exe().unwrap());
                child
                    .args(["--exact", "runtime_threads::tests::an_option_wins_over_the_variable_over_the_cores_and_a_bad_count_is_refused"])
                    .env(ROW, row.to_string())
                    .env_remove("TOKIO_WORKER_THREADS")
                    .envs(variable.map(|value| ("TOKIO_WORKER_THREADS", value)));
                let output = child.output().unwrap();
                assert!(
                    output.status.success(),
                    "row {row}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                continue;
            };
            if row != chosen {
                continue;
            }
            match (threads(workers, blocking).builder(program), expected) {
                (Ok(mut builder), Ok(workers)) => {
                    assert_eq!(builder.build().unwrap().metrics().num_workers(), workers);
                }
                (Err(error), Err(words)) => {
                    let refusal = program().error(ErrorKind::ValueValidation, words);
                    assert_eq!(error.kind(), refusal.kind());
                    assert_eq!(error.to_string(), refusal.to_string());
                }
                (built, expected) => panic!("{built:?} where {expected:?} was expected"),
            }
        }
    }

    #[test]
    fn worker_and_blocking_threads_carry_the_name_and_a_number() {
        let runtime = threads(Workers::Pool(NonZeroUsize::new(2)), 1)
            .builder(program)
            .unwrap()
            .build()
            .unwrap();
        let name = || thread::current().name().unwrap().to_owned();
        let names = runtime.block_on(async move {
            let barrier = Arc::new(Barrier::new(2));
            let mut tasks = JoinSet::new();
            for _ in 0..2 {
                let barrier = Arc::clone(&barrier);
                tasks.spawn(async move {
                    barrier.wait();
                    name()
                });
            }
            let mut names = tasks.join_all().await;
            names.push(spawn_blocking(name).await.unwrap());
            names
        });
        assert_eq!(
            BTreeSet::from_iter(names),
            BTreeSet::from(["test-rt-0", "test-rt-1", "test-rt-2"].map(str::to_owned))
        );
    }
}
