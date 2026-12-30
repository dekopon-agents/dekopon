use std::{
    io,
    sync::Arc,
    thread::{self, Scope, ScopedJoinHandle},
};

use dekopon_concurrency::{Permit, Refuse, Semaphore, offload};
use tokio::{runtime::Handle, sync::oneshot};

use crate::LimitExceeded;

#[derive(Clone, Debug)]
pub struct ShellThreads {
    permits: Arc<Semaphore<Refuse>>,
    maximum: u32,
    runtime: Handle,
}

impl ShellThreads {
    pub const STACK_BYTES: usize = 2 * 1024 * 1024;

    #[must_use]
    pub fn new(maximum: u32, runtime: Handle) -> Self {
        Self {
            permits: Arc::new(Semaphore::refusing("shell.threads", maximum as usize)),
            maximum,
            runtime,
        }
    }

    #[must_use]
    pub const fn maximum(&self) -> u32 {
        self.maximum
    }

    #[must_use]
    pub const fn runtime(&self) -> &Handle {
        &self.runtime
    }

    pub fn has_capacity(&self) -> bool {
        self.available() > 0
    }

    #[must_use]
    pub fn available(&self) -> usize {
        self.permits.available_permits()
    }

    #[track_caller]
    pub fn reserve<const N: usize>(&self) -> Result<[ThreadPermit; N], LimitExceeded> {
        self.reserve_many(N)?
            .try_into()
            .map_err(|_unsplit: Vec<ThreadPermit>| self.exhausted())
    }

    #[track_caller]
    pub fn reserve_many(&self, count: usize) -> Result<Vec<ThreadPermit>, LimitExceeded> {
        let mut permits = Vec::with_capacity(count);
        let Some(last) = count.checked_sub(1) else {
            return Ok(permits);
        };
        let requested = u32::try_from(count).map_err(|_oversized| self.exhausted())?;
        let mut group = self
            .permits
            .try_acquire_many(requested)
            .map_err(|_busy| self.exhausted())?;
        for _ in 0..last {
            let one = group.split(1).ok_or_else(|| self.exhausted())?;
            permits.push(self.permit(one));
        }
        permits.push(self.permit(group));
        Ok(permits)
    }

    fn permit(&self, permit: Permit) -> ThreadPermit {
        ThreadPermit {
            permit,
            runtime: self.runtime.clone(),
        }
    }

    const fn exhausted(&self) -> LimitExceeded {
        LimitExceeded::ShellThreads {
            maximum: self.maximum,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ThreadName(&'static str);

impl ThreadName {
    #[must_use]
    pub const fn new(name: &'static str) -> Self {
        assert!(name.len() <= 15, "a thread name is at most 15 bytes");
        Self(name)
    }
}

#[derive(Debug)]
#[must_use]
pub struct ThreadPermit {
    permit: Permit,
    runtime: Handle,
}

struct Completed(Option<oneshot::Sender<()>>);

impl Drop for Completed {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            done.send(()).unwrap_or(());
        }
    }
}

impl ThreadPermit {
    pub fn spawn_owned<T: Send + 'static>(
        self,
        name: ThreadName,
        run: impl FnOnce() -> T + Send + 'static,
    ) -> io::Result<impl Future<Output = Result<thread::Result<T>, tokio::task::JoinError>> + Send>
    {
        let Self { permit, runtime } = self;
        let (done, completed) = oneshot::channel();
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: the returned join operation, retained by the gateway; bound: the ShellThreads permit moved into the thread"
        )]
        let thread = thread::Builder::new()
            .name(name.0.to_owned())
            .stack_size(ShellThreads::STACK_BYTES)
            .spawn(move || {
                let _completed = Completed(Some(done));
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _runtime = runtime.enter();
                    run()
                }));
                (permit, result)
            })?;
        Ok(async move {
            drop(completed.await);
            // Closure completion precedes TLS destruction, so even the final join stays off workers.
            offload(move || match thread.join() {
                Ok((_permit, result)) => result,
                Err(payload) => Err(payload),
            })
            .await
            .map_err(Into::into)
        })
    }

    pub fn spawn<'scope, T: Send + 'scope>(
        self,
        scope: &'scope Scope<'scope, '_>,
        name: ThreadName,
        run: impl FnOnce() -> T + Send + 'scope,
    ) -> io::Result<ScopedJoinHandle<'scope, T>> {
        self.spawn_answering(scope, name, run, |result| result)
    }

    // The permit goes back before `answer`, since whoever hears it may ask for a thread at once.
    pub fn spawn_answering<'scope, T, A: Send + 'scope>(
        self,
        scope: &'scope Scope<'scope, '_>,
        name: ThreadName,
        run: impl FnOnce() -> T + Send + 'scope,
        answer: impl FnOnce(T) -> A + Send + 'scope,
    ) -> io::Result<ScopedJoinHandle<'scope, A>> {
        let Self { permit, runtime } = self;
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: the caller's thread::scope joins it; bound: the ShellThreads permit moved into the thread"
        )]
        thread::Builder::new()
            .name(name.0.to_owned())
            .stack_size(ShellThreads::STACK_BYTES)
            .spawn_scoped(scope, move || {
                let _runtime = runtime.enter();
                let result = run();
                drop(permit);
                answer(result)
            })
    }
}
