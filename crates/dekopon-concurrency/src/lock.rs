use std::{
    future::poll_fn,
    ops::{Deref, DerefMut},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    task::Poll,
    time::{Duration, Instant},
};

use crate::{
    Kind, Refused,
    record::{Caller, Hold, Primitive, SPAN_FLOOR, Take, Wait, async_now, recording},
};

#[derive(Debug)]
struct AsyncLock {
    name: &'static str,
    #[expect(
        clippy::disallowed_types,
        reason = "serialize each raw attempt with its holder snapshot"
    )]
    holder: parking_lot::Mutex<AsyncHolders>,
    active: AtomicBool,
}

#[derive(Debug)]
struct AsyncHolders {
    first: Option<Caller>,
    readers: Vec<Caller>,
}

#[derive(Debug)]
enum Publication {
    First,
    Reader(Caller),
}

impl AsyncHolders {
    #[inline]
    fn publish(&mut self, active: &AtomicBool, caller: Caller) -> Publication {
        if self.readers.is_empty() && !active.load(Relaxed) {
            self.first = Some(caller);
            active.store(true, Relaxed);
            Publication::First
        } else {
            self.readers.push(caller);
            Publication::Reader(caller)
        }
    }

    fn current(&self, active: &AtomicBool) -> Option<Caller> {
        self.readers
            .last()
            .copied()
            .or_else(|| self.first.filter(|_| active.load(Relaxed)))
    }
}

impl AsyncLock {
    #[expect(
        clippy::disallowed_types,
        reason = "serialize holder publication and snapshots per named lock"
    )]
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            holder: parking_lot::Mutex::new(AsyncHolders {
                first: None,
                readers: Vec::new(),
            }),
            active: AtomicBool::new(false),
        }
    }

    #[track_caller]
    fn take(&self, kind: Kind) -> Take {
        Primitive {
            name: self.name,
            kind,
            hold_threshold: Some(SPAN_FLOOR),
        }
        .take(async_now)
    }

    async fn backpressure<G>(
        &self,
        mut take: Take,
        future: impl Future<Output = G>,
    ) -> AsyncGuard<'_, G> {
        if !recording() {
            return Owner::Borrowed(self).unrecorded(future.await);
        }
        let mut wait = None;
        let grant = self.acquire(&mut take, &mut wait, future).await;
        self.accept(grant, take, wait)
    }

    async fn deadline<G>(
        &self,
        mut take: Take,
        duration: Duration,
        future: impl Future<Output = G>,
    ) -> Result<AsyncGuard<'_, G>, Refused> {
        if duration.is_zero() {
            return Err(take.refuse_lock(None, None));
        }
        let mut wait = None;
        let started = async_now();
        tokio::select! {
            biased;
            () = tokio::time::sleep(duration) => {
                let elapsed = async_now().duration_since(started);
                Err(take.refuse_lock(wait, Some(elapsed)))
            }
            grant = self.acquire(&mut take, &mut wait, future) => {
                let elapsed = grant.started.duration_since(started);
                // Tokio rounds the timer up to the next millisecond.
                if elapsed >= duration {
                    self.release(grant.publication);
                    drop(grant.guard);
                    return Err(take.refuse_lock(wait, Some(elapsed)));
                }
                Ok(self.accept(grant, take, wait))
            }
        }
    }

    async fn acquire<G>(
        &self,
        take: &mut Take,
        wait: &mut Option<Wait>,
        future: impl Future<Output = G>,
    ) -> Grant<G> {
        // Charge the poll before Tokio can reserve permits and yield for budget.
        let mut future = pin!(tokio::task::unconstrained(future));
        let mut timer = pin!(None);
        tokio::task::coop::cooperative(poll_fn(|cx| {
            let holder = recording().then(|| self.holder.lock());
            match future.as_mut().poll(cx) {
                Poll::Ready(guard) => {
                    let started = async_now();
                    Poll::Ready(Grant {
                        guard,
                        started,
                        publication: holder
                            .map(|mut slot| slot.publish(&self.active, take.caller())),
                    })
                }
                Poll::Pending => {
                    if let Some(slot) = holder {
                        let caller = slot.current(&self.active);
                        drop(slot);
                        wait.get_or_insert_with(|| {
                            take.behind_async(caller);
                            take.wait(None, async_now())
                        })
                        .poll_timer(timer.as_mut(), cx);
                    }
                    Poll::Pending
                }
            }
        }))
        .await
    }

    fn accept<G>(&self, grant: Grant<G>, take: Take, wait: Option<Wait>) -> AsyncGuard<'_, G> {
        AsyncGuard {
            guard: grant.guard,
            _hold: grant
                .publication
                .as_ref()
                .map(|_| take.acquired(wait, grant.started)),
            publication: grant.publication,
            owner: Owner::Borrowed(self),
        }
    }

    #[inline]
    fn release(&self, publication: Option<Publication>) {
        // Retire the line before Tokio can wake the next owner, without holding a mutex across wake.
        match publication {
            None => {}
            Some(Publication::First) => self.active.store(false, Relaxed),
            Some(Publication::Reader(caller)) => self.release_reader(caller),
        }
    }

    fn release_reader(&self, caller: Caller) {
        let mut slot = self.holder.lock();
        if let Some(index) = slot.readers.iter().rposition(|site| *site == caller) {
            slot.readers.remove(index);
        }
    }
}

struct Grant<G> {
    guard: G,
    started: Instant,
    publication: Option<Publication>,
}

#[derive(Debug)]
enum Owner<'a, T, P> {
    Borrowed(&'a AsyncLock),
    Owned(Arc<AsyncMutex<T, P>>),
}

impl<'a, T, P> Owner<'a, T, P> {
    fn lock(&self) -> &AsyncLock {
        match self {
            Self::Borrowed(lock) => lock,
            Self::Owned(owner) => &owner.lock,
        }
    }

    fn unrecorded<G>(self, guard: G) -> AsyncGuard<'a, G, T, P> {
        AsyncGuard {
            guard,
            publication: None,
            _hold: None,
            owner: self,
        }
    }

    #[inline]
    fn attempt<G>(
        self,
        mut take: Take,
        attempt: impl FnOnce() -> Option<G>,
    ) -> Result<AsyncGuard<'a, G, T, P>, Refused> {
        if !recording() {
            return attempt()
                .map(|guard| self.unrecorded(guard))
                .ok_or_else(|| take.refuse_lock(None, Some(Duration::ZERO)));
        }
        let lock = self.lock();
        let mut slot = lock.holder.lock();
        let Some(guard) = attempt() else {
            take.behind_async(slot.current(&lock.active));
            drop(slot);
            return Err(take.refuse_lock(None, Some(Duration::ZERO)));
        };
        let started = async_now();
        let publication = slot.publish(&lock.active, take.caller());
        drop(slot);
        Ok(AsyncGuard {
            guard,
            publication: Some(publication),
            _hold: Some(take.acquired(None, started)),
            owner: self,
        })
    }
}

#[must_use]
#[derive(Debug)]
pub struct AsyncGuard<'a, G, T = (), P = ()> {
    // Fields drop in order: unlock before recording the hold and releasing an owned lock.
    guard: G,
    publication: Option<Publication>,
    _hold: Option<Hold>,
    owner: Owner<'a, T, P>,
}

impl<G, T, P> Drop for AsyncGuard<'_, G, T, P> {
    #[inline]
    fn drop(&mut self) {
        if self.publication.is_some() {
            self.owner.lock().release(self.publication.take());
        }
    }
}

#[must_use]
#[derive(Debug)]
pub struct BlockingGuard<'a, G> {
    guard: G,
    // Keep snapshots out until the raw guard has unlocked, then let recording run.
    releasing: Option<parking_lot::MutexGuard<'a, Holders>>,
    lock: Option<&'a Blocking>,
    _hold: Option<Hold>,
}

impl<G> Drop for BlockingGuard<'_, G> {
    fn drop(&mut self) {
        if let Some(lock) = self.lock {
            let mut holders = lock.holders.lock();
            holders.active -= 1;
            self.releasing = Some(holders);
        }
    }
}

macro_rules! deref {
    ($guard:ty $(, $owner:ident)*) => {
        impl<G: Deref $(, $owner)*> Deref for $guard {
            type Target = G::Target;
            fn deref(&self) -> &Self::Target {
                &self.guard
            }
        }

        impl<G: DerefMut $(, $owner)*> DerefMut for $guard {
            fn deref_mut(&mut self) -> &mut Self::Target {
                &mut self.guard
            }
        }
    };
}

deref!(BlockingGuard<'_, G>);
deref!(AsyncGuard<'_, G, T, P>, T, P);

pub type MutexGuard<'a, T> = BlockingGuard<'a, parking_lot::MutexGuard<'a, T>>;
pub type RwLockReadGuard<'a, T> = BlockingGuard<'a, parking_lot::RwLockReadGuard<'a, T>>;
pub type RwLockWriteGuard<'a, T> = BlockingGuard<'a, parking_lot::RwLockWriteGuard<'a, T>>;

#[derive(Debug)]
struct Holders {
    last: Option<Caller>,
    active: usize,
    pending: usize,
}

#[derive(Debug)]
#[expect(
    clippy::disallowed_types,
    reason = "owner: blocking lock; bound: publication of a raw acquisition"
)]
struct Blocking {
    name: &'static str,
    holders: parking_lot::Mutex<Holders>,
    published: parking_lot::Condvar,
}

impl Blocking {
    #[expect(
        clippy::disallowed_types,
        reason = "serialize holder snapshots with raw acquisition and release"
    )]
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            holders: parking_lot::Mutex::new(Holders {
                last: None,
                active: 0,
                pending: 0,
            }),
            published: parking_lot::Condvar::new(),
        }
    }

    #[track_caller]
    fn take(&self, kind: Kind) -> Take {
        Primitive {
            name: self.name,
            kind,
            hold_threshold: Some(SPAN_FLOOR),
        }
        .take(Instant::now)
    }

    fn attempt<G>(
        &self,
        take: &mut Take,
        attempt: impl FnOnce() -> Option<G>,
    ) -> Option<BlockingGuard<'_, G>> {
        let mut holders = self.holders.lock();
        if let Some(guard) = attempt() {
            let started = Instant::now();
            return Some(self.acquired(holders, guard, *take, None, started));
        }
        // A native handoff can reserve the lock before the timed taker publishes its line.
        if holders.active != 0 {
            take.behind(holders.last);
        } else if holders.last.is_some() {
            while holders.pending != 0 {
                let timeout = self.published.wait_for(&mut holders, SPAN_FLOOR);
                if !timeout.timed_out() || holders.active != 0 {
                    take.behind(holders.last);
                    break;
                }
            }
        }
        None
    }

    fn wait<G>(&self, take: Take, timed: impl Fn(Duration) -> Option<G>) -> BlockingGuard<'_, G> {
        let mut wait = take.wait(None, Instant::now());
        loop {
            let slice = wait.tick(wait.elapsed());
            self.holders.lock().pending += 1;
            let guard = timed(slice);
            let started = Instant::now();
            let mut holders = self.holders.lock();
            holders.pending -= 1;
            if let Some(guard) = guard {
                self.published.notify_all();
                return self.acquired(holders, guard, take, Some(wait), started);
            }
        }
    }

    fn acquired<G>(
        &self,
        mut holders: parking_lot::MutexGuard<'_, Holders>,
        guard: G,
        take: Take,
        wait: Option<Wait>,
        started: Instant,
    ) -> BlockingGuard<'_, G> {
        holders.last = Some(take.caller());
        holders.active += 1;
        drop(holders);
        let mut guard = BlockingGuard {
            guard,
            lock: Some(self),
            releasing: None,
            _hold: None,
        };
        guard._hold = Some(take.acquired(wait, started));
        guard
    }
}

impl<G> BlockingGuard<'_, G> {
    fn unrecorded(guard: G) -> Self {
        Self {
            guard,
            lock: None,
            releasing: None,
            _hold: None,
        }
    }
}

pub struct Mutex<T: ?Sized> {
    lock: Blocking,
    #[expect(clippy::disallowed_types, reason = "backing lock for the named mutex")]
    raw: parking_lot::Mutex<T>,
}

pub struct RwLock<T: ?Sized> {
    lock: Blocking,
    #[expect(
        clippy::disallowed_types,
        reason = "backing lock for the named reader-writer lock"
    )]
    raw: parking_lot::RwLock<T>,
}

impl<T: ?Sized> std::fmt::Debug for Mutex<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mutex")
            .field("name", &self.lock.name)
            .finish_non_exhaustive()
    }
}

impl<T: ?Sized> std::fmt::Debug for RwLock<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RwLock")
            .field("name", &self.lock.name)
            .finish_non_exhaustive()
    }
}

impl<T> Mutex<T> {
    #[must_use]
    #[expect(
        clippy::disallowed_types,
        reason = "construct the named mutex's backing lock"
    )]
    pub const fn new(name: &'static str, value: T) -> Self {
        Self {
            lock: Blocking::new(name),
            raw: parking_lot::Mutex::new(value),
        }
    }

    pub fn into_inner(self) -> T {
        self.raw.into_inner()
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.raw.get_mut()
    }
}

impl<T> RwLock<T> {
    #[must_use]
    #[expect(
        clippy::disallowed_types,
        reason = "construct the named reader-writer lock's backing lock"
    )]
    pub const fn new(name: &'static str, value: T) -> Self {
        Self {
            lock: Blocking::new(name),
            raw: parking_lot::RwLock::new(value),
        }
    }
}

macro_rules! blocking {
    ($method:ident, $try:ident, $timed:ident, $guard:ident, $kind:ident) => {
        #[track_caller]
        #[inline]
        pub fn $method(&self) -> $guard<'_, T> {
            if !recording() {
                return BlockingGuard::unrecorded(self.raw.$method());
            }
            let mut take = self.lock.take(Kind::$kind);
            self.lock
                .attempt(&mut take, || self.raw.$try())
                .unwrap_or_else(|| self.lock.wait(take, |slice| self.raw.$timed(slice)))
        }

        #[track_caller]
        pub fn $try(&self) -> Option<$guard<'_, T>> {
            if !recording() {
                return self.raw.$try().map(BlockingGuard::unrecorded);
            }
            let mut take = self.lock.take(Kind::$kind);
            let guard = self.lock.attempt(&mut take, || self.raw.$try());
            if guard.is_none() {
                take.refuse_lock(None, Some(Duration::ZERO));
            }
            guard
        }
    };
}

impl<T: ?Sized> Mutex<T> {
    blocking!(lock, try_lock, try_lock_for, MutexGuard, Mutex);
}

impl<T: ?Sized> RwLock<T> {
    blocking!(read, try_read, try_read_for, RwLockReadGuard, RwLockRead);
    blocking!(
        write,
        try_write,
        try_write_for,
        RwLockWriteGuard,
        RwLockWrite
    );
}

#[derive(Debug)]
pub struct Deadline(Duration);

/// ```compile_fail,E0308
/// # async fn acquire() {
/// let lock = dekopon_concurrency::AsyncMutex::backpressure("example", ());
/// if let Err(refused) = lock.lock().await { drop(refused); }
/// # }
/// ```
#[derive(Debug)]
pub struct Backpressure;

#[derive(Debug)]
pub struct AsyncMutex<T, P> {
    lock: AsyncLock,
    policy: P,
    #[expect(
        clippy::disallowed_types,
        reason = "Tokio's owned guard needs an Arc to its backing mutex"
    )]
    raw: Arc<tokio::sync::Mutex<T>>,
}

#[derive(Debug)]
pub struct AsyncRwLock<T, P> {
    lock: AsyncLock,
    policy: P,
    #[expect(
        clippy::disallowed_types,
        reason = "backing lock for the named async reader-writer lock"
    )]
    raw: tokio::sync::RwLock<T>,
}

pub type AsyncMutexGuard<'a, T> = AsyncGuard<'a, tokio::sync::MutexGuard<'a, T>>;
pub type OwnedMutexGuard<T, P> = AsyncGuard<'static, tokio::sync::OwnedMutexGuard<T>, T, P>;
pub type AsyncRwLockReadGuard<'a, T> = AsyncGuard<'a, tokio::sync::RwLockReadGuard<'a, T>>;
pub type AsyncRwLockWriteGuard<'a, T> = AsyncGuard<'a, tokio::sync::RwLockWriteGuard<'a, T>>;

macro_rules! policies {
    ($lock:ident, $raw:expr) => {
        impl<T, P> $lock<T, P> {
            #[expect(
                clippy::disallowed_types,
                reason = "construct the named async lock's backing lock"
            )]
            fn new(name: &'static str, policy: P, value: T) -> Self {
                Self {
                    lock: AsyncLock::new(name),
                    policy,
                    raw: ($raw)(value),
                }
            }
        }
        impl<T> $lock<T, Deadline> {
            #[must_use]
            pub fn deadline(name: &'static str, duration: Duration, value: T) -> Self {
                Self::new(name, Deadline(duration), value)
            }
        }
        impl<T> $lock<T, Backpressure> {
            #[must_use]
            pub fn backpressure(name: &'static str, value: T) -> Self {
                Self::new(name, Backpressure, value)
            }
        }
    };
}

policies!(AsyncMutex, |value| Arc::new(tokio::sync::Mutex::new(value)));
policies!(AsyncRwLock, tokio::sync::RwLock::new);

macro_rules! asynchronous {
    ($lock:ident, $method:ident, $try:ident, $guard:ident, $kind:ident) => {
        impl<T, P> $lock<T, P> {
            #[track_caller]
            pub fn $try(&self) -> Result<$guard<'_, T>, Refused> {
                let take = self.lock.take(Kind::$kind);
                Owner::Borrowed(&self.lock).attempt(take, || self.raw.$try().ok())
            }
        }

        impl<T> $lock<T, Backpressure> {
            #[track_caller]
            pub fn $method(&self) -> impl Future<Output = $guard<'_, T>> {
                let take = self.lock.take(Kind::$kind);
                self.lock.backpressure(take, self.raw.$method())
            }
        }

        impl<T> $lock<T, Deadline> {
            #[track_caller]
            pub fn $method(&self) -> impl Future<Output = Result<$guard<'_, T>, Refused>> {
                let take = self.lock.take(Kind::$kind);
                self.lock.deadline(take, self.policy.0, self.raw.$method())
            }
        }
    };
}

asynchronous!(AsyncMutex, lock, try_lock, AsyncMutexGuard, AsyncMutex);
asynchronous!(
    AsyncRwLock,
    read,
    try_read,
    AsyncRwLockReadGuard,
    AsyncRwLockRead
);
asynchronous!(
    AsyncRwLock,
    write,
    try_write,
    AsyncRwLockWriteGuard,
    AsyncRwLockWrite
);

impl<T, P> AsyncMutex<T, P> {
    #[track_caller]
    pub fn try_lock_owned(self: Arc<Self>) -> Result<OwnedMutexGuard<T, P>, Refused> {
        let take = self.lock.take(Kind::AsyncMutex);
        let raw = Arc::clone(&self.raw);
        // The derivation registry must still be able to upgrade its weak reference.
        Owner::Owned(self).attempt(take, || raw.try_lock_owned().ok())
    }
}
