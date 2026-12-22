use std::{
    future::poll_fn,
    ops::{Deref, DerefMut},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use crate::{
    Kind, Refused,
    record::{Hold, Primitive, SPAN_FLOOR, Take, Wait, async_now, recording},
};

#[derive(Debug)]
struct Lock {
    name: &'static str,
    holder: AtomicUsize,
}

impl Lock {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            holder: AtomicUsize::new(usize::MAX),
        }
    }

    #[track_caller]
    fn take(&self, kind: Kind, now: fn() -> Instant) -> Take {
        Primitive {
            name: self.name,
            kind,
            hold_threshold: Some(SPAN_FLOOR),
        }
        .take(now)
    }

    fn blocked(&self, take: &mut Take) -> Wait {
        take.blocked_by(self.holder.load(Relaxed));
        take.wait(None, (take.now)())
    }

    fn acquired(&self, take: Take, wait: Option<Wait>) -> Option<Hold> {
        if !recording() {
            return None;
        }
        self.holder.store(take.slot(), Relaxed);
        take.hold(wait.map(Wait::acquired))
    }

    fn busy(&self, mut take: Take) -> Refused {
        take.blocked_by(self.holder.load(Relaxed));
        take.refuse_lock(None, Duration::ZERO)
    }

    async fn backpressure<G>(
        &self,
        mut take: Take,
        future: impl Future<Output = G>,
    ) -> AsyncGuard<G> {
        let mut wait = None;
        let guard = self.acquire(&mut take, &mut wait, future).await;
        AsyncGuard {
            guard,
            _hold: self.acquired(take, wait),
            _owner: (),
        }
    }

    async fn deadline<G>(
        &self,
        mut take: Take,
        duration: Duration,
        future: impl Future<Output = G>,
    ) -> Result<AsyncGuard<G>, Refused> {
        if duration.is_zero() {
            return Err(take.refuse_lock(None, Duration::ZERO));
        }
        let mut wait = None;
        let started = async_now();
        tokio::select! {
            biased;
            () = tokio::time::sleep(duration) => {
                let elapsed = async_now().duration_since(started);
                Err(take.refuse_lock(wait, elapsed))
            }
            guard = self.acquire(&mut take, &mut wait, future) =>
                Ok(AsyncGuard { guard, _hold: self.acquired(take, wait), _owner: () }),
        }
    }

    async fn acquire<G>(
        &self,
        take: &mut Take,
        wait: &mut Option<Wait>,
        future: impl Future<Output = G>,
    ) -> G {
        let mut future = pin!(future);
        let mut timer = pin!(None);
        poll_fn(|cx| {
            let result = future.as_mut().poll(cx);
            if result.is_pending() && recording() {
                wait.get_or_insert_with(|| self.blocked(take))
                    .poll_timer(timer.as_mut(), cx);
            }
            result
        })
        .await
    }
}

macro_rules! guard {
    ($name:ident) => {
        #[must_use]
        #[derive(Debug)]
        pub struct $name<G, O = ()> {
            // Fields drop in order: release the lock before recording the hold.
            guard: G,
            _hold: Option<Hold>,
            _owner: O,
        }

        impl<G: Deref, O> Deref for $name<G, O> {
            type Target = G::Target;
            fn deref(&self) -> &Self::Target {
                &self.guard
            }
        }

        impl<G: DerefMut, O> DerefMut for $name<G, O> {
            fn deref_mut(&mut self) -> &mut Self::Target {
                &mut self.guard
            }
        }
    };
}

guard!(BlockingGuard);
guard!(AsyncGuard);

pub type MutexGuard<'a, T> = BlockingGuard<parking_lot::MutexGuard<'a, T>>;
pub type RwLockReadGuard<'a, T> = BlockingGuard<parking_lot::RwLockReadGuard<'a, T>>;
pub type RwLockWriteGuard<'a, T> = BlockingGuard<parking_lot::RwLockWriteGuard<'a, T>>;

#[derive(Debug)]
pub struct Mutex<T: ?Sized> {
    lock: Lock,
    #[expect(clippy::disallowed_types, reason = "backing lock for the named mutex")]
    raw: parking_lot::Mutex<T>,
}

#[derive(Debug)]
pub struct RwLock<T: ?Sized> {
    lock: Lock,
    #[expect(
        clippy::disallowed_types,
        reason = "backing lock for the named reader-writer lock"
    )]
    raw: parking_lot::RwLock<T>,
}

impl<T> Mutex<T> {
    #[must_use]
    #[expect(
        clippy::disallowed_types,
        reason = "construct the named mutex's backing lock"
    )]
    pub const fn new(name: &'static str, value: T) -> Self {
        Self {
            lock: Lock::new(name),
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
            lock: Lock::new(name),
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
                return BlockingGuard {
                    guard: self.raw.$method(),
                    _hold: None,
                    _owner: (),
                };
            }
            let mut take = self.lock.take(Kind::$kind, Instant::now);
            let mut waiting = None;
            let guard = self.raw.$try().unwrap_or_else(|| {
                let wait = waiting.insert(self.lock.blocked(&mut take));
                loop {
                    let slice = wait.tick(wait.elapsed());
                    if let Some(guard) = self.raw.$timed(slice) {
                        break guard;
                    }
                }
            });
            BlockingGuard {
                guard,
                _hold: self.lock.acquired(take, waiting),
                _owner: (),
            }
        }

        #[track_caller]
        pub fn $try(&self) -> Option<$guard<'_, T>> {
            let take = self.lock.take(Kind::$kind, Instant::now);
            let Some(guard) = self.raw.$try() else {
                if recording() {
                    self.lock.busy(take);
                }
                return None;
            };
            Some(BlockingGuard {
                guard,
                _hold: self.lock.acquired(take, None),
                _owner: (),
            })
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
/// let lock = dekopon_sync::AsyncMutex::backpressure("example", ());
/// if let Err(refused) = lock.lock().await { drop(refused); }
/// # }
/// ```
#[derive(Debug)]
pub struct Backpressure;

#[derive(Debug)]
pub struct AsyncMutex<T, P> {
    lock: Lock,
    policy: P,
    #[expect(
        clippy::disallowed_types,
        reason = "Tokio's owned guard needs an Arc to its backing mutex"
    )]
    raw: Arc<tokio::sync::Mutex<T>>,
}

#[derive(Debug)]
pub struct AsyncRwLock<T, P> {
    lock: Lock,
    policy: P,
    #[expect(
        clippy::disallowed_types,
        reason = "backing lock for the named async reader-writer lock"
    )]
    raw: tokio::sync::RwLock<T>,
}

pub type AsyncMutexGuard<'a, T> = AsyncGuard<tokio::sync::MutexGuard<'a, T>>;
pub type OwnedMutexGuard<T, P> = AsyncGuard<tokio::sync::OwnedMutexGuard<T>, Arc<AsyncMutex<T, P>>>;
pub type AsyncRwLockReadGuard<'a, T> = AsyncGuard<tokio::sync::RwLockReadGuard<'a, T>>;
pub type AsyncRwLockWriteGuard<'a, T> = AsyncGuard<tokio::sync::RwLockWriteGuard<'a, T>>;

macro_rules! policies {
    ($lock:ident, $raw:expr) => {
        impl<T, P> $lock<T, P> {
            #[expect(
                clippy::disallowed_types,
                reason = "construct the named async lock's backing lock"
            )]
            fn new(name: &'static str, policy: P, value: T) -> Self {
                Self {
                    lock: Lock::new(name),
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
                let take = self.lock.take(Kind::$kind, async_now);
                match self.raw.$try() {
                    Ok(guard) => Ok(AsyncGuard {
                        guard,
                        _hold: self.lock.acquired(take, None),
                        _owner: (),
                    }),
                    Err(_busy) => Err(self.lock.busy(take)),
                }
            }
        }

        impl<T> $lock<T, Backpressure> {
            #[track_caller]
            pub fn $method(&self) -> impl Future<Output = $guard<'_, T>> {
                let take = self.lock.take(Kind::$kind, async_now);
                self.lock.backpressure(take, self.raw.$method())
            }
        }

        impl<T> $lock<T, Deadline> {
            #[track_caller]
            pub fn $method(&self) -> impl Future<Output = Result<$guard<'_, T>, Refused>> {
                let take = self.lock.take(Kind::$kind, async_now);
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
        let take = self.lock.take(Kind::AsyncMutex, async_now);
        match Arc::clone(&self.raw).try_lock_owned() {
            Ok(guard) => Ok(AsyncGuard {
                guard,
                _hold: self.lock.acquired(take, None),
                // The derivation registry must still be able to upgrade its weak reference.
                _owner: self,
            }),
            Err(_busy) => Err(self.lock.busy(take)),
        }
    }
}
