use std::{future::poll_fn, marker::PhantomData, pin::pin};

use tokio::sync::mpsc::{
    self,
    error::{SendError, TryRecvError, TrySendError},
};

use crate::{
    Backpressure, Refuse, Semaphore,
    record::{Hold, Kind, Primitive, Take, async_now, recording},
};

pub struct Queue<T>(PhantomData<fn() -> T>);

impl<T> Queue<T> {
    pub fn backpressure(
        name: &'static str,
        capacity: usize,
    ) -> (Sender<T, Backpressure>, Receiver<T>) {
        Self::channel(name, capacity)
    }

    pub fn refusing(name: &'static str, capacity: usize) -> (Sender<T, Refuse>, Receiver<T>) {
        Self::channel(name, capacity)
    }

    fn channel<P>(name: &'static str, capacity: usize) -> (Sender<T, P>, Receiver<T>) {
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: Queue receiver; bound: the named queue's capacity and sender policy"
        )]
        let (inner, receiver) = mpsc::channel(capacity.clamp(1, Semaphore::MAX_PERMITS));
        let sender = Sender {
            inner,
            primitive: Primitive {
                name,
                kind: Kind::Queue,
                hold_threshold: None,
            },
            policy: PhantomData,
        };
        (sender, Receiver(receiver))
    }
}

type Item<T> = (Option<Hold>, T);

#[derive(Debug)]
pub struct Sender<T, P> {
    inner: mpsc::Sender<Item<T>>,
    primitive: Primitive,
    policy: PhantomData<P>,
}

impl<T, P> Clone for Sender<T, P> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            primitive: self.primitive,
            policy: PhantomData,
        }
    }
}

impl<T, P> Sender<T, P> {
    #[cfg(feature = "test-support")]
    pub fn capacity(&self) -> usize {
        self.inner.capacity()
    }

    fn attempt(&self, take: Take, item: T) -> Result<(), TrySendError<T>> {
        self.inner
            .try_send((take.hold(None), item))
            .map_err(|error| {
                let (hold, error) = match error {
                    TrySendError::Full((hold, item)) => (hold, TrySendError::Full(item)),
                    TrySendError::Closed((hold, item)) => (hold, TrySendError::Closed(item)),
                };
                // Dropping this timestamp would count a take for an item that never entered the queue.
                std::mem::forget(hold);
                error
            })
    }
}

impl<T> Sender<T, Backpressure> {
    pub async fn reserve(&self) -> Result<Slot<'_, T>, SendError<()>> {
        self.inner.reserve().await.map(|permit| Slot {
            permit,
            primitive: self.primitive,
        })
    }

    #[track_caller]
    pub fn send(&self, item: T) -> impl Future<Output = Result<(), SendError<T>>> {
        let take = self.primitive.take(async_now);
        async move {
            let item = match self.attempt(take, item) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Closed(item)) => return Err(SendError(item)),
                Err(TrySendError::Full(item)) => item,
            };
            let mut wait = recording().then(|| {
                let capacity = self.inner.max_capacity();
                take.wait(Some((capacity, capacity)), async_now())
            });
            let mut reserve = pin!(self.inner.reserve());
            let mut timer = pin!(None);
            let result = poll_fn(|cx| {
                let result = reserve.as_mut().poll(cx);
                if result.is_pending()
                    && let Some(wait) = &mut wait
                {
                    wait.poll_timer(timer.as_mut(), cx);
                }
                result
            })
            .await;
            match result {
                Ok(permit) => {
                    let waited = wait.map(crate::record::Wait::acquired);
                    permit.send((take.hold(waited), item));
                    Ok(())
                }
                Err(SendError(())) => {
                    if let Some(wait) = wait {
                        wait.closed();
                    }
                    Err(SendError(item))
                }
            }
        }
    }
}

impl<T> Sender<T, Refuse> {
    #[track_caller]
    pub fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
        let take = self.primitive.take(async_now);
        self.attempt(take, item).inspect_err(|error| {
            if let TrySendError::Full(_) = error {
                take.refused();
            }
        })
    }

    #[track_caller]
    pub fn try_reserve(&self) -> Result<Slot<'_, T>, TrySendError<()>> {
        let take = self.primitive.take(async_now);
        self.inner
            .try_reserve()
            .map(|permit| Slot {
                permit,
                primitive: self.primitive,
            })
            .inspect_err(|error| {
                if let TrySendError::Full(_) = error {
                    take.refused();
                }
            })
    }
}

pub struct Slot<'a, T> {
    permit: mpsc::Permit<'a, Item<T>>,
    primitive: Primitive,
}

impl<T> Slot<'_, T> {
    #[track_caller]
    pub fn send(self, item: T) {
        self.permit
            .send((self.primitive.take(async_now).hold(None), item));
    }
}

pub struct Receiver<T>(mpsc::Receiver<Item<T>>);

impl<T> Receiver<T> {
    #[cfg(feature = "test-support")]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub async fn recv(&mut self) -> Option<T> {
        self.0.recv().await.map(|(_, item)| item)
    }

    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        self.0.try_recv().map(|(_, item)| item)
    }

    pub fn close(&mut self) {
        self.0.close();
    }
}
