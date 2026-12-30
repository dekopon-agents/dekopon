use std::{
    collections::BTreeMap,
    future::pending,
    sync::Arc,
    time::{Duration, SystemTime},
};

use futures_util::future::BoxFuture;
use serde_json::Value;
use tokio::time::{Instant, sleep_until};

use super::{InboundMessage, TransportError, marks};

pub(super) const PAGES: usize = 10;
pub(crate) const LINES: usize = 100;
pub(super) const RETRY: Duration = Duration::from_secs(1);
const LIVE_LIMIT: usize = 100;
const WAIT: Duration = Duration::from_secs(30);

pub(super) type Opened = (SystemTime, Instant);
pub(super) type Request = BoxFuture<'static, Result<Value, TransportError>>;

pub(super) const TARGET: &str = module_path!();

macro_rules! report {
    ($name:literal) => {
        fn report(transport: &str, looked: usize, found: usize, duration: std::time::Duration) {
            tracing::info!(
                name: $name,
                target: catchup::TARGET,
                %transport,
                chats.looked = looked,
                lines.found = found,
                duration_ms = duration.as_millis() as u64,
                $name
            );
        }
    };
}
pub(super) use report;

pub(super) trait Readback: Sized {
    type Driver;
    type Cache;
    type Place;
    type Live;
    fn report(transport: &str, looked: usize, found: usize, duration: Duration);

    fn open(marks: marks::ChatMarks, opened: Opened, owner: &str) -> Option<Self>;
    fn newest(&self) -> Option<&str>;
    fn held(&mut self, _: &Self::Live) {}
    fn cooldown_until(&mut self, _: &Self::Driver) -> Option<Instant> {
        None
    }
    fn finished(&self, cache: &Self::Cache) -> bool;
    fn ready_at(
        &self,
        driver: &Self::Driver,
        chat: &marks::ChatKey,
        now: Instant,
    ) -> Option<Instant>;
    fn request(
        &self,
        driver: &Arc<Self::Driver>,
        chat: &marks::ChatKey,
        transport: &str,
        opened: Opened,
    ) -> Option<Request>;
    fn page(
        &mut self,
        driver: &Self::Driver,
        place: (&marks::ChatKey, &str, Opened),
        cache: &mut Self::Cache,
        result: Result<Value, TransportError>,
    );
    fn abandoned(transport: &str, chat: &marks::ChatKey);
    fn release(self, timed_out: bool) -> (Self::Place, Vec<Value>);
}

pub(super) struct Released<P, L> {
    pub(super) chat: marks::ChatKey,
    pub(super) history: Option<(P, Vec<Value>)>,
    pub(super) live: Vec<L>,
    pub(super) opened: Opened,
}

pub(super) struct Look<R: Readback> {
    opened: Opened,
    transport: String,
    reported: bool,
    chats: BTreeMap<marks::ChatKey, Chat<R>>,
    request: Option<(marks::ChatKey, Request)>,
    looked: usize,
    found: usize,
}

struct Chat<R: Readback> {
    read: Option<R>,
    live: Vec<R::Live>,
    deadline: Option<Instant>,
}

impl<R: Readback> Look<R> {
    pub(super) fn open(
        previous: Option<Self>,
        saved: BTreeMap<marks::ChatKey, marks::LookMark>,
        opened: Opened,
        transport: &str,
        owner: &str,
    ) -> Self {
        let mut previous =
            previous.map_or_else(BTreeMap::new, |mut look| std::mem::take(&mut look.chats));
        let mut chats = BTreeMap::new();
        for (chat, mark) in saved {
            let (live, deadline) = previous
                .remove(&chat)
                .map_or_else(|| (Vec::new(), None), |chat| (chat.live, chat.deadline));
            let mut read = R::open(mark.marks, opened, owner);
            if let Some(read) = &mut read {
                for message in &live {
                    read.held(message);
                }
            }
            chats.insert(
                chat,
                Chat {
                    read,
                    live,
                    deadline: deadline.or_else(|| mark.waiting.then_some(opened.1 + WAIT)),
                },
            );
        }
        for (key, mut chat) in previous {
            if !chat.live.is_empty() {
                chat.read = None;
                chats.insert(key, chat);
            }
        }
        let mut look = Self {
            opened,
            transport: transport.to_owned(),
            reported: false,
            chats,
            request: None,
            looked: 0,
            found: 0,
        };
        if look.chats.is_empty() {
            look.report();
        }
        look
    }

    pub(super) fn reading(&self, chat: &marks::ChatKey) -> Option<&R> {
        self.chats.get(chat)?.read.as_ref()
    }

    pub(super) fn hold_line(
        &mut self,
        line: &marks::Line,
        message: R::Live,
    ) -> Result<(), R::Live> {
        let Some(chat) = self.chats.get_mut(line.chat()) else {
            return Err(message);
        };
        line.held_for_look();
        if let Some(read) = &mut chat.read {
            read.held(&message);
        }
        chat.deadline.get_or_insert_with(|| Instant::now() + WAIT);
        chat.live.push(message);
        Ok(())
    }

    pub(super) async fn next(
        &mut self,
        driver: &Arc<R::Driver>,
        cache: &mut R::Cache,
    ) -> Released<R::Place, R::Live> {
        loop {
            let now = Instant::now();
            let mut wake: Option<Instant> = None;
            let ready = self.chats.iter_mut().find_map(|(key, chat)| {
                if let Some(until) = chat
                    .read
                    .as_mut()
                    .and_then(|read| read.cooldown_until(driver))
                    && let Some(deadline) = &mut chat.deadline
                {
                    *deadline = (*deadline).max(until + WAIT);
                }
                if let Some(deadline) = chat.deadline {
                    wake = Some(wake.map_or(deadline, |prior| deadline.min(prior)));
                }
                let timed_out = chat.live.len() >= LIVE_LIMIT
                    || chat.deadline.is_some_and(|deadline| deadline <= now);
                (timed_out || chat.read.as_ref().is_none_or(|read| read.finished(cache)))
                    .then(|| (key.clone(), timed_out))
            });
            if let Some((key, timed_out)) = ready
                && let Some(chat) = self.chats.remove(&key)
            {
                if timed_out {
                    R::abandoned(&self.transport, &key);
                }
                if self
                    .request
                    .as_ref()
                    .is_some_and(|(active, _)| *active == key)
                {
                    self.request = None;
                }
                let history = chat.read.map(|read| read.release(timed_out));
                self.looked += 1;
                self.found += history.as_ref().map_or(0, |(_, rows)| rows.len());
                if self.chats.is_empty() {
                    self.report();
                }
                return Released {
                    chat: key,
                    history,
                    live: chat.live,
                    opened: self.opened,
                };
            }
            if self.request.is_none() {
                let mut selected = None;
                for (key, chat) in &self.chats {
                    let Some(read) = &chat.read else { continue };
                    let Some(ready) = read.ready_at(driver, key, now) else {
                        continue;
                    };
                    if ready <= now {
                        let rank = (chat.deadline.is_some(), read.newest());
                        if selected.as_ref().is_none_or(|(_, _, prior)| rank > *prior) {
                            selected = Some((key, read, rank));
                        }
                    } else {
                        wake = Some(wake.map_or(ready, |prior| ready.min(prior)));
                    }
                }
                if let Some((key, read, _)) = selected {
                    self.request = read
                        .request(driver, key, &self.transport, self.opened)
                        .map(|request| (key.clone(), request));
                }
            }
            tokio::select! {
                biased;
                () = async { match wake { Some(at) => sleep_until(at).await, None => pending().await } } => {}
                result = async {
                    match &mut self.request {
                        Some((_, request)) => request.await,
                        None => pending().await,
                    }
                } => {
                    if let Some((key, _)) = self.request.take()
                        && let Some(read) = self.chats.get_mut(&key).and_then(|chat| chat.read.as_mut())
                    {
                        read.page(driver, (&key, &self.transport, self.opened), cache, result);
                    }
                }
            }
        }
    }

    fn report(&mut self) {
        if std::mem::replace(&mut self.reported, true) {
            return;
        }
        R::report(
            &self.transport,
            self.looked,
            self.found,
            self.opened.1.elapsed(),
        );
    }
}

impl<R: Readback<Live = InboundMessage>> Look<R> {
    pub(super) fn hold(&mut self, message: Box<InboundMessage>) -> Result<(), Box<InboundMessage>> {
        let Some(line) = message.tracking.line() else {
            return Err(message);
        };
        self.hold_line(&line, *message).map_err(Box::new)
    }

    pub(super) fn enrich(&mut self, late: InboundMessage) -> Result<(), Box<InboundMessage>> {
        let Some(held) = self
            .chats
            .values_mut()
            .flat_map(|chat| &mut chat.live)
            .find(|held| {
                held.message_id.native_id() == late.message_id.native_id()
                    && held.subject == late.subject
                    && held.conversation == late.conversation
            })
        else {
            return Err(Box::new(late));
        };
        held.absorb(late);
        Ok(())
    }
}

impl<R: Readback> Drop for Look<R> {
    fn drop(&mut self) {
        self.report();
    }
}
