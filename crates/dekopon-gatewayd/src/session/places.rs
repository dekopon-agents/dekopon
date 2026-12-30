use tokio::sync::oneshot;

use super::*;
use crate::progress::SignInputs;

pub(crate) const WAIT_LIMIT: Duration = Duration::from_secs(5 * 60);

// Every permit is taken and dropped under this lock, and whoever drops one or ends a turn serves
// the line before releasing it, so a free permit means that nobody who could start waits for one.
#[derive(Default)]
pub(super) struct Floor {
    pub(super) holders: BTreeMap<AdmissionKey, Holder>,
    pub(super) line: Line,
}

impl Floor {
    fn leave_slack_waiters(&mut self) {
        for holder in self.holders.values_mut() {
            if let Holder::Session(mailbox) = holder {
                drop(mailbox.withdraw(|_, entry| leave_for_readback(&entry.message)));
            }
        }
    }

    // Only what may take a waiting place keeps one: an unaddressed line or a job notice rides along.
    fn asks(&self, thread: &Thread) -> bool {
        match self.holders.get(&thread.key) {
            Some(Holder::Session(mailbox)) => mailbox.line.iter().any(|entry| {
                thread.owns(&entry.message)
                    && takes_a_waiting_place(&entry.message)
                    && entry.plan.starts().is_some()
                    && !entry.message.message_id.withdrawn()
            }),
            Some(Holder::Probe) | None => false,
        }
    }
}

#[derive(Default)]
pub(super) struct Line {
    waiters: VecDeque<Waiter>,
    doors: Doors,
    last: u64,
    pub(super) changed: Arc<tokio::sync::Notify>,
}

#[derive(Default)]
enum Doors {
    #[default]
    Open,
    Closed,
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct WaiterId(u64);

struct Waiter {
    id: WaiterId,
    since: tokio::time::Instant,
    thread: Thread,
    call: Call,
}

// A called waiter stays listed until its turn begins, so its thread's next message still joins it.
enum Call {
    Pending(oneshot::Sender<Called>),
    Made,
}

pub(super) struct Thread {
    key: AdmissionKey,
    conversation: Conversation,
    independent: bool,
}

impl Thread {
    pub(super) fn of(key: &AdmissionKey, route: &BoundRoute, message: &InboundMessage) -> Self {
        Self {
            key: key.clone(),
            conversation: message.conversation.clone(),
            independent: independent(route, message),
        }
    }

    pub(super) fn owns(&self, message: &InboundMessage) -> bool {
        same_conversation(&self.conversation, &message.conversation)
    }

    // Threads that share one history run one at a time.
    fn excludes(&self, key: &AdmissionKey, independent: bool, conversation: &Conversation) -> bool {
        self.key == *key
            && (!(self.independent && independent)
                || same_conversation(&self.conversation, conversation))
    }
}

enum Called {
    Place(Permit),
    Stopped,
    Shutdown(Vec<FollowUp>),
}

pub(super) enum Seated {
    Place,
    Stopped,
    TurnedAway(Unserved, Vec<FollowUp>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Unserved {
    LineFull,
    TimedOut,
    Shutdown,
}

impl Unserved {
    pub(super) const fn sentence(self) -> &'static str {
        match self {
            Self::LineFull | Self::TimedOut => CAPACITY_REPLY,
            Self::Shutdown => RESTARTING_REPLY,
        }
    }

    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::LineFull => "line-full",
            Self::TimedOut => "timed-out",
            Self::Shutdown => "shutdown",
        }
    }
}

pub(super) fn record_wait(outcome: &'static str, since: tokio::time::Instant) {
    let waited = u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX);
    tracing::info!(
        name: "gateway.place.wait",
        target: "dekopon_gatewayd::audit",
        { audit.event = "gateway.place.wait", outcome, wait.duration_ms = waited },
        "gateway.place.wait"
    );
}

pub(super) fn takes_a_waiting_place(message: &InboundMessage) -> bool {
    match message.message_id {
        MessageId::Native(_)
        | MessageId::QuestionAnswer(_)
        | MessageId::Github(_)
        | MessageId::Subagent { .. }
        | MessageId::Resumed(_) => true,
        MessageId::Wake { .. }
        | MessageId::Job { .. }
        | MessageId::Follow(..)
        | MessageId::Untagged(_) => false,
    }
}

// Refused at once, a subagent puts its question in its final answer instead.
pub(super) fn refused_when_full(message: &InboundMessage) -> bool {
    match message.message_id {
        MessageId::Subagent { .. } => true,
        MessageId::Native(_)
        | MessageId::QuestionAnswer(_)
        | MessageId::Github(_)
        | MessageId::Wake { .. }
        | MessageId::Job { .. }
        | MessageId::Follow(..)
        | MessageId::Untagged(_)
        | MessageId::Resumed(_) => false,
    }
}

pub(super) enum Next<T> {
    Turn(Box<ResolvedFollowUp<T>>),
    Wait(Waiting, Arc<crate::summary::Message>),
    TurnedAway(Unserved, Vec<FollowUp>, Arc<crate::summary::Message>),
}

impl Line {
    pub(super) fn holds(&self, key: &AdmissionKey, message: &InboundMessage) -> bool {
        self.threads()
            .any(|thread| thread.key == *key && thread.owns(message))
    }

    pub(super) fn excludes(
        &self,
        key: &AdmissionKey,
        route: &BoundRoute,
        message: &InboundMessage,
    ) -> bool {
        self.threads()
            .any(|thread| thread.excludes(key, independent(route, message), &message.conversation))
    }

    pub(super) fn waits_on(&self, key: &AdmissionKey) -> bool {
        self.threads().any(|thread| thread.key == *key)
    }

    // Whoever takes a turn or a request out of a chat calls this: what waited only for it goes too.
    pub(super) fn tidy(&self, holders: &mut BTreeMap<AdmissionKey, Holder>, key: &AdmissionKey) {
        if let Some(Holder::Session(mailbox)) = holders.get_mut(key) {
            mailbox.drop_undecided();
            if mailbox.spent() && !self.waits_on(key) {
                holders.remove(key);
            }
        }
    }

    fn threads(&self) -> impl Iterator<Item = &Thread> {
        self.waiters.iter().map(|waiter| &waiter.thread)
    }

    fn pending(&self) -> usize {
        self.waiters
            .iter()
            .filter(|waiter| match waiter.call {
                Call::Pending(_) => true,
                Call::Made => false,
            })
            .count()
    }

    fn join(
        &mut self,
        thread: Thread,
        since: tokio::time::Instant,
        permits: &Semaphore<Refuse>,
    ) -> Result<(WaiterId, oneshot::Receiver<Called>), Unserved> {
        match self.doors {
            Doors::Open => {}
            Doors::Closed => return Err(Unserved::Shutdown),
        }
        // Threads waiting only for their own memory save don't fill the line while a place is free.
        if self.pending() >= permits.capacity() && permits.available_permits() == 0 {
            return Err(Unserved::LineFull);
        }
        self.last += 1;
        let id = WaiterId(self.last);
        let (call, called) = oneshot::channel();
        let at = self.waiters.partition_point(|waiter| waiter.since <= since);
        self.waiters.insert(
            at,
            Waiter {
                id,
                since,
                thread,
                call: Call::Pending(call),
            },
        );
        Ok((id, called))
    }

    pub(super) fn serve(
        &mut self,
        holders: &BTreeMap<AdmissionKey, Holder>,
        permits: &Semaphore<Refuse>,
    ) {
        self.changed.notify_one();
        for index in 0..self.waiters.len() {
            match self.waiters[index].call {
                Call::Pending(_) if !self.held_back(index, holders) => {}
                Call::Pending(_) | Call::Made => continue,
            }
            let Ok(permit) = permits.try_acquire() else {
                return;
            };
            match std::mem::replace(&mut self.waiters[index].call, Call::Made) {
                // A receiver leaves the line under this lock before it goes, so the call is heard.
                Call::Pending(call) => drop(call.send(Called::Place(permit))),
                Call::Made => {}
            }
        }
    }

    fn held_back(&self, index: usize, holders: &BTreeMap<AdmissionKey, Holder>) -> bool {
        let thread = &self.waiters[index].thread;
        let running = match holders.get(&thread.key) {
            Some(Holder::Session(mailbox)) => {
                mailbox.active.iter().any(|turn| {
                    !thread.independent
                        || same_conversation(&thread.conversation, &turn.native_conversation)
                }) || mailbox.line.iter().any(|entry| {
                    thread.owns(&entry.message) && entry.message.tracking.waits_for_catchup()
                })
            }
            Some(Holder::Probe) | None => false,
        };
        running
            || self.waiters.iter().any(|other| match other.call {
                Call::Made => {
                    other
                        .thread
                        .excludes(&thread.key, thread.independent, &thread.conversation)
                }
                Call::Pending(_) => false,
            })
    }

    fn remove(&mut self, id: WaiterId) -> Option<Waiter> {
        let at = self.waiters.iter().position(|waiter| waiter.id == id)?;
        self.waiters.remove(at)
    }

    // Takes a waiter that no place was given to, with its thread's requests and what rides along.
    fn withdraw(
        &mut self,
        id: WaiterId,
        holders: &mut BTreeMap<AdmissionKey, Holder>,
    ) -> Option<(Call, Vec<FollowUp>)> {
        let waiter = self.remove(id)?;
        let thread = waiter.thread;
        let Some(Holder::Session(mailbox)) = holders.get_mut(&thread.key) else {
            return Some((waiter.call, Vec::new()));
        };
        let entries = mailbox.take_thread(&thread);
        self.tidy(holders, &thread.key);
        Some((waiter.call, entries))
    }
}

impl Mailbox {
    pub(super) fn take_thread(&mut self, thread: &Thread) -> Vec<FollowUp> {
        let mut requests = Vec::new();
        for entry in self.withdraw(|_, entry| thread.owns(&entry.message) && !entry.untagged()) {
            if entry.plan.starts().is_some() {
                requests.push(entry);
            } else {
                entry.message.unheld();
            }
        }
        requests
    }
}

pub(crate) struct Waiting {
    gate: SessionGate,
    id: WaiterId,
    since: tokio::time::Instant,
    called: oneshot::Receiver<Called>,
    permit: Option<Permit>,
    span: tracing::Span,
    pub(super) sign: Option<Box<SignInputs>>,
}

impl Waiting {
    pub(super) async fn seated(&mut self) -> Seated {
        self.span = tracing::Span::current();
        if self.permit.is_some() {
            return Seated::Place;
        }
        let deadline = self.since + WAIT_LIMIT;
        let call = dekopon_concurrency::wait("session.place", &mut self.called);
        let answered = tokio::time::timeout_at(deadline, call).await;
        let called = match answered {
            Ok(called) => called.ok(),
            Err(_elapsed) => {
                let mut floor = self.gate.in_flight.lock();
                let Floor { holders, line } = &mut *floor;
                // A place given before the line is locked beats the deadline.
                match self.called.try_recv() {
                    Ok(called) => Some(called),
                    Err(_not_called) => {
                        let entries = line
                            .withdraw(self.id, holders)
                            .map_or_else(Vec::new, |(_call, entries)| entries);
                        record_wait(Unserved::TimedOut.label(), self.since);
                        return Seated::TurnedAway(Unserved::TimedOut, entries);
                    }
                }
            }
        };
        match called {
            Some(Called::Place(permit)) => {
                self.permit = Some(permit);
                Seated::Place
            }
            Some(Called::Shutdown(entries)) => {
                record_wait(Unserved::Shutdown.label(), self.since);
                Seated::TurnedAway(Unserved::Shutdown, entries)
            }
            Some(Called::Stopped) | None => {
                record_wait("stopped", self.since);
                Seated::Stopped
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn has_place(&mut self) -> bool {
        if self.permit.is_none()
            && let Ok(Called::Place(permit)) = self.called.try_recv()
        {
            self.permit = Some(permit);
        }
        self.permit.is_some()
    }

    pub(super) fn begin<T>(
        mut self,
        resolve: &impl Fn(&mut InboundMessage, &BoundRoute) -> Option<(BoundRoute, T)>,
        withheld: impl Fn(&InboundMessage) -> bool,
    ) -> Vec<Next<T>> {
        let mut floor = self.gate.in_flight.lock();
        match floor.line.remove(self.id).map(|waiter| waiter.thread) {
            Some(thread) => {
                let permit = self.permit.take();
                let asked = floor.asks(&thread);
                let next = self.gate.start_ready(
                    &mut floor,
                    (&thread.key, tokio::time::Instant::now()),
                    (Some(&thread), permit),
                    resolve,
                    withheld,
                );
                let started = next.iter().any(|next| match next {
                    Next::Turn(_) => true,
                    Next::Wait(..) | Next::TurnedAway(..) => false,
                });
                let (outcome, result) = match (started, asked) {
                    (true, _) => ("started", MessageOutcome::Queued),
                    (false, true) => ("route-lost", MessageOutcome::RouteLost),
                    (false, false) => ("stopped", MessageOutcome::Cancelled),
                };
                crate::summary::outcome(result);
                self.span.in_scope(|| record_wait(outcome, self.since));
                next
            }
            None => Vec::new(),
        }
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut floor = self.gate.in_flight.lock();
        let Floor { holders, line } = &mut *floor;
        drop(line.withdraw(self.id, holders));
        drop(self.called.try_recv());
        drop(self.permit.take());
        line.serve(holders, &self.gate.permits);
    }
}

impl SessionGate {
    pub(super) fn wait_in(
        &self,
        line: &mut Line,
        key: &AdmissionKey,
        entry: &FollowUp,
    ) -> Result<Waiting, Unserved> {
        let (id, called) = line.join(
            Thread::of(key, &entry.route, &entry.message),
            entry.admitted_at,
            &self.permits,
        )?;
        record_admission(
            &entry.message,
            MessageOutcome::Queued.label(),
            line.pending(),
            Some("saturated"),
        );
        Ok(Waiting {
            gate: self.clone(),
            id,
            since: entry.admitted_at,
            called,
            permit: None,
            span: tracing::Span::none(),
            sign: match Attendance::of(&entry.message) {
                Attendance::Person => SignInputs::of(&entry.route, &entry.message).map(Box::new),
                Attendance::Followed | Attendance::Undecided | Attendance::Unattended => None,
            },
        })
    }

    pub(super) fn reply_posted(&self, key: &AdmissionKey, cancellation: &SessionCancellation) {
        let mut floor = self.in_flight.lock();
        let Floor { holders, line } = &mut *floor;
        let mailbox = match holders.get_mut(key) {
            Some(Holder::Session(mailbox)) => mailbox,
            Some(Holder::Probe) | None => return,
        };
        let next_in_thread = mailbox.line.iter().any(|queued| {
            queued.plan.starts().is_some()
                && !queued.untagged()
                && !line.holds(key, &queued.message)
                && !mailbox.active.iter().any(|turn| {
                    !turn.owns(cancellation)
                        && (!independent(&queued.route, &queued.message)
                            || turn.matches(&queued.message))
                })
        });
        if !next_in_thread && let Some(turn) = mailbox.turn(cancellation) {
            drop(turn.place.take());
            line.serve(holders, &self.permits);
        }
    }

    pub(super) fn leave_stopped(floor: &mut Floor, key: &AdmissionKey) {
        let emptied: Vec<_> = floor
            .line
            .waiters
            .iter()
            .filter(|waiter| match waiter.call {
                Call::Pending(_) => waiter.thread.key == *key && !floor.asks(&waiter.thread),
                Call::Made => false,
            })
            .map(|waiter| waiter.id)
            .collect();
        let Floor { holders, line } = floor;
        for id in emptied {
            if let Some((Call::Pending(call), riders)) = line.withdraw(id, holders) {
                for rider in &riders {
                    if let Some(notice) = crate::jobs::Notice::of(&rider.message) {
                        // Dropping the rider drops its ticket, which offers the notice again.
                        notice.record(if rider.receipts.deliveries.is_empty() {
                            "dropped"
                        } else {
                            "reoffered"
                        });
                    }
                }
                drop(call.send(Called::Stopped));
            }
        }
    }

    pub(crate) fn leave_slack_waiters(&self) {
        self.in_flight.lock().leave_slack_waiters();
    }

    pub(crate) fn close_line(&self) {
        let mut floor = self.in_flight.lock();
        floor.leave_slack_waiters();
        let Floor { holders, line } = &mut *floor;
        line.doors = Doors::Closed;
        let pending: Vec<_> = line
            .waiters
            .iter()
            .filter(|waiter| match waiter.call {
                Call::Pending(_) => true,
                Call::Made => false,
            })
            .map(|waiter| waiter.id)
            .collect();
        for id in pending {
            if let Some((Call::Pending(call), entries)) = line.withdraw(id, holders) {
                drop(call.send(Called::Shutdown(entries)));
            }
        }
    }
}
