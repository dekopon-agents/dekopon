use tokio::sync::oneshot;

use super::*;
use crate::progress::SignInputs;

pub(crate) const WAIT_LIMIT: Duration = Duration::from_secs(5 * 60);

// Every permit is taken and dropped under this lock, and whoever drops one serves the line before
// releasing it, so a free permit means that nobody waits for one.
#[derive(Default)]
pub(super) struct Floor {
    pub(super) holders: BTreeMap<AdmissionKey, Holder>,
    pub(super) line: Line,
}

#[derive(Default)]
pub(super) struct Line {
    waiters: VecDeque<Waiter>,
    doors: Doors,
    last: u64,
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
    spot: Spot,
    call: Call,
}

// A called waiter stays listed until its turn begins, so its thread's next message still joins it.
enum Call {
    Pending(oneshot::Sender<Called>),
    Made,
}

enum Spot {
    Thread(Thread),
    SubscriptionCheck,
}

pub(super) struct Thread {
    key: AdmissionKey,
    conversation: Conversation,
}

impl Thread {
    pub(super) fn of(key: &AdmissionKey, message: &InboundMessage) -> Self {
        Self {
            key: key.clone(),
            conversation: message.conversation.clone(),
        }
    }

    fn holds(&self, key: &AdmissionKey, route: &BoundRoute, message: &InboundMessage) -> bool {
        self.key == *key
            && (!independent(route, message)
                || same_native_conversation(&self.conversation, &message.conversation))
    }

    pub(super) fn owns(&self, entry: &FollowUp) -> bool {
        self.holds(&self.key, &entry.route, &entry.message)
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
        target: "dekopon_gatewayd::audit",
        { audit.event = "gateway.place.wait", outcome, wait.duration_ms = waited },
        "gateway.place.wait"
    );
}

pub(super) fn takes_a_waiting_place(message: &InboundMessage) -> bool {
    match message.message_id {
        MessageId::Native(_) | MessageId::QuestionAnswer(_) | MessageId::Github(_) => true,
        MessageId::Wake { .. } | MessageId::Job { .. } | MessageId::Follow(..) => false,
    }
}

pub(super) enum Next<T> {
    Turn(Box<ResolvedFollowUp<T>>),
    Wait(Waiting, tracing::Span),
    TurnedAway(Unserved, Vec<FollowUp>, tracing::Span),
}

impl Line {
    pub(super) fn holds(
        &self,
        key: &AdmissionKey,
        route: &BoundRoute,
        message: &InboundMessage,
    ) -> bool {
        self.threads()
            .any(|thread| thread.holds(key, route, message))
    }

    pub(super) fn waits_on(&self, key: &AdmissionKey) -> bool {
        self.threads().any(|thread| thread.key == *key)
    }

    fn threads(&self) -> impl Iterator<Item = &Thread> {
        self.waiters.iter().filter_map(|waiter| match &waiter.spot {
            Spot::Thread(thread) => Some(thread),
            Spot::SubscriptionCheck => None,
        })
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
        spot: Spot,
        since: tokio::time::Instant,
        places: usize,
    ) -> Result<(WaiterId, oneshot::Receiver<Called>), Unserved> {
        match self.doors {
            Doors::Open => {}
            Doors::Closed => return Err(Unserved::Shutdown),
        }
        if self.pending() >= places {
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
                spot,
                call: Call::Pending(call),
            },
        );
        Ok((id, called))
    }

    pub(super) fn serve(&mut self, permits: &Semaphore<Refuse>) {
        for waiter in &mut self.waiters {
            match waiter.call {
                Call::Pending(_) => {}
                Call::Made => continue,
            }
            let Ok(permit) = permits.try_acquire() else {
                return;
            };
            match std::mem::replace(&mut waiter.call, Call::Made) {
                // A receiver leaves the line under this lock before it goes, so the call is heard.
                Call::Pending(call) => drop(call.send(Called::Place(permit))),
                Call::Made => {}
            }
        }
    }

    fn remove(&mut self, id: WaiterId) -> Option<Waiter> {
        let at = self.waiters.iter().position(|waiter| waiter.id == id)?;
        self.waiters.remove(at)
    }
}

impl Mailbox {
    pub(super) fn take_thread(&mut self, thread: &Thread) -> Vec<FollowUp> {
        let mut requests = Vec::new();
        for entry in std::mem::take(&mut self.line) {
            if !thread.owns(&entry) {
                self.line.push_back(entry);
            } else if entry.plan.starts().is_some() {
                requests.push(entry);
            } else {
                entry.message.unheld();
            }
        }
        requests
    }
}

impl Holder {
    fn idle(&self) -> bool {
        match self {
            Self::Probe => false,
            Self::Session(mailbox) => mailbox.active.is_empty() && mailbox.line.is_empty(),
        }
    }
}

fn withdraw(holders: &mut BTreeMap<AdmissionKey, Holder>, thread: &Thread) -> Vec<FollowUp> {
    let Some(holder) = holders.get_mut(&thread.key) else {
        return Vec::new();
    };
    let requests = match holder {
        Holder::Probe => Vec::new(),
        Holder::Session(mailbox) => mailbox.take_thread(thread),
    };
    if holder.idle() {
        holders.remove(&thread.key);
    }
    requests
}

pub(crate) struct Waiting {
    gate: SessionGate,
    id: WaiterId,
    since: tokio::time::Instant,
    called: oneshot::Receiver<Called>,
    permit: Option<Permit>,
    pub(super) sign: Option<Box<SignInputs>>,
}

impl Waiting {
    pub(super) async fn seated(&mut self) -> Seated {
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
                        let entries = match line.remove(self.id).map(|waiter| waiter.spot) {
                            Some(Spot::Thread(thread)) => withdraw(holders, &thread),
                            Some(Spot::SubscriptionCheck) | None => Vec::new(),
                        };
                        record_wait(Unserved::TimedOut.label(), self.since);
                        return Seated::TurnedAway(Unserved::TimedOut, entries);
                    }
                }
            }
        };
        match called {
            Some(Called::Place(permit)) => {
                self.permit = Some(permit);
                record_wait("started", self.since);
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

    pub(crate) async fn subscription_check(&mut self) -> Result<(), Unserved> {
        match self.seated().await {
            Seated::Place => Ok(()),
            Seated::TurnedAway(why, _no_thread) => Err(why),
            Seated::Stopped => Err(Unserved::Shutdown),
        }
    }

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
        resolve: &impl Fn(&InboundMessage, &BoundRoute) -> Option<(BoundRoute, T)>,
    ) -> Vec<Next<T>> {
        let mut floor = self.gate.in_flight.lock();
        match floor.line.remove(self.id).map(|waiter| waiter.spot) {
            Some(Spot::Thread(thread)) => {
                let permit = self.permit.take();
                self.gate
                    .start_ready(&mut floor, &thread.key, Some(&thread), permit, resolve)
            }
            Some(Spot::SubscriptionCheck) | None => Vec::new(),
        }
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut floor = self.gate.in_flight.lock();
        let Floor { holders, line } = &mut *floor;
        if let Some(waiter) = line.remove(self.id) {
            match waiter.spot {
                Spot::Thread(thread) => drop(withdraw(holders, &thread)),
                Spot::SubscriptionCheck => {}
            }
        }
        drop(self.called.try_recv());
        drop(self.permit.take());
        line.serve(&self.gate.permits);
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
            Spot::Thread(Thread::of(key, &entry.message)),
            entry.admitted_at,
            self.permits.capacity(),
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
            sign: match Attendance::of(&entry.message) {
                Attendance::Person => SignInputs::of(&entry.route, &entry.message).map(Box::new),
                Attendance::Unattended => None,
            },
        })
    }

    pub(crate) fn wait_for_subscription_check(&self) -> Result<Waiting, Unserved> {
        let since = tokio::time::Instant::now();
        let mut floor = self.in_flight.lock();
        let (id, called) =
            floor
                .line
                .join(Spot::SubscriptionCheck, since, self.permits.capacity())?;
        floor.line.serve(&self.permits);
        Ok(Waiting {
            gate: self.clone(),
            id,
            since,
            called,
            permit: None,
            sign: None,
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
                && !line.holds(key, &queued.route, &queued.message)
                && !mailbox.active.iter().any(|turn| {
                    !turn.owns(cancellation)
                        && (!independent(&queued.route, &queued.message)
                            || turn.matches(&queued.message))
                })
        });
        if !next_in_thread && let Some(turn) = mailbox.turn(cancellation) {
            drop(turn.place.take());
            line.serve(&self.permits);
        }
    }

    pub(super) fn leave_stopped(floor: &mut Floor, key: &AdmissionKey) {
        let Floor { holders, line } = floor;
        for waiter in std::mem::take(&mut line.waiters) {
            let emptied = match (&waiter.spot, &waiter.call) {
                (Spot::Thread(thread), Call::Pending(_)) if thread.key == *key => {
                    match holders.get(key) {
                        Some(Holder::Session(mailbox)) => !mailbox
                            .line
                            .iter()
                            .any(|entry| thread.owns(entry) && entry.plan.starts().is_some()),
                        Some(Holder::Probe) | None => true,
                    }
                }
                (Spot::Thread(_) | Spot::SubscriptionCheck, Call::Pending(_) | Call::Made) => false,
            };
            if !emptied {
                line.waiters.push_back(waiter);
                continue;
            }
            match waiter.spot {
                Spot::Thread(thread) => drop(withdraw(holders, &thread)),
                Spot::SubscriptionCheck => {}
            }
            match waiter.call {
                Call::Pending(call) => drop(call.send(Called::Stopped)),
                Call::Made => {}
            }
        }
    }

    pub(crate) fn close_line(&self) {
        let mut floor = self.in_flight.lock();
        let Floor { holders, line } = &mut *floor;
        line.doors = Doors::Closed;
        for waiter in std::mem::take(&mut line.waiters) {
            match waiter.call {
                Call::Pending(call) => {
                    let entries = match &waiter.spot {
                        Spot::Thread(thread) => withdraw(holders, thread),
                        Spot::SubscriptionCheck => Vec::new(),
                    };
                    drop(call.send(Called::Shutdown(entries)));
                }
                Call::Made => line.waiters.push_back(waiter),
            }
        }
    }
}
