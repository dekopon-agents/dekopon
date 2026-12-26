use dekopon_agent::arrival::companion;
use participants::DrainMode;

use super::*;
use crate::follow::{FollowTable, Overheard, beside_its_files};

const QUIET: Duration = Duration::from_secs(30);
const MAX_QUIET: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, Default)]
pub(crate) enum Due {
    #[default]
    AtOnce,
    WhenQuiet,
}

// A turn takes every line that waited when it began, and later ones only along with a request.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Rest {
    Waiting,
    Taken,
}

#[derive(Clone)]
pub(super) enum Introduction {
    NotNeeded,
    Registered(SessionParticipant),
    Unregistered,
}

pub(crate) struct Line {
    pub(super) entry: FollowUp,
    pub(super) by: Introduction,
}

#[derive(Clone, Copy)]
enum Lines {
    BeforeTheLead,
    WithTheStep,
}

impl FollowUp {
    pub(super) fn untagged(&self) -> bool {
        self.plan.starts().is_some()
            && match Attendance::of(&self.message) {
                Attendance::Followed => true,
                Attendance::Person | Attendance::Unattended => false,
            }
    }

    // In a Slack thread a running turn takes its speaker's next lines at once.
    pub(super) fn waits_for_quiet(&self, now: tokio::time::Instant) -> bool {
        self.due > now && self.message.transport_kind != ChatTransportKind::Slack
    }

    pub(super) fn finish(self, outcome: MessageOutcome) {
        if self.plan.starts().is_none() {
            self.message.unheld();
            return;
        }
        self.message.tracking.finished(outcome);
        self.receipts.finish(outcome);
    }

    fn dropped(self, reason: &'static str) {
        self.message.receive_span.in_scope(|| {
            tracing::info!(
                event = "gateway_untagged_line_dropped",
                reason,
                "gateway.untagged_line.dropped"
            );
        });
        self.finish(MessageOutcome::Busy);
    }
}

impl Running {
    pub(super) fn hears_untagged(&self) -> bool {
        match (self.attendance, self.participation) {
            (
                Attendance::Person | Attendance::Followed,
                TurnParticipation::Ordinary | TurnParticipation::SlackRoom,
            ) => true,
            (Attendance::Person | Attendance::Followed, TurnParticipation::PosterOnly)
            | (Attendance::Unattended, _) => false,
        }
    }

    // After a reload the turn can belong to another agent than the follow a line waited on.
    pub(super) fn overhears(&self, line: &FollowUp) -> bool {
        self.hears_untagged()
            && line.untagged()
            && self.matches(&line.message)
            && line
                .plan
                .starts()
                .and_then(|who| who.cause.invitation())
                .is_some_and(|(follow, _)| follow == self.follow)
    }

    pub(super) fn hears_all<'a>(
        &self,
        mut selected: impl Iterator<Item = (&'a FollowUp, &'a Selection)>,
    ) -> bool {
        match self.rest {
            Rest::Waiting => true,
            Rest::Taken => selected.any(|(part, selection)| {
                *selection == Selection::Take
                    && part.scope != JoinScope::WithPost
                    && part.plan.post()
                    && Attendance::of(&part.message) == Attendance::Person
            }),
        }
    }

    // None until the broker has said who a line's speaker is, which a room's history needs and a
    // turn that began before its chat was a room never asks.
    pub(super) fn introduction(&self, line: &FollowUp) -> Option<Introduction> {
        match &self.introductions {
            Some(known) => known.get(line.message.subject.name()).cloned(),
            None => (!slack_history::enabled(&self.route, &line.message))
                .then_some(Introduction::NotNeeded),
        }
    }
}

impl Mailbox {
    pub(super) fn untagged_in(
        &self,
        conversation: &Conversation,
    ) -> impl Iterator<Item = &FollowUp> {
        self.line.iter().filter(move |queued| {
            queued.untagged() && same_conversation(&queued.message.conversation, conversation)
        })
    }

    pub(super) fn spent(&self) -> bool {
        self.active.is_empty() && !self.line.iter().any(FollowUp::untagged)
    }

    pub(super) fn quiet_until(
        &mut self,
        conversation: &Conversation,
        now: tokio::time::Instant,
    ) -> tokio::time::Instant {
        let first = self
            .untagged_in(conversation)
            .filter(|queued| queued.due > now)
            .map(|queued| queued.admitted_at)
            .min()
            .unwrap_or(now);
        let due = (now + QUIET).min(first + MAX_QUIET);
        for queued in &mut self.line {
            if queued.untagged()
                && queued.due > now
                && same_conversation(&queued.message.conversation, conversation)
            {
                queued.due = due;
            }
        }
        due
    }

    pub(super) fn make_room_for_untagged(&mut self) {
        let waiting = self.line.iter().filter(|queued| queued.untagged()).count();
        let mut excess = (waiting + 1).saturating_sub(MAILBOX_CAPACITY);
        let oldest = self.withdraw(|_, entry| {
            let goes = entry.untagged() && excess > 0;
            excess -= usize::from(goes);
            goes
        });
        for line in oldest {
            line.dropped("too-many");
        }
    }

    pub(super) fn next_untagged_lead(
        &self,
        now: tokio::time::Instant,
        excluded: impl Fn(&FollowUp) -> bool,
    ) -> Option<usize> {
        let first = self.line.iter().find(|queued| {
            queued.untagged()
                && queued.due <= now
                && !self.blocks(&queued.route, &queued.message)
                && !excluded(queued)
        })?;
        self.line.iter().rposition(|queued| {
            queued.untagged()
                && queued.due <= now
                && same_conversation(&queued.message.conversation, &first.message.conversation)
        })
    }

    fn unintroduced(
        &self,
        cancellation: &SessionCancellation,
        lines: Lines,
        unanswered: &BTreeSet<Subject>,
    ) -> Option<InboundMessage> {
        let turn = self.active.iter().find(|turn| turn.owns(cancellation))?;
        if turn.introductions.is_none() || !turn.cancellation.running() {
            return None;
        }
        let hears = match lines {
            Lines::BeforeTheLead => true,
            Lines::WithTheStep => {
                let selected: Vec<_> = turn
                    .selections(&self.line, tokio::time::Instant::now())
                    .collect();
                turn.hears_all(self.line.iter().zip(&selected))
            }
        };
        self.line
            .iter()
            .filter(|line| hears && turn.overhears(line))
            .filter(|line| match lines {
                Lines::BeforeTheLead => line.admitted_at <= turn.admitted_at,
                Lines::WithTheStep => true,
            })
            .find(|line| {
                turn.introduction(line).is_none()
                    && !unanswered.contains(line.message.subject.name())
            })
            .map(|line| line.message.clone())
    }

    // A turn that was stopped before it could read them leaves them for the next one.
    fn before_the_lead(&mut self, cancellation: &SessionCancellation) -> Vec<Line> {
        let Self { active, line, .. } = self;
        let Some(turn) = active
            .iter()
            .find(|turn| turn.owns(cancellation) && turn.cancellation.running())
        else {
            return Vec::new();
        };
        let mut taken: Vec<Line> = Vec::new();
        let mut rides_with_heard = false;
        for entry in std::mem::take(line) {
            if entry.scope == JoinScope::WithPost {
                match taken.last_mut().filter(|_| rides_with_heard) {
                    Some(post) => post.entry.message.absorb(entry.message),
                    None => line.push_back(entry),
                }
                continue;
            }
            let before = turn.overhears(&entry) && entry.admitted_at <= turn.admitted_at;
            let by = turn.introduction(&entry).filter(|_| before);
            rides_with_heard = by.is_some();
            match by {
                Some(by) => taken.push(Line { entry, by }),
                None => line.push_back(entry),
            }
        }
        taken
    }

    // It waits for a place from when it's due, or from when the chat's last turn ended.
    fn gives_up_at(&self, line: &FollowUp) -> tokio::time::Instant {
        self.freed.map_or(line.due, |freed| line.due.max(freed)) + places::WAIT_LIMIT
    }
}

pub(crate) struct Ready {
    pub(crate) chat: AdmissionKey,
    pub(crate) follow: String,
    pub(crate) route: usize,
    pub(crate) span: tracing::Span,
}

enum Step {
    Behind,
    Start,
    At(tokio::time::Instant),
}

impl Floor {
    pub(super) fn end_follow(&mut self, key: &str, invitation: u64) {
        for holder in self.holders.values_mut() {
            let Holder::Session(mailbox) = holder else {
                continue;
            };
            for line in mailbox.withdraw(|_, entry| Stop::Follow { key, invitation }.takes(entry)) {
                line.finish(MessageOutcome::FollowInactive);
            }
        }
    }

    pub(super) fn sweep(&mut self) {
        let Self { holders, line } = self;
        holders.retain(|key, holder| match holder {
            Holder::Session(mailbox) => !mailbox.spent() || line.waits_on(key),
            Holder::Probe => true,
        });
        line.changed.notify_one();
    }

    fn step(
        &self,
        (key, mailbox): (&AdmissionKey, &Mailbox),
        line: &FollowUp,
        (now, free): (tokio::time::Instant, bool),
    ) -> Step {
        if line.due > now {
            Step::At(line.due)
        } else if mailbox.blocks(&line.route, &line.message) {
            Step::Behind
        } else if free && !self.line.excludes(key, &line.route, &line.message) {
            Step::Start
        } else {
            Step::At(mailbox.gives_up_at(line))
        }
    }

    pub(super) fn untagged(&self) -> impl Iterator<Item = (&AdmissionKey, &Mailbox, &FollowUp)> {
        self.holders
            .iter()
            .filter_map(|(key, holder)| match holder {
                Holder::Session(mailbox) => Some((key, mailbox)),
                Holder::Probe => None,
            })
            .flat_map(|(key, mailbox)| {
                mailbox
                    .line
                    .iter()
                    .filter(|queued| queued.untagged())
                    .map(move |queued| (key, mailbox, queued))
            })
    }
}

impl SessionGate {
    pub(crate) fn holds_untagged(&self) -> bool {
        self.in_flight.lock().untagged().next().is_some()
    }

    fn next_untagged(&self) -> Option<tokio::time::Instant> {
        let floor = self.in_flight.lock();
        let now = tokio::time::Instant::now();
        let free = self.permits.available_permits() > 0;
        floor
            .untagged()
            .filter_map(|(key, mailbox, line)| {
                match floor.step((key, mailbox), line, (now, free)) {
                    Step::Behind => None,
                    Step::Start => Some(now),
                    Step::At(at) => Some(at),
                }
            })
            .min()
    }

    pub(crate) async fn untagged_due(&self) {
        let changed = Arc::clone(&self.in_flight.lock().line.changed);
        loop {
            let Some(at) = self.next_untagged() else {
                changed.notified().await;
                continue;
            };
            tokio::select! {
                () = tokio::time::sleep_until(at) => return,
                () = changed.notified() => {}
            }
        }
    }

    pub(crate) fn ready_untagged(&self, now: tokio::time::Instant) -> Vec<Ready> {
        let mut floor = self.in_flight.lock();
        let free = self.permits.available_permits() > 0;
        let mut ready = BTreeMap::new();
        let mut late = BTreeSet::new();
        for (key, mailbox, line) in floor.untagged() {
            match floor.step((key, mailbox), line, (now, free)) {
                Step::Start => {
                    if let Some((follow, _)) =
                        line.plan.starts().and_then(|who| who.cause.invitation())
                    {
                        ready.entry(key.clone()).or_insert_with(|| Ready {
                            chat: key.clone(),
                            follow: follow.to_owned(),
                            route: line.route.route_index,
                            span: line.message.receive_span.clone(),
                        });
                    }
                }
                Step::At(at) if at <= now => {
                    late.insert(key.clone());
                }
                Step::At(_) | Step::Behind => {}
            }
        }
        for key in &late {
            let Some(Holder::Session(mailbox)) = floor.holders.get_mut(key) else {
                continue;
            };
            let gone: Vec<_> = mailbox
                .line
                .iter()
                .map(|line| {
                    line.untagged()
                        && line.due <= now
                        && !mailbox.blocks(&line.route, &line.message)
                        && mailbox.gives_up_at(line) <= now
                })
                .collect();
            for line in mailbox.withdraw(|index, _| gone.get(index) == Some(&true)) {
                line.dropped("timed-out");
            }
        }
        if !late.is_empty() {
            floor.sweep();
        }
        ready.into_values().collect()
    }

    pub(super) fn start_untagged<T>(
        &self,
        key: &AdmissionKey,
        now: tokio::time::Instant,
        resolve: &impl Fn(&mut InboundMessage, &BoundRoute) -> Option<(BoundRoute, T)>,
        withheld: impl Fn(&InboundMessage) -> bool,
    ) -> Vec<Next<T>> {
        let mut floor = self.in_flight.lock();
        self.start_ready(&mut floor, (key, now), (None, None), resolve, withheld)
    }
}

pub(super) struct RoomText {
    pub(super) id: String,
    pub(super) text: String,
    pub(super) with_preview: bool,
}

pub(super) struct Heard {
    pub(super) text: String,
    pub(super) room: Option<RoomText>,
}

pub(super) struct Listening {
    pub(super) broker: ResolvedBroker,
    pub(super) route: BoundRoute,
    pub(super) follow: Option<Arc<FollowTable>>,
    pub(super) gate: SessionGate,
    pub(super) key: AdmissionKey,
    pub(super) cancellation: SessionCancellation,
}

impl Listening {
    pub(super) fn introduce(&self, who: &Subject, by: Introduction) {
        if let Some(Holder::Session(mailbox)) =
            self.gate.in_flight.lock().holders.get_mut(&self.key)
            && let Some(turn) = mailbox.turn(&self.cancellation)
            && let Some(known) = &mut turn.introductions
        {
            known.insert(who.clone(), by);
        }
    }

    pub(super) async fn drain(&self, mode: DrainMode) -> Taken {
        self.introduced(Lines::WithTheStep, |mailbox| {
            mailbox.take(&self.cancellation, mode)
        })
        .await
        .unwrap_or(Taken::Sealed(Seal::Stopped))
    }

    pub(super) async fn before_the_lead(
        &self,
        message: &InboundMessage,
        receipts: &mut Dispositions,
    ) -> Vec<Heard> {
        let lines = self
            .introduced(Lines::BeforeTheLead, |mailbox| {
                mailbox.before_the_lead(&self.cancellation)
            })
            .await
            .unwrap_or_default();
        let mut heard = Vec::new();
        for line in lines {
            if let Some((text, mut own)) = self.hear(line, &message.tracking) {
                for span in &own.spans {
                    dekopon_telemetry::link_span(&tracing::Span::current(), span);
                }
                receipts.absorb(&mut own);
                heard.push(text);
            }
        }
        heard
    }

    // A line whose speaker the broker couldn't be asked about stays in the queue.
    async fn introduced<T>(&self, lines: Lines, take: impl FnOnce(&mut Mailbox) -> T) -> Option<T> {
        let mut unanswered = BTreeSet::new();
        loop {
            let line = {
                let mut floor = self.gate.in_flight.lock();
                let Some(Holder::Session(mailbox)) = floor.holders.get_mut(&self.key) else {
                    return None;
                };
                match mailbox.unintroduced(&self.cancellation, lines, &unanswered) {
                    Some(line) => line,
                    None => return Some(take(mailbox)),
                }
            };
            let found = tokio::select! {
                found = self.look_up(&line) => found,
                () = self.cancellation.cancelled() => None,
            };
            let who = line.subject.name();
            match found {
                Some(by) => self.introduce(who, by),
                None => {
                    unanswered.insert(who.clone());
                }
            }
        }
    }

    pub(super) fn hear(&self, line: Line, tracking: &Tracking) -> Option<(Heard, Dispositions)> {
        let Line { entry, by } = line;
        if !self.still_follows(&entry) {
            entry.finish(MessageOutcome::FollowInactive);
            return None;
        }
        let FollowUp {
            message, receipts, ..
        } = entry;
        let mut text = companion(Overheard(&message))?;
        let kept = match by {
            Introduction::NotNeeded => None,
            Introduction::Registered(speaker) => {
                let authored = message.slack_authored().unwrap_or(&message.text);
                let with_preview = message
                    .slack_room_text
                    .as_ref()
                    .is_some_and(|room| room.preview_visible(&text));
                let words = beside_its_files(&message, authored);
                Some((attributed_prompt(Some(&speaker), &words), with_preview))
            }
            Introduction::Unregistered => {
                slack_history::UNREGISTERED_ROOM_MESSAGE.clone_into(&mut text);
                Some((text.clone(), false))
            }
        };
        let room = kept
            .zip(message.message_id.native_id())
            .map(|((text, with_preview), id)| RoomText {
                id: id.to_owned(),
                text,
                with_preview,
            });
        tracking.absorb(message.tracking);
        Some((Heard { text, room }, receipts))
    }

    fn still_follows(&self, line: &FollowUp) -> bool {
        line.plan
            .starts()
            .and_then(|who| who.cause.invitation())
            .is_some_and(|(key, invitation)| {
                self.follow
                    .as_ref()
                    .and_then(|table| table.running_invitation(key.to_owned(), invitation))
                    .is_some()
            })
    }

    async fn look_up(&self, line: &InboundMessage) -> Option<Introduction> {
        match connect_through(&self.broker, &self.route, line).await {
            Ok(leg) => Some(
                leg.participant()
                    .cloned()
                    .map_or(Introduction::Unregistered, Introduction::Registered),
            ),
            Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::SessionRefused(
                SessionRefusal::AgentDenied { principal },
            )))) => Some(Introduction::Registered(SessionParticipant {
                principal,
                github_login: None,
            })),
            Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::SessionRefused(
                SessionRefusal::UnmappedSubject,
            )))) => Some(Introduction::Unregistered),
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "gateway_untagged_speaker_lookup_failed",
                    class: error.category(),
                    error: &error
                );
                None
            }
        }
    }
}
