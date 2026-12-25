use dekopon_agent::arrival::companion;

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

impl FollowUp {
    pub(super) fn untagged(&self) -> bool {
        self.plan.starts().is_some()
            && match Attendance::of(&self.message) {
                Attendance::Followed => true,
                Attendance::Person | Attendance::Unattended => false,
            }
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

    // A turn that was stopped before it could read them leaves them for the next one.
    pub(super) fn take_untagged(
        &self,
        key: &AdmissionKey,
        cancellation: &SessionCancellation,
    ) -> Untagged<FollowUp> {
        let mut taken = Untagged::default();
        let mut floor = self.in_flight.lock();
        let Some(Holder::Session(mailbox)) = floor.holders.get_mut(key) else {
            return taken;
        };
        let Some((conversation, led_at)) = mailbox
            .turn(cancellation)
            .filter(|turn| turn.hears_untagged() && turn.cancellation.running())
            .map(|turn| (turn.native_conversation.clone(), turn.admitted_at))
        else {
            return taken;
        };
        for entry in mailbox.withdraw(|_, entry| {
            entry.untagged() && same_conversation(&entry.message.conversation, &conversation)
        }) {
            let side = if entry.admitted_at <= led_at {
                &mut taken.before
            } else {
                &mut taken.after
            };
            if entry.scope != JoinScope::WithPost {
                side.push(entry);
            } else if let Some(line) = side.last_mut() {
                line.message.absorb(entry.message);
            }
        }
        taken
    }
}

pub(super) struct Untagged<T> {
    pub(super) before: Vec<T>,
    pub(super) after: Vec<T>,
}

impl<T> Default for Untagged<T> {
    fn default() -> Self {
        Self {
            before: Vec::new(),
            after: Vec::new(),
        }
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
    pub(super) room: bool,
    pub(super) cancellation: SessionCancellation,
    pub(super) speakers: Mutex<BTreeMap<Subject, Option<SessionParticipant>>>,
}

impl Listening {
    pub(super) async fn hear_all(
        &self,
        lines: Untagged<FollowUp>,
        message: &InboundMessage,
        receipts: &mut Dispositions,
    ) -> Untagged<Heard> {
        let mut heard = Untagged::default();
        for (lines, heard) in [
            (lines.before, &mut heard.before),
            (lines.after, &mut heard.after),
        ] {
            for line in lines {
                if let Some((text, mut own)) = self.hear(line, &message.tracking).await {
                    for span in &own.spans {
                        dekopon_telemetry::link_span(&tracing::Span::current(), span);
                    }
                    receipts.absorb(&mut own);
                    heard.push(text);
                }
            }
        }
        heard
    }

    pub(super) async fn hear(
        &self,
        line: FollowUp,
        tracking: &Tracking,
    ) -> Option<(Heard, Dispositions)> {
        if !self.still_follows(&line) {
            line.finish(MessageOutcome::FollowInactive);
            return None;
        }
        let FollowUp {
            message, receipts, ..
        } = line;
        let mut text = companion(Overheard(&message))?;
        let room = if self.room {
            let (words, with_preview) = match self.speaker(&message).await {
                Some(speaker) => {
                    let authored = message.slack_authored().unwrap_or(&message.text);
                    let with_preview = message
                        .slack_room_text
                        .as_ref()
                        .is_some_and(|room| room.preview_visible(&text));
                    let words = beside_its_files(&message, authored);
                    (attributed_prompt(Some(&speaker), &words), with_preview)
                }
                None => {
                    slack_history::UNREGISTERED_ROOM_MESSAGE.clone_into(&mut text);
                    (text.clone(), false)
                }
            };
            message.message_id.native_id().map(|id| RoomText {
                id: id.to_owned(),
                text: words,
                with_preview,
            })
        } else {
            None
        };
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

    // A room's history names its people, and an unknown one's words never reach the model there.
    async fn speaker(&self, line: &InboundMessage) -> Option<SessionParticipant> {
        let who = line.subject.name();
        let known = self.speakers.lock().get(who).cloned();
        if let Some(known) = known {
            return known;
        }
        let found = tokio::select! {
            found = self.look_up(line) => found,
            () = self.cancellation.cancelled() => return None,
        };
        self.speakers.lock().insert(who.clone(), found.clone());
        found
    }

    async fn look_up(&self, line: &InboundMessage) -> Option<SessionParticipant> {
        match connect_through(&self.broker, &self.route, line).await {
            Ok(leg) => leg.participant().cloned(),
            Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::SessionRefused(
                SessionRefusal::AgentDenied { principal },
            )))) => Some(SessionParticipant {
                principal,
                github_login: None,
            }),
            Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::SessionRefused(
                SessionRefusal::UnmappedSubject,
            )))) => None,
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
