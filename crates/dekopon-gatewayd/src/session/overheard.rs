use dekopon_agent::arrival::companion;
use dekopon_broker_protocol::FolderPath;
use participants::DrainMode;

use super::*;
use crate::follow::{
    FollowError, FollowTable, Inviter, Overheard, PendingFollow, beside_its_files,
};
use crate::transport::InputRefusal;

const QUIET: Duration = Duration::from_secs(30);
const MAX_QUIET: Duration = Duration::from_secs(120);

#[derive(Clone, Copy)]
pub(crate) enum Due {
    AtOnce,
    Catchup,
    WhenQuiet,
}

impl Due {
    // Only where a line starts a turn at once is its sender told that it was too much.
    fn refusal(self, message: &InboundMessage) -> Option<InputRefusal> {
        match self {
            Self::AtOnce | Self::Catchup => message.refusal(),
            Self::WhenQuiet => None,
        }
    }

    pub(crate) fn of(message: &InboundMessage) -> Self {
        if message.tracking.missed().is_some() {
            Self::Catchup
        } else if message.is_slack_group_dm() || message.slack_room_text.is_some() {
            Self::AtOnce
        } else {
            Self::WhenQuiet
        }
    }

    pub(crate) fn invitation(
        self,
        table: &FollowTable,
        key: &str,
        message: &InboundMessage,
    ) -> Option<u64> {
        // A follow may begin during a slow lookup, after somebody wrote the line.
        let active = || table.ticket(key, SystemTime::now()).invitation();
        match self {
            Self::Catchup if message.transport_kind == ChatTransportKind::Discord => {
                let sent = message.tracking.line()?.sent()?;
                active().filter(|invitation| table.invited_at(key, *invitation, sent))
            }
            Self::AtOnce | Self::Catchup => {
                let written_before = table
                    .invited(key)
                    .is_some_and(|(_, since)| message.received_at < since);
                active().filter(|_| !written_before)
            }
            Self::WhenQuiet => active(),
        }
    }
}

pub(crate) enum Hearing<T> {
    Ignored,
    Undecided,
    Refused(Box<InboundMessage>, InputRefusal),
    Line(T),
}

// A question can be asked, a reminder set, and a request can wait, from before its private thread was followed.
pub(crate) fn join_followed_room(
    table: Option<&FollowTable>,
    route: &BoundRoute,
    message: &mut InboundMessage,
) {
    let asked = match message.message_id {
        MessageId::Native(_)
        | MessageId::QuestionAnswer(_)
        | MessageId::Wake { .. }
        | MessageId::Resumed(_) => true,
        MessageId::Follow(..)
        | MessageId::Untagged(_)
        | MessageId::Github(_)
        | MessageId::Job { .. }
        | MessageId::Subagent { .. } => false,
    };
    if asked
        && !message.is_slack_room()
        && message.slack_room_text.is_some()
        && message.conversation.thread.is_some()
        && route.supports_follow(&message.conversation)
        && let Some(table) = table
    {
        message.slack_private_follow = table
            .ticket(&route.follow_key(&message.conversation), SystemTime::now())
            .invitation()
            .is_some();
    }
}

fn listen(message: &mut InboundMessage, id: String, invitation: u64) {
    message.slack_private_follow |=
        message.slack_room_text.is_some() && !message.is_slack_group_dm();
    message.message_id = MessageId::Follow(id, invitation);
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
        self.followed() || self.undecided()
    }

    pub(super) fn followed(&self) -> bool {
        self.plan.starts().is_some()
            && match Attendance::of(&self.message) {
                Attendance::Followed => true,
                Attendance::Person | Attendance::Undecided | Attendance::Unattended => false,
            }
    }

    pub(super) fn undecided(&self) -> bool {
        self.plan.starts().is_some()
            && match Attendance::of(&self.message) {
                Attendance::Undecided => true,
                Attendance::Person | Attendance::Followed | Attendance::Unattended => false,
            }
    }

    // It is received now, since a line that nobody listens to leaves no record.
    fn listen(&mut self, invitation: u64, depth: usize) {
        let Some(id) = self.message.message_id.native_id().map(str::to_owned) else {
            return;
        };
        listen(&mut self.message, id, invitation);
        self.receipts = Dispositions::new(vec![self.message.receive_span.clone()]);
        let queued = MessageOutcome::Queued.label();
        let span = message_span(&self.route, &self.message, &self.receipts);
        span.outcome(MessageOutcome::Queued);
        span.span.in_scope(|| {
            crate::collection::record_received(&self.message);
            record_admission(&self.message, queued, depth, None);
        });
        self.plan = Plan::request(&self.route, &mut self.message);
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

    fn dropped(self, reason: &'static str, undecided: bool) {
        if undecided {
            self.message.receive_span.in_scope(|| {
                tracing::debug!(
                    name: "gateway.message.ignored",
                    transport = %self.message.transport,
                    reason,
                    "gateway.message.ignored"
                );
            });
            return;
        }
        self.message.receive_span.in_scope(|| {
            tracing::info!(
                name: "gateway.untagged_line.dropped",
                reason,
                "gateway.untagged_line.dropped"
            );
        });
        self.finish(MessageOutcome::Busy);
    }
}

// A late preview is as quiet as the post it was withdrawn with.
fn drop_lines(lines: Vec<FollowUp>, reason: &'static str) {
    let mut undecided = false;
    for line in lines {
        if line.scope != JoinScope::WithPost {
            undecided = line.undecided();
        }
        line.dropped(reason, undecided);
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
            | (Attendance::Undecided | Attendance::Unattended, _) => false,
        }
    }

    // After a reload the turn can belong to another agent than the follow a line waited on. A turn
    // that began before its private thread was followed keeps no history of what others say.
    pub(super) fn overhears(&self, line: &FollowUp) -> bool {
        self.hears_untagged()
            && line.followed()
            && !line.message.tracking.waits_for_catchup()
            && self.participation == TurnParticipation::of(&line.message)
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

    // None until the broker has said who a line's speaker is, which a room's history needs.
    pub(super) fn introduction(&self, line: &FollowUp) -> Option<Introduction> {
        match &self.introductions {
            Some(known) => known.get(line.message.subject.name()).cloned(),
            None => Some(Introduction::NotNeeded),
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
        self.active.is_empty()
            && !self.line.iter().any(|entry| {
                entry.untagged()
                    || (entry.plan.starts().is_some() && entry.message.tracking.line().is_some())
            })
    }

    fn awaited(&self) -> bool {
        self.active.iter().any(|turn| turn.bid != Bid::Nothing)
            || self.line.iter().any(|queued| queued.bid != Bid::Nothing)
    }

    pub(super) fn drop_undecided(&mut self) {
        if !self.awaited() {
            drop_lines(self.withdraw(|_, entry| entry.undecided()), "not-addressed");
        }
    }

    fn decide(&mut self, table: &FollowTable) -> Vec<(InboundMessage, InputRefusal)> {
        let now = SystemTime::now();
        let followed = |line: &FollowUp| {
            let follow = line.route.follow_key(&line.message.conversation);
            table.ticket(&follow, now).invitation()
        };
        let refused = self
            .withdraw(|_, line| {
                line.undecided()
                    && Due::of(&line.message).refusal(&line.message).is_some()
                    && followed(line).is_some()
            })
            .into_iter()
            .filter(|line| line.scope != JoinScope::WithPost)
            .filter_map(|line| {
                let mut message = line.message;
                let why = message.refusal()?;
                if let MessageId::Untagged(id) = &mut message.message_id {
                    message.message_id = MessageId::Native(std::mem::take(id));
                }
                Some((message, why))
            })
            .collect();
        let depth = self.requests().count() + 1;
        for line in self.line.iter_mut().filter(|queued| queued.undecided()) {
            if let Some(invitation) = followed(line) {
                line.listen(invitation, depth);
            }
        }
        refused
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

    fn keep_undecided(&mut self, route: &BoundRoute, mut message: InboundMessage, due: Due) {
        let admitted_at = tokio::time::Instant::now();
        let due = match due {
            Due::AtOnce | Due::Catchup => admitted_at,
            Due::WhenQuiet => self.quiet_until(&message.conversation, admitted_at),
        };
        self.make_room_for_untagged();
        self.line.push_back(FollowUp {
            scope: JoinScope::CurrentTurn,
            bid: Bid::Nothing,
            plan: Plan::request(route, &mut message),
            route: route.clone(),
            message,
            receipts: Dispositions::new(Vec::new()),
            admitted_at,
            due,
        });
    }

    pub(super) fn make_room_for_untagged(&mut self) {
        let waiting = self.line.iter().filter(|queued| queued.untagged()).count();
        let mut excess = (waiting + 1).saturating_sub(MAILBOX_CAPACITY);
        let oldest = self.withdraw(|_, entry| {
            let goes = entry.untagged() && excess > 0;
            excess -= usize::from(goes);
            goes
        });
        drop_lines(oldest, "too-many");
    }

    pub(super) fn next_untagged_lead(
        &self,
        now: tokio::time::Instant,
        excluded: impl Fn(&FollowUp) -> bool,
    ) -> Option<usize> {
        let first = self.line.iter().find(|queued| {
            queued.followed()
                && !queued.message.tracking.waits_for_catchup()
                && queued.due <= now
                && !self.blocks(&queued.route, &queued.message)
                && !excluded(queued)
        })?;
        self.line.iter().rposition(|queued| {
            queued.followed()
                && !queued.message.tracking.waits_for_catchup()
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
    pub(crate) route: FolderPath,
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
            Holder::Session(mailbox) => {
                mailbox.drop_undecided();
                !mailbox.spent() || line.waits_on(key)
            }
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
        } else if line.message.tracking.waits_for_catchup()
            || mailbox.blocks(&line.route, &line.message)
        {
            Step::Behind
        } else if free && !self.line.excludes(key, &line.route, &line.message) {
            Step::Start
        } else {
            Step::At(mailbox.gives_up_at(line))
        }
    }

    pub(super) fn followed(&self) -> impl Iterator<Item = (&AdmissionKey, &Mailbox, &FollowUp)> {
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
                    .filter(|queued| queued.followed())
                    .map(move |queued| (key, mailbox, queued))
            })
    }
}

pub(crate) fn run_overheard(
    runner: Arc<SessionRunner>,
    route: BoundRoute,
    message: InboundMessage,
    driver: Arc<dyn ChatDriver>,
    serving: Serving,
    resolve: impl Fn(&mut InboundMessage, &BoundRoute) -> Option<(BoundRoute, Serving)> + Send + 'static,
) -> Hearing<impl std::future::Future<Output = ()> + Send> {
    let heard = runner
        .gate
        .overhear(&route, message, runner.follow.as_deref());
    match heard {
        Hearing::Ignored => Hearing::Ignored,
        Hearing::Undecided => Hearing::Undecided,
        Hearing::Refused(message, why) => Hearing::Refused(message, why),
        Hearing::Line((admitting, span)) => {
            let work = Work::Admitted(Box::new((route, *admitting, serving)));
            Hearing::Line(run_turns(runner, driver, vec![(work, span)], resolve))
        }
    }
}

impl SessionGate {
    // The one place that decides whether anybody listens to an untagged line, under the lock that a
    // turn needs to end, so a line never falls between the turn's end and its follow.
    fn overhear(
        &self,
        route: &BoundRoute,
        mut message: InboundMessage,
        table: Option<&FollowTable>,
    ) -> Hearing<(Box<Admitting>, Arc<crate::summary::Message>)> {
        let Some(table) = table.filter(|_| route.supports_follow(&message.conversation)) else {
            return Hearing::Ignored;
        };
        let id = match &mut message.message_id {
            MessageId::Native(id) => std::mem::take(id),
            MessageId::QuestionAnswer(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::Github(_)
            | MessageId::Wake { .. }
            | MessageId::Job { .. }
            | MessageId::Subagent { .. }
            | MessageId::Resumed(_) => return Hearing::Ignored,
        };
        let key = admission_key(&message);
        let due = Due::of(&message);
        let mut floor = self.in_flight.lock();
        let follow = route.follow_key(&message.conversation);
        if let Some(invitation) = due.invitation(table, &follow, &message) {
            if let Some(why) = due.refusal(&message) {
                message.message_id = MessageId::Native(id);
                return Hearing::Refused(Box::new(message), why);
            }
            if let Some(line) = message.tracking.line() {
                line.arrive(true);
            }
            // After a `follow stay` in mid-turn, what was said before it still waits for the turn's
            // end, and a later line mustn't overtake it.
            if let Some(Holder::Session(mailbox)) = floor.holders.get_mut(&key)
                && mailbox
                    .untagged_in(&message.conversation)
                    .any(FollowUp::undecided)
            {
                message.message_id = MessageId::Untagged(id);
                mailbox.keep_undecided(route, message, due);
                return Hearing::Undecided;
            }
            listen(&mut message, id, invitation);
            let receipts = Dispositions::new(vec![message.receive_span.clone()]);
            let span = message_span(route, &message, &receipts);
            let admitting = span.span.in_scope(|| {
                Admitting::of(message, |message| {
                    self.admit_in(&mut floor, route, (message, Bid::Nothing), receipts, due)
                })
            });
            return Hearing::Line((Box::new(admitting), span));
        }
        if message.transport_kind == ChatTransportKind::Slack
            && let Some(Holder::Session(mailbox)) = floor.holders.get_mut(&key)
            && mailbox.awaited()
        {
            if let Some(line) = message.tracking.line() {
                line.arrive(true);
            }
            message.message_id = MessageId::Untagged(id);
            mailbox.keep_undecided(route, message, due);
            return Hearing::Undecided;
        }
        Hearing::Ignored
    }

    pub(super) fn decide(
        &self,
        key: &AdmissionKey,
        table: &FollowTable,
    ) -> Vec<(InboundMessage, InputRefusal)> {
        let mut floor = self.in_flight.lock();
        let Some(Holder::Session(mailbox)) = floor.holders.get_mut(key) else {
            return Vec::new();
        };
        let refused = mailbox.decide(table);
        floor.line.changed.notify_one();
        refused
    }

    pub(crate) fn invites(
        &self,
        message: &InboundMessage,
        cancellation: &SessionCancellation,
    ) -> Invites {
        Invites {
            gate: self.clone(),
            key: admission_key(message),
            cancellation: cancellation.clone(),
        }
    }

    // The stop takes this from the turns and the requests before it ends the follow, and the follow
    // starts under the same lock, so a stop finds either the one or the other.
    pub(crate) fn stop_bids(
        &self,
        (transport, kind): (&str, ChatTransportKind),
        conversation: &Conversation,
        at: tokio::time::Instant,
    ) -> bool {
        let mut changed = false;
        let key = chat_key(transport, kind, conversation);
        if let Some(Holder::Session(mailbox)) = self.in_flight.lock().holders.get_mut(&key) {
            for bid in mailbox
                .active
                .iter_mut()
                .map(|turn| &mut turn.bid)
                .chain(mailbox.line.iter_mut().map(|queued| &mut queued.bid))
            {
                changed |= bid.stop(at);
            }
        }
        changed
    }

    pub(super) fn follow_answer(
        &self,
        key: &AdmissionKey,
        cancellation: &SessionCancellation,
        follow: impl FnOnce(tokio::time::Instant) -> Option<PendingFollow>,
    ) -> Option<PendingFollow> {
        let mut floor = self.in_flight.lock();
        let Some(Holder::Session(mailbox)) = floor.holders.get_mut(key) else {
            return None;
        };
        match mailbox.turn(cancellation)?.bid {
            Bid::Tag(tagged_at) => follow(tagged_at),
            Bid::Request(_) | Bid::Stopped | Bid::Nothing => None,
        }
    }

    pub(crate) fn holds_untagged(&self) -> bool {
        self.in_flight.lock().followed().next().is_some()
    }

    fn next_untagged(&self) -> Option<tokio::time::Instant> {
        let floor = self.in_flight.lock();
        let now = tokio::time::Instant::now();
        let free = self.permits.available_permits() > 0;
        floor
            .followed()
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
        for (key, mailbox, line) in floor.followed() {
            match floor.step((key, mailbox), line, (now, free)) {
                Step::Start => {
                    if let Some((follow, _)) =
                        line.plan.starts().and_then(|who| who.cause.invitation())
                    {
                        ready.entry(key.clone()).or_insert_with(|| Ready {
                            chat: key.clone(),
                            follow: follow.to_owned(),
                            route: line.route.path.clone(),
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
                    line.followed()
                        && !line.message.tracking.waits_for_catchup()
                        && line.due <= now
                        && !mailbox.blocks(&line.route, &line.message)
                        && mailbox.gives_up_at(line) <= now
                })
                .collect();
            drop_lines(
                mailbox.withdraw(|index, _| gone.get(index) == Some(&true)),
                "timed-out",
            );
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

pub(crate) struct Invites {
    gate: SessionGate,
    key: AdmissionKey,
    cancellation: SessionCancellation,
}

impl Invites {
    // It holds the same lock as an answer's follow does, so a stop finds the right or the follow.
    pub(crate) fn stay(
        &self,
        route: &FolderPath,
        invite: impl FnOnce(Option<tokio::time::Instant>) -> Result<PendingFollow, FollowError>,
    ) -> Result<PendingFollow, FollowError> {
        let mut floor = self.gate.in_flight.lock();
        let turn = match floor.holders.get_mut(&self.key) {
            Some(Holder::Session(mailbox)) => mailbox.turn(&self.cancellation),
            Some(Holder::Probe) | None => None,
        };
        let refusal = match turn.map(|turn| turn.bid) {
            Some(Bid::Tag(asked_at) | Bid::Request(asked_at)) => return invite(Some(asked_at)),
            Some(Bid::Nothing) => return invite(None),
            Some(Bid::Stopped) => FollowError::Stopped,
            None => FollowError::Absent,
        };
        let by = Inviter::Agent {
            expected: None,
            asked_at: None,
        };
        by.refused(route, refusal);
        Err(refusal)
    }
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct RoomText {
    pub(super) id: String,
    pub(super) text: String,
    pub(super) with_preview: bool,
}

pub(super) struct Heard {
    pub(super) text: String,
    pub(super) missed: Option<crate::transport::marks::Missed>,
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
        let (text, kept) = match by {
            Introduction::NotNeeded => (companion(Overheard(&message))?, None),
            Introduction::Registered(speaker) => {
                let text = companion(Overheard(&message))?;
                let authored = message.slack_authored().unwrap_or(&message.text);
                let with_preview = message
                    .slack_room_text
                    .as_ref()
                    .is_some_and(|room| room.preview_visible(&text));
                let words = beside_its_files(&message, authored);
                (
                    text,
                    Some((attributed_prompt(Some(&speaker), &words), with_preview)),
                )
            }
            Introduction::Unregistered => {
                let prefix = message.tracking.time_line(String::new());
                let text = slack_history::unregistered(
                    &message,
                    Shown::MAX_BYTES.saturating_sub(prefix.len()),
                );
                let cap = slack_history::capture_cap(&self.route);
                let kept = if text.len() <= cap {
                    text.clone()
                } else {
                    slack_history::unregistered(&message, cap)
                };
                (text, Some((kept, false)))
            }
        };
        let room = kept
            .zip(message.message_id.native_id())
            .map(|((text, with_preview), id)| RoomText {
                id: id.to_owned(),
                text,
                with_preview,
            });
        let missed = message.tracking.missed();
        let text = message.tracking.time_line(text);
        tracking.absorb(message.tracking);
        Some((Heard { text, room, missed }, receipts))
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
