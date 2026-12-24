use std::{
    collections::VecDeque,
    time::{Duration, SystemTime},
};

use tokio::task::JoinSet;

use super::{Came, Gateway, ServingGeneration};
use crate::{
    asset::MAX_ASSETS_PER_MESSAGE,
    collection, follow,
    session::{MAILBOX_CAPACITY, MessageOutcome},
    transport::{InboundMessage, MessageId},
};

// A check that runs outside a chat can hold the last place, and nothing here sees it end.
pub(super) const PLACE_RETRY: Duration = Duration::from_secs(1);

// Past this a new message gets the ordinary answer of a busy gateway.
const MAX_WAITING: usize = 10 * MAILBOX_CAPACITY;

#[derive(Default)]
pub(super) struct Missed {
    waiting: VecDeque<Group>,
}

struct Group {
    lines: Vec<InboundMessage>,
    begins: Begins,
}

#[derive(Clone, Copy)]
enum Begins {
    // Lines join a turn already running in their own thread, as live ones do.
    InAnyTurn,
    // The rest of a group too large for one turn, which the turn before must not take piece by piece.
    AfterThatTurn,
}

impl Missed {
    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub(super) fn waits_before(&self, message: &InboundMessage) -> bool {
        self.waiting
            .iter()
            .any(|group| group.lines.len() < MAX_WAITING && together(&group.lines, message))
    }

    fn push(&mut self, message: InboundMessage) {
        match self
            .waiting
            .iter_mut()
            .find(|group| together(&group.lines, &message))
        {
            Some(group) => group.lines.push(message),
            None => self.waiting.push_back(Group {
                lines: vec![message],
                begins: Begins::InAnyTurn,
            }),
        }
    }

    fn withdraw(&mut self, stop: &InboundMessage) -> bool {
        let mut withdrawn = false;
        for Group { lines, .. } in &mut self.waiting {
            if !together(lines, stop) {
                continue;
            }
            for line in lines.extract_if(.., |line| line.subject == stop.subject) {
                withdrawn = true;
                line.tracking.finished(MessageOutcome::Cancelled);
                collection::disposition(&line.receive_span, "stopped");
            }
        }
        self.waiting.retain(|group| !group.lines.is_empty());
        withdrawn
    }
}

fn together(lines: &[InboundMessage], message: &InboundMessage) -> bool {
    lines.iter().any(|line| {
        line.transport == message.transport && line.conversation == message.conversation
    })
}

impl Gateway {
    pub(super) fn gather(
        &self,
        sessions: &mut JoinSet<()>,
        follow_pending: &mut follow::Debounce,
        missed: &mut Missed,
        message: InboundMessage,
    ) {
        let generation = self.active.load();
        let withdrawn =
            self.stop_word(&generation, &message).is_some() && missed.withdraw(&message);
        let Some(message) = self.screen(
            sessions,
            follow_pending,
            &generation,
            (message, Came::Missed),
        ) else {
            return;
        };
        if withdrawn {
            message.tracking.finished(MessageOutcome::Cancelled);
        } else if message.refusal().is_some() {
            self.start(sessions, follow_pending, &generation, message);
        } else {
            missed.push(message);
        }
    }

    pub(super) fn start_missed(
        &self,
        sessions: &mut JoinSet<()>,
        follow_pending: &mut follow::Debounce,
        missed: &mut Missed,
    ) {
        let gate = &self.runner.gate;
        for Group { lines, begins } in std::mem::take(&mut missed.waiting) {
            let (busy, answering) = lines.first().map_or((false, false), |line| {
                (gate.has_session(line), gate.is_answering(line))
            });
            let waits = match begins {
                Begins::InAnyTurn => false,
                Begins::AfterThatTurn => answering,
            };
            if waits || (!busy && !gate.has_place()) {
                missed.waiting.push_back(Group { lines, begins });
                continue;
            }
            let generation = self.active.load();
            let lines = lines
                .into_iter()
                .filter(|line| self.still_followed(&generation, line))
                .collect();
            if answering {
                for line in lines {
                    self.start_session(sessions, &generation, line);
                }
                continue;
            }
            let (turn, rest) = self.one_turn(&generation, follow_pending, lines);
            if let Some(turn) = turn {
                self.start_session(sessions, &generation, turn);
            }
            if !rest.is_empty() {
                missed.waiting.push_back(Group {
                    lines: rest,
                    begins: Begins::AfterThatTurn,
                });
            }
        }
    }

    fn still_followed(&self, generation: &ServingGeneration, line: &InboundMessage) -> bool {
        if !matches!(line.message_id, MessageId::Follow(..)) {
            return true;
        }
        let followed = generation
            .routes
            .route(line)
            .zip(self.runner.follow.as_ref())
            .is_some_and(|(route, table)| {
                table
                    .ticket(&route.follow_key(&line.conversation), SystemTime::now())
                    .admits(&line.message_id)
            });
        if !followed {
            collection::disposition(&line.receive_span, "follow-inactive");
        }
        followed
    }

    fn one_turn(
        &self,
        generation: &ServingGeneration,
        follow_pending: &mut follow::Debounce,
        lines: Vec<InboundMessage>,
    ) -> (Option<InboundMessage>, Vec<InboundMessage>) {
        let (mut lines, lost): (Vec<_>, Vec<_>) = lines
            .into_iter()
            .partition(|line| generation.routes.route(line).is_some());
        for line in lost {
            collection::disposition(&line.receive_span, "route-lost");
        }
        if let Some(line) = lines.first_mut()
            && let Some(route) = generation.routes.route(line)
            && route.supports_follow(&line.conversation)
            && !line.is_slack_group_dm()
            && let Some(table) = self.runner.follow.as_ref()
        {
            let key = route.follow_key(&line.conversation);
            let ticket = table.ticket(&key, SystemTime::now());
            follow_pending.hand_over(&key, ticket, line);
        }
        let mut files = 0;
        let fits = lines
            .iter()
            .take(MAILBOX_CAPACITY)
            .take_while(|line| {
                files += line.assets.len();
                files <= MAX_ASSETS_PER_MESSAGE
            })
            .count();
        let rest = lines.split_off(fits);
        (InboundMessage::newest_of(lines), rest)
    }
}
