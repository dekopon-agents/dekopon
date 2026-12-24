use std::{
    collections::VecDeque,
    time::{Duration, SystemTime},
};

use tokio::task::JoinSet;

use super::{Came, Gateway, ServingGeneration};
use crate::{
    asset::MAX_ASSETS_PER_MESSAGE,
    collection, follow,
    session::{self, MAILBOX_CAPACITY, MessageOutcome},
    transport::{InboundMessage, MessageId},
};

// A check that runs outside a chat can hold the last place, and nothing here sees it end.
pub(super) const PLACE_RETRY: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(super) struct Missed {
    waiting: VecDeque<Vec<InboundMessage>>,
}

impl Missed {
    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub(super) fn waits_before(&self, message: &InboundMessage) -> bool {
        self.waiting.iter().any(|lines| together(lines, message))
    }

    fn push(&mut self, message: InboundMessage) {
        match self
            .waiting
            .iter_mut()
            .find(|lines| together(lines, &message))
        {
            Some(lines) => lines.push(message),
            None => self.waiting.push_back(vec![message]),
        }
    }

    fn withdraw(&mut self, stop: &InboundMessage) -> bool {
        let mut withdrawn = false;
        for lines in &mut self.waiting {
            if !together(lines, stop) {
                continue;
            }
            for line in lines.extract_if(.., |line| line.subject == stop.subject) {
                withdrawn = true;
                line.tracking.finished(MessageOutcome::Cancelled);
                collection::disposition(&line.receive_span, "stopped");
            }
        }
        self.waiting.retain(|lines| !lines.is_empty());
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
        collector: &mut collection::Collector,
        follow_pending: &mut follow::Debounce,
        missed: &mut Missed,
        message: InboundMessage,
    ) {
        let generation = self.active.load();
        let withdrawn =
            self.stop_word(&generation, &message).is_some() && missed.withdraw(&message);
        let Some(message) = self.screen(
            sessions,
            collector,
            follow_pending,
            &generation,
            (message, Came::Missed),
        ) else {
            return;
        };
        if withdrawn {
            message.tracking.finished(MessageOutcome::Cancelled);
        } else if message.asset_overflow {
            self.collect(sessions, collector, follow_pending, &generation, message);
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
        while let Some(lines) = missed.waiting.pop_front() {
            let running = lines
                .first()
                .is_some_and(|line| self.runner.gate.has_session(line));
            if !running && !self.runner.gate.has_place() {
                missed.waiting.push_front(lines);
                return;
            }
            let generation = self.active.load();
            let lines = lines
                .into_iter()
                .filter(|line| self.still_followed(&generation, line))
                .collect();
            let turns = if running {
                lines
            } else {
                self.one_turn(&generation, follow_pending, lines)
            };
            for turn in turns {
                self.start_session(sessions, &generation, turn);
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
    ) -> Vec<InboundMessage> {
        let mut turns: Vec<InboundMessage> = Vec::new();
        let mut gathered = 0;
        for mut line in lines {
            let Some(route) = generation.routes.route(&line) else {
                collection::disposition(&line.receive_span, "route-lost");
                continue;
            };
            let older = turns.pop_if(|older| {
                gathered < MAILBOX_CAPACITY
                    && older.assets.len() + line.assets.len() <= MAX_ASSETS_PER_MESSAGE
            });
            if let Some(older) = older {
                gathered += 1;
                let room = session::keeps_room(route, &line);
                follow::gather(older, &mut line, room);
            } else {
                gathered = 1;
                if turns.is_empty()
                    && route.supports_follow(&line.conversation)
                    && !line.is_slack_group_dm()
                    && let Some(table) = self.runner.follow.as_ref()
                {
                    let key = route.follow_key(&line.conversation);
                    let ticket = table.ticket(&key, SystemTime::now());
                    follow_pending.hand_over(&key, ticket, &mut line);
                }
            }
            turns.push(line);
        }
        turns
    }
}
