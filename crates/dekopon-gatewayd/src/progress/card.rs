use std::time::Duration;

use tokio::{sync::watch, time::Instant};

use super::{policy::CALL_DEADLINE, text::ProgressText};
use crate::transport::{
    LivenessTarget, MessageRef, ProgressMessage, ReplyTarget, TransportError,
    deadline::within,
    slack::{
        SlackReplier, WorkingCard,
        card::{Card, Phase, Steps},
    },
};

const CLOCK_EVERY: Duration = Duration::from_secs(15);
const MAX_REFUSED_POSTS: u8 = 2;
// Slack's own waits are honored up to 60 seconds, so one that begins at the end still fits.
const LONGEST_HOLD: Duration = Duration::from_secs(90);

struct Posted {
    message: MessageRef,
    shown: Card,
    not_before: Instant,
}

#[derive(Clone, Copy)]
enum Posting {
    Open { refused: u8, not_before: Instant },
    // A post that may have landed is never sent again, so a job cannot show the same card twice.
    Over,
}

#[derive(Clone, Copy)]
pub(super) struct Surface<'a> {
    pub slack: &'a SlackReplier,
    pub target: &'a LivenessTarget,
    pub reply: &'a ReplyTarget,
    pub stop_button: bool,
}

pub(super) struct Cards {
    steps: watch::Receiver<Steps>,
    started: Instant,
    ended: Option<Instant>,
    retrying: Option<Instant>,
    working: Option<WorkingCard>,
    posted: Vec<Posted>,
    last: Instant,
    posting: Posting,
    next: Option<(usize, Instant)>,
    draws: u32,
}

impl Cards {
    pub(super) fn new(steps: watch::Receiver<Steps>) -> Self {
        let now = Instant::now();
        Self {
            steps,
            started: now,
            ended: None,
            retrying: None,
            working: None,
            posted: Vec::new(),
            last: now,
            posting: Posting::Open {
                refused: 0,
                not_before: now,
            },
            next: None,
            draws: 0,
        }
    }

    pub(super) fn retrying(&mut self, until: Option<Instant>) {
        self.retrying = until;
        self.schedule();
    }

    pub(super) fn owes_a_post(&self) -> bool {
        match self.posting {
            Posting::Open { .. } => self.posted.len() < self.steps.borrow().cards(),
            Posting::Over => false,
        }
    }

    pub(super) fn hold(&mut self) {
        self.next = None;
    }

    pub(super) async fn due(&mut self) {
        loop {
            let next = self.next;
            tokio::select! {
                biased;
                changed = self.steps.changed() => match changed {
                    Ok(()) => self.schedule(),
                    Err(_closed) => return std::future::pending().await,
                },
                () = async {
                    match next {
                        Some((_, at)) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => return,
            }
        }
    }

    fn phase(&self) -> Phase {
        self.retrying.map_or(Phase::Working, Phase::Retrying)
    }

    fn schedule(&mut self) {
        let pace = self
            .working
            .as_ref()
            .map_or(Duration::ZERO, WorkingCard::pace);
        let steps = self.steps.borrow();
        let cards = steps.cards();
        let edits = self
            .posted
            .iter()
            .enumerate()
            .filter_map(|(index, posted)| {
                let changed = steps.card(index, self.phase()) != posted.shown;
                let wait = if changed {
                    pace
                } else if index + 1 == cards {
                    pace.max(CLOCK_EVERY)
                } else {
                    return None;
                };
                Some((index, (self.last + wait).max(posted.not_before)))
            });
        // A full card closes before the next opens, so a job never ends owing edits to two of them.
        let closing = self.posted.last().is_some_and(|posted| {
            posted.not_before <= self.last
                && steps.card(self.posted.len() - 1, self.phase()) != posted.shown
        });
        let post = match self.posting {
            Posting::Open { not_before, .. } if self.posted.len() < cards && !closing => {
                Some((self.posted.len(), not_before))
            }
            Posting::Open { .. } | Posting::Over => None,
        };
        self.next = edits.chain(post).min_by_key(|(_, at)| *at);
    }

    pub(super) async fn draw(&mut self, surface: Surface<'_>) {
        // Another chat's card may have slowed this one since the timer was set.
        self.schedule();
        let Some((index, _)) = self.next.filter(|(_, at)| *at <= Instant::now()) else {
            return;
        };
        let card = self.steps.borrow().card(index, self.phase());
        let stop_button = surface.stop_button && index + 1 == self.steps.borrow().cards();
        if index == self.posted.len() {
            self.post(surface, card, stop_button).await;
        } else {
            self.edit(surface, index, card, stop_button).await;
        }
        self.schedule();
    }

    fn drawn(&mut self, card: &Card) -> ProgressText {
        self.draws += 1;
        let until = self.ended.unwrap_or_else(Instant::now);
        ProgressText::Card {
            title: card.title(until.duration_since(self.started)),
            card: card.clone(),
        }
    }

    async fn post(&mut self, surface: Surface<'_>, card: Card, stop_button: bool) {
        let text = self.drawn(&card);
        self.working
            .get_or_insert_with(|| surface.slack.working_card());
        let result = within(
            CALL_DEADLINE,
            surface
                .slack
                .post_card(surface.target, surface.reply, &text, stop_button),
        )
        .await;
        let now = Instant::now();
        self.last = now;
        let failure = match result {
            Ok(Ok(message)) => {
                rendered("ok", None);
                self.posted.push(Posted {
                    message,
                    shown: card,
                    not_before: now,
                });
                return;
            }
            Ok(Err(error)) => Some(error),
            Err(_elapsed) => None,
        };
        rendered(
            "error",
            Some(
                failure
                    .as_ref()
                    .map_or("deadline", TransportError::category),
            ),
        );
        let may_have_landed = failure.as_ref().is_none_or(|error| {
            matches!(
                error,
                TransportError::Undelivered { .. } | TransportError::Response
            )
        });
        self.posting = match self.posting {
            _ if may_have_landed => Posting::Over,
            Posting::Over => Posting::Over,
            Posting::Open { refused, .. } => match surface.slack.paused_until("chat.postMessage") {
                Some(not_before) => Posting::Open {
                    refused,
                    not_before,
                },
                None if refused + 1 >= MAX_REFUSED_POSTS => Posting::Over,
                None => Posting::Open {
                    refused: refused + 1,
                    not_before: now + CLOCK_EVERY,
                },
            },
        };
    }

    async fn edit(&mut self, surface: Surface<'_>, index: usize, card: Card, stop_button: bool) {
        let text = self.drawn(&card);
        let Some(posted) = self.posted.get_mut(index) else {
            return;
        };
        let result = within(
            CALL_DEADLINE,
            surface.slack.edit(&posted.message, &text, stop_button),
        )
        .await;
        self.last = Instant::now();
        let category = match result {
            Ok(Ok(())) => {
                posted.shown = card;
                rendered("ok", None);
                return;
            }
            Ok(Err(error)) => error.category(),
            Err(_elapsed) => "deadline",
        };
        rendered("error", Some(category));
        posted.not_before = surface
            .slack
            .paused_until("chat.update")
            .unwrap_or(self.last + CLOCK_EVERY);
    }

    pub(super) async fn remove(self, slack: &SlackReplier) {
        for posted in &self.posted {
            match within(CALL_DEADLINE, slack.delete(&posted.message)).await {
                Ok(Ok(())) => rendered("removed", None),
                Ok(Err(error)) => rendered("error", Some(error.category())),
                Err(_elapsed) => rendered("error", Some("deadline")),
            }
        }
    }

    pub(super) async fn finish(mut self, surface: Surface<'_>, ending: Phase) -> u32 {
        let surface = Surface {
            stop_button: false,
            ..surface
        };
        let cards = self.steps.borrow_and_update().cards();
        let now = Instant::now();
        self.ended = Some(now);
        let give_up = now + LONGEST_HOLD;
        for index in 0..cards {
            let card = self.steps.borrow().card(index, ending);
            let Some(posted) = self.posted.get(index) else {
                self.post_last(surface, index, &card, give_up).await;
                continue;
            };
            if index + 1 < cards && posted.shown == card {
                continue;
            }
            let message = posted.message.clone();
            let text = self.drawn(&card);
            match within(CALL_DEADLINE, surface.slack.settle(&message, &text)).await {
                Ok(Ok(())) => rendered("ok", None),
                Ok(Err(error)) => rendered("error", Some(error.category())),
                Err(_elapsed) => rendered("error", Some("deadline")),
            }
        }
        self.draws
    }

    // The answer goes out after this returns, so a card Slack is still refusing lands above it.
    async fn post_last(
        &mut self,
        surface: Surface<'_>,
        index: usize,
        card: &Card,
        give_up: Instant,
    ) {
        while self.posted.len() == index {
            match self.posting {
                Posting::Open { .. } => {}
                Posting::Over => return,
            }
            if let Some(until) = surface.slack.paused_until("chat.postMessage") {
                if until > give_up {
                    self.posting = Posting::Over;
                    rendered("error", Some("held-too-long"));
                    return;
                }
                tokio::time::sleep_until(until).await;
            }
            self.post(surface, card.clone(), false).await;
        }
    }
}

fn rendered(outcome: &'static str, category: Option<&'static str>) {
    tracing::debug!(
        event = "gateway_progress_rendered",
        primitive = "card",
        outcome,
        category,
        "gateway.progress.rendered"
    );
}
