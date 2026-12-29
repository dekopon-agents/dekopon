use std::{num::NonZeroUsize, time::Duration};

use tokio::{
    sync::{oneshot, watch},
    time::Instant,
};

use super::policy::Finalizing;
use crate::session::SessionCancellation;
use crate::transport::{
    LivenessTarget, MessageRef, OutboundReply, StreamedText, TransportError,
    limits::slack::STREAM_MAX_CHARS,
    slack::{Removal, SlackReplier, StreamFailure},
};

pub(super) const OPENS_AT_CHARS: NonZeroUsize =
    NonZeroUsize::new(200).expect("an answer opens at a positive length");
// Slack allows one app about 100 appends a minute, shared by every chat it is writing in.
const APPEND_EVERY: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Writing {
    Appending,
    // An append Slack refused, or may have taken, leaves what the message holds unknown.
    Frozen,
    StoppedByReader,
}

struct Open {
    message: MessageRef,
    generation: u64,
    sent: usize,
    chars: usize,
    writing: Writing,
}

#[derive(Clone, Copy)]
enum Starting {
    Allowed,
    // A start that may have landed is never sent again, so an answer cannot show twice.
    Over,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Drawn {
    Shown,
    StoppedByReader(Instant),
}

pub(super) struct StoppedStream {
    pub message: MessageRef,
    pub through: Instant,
}

pub(super) enum Finished {
    InPlace(MessageRef),
    RestartShown(MessageRef),
    MayHaveLanded(TransportError),
    StoppedByReader(StoppedStream),
    Whole { showed: Option<String> },
}

pub(super) enum Replacement {
    Post,
    Edit(MessageRef),
    StoppedByReader(StoppedStream),
}

enum Withdrawn {
    Leaving {
        through: Instant,
        message: MessageRef,
        removed: oneshot::Receiver<Result<Removal, TransportError>>,
    },
    Kept(MessageRef),
    StoppedByReader(StoppedStream),
}

pub(super) struct LiveAnswer {
    cancellation: SessionCancellation,
    stop_through: Option<Instant>,
    text: watch::Receiver<StreamedText>,
    open: Option<Open>,
    withdrawn: Option<Withdrawn>,
    starting: Starting,
    not_before: Instant,
    next: Option<Instant>,
}

impl LiveAnswer {
    pub(super) fn new(
        text: watch::Receiver<StreamedText>,
        cancellation: SessionCancellation,
    ) -> Self {
        Self {
            cancellation,
            stop_through: None,
            text,
            open: None,
            withdrawn: None,
            starting: Starting::Allowed,
            not_before: Instant::now(),
            next: None,
        }
    }

    pub(super) fn is_open(&self) -> bool {
        self.open.is_some()
    }

    pub(super) fn holds_current_text(&self) -> bool {
        self.open
            .as_ref()
            .is_some_and(|open| open.generation == self.text.borrow().generation)
    }

    pub(super) fn showing(&self) -> Option<String> {
        let open = self.open.as_ref().filter(|_| self.holds_current_text())?;
        let text = self.text.borrow();
        Some(text.text.as_str().get(..open.sent)?.trim_end().to_owned())
    }

    // Short text may only lead up to a command, so it never shows, not even when the turn ends on it.
    pub(super) fn is_worth_showing(&self) -> bool {
        opens(self.text.borrow().text.as_str())
    }

    pub(super) async fn due(&mut self) {
        loop {
            let next = self.next;
            tokio::select! {
                biased;
                () = settled(&mut self.withdrawn), if self.is_leaving() => {
                    if self.withdrawal_stop().is_some() {
                        return;
                    }
                    self.cancellation.stream_closed();
                    self.schedule();
                }
                changed = self.text.changed() => match changed {
                    Ok(()) => self.schedule(),
                    Err(_closed) => return std::future::pending().await,
                },
                () = async {
                    match next {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => return,
            }
        }
    }

    fn is_leaving(&self) -> bool {
        match self.withdrawn {
            Some(Withdrawn::Leaving { .. }) => true,
            Some(Withdrawn::Kept(_) | Withdrawn::StoppedByReader(_)) | None => false,
        }
    }

    fn withdrawal_stop(&self) -> Option<Instant> {
        match &self.withdrawn {
            Some(Withdrawn::StoppedByReader(stop)) => Some(stop.through),
            Some(Withdrawn::Leaving { .. } | Withdrawn::Kept(_)) | None => None,
        }
    }

    fn schedule(&mut self) {
        let text = self.text.borrow();
        let whole = text.text.as_str();
        self.next = match (&self.open, self.starting) {
            (Some(open), _) if open.generation != text.generation => Some(Instant::now()),
            (Some(open), _) => match open.writing {
                Writing::Appending => (whole.len() > open.sent).then_some(self.not_before),
                Writing::Frozen | Writing::StoppedByReader => None,
            },
            // A withdrawn message still in the chat would show beside the new one.
            (None, Starting::Allowed) if self.withdrawn.is_none() => {
                opens(whole).then_some(self.not_before)
            }
            (None, Starting::Allowed | Starting::Over) => None,
        };
    }

    pub(super) async fn draw(&mut self, slack: &SlackReplier, target: &LivenessTarget) -> Drawn {
        self.next = None;
        if let Some(through) = self.withdrawal_stop() {
            return Drawn::StoppedByReader(through);
        }
        if self.is_open() && !self.holds_current_text() {
            self.withdraw(slack);
            self.schedule();
            return Drawn::Shown;
        }
        let (sent, chars) = self
            .open
            .as_ref()
            .map_or((0, 0), |open| (open.sent, open.chars));
        let (generation, piece) = {
            let text = self.text.borrow();
            let piece = text
                .text
                .as_str()
                .get(sent..)
                .and_then(|rest| next_piece(rest, STREAM_MAX_CHARS - chars))
                .map(str::to_owned);
            (text.generation, piece)
        };
        let through = Instant::now();
        self.not_before = through + APPEND_EVERY;
        // The next words that arrive ask again.
        let Some(piece) = piece else {
            return Drawn::Shown;
        };
        let drawn = match &mut self.open {
            Some(open) => {
                let result = traced(slack.append_stream(&open.message, &piece)).await;
                if !self.cancellation.running() {
                    self.stop_through.get_or_insert(through);
                }
                match result {
                    Ok(()) => {
                        open.sent += piece.len();
                        open.chars += piece.chars().count();
                    }
                    Err(StreamFailure::Held(until)) => self.not_before = until,
                    Err(StreamFailure::StoppedByReader) => open.writing = Writing::StoppedByReader,
                    Err(
                        StreamFailure::Closed
                        | StreamFailure::MayHaveLanded(_)
                        | StreamFailure::Refused(_),
                    ) => open.writing = Writing::Frozen,
                }
                match open.writing {
                    Writing::StoppedByReader => Drawn::StoppedByReader(through),
                    Writing::Appending | Writing::Frozen => Drawn::Shown,
                }
            }
            None => {
                match traced(slack.start_stream(target, &piece)).await {
                    Ok(message) => {
                        self.cancellation.stream_opened();
                        self.open = Some(Open {
                            message,
                            generation,
                            sent: piece.len(),
                            chars: piece.chars().count(),
                            writing: Writing::Appending,
                        });
                    }
                    Err(StreamFailure::Held(until)) => self.not_before = until,
                    Err(
                        StreamFailure::StoppedByReader
                        | StreamFailure::Closed
                        | StreamFailure::MayHaveLanded(_)
                        | StreamFailure::Refused(_),
                    ) => self.starting = Starting::Over,
                }
                Drawn::Shown
            }
        };
        self.schedule();
        drawn
    }

    fn withdraw(&mut self, slack: &SlackReplier) {
        if let Some(open) = self.open.take() {
            let through = self.stop_through.take().unwrap_or_else(Instant::now);
            self.withdrawn = Some(match slack.withdraw_stream(&open.message) {
                Ok(removed) => Withdrawn::Leaving {
                    through,
                    message: open.message,
                    removed,
                },
                Err(error) => {
                    self.cancellation.stream_closed();
                    rendered("error", Some(error.category()));
                    Withdrawn::Kept(open.message)
                }
            });
        }
    }

    pub(super) async fn remove(mut self, slack: &SlackReplier) -> Replacement {
        self.withdraw(slack);
        settled(&mut self.withdrawn).await;
        match self.withdrawn {
            None => Replacement::Post,
            Some(Withdrawn::Leaving { message, .. } | Withdrawn::Kept(message)) => {
                Replacement::Edit(message)
            }
            Some(Withdrawn::StoppedByReader(message)) => Replacement::StoppedByReader(message),
        }
    }

    // The text of a turn that broke off stays above the reason, even in a message Slack closed.
    pub(super) async fn finish_in_place(
        &mut self,
        slack: &SlackReplier,
        reply: &OutboundReply,
        finalizing: Finalizing,
    ) -> Finished {
        let through = *self.stop_through.get_or_insert_with(Instant::now);
        let Some(open) = &self.open else {
            return Finished::Whole { showed: None };
        };
        let unfinished = || Finished::Whole {
            showed: self.showing(),
        };
        if !self.holds_current_text() || !slack.fits_one_message(reply) {
            return unfinished();
        }
        let rest = match open.writing {
            Writing::Appending => self.unsent(open, &reply.text),
            Writing::Frozen | Writing::StoppedByReader => None,
        };
        let stopped = || {
            Finished::StoppedByReader(StoppedStream {
                message: open.message.clone(),
                through,
            })
        };
        let shows_all = match open.writing {
            Writing::StoppedByReader => return stopped(),
            Writing::Appending | Writing::Frozen => {
                let rest_text = rest.unwrap_or_default();
                match traced(slack.stop_stream(&open.message, rest_text)).await {
                    Ok(()) => rest.is_some(),
                    Err(StreamFailure::StoppedByReader) => return stopped(),
                    Err(StreamFailure::Closed) if finalizing != Finalizing::Answer => false,
                    Err(
                        StreamFailure::Closed
                        | StreamFailure::Held(_)
                        | StreamFailure::MayHaveLanded(_)
                        | StreamFailure::Refused(_),
                    ) => return unfinished(),
                }
            }
        };
        if shows_all && let Finalizing::Restart(_) = finalizing {
            slack.remember_streamed(&open.message, reply);
            return Finished::RestartShown(open.message.clone());
        }
        match traced(slack.finish_stream(&open.message, reply)).await {
            Ok(()) => {}
            Err(StreamFailure::MayHaveLanded(_)) if shows_all => {}
            Err(StreamFailure::MayHaveLanded(source)) if finalizing == Finalizing::Answer => {
                return Finished::MayHaveLanded(source);
            }
            Err(
                StreamFailure::StoppedByReader
                | StreamFailure::Closed
                | StreamFailure::Held(_)
                | StreamFailure::MayHaveLanded(_)
                | StreamFailure::Refused(_),
            ) => {
                let showed = if shows_all {
                    Some(reply.text.clone())
                } else {
                    self.showing()
                };
                return Finished::Whole { showed };
            }
        }
        slack.remember_streamed(&open.message, reply);
        Finished::InPlace(open.message.clone())
    }

    fn unsent<'a>(&self, open: &Open, whole: &'a str) -> Option<&'a str> {
        let text = self.text.borrow();
        let rest = whole.strip_prefix(text.text.as_str().get(..open.sent)?)?;
        rest.chars()
            .nth(STREAM_MAX_CHARS - open.chars)
            .is_none()
            .then_some(rest)
    }
}

// Slack drops spaces at the edges of a piece, so each one ends where a word starts.
fn next_piece(rest: &str, room: usize) -> Option<&str> {
    let words = rest.trim_end();
    let end = match words
        .char_indices()
        .rfind(|(_, character)| character.is_whitespace())
    {
        Some((at, space)) => at + space.len_utf8(),
        // Some languages write no spaces.
        None => words
            .chars()
            .nth(OPENS_AT_CHARS.get() - 1)
            .map(|_| words.len())?,
    };
    let piece = &words[..end];
    (!piece.trim().is_empty() && piece.chars().nth(room).is_none()).then_some(piece)
}

pub(super) async fn traced<T>(
    call: impl Future<Output = Result<T, StreamFailure>>,
) -> Result<T, StreamFailure> {
    let result = call.await;
    match &result {
        Ok(_) => rendered("ok", None),
        Err(failure) => rendered("error", Some(failure.category())),
    }
    result
}

async fn settled(withdrawn: &mut Option<Withdrawn>) {
    let Some(Withdrawn::Leaving {
        message,
        removed,
        through,
    }) = withdrawn
    else {
        return;
    };
    let category = match removed.await {
        Ok(Ok(Removal::StoppedByReader)) => {
            rendered("error", Some(StreamFailure::StoppedByReader.category()));
            *withdrawn = Some(Withdrawn::StoppedByReader(StoppedStream {
                message: message.clone(),
                through: *through,
            }));
            return;
        }
        Ok(Ok(Removal::Deleted)) => {
            rendered("withdrawn", None);
            *withdrawn = None;
            return;
        }
        Ok(Err(error)) => error.category(),
        Err(_dropped) => "removal-dropped",
    };
    rendered("error", Some(category));
    *withdrawn = Some(Withdrawn::Kept(message.clone()));
}

fn opens(text: &str) -> bool {
    text.chars().nth(OPENS_AT_CHARS.get() - 1).is_some()
}

fn rendered(outcome: &'static str, category: Option<&'static str>) {
    tracing::debug!(
        event = "gateway_progress_rendered",
        primitive = "live-answer",
        outcome,
        category,
        "gateway.progress.rendered"
    );
}

#[cfg(test)]
mod tests {
    use super::next_piece;

    #[test]
    fn a_piece_ends_where_a_word_starts_and_never_passes_the_room_left() {
        for (rest, room, piece) in [
            ("one two thr", 100, Some("one two ")),
            ("one two\n\n", 100, Some("one ")),
            ("one\n\ntwo", 100, Some("one\n\n")),
            ("one", 100, None),
            (" one", 100, None),
            ("one two thr", 8, Some("one two ")),
            ("one two thr", 7, None),
        ] {
            assert_eq!(next_piece(rest, room), piece, "{rest:?} in {room}");
        }
        let unspaced = "\u{5b57}".repeat(200);
        assert_eq!(next_piece(&unspaced, 12_000), Some(unspaced.as_str()));
    }
}
