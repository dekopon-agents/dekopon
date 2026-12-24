use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use dekopon_agent::{
    arrival::{Lands, Shown},
    prompt::{ArrivalSource, CancellationProbe, Handoff, Seal},
};
use dekopon_concurrency::Mutex;
use dekopon_process::{CancelHandle, CancelSignal, SubagentSummary};
use tokio::sync::watch;

use super::LAST_CALL;
use crate::session::{MAILBOX_CAPACITY, MAX_INTERRUPTS};

enum State {
    Open { waiting: Vec<Shown>, interrupts: u8 },
    LastCall { unread: usize },
    Sealed,
    Stopped,
}

pub(crate) enum Refused {
    Full,
    Finished,
}

pub(crate) struct Subagent {
    model: String,
    cutoff: Instant,
    budget: Duration,
    state: Mutex<State>,
    interrupt: watch::Sender<bool>,
    stop: CancelHandle,
    end: CancelHandle,
    ended: CancelSignal,
}

pub(super) struct Running {
    pub(super) child: Arc<Subagent>,
    pub(super) signal: CancelSignal,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.child.stop();
    }
}

impl Subagent {
    pub(super) fn start(model: &str, cutoff: Instant, budget: Duration) -> Running {
        let (stop, signal) = CancelSignal::pair();
        let (end, ended) = CancelSignal::pair();
        Running {
            child: Arc::new(Self {
                model: model.to_owned(),
                cutoff,
                budget,
                state: Mutex::new(
                    "subagent.state",
                    State::Open {
                        waiting: Vec::new(),
                        interrupts: 0,
                    },
                ),
                interrupt: watch::channel(false).0,
                stop,
                end,
                ended,
            }),
            signal,
        }
    }

    pub(crate) fn ended(&self) -> CancelSignal {
        self.ended.clone()
    }

    pub(super) fn model_watch(&self) -> watch::Receiver<bool> {
        self.interrupt.subscribe()
    }

    pub(crate) fn summary(&self, now: Instant) -> Option<SubagentSummary> {
        match &*self.state.lock() {
            State::Open { .. } | State::LastCall { .. } => Some(SubagentSummary {
                model: self.model.clone(),
                remaining: self.cutoff.saturating_duration_since(now),
            }),
            State::Sealed | State::Stopped => None,
        }
    }

    fn past_limit(&self, now: Instant) -> Option<Duration> {
        let last_call = LAST_CALL.min(self.budget / 4);
        (self.cutoff.saturating_duration_since(now) < last_call).then_some(self.budget)
    }

    pub(crate) fn arrive(&self, lands: &Lands, text: &Shown) -> Result<(), Refused> {
        let mut state = self.state.lock();
        let (waiting, interrupts) = match &mut *state {
            State::Open {
                waiting,
                interrupts,
            } => (waiting, interrupts),
            State::LastCall { .. } | State::Sealed | State::Stopped => {
                return Err(Refused::Finished);
            }
        };
        if waiting.len() >= MAILBOX_CAPACITY {
            return Err(Refused::Full);
        }
        waiting.push(text.clone());
        if matches!(lands, Lands::Interrupt(_)) && *interrupts < MAX_INTERRUPTS {
            *interrupts += 1;
            self.interrupt.send_replace(true);
        }
        Ok(())
    }

    pub(crate) fn stop(&self) {
        let mut state = self.state.lock();
        match *state {
            State::Open { .. } | State::LastCall { .. } => {
                *state = State::Stopped;
                self.stop.cancel();
                self.end.cancel();
                self.interrupt.send_replace(true);
            }
            State::Stopped | State::Sealed => {}
        }
    }

    fn drain(&self, waiting: &mut Vec<Shown>) -> Vec<Shown> {
        self.interrupt.send_replace(false);
        std::mem::take(waiting)
    }

    fn close(&self, state: &mut State) -> Seal {
        let leftover = match state {
            State::Open { waiting, .. } => waiting.len(),
            State::LastCall { unread } => *unread,
            State::Sealed => return Seal::Sealed { leftover: 0 },
            State::Stopped => return Seal::Stopped,
        };
        *state = State::Sealed;
        self.end.cancel();
        if leftover > 0 {
            tracing::info!(
                subagent.messages.unread = leftover,
                "gateway.subagent.sealed"
            );
        }
        Seal::Sealed { leftover }
    }
}

impl ArrivalSource for Subagent {
    fn take(&self) -> Vec<Shown> {
        match &mut *self.state.lock() {
            State::Open { waiting, .. } => self.drain(waiting),
            State::LastCall { .. } | State::Sealed | State::Stopped => Vec::new(),
        }
    }

    fn seal_or_take(&self) -> Handoff {
        let mut state = self.state.lock();
        match &mut *state {
            State::Open { waiting, .. } if !waiting.is_empty() => {
                Handoff::Steers(self.drain(waiting))
            }
            State::Open { .. } | State::LastCall { .. } | State::Sealed | State::Stopped => {
                Handoff::Sealed(self.close(&mut state))
            }
        }
    }

    fn begin_last_call(&self) {
        let mut state = self.state.lock();
        match &*state {
            State::Open { waiting, .. } => {
                let unread = waiting.len();
                *state = State::LastCall { unread };
                self.end.cancel();
                self.interrupt.send_replace(false);
            }
            State::LastCall { .. } | State::Sealed | State::Stopped => {}
        }
    }

    fn seal(&self) -> Seal {
        self.close(&mut self.state.lock())
    }
}

impl CancellationProbe for Subagent {
    fn is_cancelled(&self) -> bool {
        match *self.state.lock() {
            State::Stopped => true,
            State::Open { .. } | State::LastCall { .. } | State::Sealed => false,
        }
    }

    fn out_of_time(&self) -> Option<Duration> {
        self.past_limit(Instant::now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_agent::arrival::{Cause, RunsAs};

    #[test]
    fn steering_spares_scripts_and_becomes_a_queue_after_eight_interrupts() {
        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        let child = &running.child;
        let model = child.model_watch();
        let steer = Lands::Interrupt(RunsAs {
            person: crate::children::tests::SUBJECT.parse().unwrap(),
            agent: "writer".parse().unwrap(),
            cause: Cause::Asked,
        });
        let note = Shown::new("wrap it up".to_owned());
        for index in 0..=8 {
            assert!(child.arrive(&steer, &note).is_ok());
            assert_eq!(*model.borrow(), index < 8);
            assert!(!running.signal.is_cancelled());
            assert_eq!(child.take(), std::slice::from_ref(&note));
            assert!(!*model.borrow());
        }
        child.stop();
        assert!(child.take().is_empty());
        assert!(child.is_cancelled() && running.signal.is_cancelled() && *model.borrow());
        assert!(matches!(
            child.seal_or_take(),
            Handoff::Sealed(Seal::Stopped)
        ));
    }

    #[test]
    fn a_subagent_on_its_last_call_refuses_messages_and_still_allows_a_stop() {
        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        let child = &running.child;
        let model = child.model_watch();
        let steer = Lands::Interrupt(RunsAs {
            person: crate::children::tests::SUBJECT.parse().unwrap(),
            agent: "writer".parse().unwrap(),
            cause: Cause::Asked,
        });
        let note = Shown::new("wrap it up".to_owned());
        assert!(child.arrive(&steer, &note).is_ok());
        assert!(!child.ended().is_cancelled());
        child.begin_last_call();
        assert!(child.ended().is_cancelled() && !running.signal.is_cancelled());
        assert!(!*model.borrow());
        assert!(matches!(
            child.arrive(&steer, &note),
            Err(Refused::Finished)
        ));
        assert!(!*model.borrow());
        assert!(child.summary(Instant::now()).is_some());
        child.stop();
        assert!(child.is_cancelled() && *model.borrow());
        assert!(matches!(child.seal(), Seal::Stopped));

        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        assert!(running.child.arrive(&steer, &note).is_ok());
        running.child.begin_last_call();
        assert_eq!(running.child.seal(), Seal::Sealed { leftover: 1 });
    }

    #[test]
    fn the_last_call_is_due_with_45_seconds_or_a_quarter_of_a_shorter_budget_left() {
        for (budget, last_call) in [
            (Duration::from_secs(265), Duration::from_secs(45)),
            (Duration::from_secs(15), Duration::from_millis(3_750)),
        ] {
            let cutoff = Instant::now() + budget;
            let running = Subagent::start("reviewer", cutoff, budget);
            let due = cutoff.checked_sub(last_call).unwrap();
            assert_eq!(running.child.past_limit(due), None);
            let late = due + Duration::from_millis(1);
            assert_eq!(running.child.past_limit(late), Some(budget));
        }
    }

    #[test]
    fn a_step_limit_closes_the_queue_with_the_unread_count() {
        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        let child = &running.child;
        let next = Lands::NextStep(RunsAs {
            person: crate::children::tests::SUBJECT.parse().unwrap(),
            agent: "writer".parse().unwrap(),
            cause: Cause::Asked,
        });
        let note = Shown::new("wrap it up".to_owned());
        for _ in 0..MAILBOX_CAPACITY {
            assert!(child.arrive(&next, &note).is_ok());
        }
        assert!(matches!(child.arrive(&next, &note), Err(Refused::Full)));
        assert!(!*child.model_watch().borrow());
        assert_eq!(
            child.seal(),
            Seal::Sealed {
                leftover: MAILBOX_CAPACITY
            }
        );
        assert!(matches!(child.arrive(&next, &note), Err(Refused::Finished)));
    }
}
