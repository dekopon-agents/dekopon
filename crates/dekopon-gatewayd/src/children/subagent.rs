use std::{sync::Arc, time::Instant};

use dekopon_agent::{
    arrival::{Lands, Shown},
    prompt::{ArrivalSource, CancellationProbe, Handoff, Seal},
};
use dekopon_concurrency::Mutex;
use dekopon_process::{CancelHandle, CancelSignal, SubagentSummary};
use tokio::sync::watch;

use crate::session::{MAILBOX_CAPACITY, MAX_INTERRUPTS};

enum State {
    Open { waiting: Vec<Shown>, interrupts: u8 },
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
    state: Mutex<State>,
    interrupt: watch::Sender<bool>,
    stop: CancelHandle,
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
    pub(super) fn start(model: &str, cutoff: Instant) -> Running {
        let (stop, signal) = CancelSignal::pair();
        Running {
            child: Arc::new(Self {
                model: model.to_owned(),
                cutoff,
                state: Mutex::new(
                    "subagent.state",
                    State::Open {
                        waiting: Vec::new(),
                        interrupts: 0,
                    },
                ),
                interrupt: watch::channel(false).0,
                stop,
            }),
            signal,
        }
    }

    pub(super) fn model_watch(&self) -> watch::Receiver<bool> {
        self.interrupt.subscribe()
    }

    pub(crate) fn summary(&self, now: Instant) -> Option<SubagentSummary> {
        match &*self.state.lock() {
            State::Open { .. } => Some(SubagentSummary {
                model: self.model.clone(),
                remaining: self.cutoff.saturating_duration_since(now),
            }),
            State::Sealed | State::Stopped => None,
        }
    }

    pub(crate) fn arrive(&self, lands: &Lands, text: &Shown) -> Result<(), Refused> {
        let mut state = self.state.lock();
        let (waiting, interrupts) = match &mut *state {
            State::Open {
                waiting,
                interrupts,
            } => (waiting, interrupts),
            State::Sealed | State::Stopped => return Err(Refused::Finished),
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
            State::Open { .. } => {
                *state = State::Stopped;
                self.stop.cancel();
                self.interrupt.send_replace(true);
            }
            State::Stopped | State::Sealed => {}
        }
    }

    fn drain(&self, waiting: &mut Vec<Shown>) -> Vec<Shown> {
        self.interrupt.send_replace(false);
        std::mem::take(waiting)
    }

    fn close(state: &mut State) -> Seal {
        match state {
            State::Open { waiting, .. } => {
                let leftover = waiting.len();
                *state = State::Sealed;
                if leftover > 0 {
                    tracing::info!(
                        subagent.messages.unread = leftover,
                        "gateway.subagent.sealed"
                    );
                }
                Seal::Sealed { leftover }
            }
            State::Sealed => Seal::Sealed { leftover: 0 },
            State::Stopped => Seal::Stopped,
        }
    }
}

impl ArrivalSource for Subagent {
    fn take(&self) -> Vec<Shown> {
        match &mut *self.state.lock() {
            State::Open { waiting, .. } => self.drain(waiting),
            State::Sealed | State::Stopped => Vec::new(),
        }
    }

    fn seal_or_take(&self) -> Handoff {
        let mut state = self.state.lock();
        match &mut *state {
            State::Open { waiting, .. } if !waiting.is_empty() => {
                Handoff::Steers(self.drain(waiting))
            }
            State::Open { .. } | State::Sealed | State::Stopped => {
                Handoff::Sealed(Self::close(&mut state))
            }
        }
    }

    fn hold_interrupts(&self) {
        if let State::Open { interrupts, .. } = &mut *self.state.lock() {
            *interrupts = MAX_INTERRUPTS;
            self.interrupt.send_replace(false);
        }
    }

    fn seal(&self) -> Seal {
        Self::close(&mut self.state.lock())
    }
}

impl CancellationProbe for Subagent {
    fn is_cancelled(&self) -> bool {
        match *self.state.lock() {
            State::Stopped => true,
            State::Open { .. } | State::Sealed => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_agent::arrival::{Cause, RunsAs};

    #[test]
    fn steering_spares_scripts_and_becomes_a_queue_after_eight_interrupts() {
        let running = Subagent::start("reviewer", Instant::now());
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
    fn held_interrupts_queue_a_steer_and_still_allow_a_stop() {
        let running = Subagent::start("reviewer", Instant::now());
        let child = &running.child;
        let model = child.model_watch();
        let steer = Lands::Interrupt(RunsAs {
            person: crate::children::tests::SUBJECT.parse().unwrap(),
            agent: "writer".parse().unwrap(),
            cause: Cause::Asked,
        });
        let note = Shown::new("wrap it up".to_owned());
        assert!(child.arrive(&steer, &note).is_ok());
        child.hold_interrupts();
        assert!(!*model.borrow());
        assert!(child.arrive(&steer, &note).is_ok());
        assert!(!*model.borrow());
        child.stop();
        assert!(child.is_cancelled() && *model.borrow());
        assert!(matches!(child.seal(), Seal::Stopped));
    }

    #[test]
    fn a_step_limit_closes_the_queue_with_the_unread_count() {
        let running = Subagent::start("reviewer", Instant::now());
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
