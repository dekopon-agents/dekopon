use std::{path::PathBuf, time::Duration};

use crate::{BrokerdError, current_uid, provider_manager, self_reload::BrokerStop};

pub(crate) const POLL: Duration = Duration::from_secs(2);
const WINDOW: u8 = 3;

#[derive(Clone, Debug)]
pub struct LoadedLock {
    pub(crate) path: PathBuf,
    pub(crate) digest: String,
}

pub(crate) async fn look(lock: &LoadedLock, observer: &mut Observer<'_>) -> Option<BrokerStop> {
    match observer.observe(provider_manager::lock_digest(&lock.path, current_uid()).await) {
        Verdict::Watching => None,
        Verdict::Changed(current) => {
            dekopon_core::warn_event!(
                event: "broker_provider_lock_changed",
                class: "lock-changed",
                lock.loaded = %lock.digest,
                lock.current = %current
            );
            Some(BrokerStop::LockChanged)
        }
        Verdict::Unsettled(error) => {
            dekopon_core::error_event!(
                event: "broker_provider_lock_unsettled",
                class: if error.is_some() { "unreadable" } else { "unstable" },
                lock.loaded = %lock.digest,
                polls = WINDOW,
                error = error.as_ref().map(|error| dekopon_core::cause_chain(error))
            );
            Some(BrokerStop::Failed(BrokerdError::ProviderLockUnsettled))
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
enum Verdict<E> {
    Watching,
    Changed(String),
    Unsettled(Option<E>),
}

pub(crate) struct Observer<'a> {
    loaded: &'a str,
    candidate: Option<String>,
    unsettled: u8,
}

impl<'a> Observer<'a> {
    pub(crate) const fn new(loaded: &'a str) -> Self {
        Self {
            loaded,
            candidate: None,
            unsettled: 0,
        }
    }

    fn observe<E>(&mut self, read: Result<String, E>) -> Verdict<E> {
        let failure = match read {
            Ok(digest) if digest == self.loaded => {
                self.candidate = None;
                self.unsettled = 0;
                return Verdict::Watching;
            }
            Ok(digest) if self.candidate.as_deref() == Some(digest.as_str()) => {
                return Verdict::Changed(digest);
            }
            Ok(digest) => {
                self.candidate = Some(digest);
                None
            }
            Err(error) => {
                self.candidate = None;
                Some(error)
            }
        };
        self.unsettled = self.unsettled.saturating_add(1);
        if self.unsettled < WINDOW {
            Verdict::Watching
        } else {
            Verdict::Unsettled(failure)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(digest: &str) -> Result<String, &'static str> {
        Ok(digest.to_owned())
    }

    #[test]
    fn identical_bytes_never_signal() {
        let mut observer = Observer::new("a");
        for _ in 0..10 {
            assert_eq!(observer.observe(read("a")), Verdict::Watching);
        }
    }

    #[test]
    fn a_replacement_signals_once_two_consecutive_reads_agree() {
        let mut observer = Observer::new("a");
        assert_eq!(observer.observe(read("b")), Verdict::Watching);
        assert_eq!(
            observer.observe(read("b")),
            Verdict::Changed("b".to_owned())
        );
    }

    #[test]
    fn an_unstable_read_inside_the_window_does_not_signal() {
        let mut observer = Observer::new("a");
        assert_eq!(observer.observe(read("b")), Verdict::Watching);
        assert_eq!(observer.observe(Err("torn")), Verdict::Watching);
        assert_eq!(observer.observe(read("a")), Verdict::Watching);
        assert_eq!(observer.observe(read("c")), Verdict::Watching);
        assert_eq!(observer.observe(read("a")), Verdict::Watching);
        assert_eq!(observer.observe(Err("torn")), Verdict::Watching);
        assert_eq!(observer.observe(read("a")), Verdict::Watching);
    }

    #[test]
    fn instability_past_the_window_fails_closed() {
        let mut observer = Observer::new("a");
        assert_eq!(observer.observe(read("b")), Verdict::Watching);
        assert_eq!(observer.observe(read("c")), Verdict::Watching);
        assert_eq!(observer.observe(read("d")), Verdict::Unsettled(None));

        let mut observer = Observer::new("a");
        assert_eq!(observer.observe(Err("gone")), Verdict::Watching);
        assert_eq!(observer.observe(Err("gone")), Verdict::Watching);
        assert_eq!(
            observer.observe(Err("gone")),
            Verdict::Unsettled(Some("gone"))
        );

        let mut observer = Observer::new("a");
        assert_eq!(observer.observe(read("b")), Verdict::Watching);
        assert_eq!(observer.observe(Err("torn")), Verdict::Watching);
        assert_eq!(observer.observe(read("b")), Verdict::Unsettled(None));
    }

    #[test]
    fn a_read_failure_then_a_stable_replacement_signals_the_replacement() {
        let mut observer = Observer::new("a");
        assert_eq!(observer.observe(Err("torn")), Verdict::Watching);
        assert_eq!(observer.observe(read("b")), Verdict::Watching);
        assert_eq!(
            observer.observe(read("b")),
            Verdict::Changed("b".to_owned())
        );
    }
}
