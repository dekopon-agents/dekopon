use std::{
    collections::VecDeque,
    sync::{Arc, Weak},
};

use dekopon_broker_protocol::Conversation;
use dekopon_core::Subject;
use tokio::sync::watch;

pub(super) const KEPT_RESULTS: usize = 64;
pub(super) const KEPT_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug, Default)]
pub(crate) struct Place(Arc<Home>);

#[derive(Debug, Default)]
struct Home {
    person: String,
    conversation: String,
    owed: watch::Sender<u32>,
}

impl PartialEq for Place {
    fn eq(&self, other: &Self) -> bool {
        self.0.person == other.0.person && self.0.conversation == other.0.conversation
    }
}

impl Eq for Place {}

impl Place {
    #[cfg(test)]
    pub(crate) fn owed(&self) -> u32 {
        *self.0.owed.borrow()
    }

    pub(crate) fn owe(&self) -> Owed {
        self.0.owed.send_modify(|count| *count += 1);
        Owed(self.clone())
    }

    #[expect(
        clippy::let_underscore_must_use,
        reason = "the wait fails only when the sender is gone, and self holds it"
    )]
    pub(super) async fn settled(&self) {
        let _ = self.0.owed.subscribe().wait_for(|count| *count == 0).await;
    }
}

#[derive(Debug)]
#[must_use = "a conversation owes an answer for as long as this is held"]
pub(crate) struct Owed(Place);

impl Drop for Owed {
    fn drop(&mut self) {
        self.0.0.owed.send_modify(|count| *count -= 1);
    }
}

#[derive(Debug, Default)]
pub(super) struct Places(Vec<Weak<Home>>);

impl Places {
    pub(super) fn of(&mut self, person: &Subject, conversation: &Conversation) -> Place {
        self.0.retain(|home| home.strong_count() > 0);
        let person = person.canonical();
        let conversation = conversation.key();
        let known = self
            .0
            .iter()
            .filter_map(Weak::upgrade)
            .find(|home| home.person == person && home.conversation == conversation);
        Place(known.unwrap_or_else(|| {
            let home = Arc::new(Home {
                person,
                conversation,
                owed: watch::Sender::default(),
            });
            self.0.push(Arc::downgrade(&home));
            home
        }))
    }
}

#[derive(Debug, Default)]
pub(super) struct Kept {
    results: VecDeque<(Place, Arc<Vec<u8>>)>,
    bytes: usize,
}

impl Kept {
    // Returns how many of the oldest results made room for this one.
    pub(super) fn push(&mut self, place: Place, line: Arc<Vec<u8>>) -> usize {
        self.bytes += line.len();
        self.results.push_back((place, line));
        let mut dropped = 0;
        while self.results.len() > KEPT_RESULTS || self.bytes > KEPT_BYTES {
            let Some((_, line)) = self.results.pop_front() else {
                break;
            };
            self.bytes -= line.len();
            dropped += 1;
        }
        dropped
    }

    pub(super) fn take(&mut self, place: &Place) -> VecDeque<Arc<Vec<u8>>> {
        let (taken, left) = std::mem::take(&mut self.results)
            .into_iter()
            .partition::<VecDeque<_>, _>(|(kept, _)| kept == place);
        self.results = left;
        self.bytes -= taken.iter().map(|(_, line)| line.len()).sum::<usize>();
        taken.into_iter().map(|(_, line)| line).collect()
    }

    pub(super) fn put_back(&mut self, place: &Place, lines: VecDeque<Arc<Vec<u8>>>) {
        for line in lines.into_iter().rev() {
            self.bytes += line.len();
            self.results.push_front((place.clone(), line));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{KEPT_BYTES, KEPT_RESULTS, Kept, Place, Places};
    use crate::transport::local::wire::conversation;
    use std::sync::Arc;

    fn place(places: &mut Places, person: &str, name: &str) -> Place {
        places.of(&person.parse().unwrap(), &conversation(name.to_owned()))
    }

    #[test]
    fn kept_results_leave_oldest_first_and_only_for_their_own_place() {
        let mut places = Places::default();
        let ours = place(&mut places, "drn:tel:number::16034700182", "review");
        let theirs = place(&mut places, "drn:tel:number::16035550100", "review");
        let mut kept = Kept::default();
        for number in 0..=KEPT_RESULTS {
            let dropped = kept.push(ours.clone(), Arc::new(vec![number as u8]));
            assert_eq!(dropped, usize::from(number == KEPT_RESULTS));
        }
        assert!(kept.take(&theirs).is_empty());
        let taken = kept.take(&ours);
        assert_eq!(taken.len(), KEPT_RESULTS);
        assert_eq!(*taken[0], [1]);
        assert_eq!(kept.bytes, 0);
        kept.push(ours.clone(), Arc::new(vec![0; KEPT_BYTES]));
        assert_eq!(kept.push(theirs, Arc::new(vec![1])), 1);
        assert!(kept.take(&ours).is_empty());
    }

    #[tokio::test]
    async fn a_place_is_settled_when_the_last_thing_it_owes_is_dropped() {
        let mut places = Places::default();
        let place = place(&mut places, "drn:tel:number::16034700182", "review");
        place.settled().await;
        let (job, reminder) = (place.owe(), place.owe());
        let mut settled = std::pin::pin!(place.settled());
        drop(job);
        assert!(futures_util::poll!(settled.as_mut()).is_pending());
        drop(reminder);
        settled.await;
    }
}
