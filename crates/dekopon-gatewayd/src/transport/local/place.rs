use std::{
    collections::BTreeMap,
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
    address: Option<Address>,
    owed: watch::Sender<u32>,
}

// The whole conversation: its key alone is the same for a channel and a direct chat of one name.
#[derive(Debug, Eq, PartialEq)]
struct Address {
    person: String,
    conversation: Conversation,
}

impl PartialEq for Place {
    fn eq(&self, other: &Self) -> bool {
        self.0.address == other.0.address
    }
}

impl Eq for Place {}

impl Place {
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
        let address = Some(Address {
            person: person.canonical(),
            conversation: conversation.clone(),
        });
        let known = self
            .0
            .iter()
            .filter_map(Weak::upgrade)
            .find(|home| home.address == address);
        Place(known.unwrap_or_else(|| {
            let home = Arc::new(Home {
                address,
                owed: watch::Sender::default(),
            });
            self.0.push(Arc::downgrade(&home));
            home
        }))
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Arrival(u64);

#[derive(Debug, Default)]
pub(super) struct Kept {
    results: BTreeMap<Arrival, (Place, Arc<Vec<u8>>)>,
    bytes: usize,
    arrivals: u64,
}

impl Kept {
    // Returns how many of the oldest results made room for this one.
    pub(super) fn push(&mut self, place: Place, line: Arc<Vec<u8>>) -> usize {
        self.arrivals += 1;
        self.put_back(&place, [(Arrival(self.arrivals), line)].into())
    }

    pub(super) fn take(&mut self, place: &Place) -> BTreeMap<Arrival, Arc<Vec<u8>>> {
        let taken: BTreeMap<_, _> = self
            .results
            .extract_if(.., |_, (kept, _)| kept == place)
            .map(|(arrival, (_, line))| (arrival, line))
            .collect();
        self.bytes -= taken.values().map(|line| line.len()).sum::<usize>();
        taken
    }

    pub(super) fn put_back(
        &mut self,
        place: &Place,
        lines: BTreeMap<Arrival, Arc<Vec<u8>>>,
    ) -> usize {
        for (arrival, line) in lines {
            self.bytes += line.len();
            self.results.insert(arrival, (place.clone(), line));
        }
        let mut dropped = 0;
        while self.results.len() > KEPT_RESULTS || self.bytes > KEPT_BYTES {
            let Some((_, (_, line))) = self.results.pop_first() else {
                break;
            };
            self.bytes -= line.len();
            dropped += 1;
        }
        dropped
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
        assert_eq!(**taken.values().next().unwrap(), [1]);
        assert_eq!(kept.bytes, 0);
        kept.push(ours.clone(), Arc::new(vec![0; KEPT_BYTES]));
        assert_eq!(kept.push(theirs, Arc::new(vec![1])), 1);
        assert!(kept.take(&ours).is_empty());
    }

    #[test]
    fn a_result_put_back_keeps_its_age_and_both_limits() {
        let mut places = Places::default();
        let ours = place(&mut places, "drn:tel:number::16034700182", "review");
        let other = place(&mut places, "drn:tel:number::16034700182", "deploy");
        let mut kept = Kept::default();
        let half = KEPT_BYTES / 2;
        kept.push(ours.clone(), Arc::new(vec![1; half]));
        kept.push(ours.clone(), Arc::new(vec![2; half]));
        let unsent = kept.take(&ours);
        kept.push(other.clone(), Arc::new(vec![3; half]));
        assert_eq!(kept.put_back(&ours, unsent), 1);
        assert_eq!(kept.bytes, KEPT_BYTES);
        let left = kept.take(&ours);
        assert_eq!(left.len(), 1);
        assert_eq!(left.values().next().unwrap()[0], 2);
        assert_eq!(kept.take(&other).len(), 1);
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
