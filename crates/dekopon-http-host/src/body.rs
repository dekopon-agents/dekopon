use std::sync::Arc;

use super::{ErrorCode, HttpError, http_error};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BodyRefused;

pub type BodyReserve = Arc<dyn Fn(usize) -> Result<(), BodyRefused> + Send + Sync>;

pub(crate) struct BufferedBody {
    bytes: Vec<u8>,
    maximum: usize,
    reserve: Option<BodyReserve>,
}

impl BufferedBody {
    pub(crate) fn new(maximum: u64, reserve: Option<BodyReserve>) -> Self {
        Self {
            bytes: Vec::new(),
            maximum: usize::try_from(maximum).unwrap_or(usize::MAX),
            reserve,
        }
    }

    pub(crate) fn fits(&self, additional: usize) -> bool {
        self.bytes
            .len()
            .checked_add(additional)
            .is_some_and(|length| length <= self.maximum)
    }

    pub(crate) fn append(&mut self, bytes: &[u8]) -> Result<(), HttpError> {
        let capacity = self.bytes.capacity();
        let spare = capacity - self.bytes.len();
        if let Some(short) = bytes.len().checked_sub(spare).filter(|short| *short > 0) {
            // Vec's own growth doubles past what was reserved, and exact growth copies the body once a chunk.
            let growth = (capacity / 8)
                .min(self.maximum.saturating_sub(capacity))
                .max(short);
            if let Some(reserve) = &self.reserve {
                reserve(growth).map_err(|refused| HttpError {
                    body_refused: Some(refused),
                    ..http_error(
                        ErrorCode::Internal,
                        "response body does not fit the host memory budget",
                    )
                })?;
            }
            self.bytes.reserve_exact(spare + growth);
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn discard_front(&mut self, count: usize) {
        self.bytes.drain(..count);
    }

    pub(crate) fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub(crate) fn budgeted(budget: usize) -> (BodyReserve, Arc<AtomicUsize>) {
        let reserved = Arc::new(AtomicUsize::new(0));
        let used = Arc::clone(&reserved);
        let reserve: BodyReserve = Arc::new(move |bytes| {
            used.try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                Some(used + bytes).filter(|next| *next <= budget)
            })
            .map(|_| ())
            .map_err(|_used| BodyRefused)
        });
        (reserve, reserved)
    }

    fn body(maximum: u64, budget: usize) -> (BufferedBody, Arc<AtomicUsize>) {
        let (reserve, reserved) = budgeted(budget);
        (BufferedBody::new(maximum, Some(reserve)), reserved)
    }

    #[test]
    fn a_body_never_holds_more_than_it_reserved() {
        let (mut body, reserved) = body(100_000, usize::MAX);
        for length in [0, 1, 7, 4_096, 3, 65_536, 1, 30_356] {
            body.append(&vec![b'x'; length]).unwrap();
            assert_eq!(reserved.load(Ordering::Relaxed), body.bytes.capacity());
        }
        assert_eq!(body.bytes.len(), 100_000);
        assert_eq!(body.bytes.capacity(), 100_000);
    }

    #[test]
    fn a_ninth_byte_fits_in_a_nine_byte_budget() {
        let (mut body, reserved) = body(100, 9);
        body.append(b"12345678").unwrap();
        body.append(b"9").unwrap();
        assert_eq!(body.as_slice(), b"123456789");
        assert_eq!(reserved.load(Ordering::Relaxed), 9);
    }

    #[test]
    fn a_chunk_that_does_not_fit_is_refused_before_it_is_added() {
        let (mut body, reserved) = body(100, 8);
        body.append(b"12345678").unwrap();
        let error = body.append(b"9").unwrap_err();
        assert_eq!(error.code, ErrorCode::Internal);
        assert_eq!(body.bytes, b"12345678");
        assert_eq!(body.bytes.capacity(), 8);
        assert_eq!(reserved.load(Ordering::Relaxed), 8);
    }
}
