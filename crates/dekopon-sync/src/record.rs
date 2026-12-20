use std::time::{Duration, Instant};

use tracing::{
    Level, Span, field,
    level_filters::{LevelFilter, STATIC_MAX_LEVEL},
};

pub(crate) const TRACE_COMPILED_IN: bool = matches!(STATIC_MAX_LEVEL, LevelFilter::TRACE);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    FileLock,
    Pool,
    Wait,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Pool => "pool",
            Self::FileLock => "file_lock",
            Self::Wait => "wait",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Primitive {
    pub name: &'static str,
    pub kind: Kind,
    pub hold_threshold: Option<Duration>,
}

impl Primitive {
    pub fn wait(self, occupancy: Option<(usize, usize)>) -> Option<Wait> {
        let (capacity, depth) = occupancy.unzip();
        let span = tracing::trace_span!(
            target: "sync", "sync.wait",
            sync.name = self.name,
            sync.kind = self.kind.name(),
            sync.capacity = capacity,
            sync.depth = depth,
            sync.wait_ms = field::Empty,
            sync.outcome = field::Empty,
        );
        (!span.is_disabled()).then(|| Wait {
            span,
            started: Instant::now(),
            outcome: Outcome::Cancelled,
        })
    }

    pub fn hold(self) -> Option<Hold> {
        let threshold = self.hold_threshold?;
        tracing::enabled!(target: "sync", Level::TRACE).then(|| Hold {
            name: self.name,
            kind: self.kind,
            threshold,
            started: Instant::now(),
        })
    }
}

enum Outcome {
    Acquired,
    Refused(Duration),
    Cancelled,
}

#[must_use]
pub(crate) struct Wait {
    span: Span,
    started: Instant,
    outcome: Outcome,
}

impl Wait {
    pub fn refused(mut self, waited: Duration) {
        self.outcome = Outcome::Refused(waited);
    }

    pub fn acquired(mut self) {
        self.outcome = Outcome::Acquired;
    }
}

impl Drop for Wait {
    fn drop(&mut self) {
        let (outcome, waited) = match self.outcome {
            Outcome::Acquired => ("acquired", self.started.elapsed()),
            Outcome::Refused(waited) => ("refused", waited),
            Outcome::Cancelled => ("cancelled", self.started.elapsed()),
        };
        self.span.record("sync.wait_ms", waited.as_millis() as u64);
        self.span.record("sync.outcome", outcome);
    }
}

#[derive(Debug)]
#[must_use]
pub(crate) struct Hold {
    name: &'static str,
    kind: Kind,
    threshold: Duration,
    started: Instant,
}

impl Drop for Hold {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed();
        if elapsed >= self.threshold {
            drop(tracing::trace_span!(
                target: "sync", "sync.hold",
                sync.name = self.name,
                sync.kind = self.kind.name(),
                sync.hold_ms = elapsed.as_millis() as u64,
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::prelude::*;

    #[test]
    fn only_enabled_holds_reaching_the_threshold_record_at_release() {
        let mut primitive = Primitive {
            name: "test.blocking",
            kind: Kind::Pool,
            hold_threshold: Some(Duration::ZERO),
        };
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            assert!(primitive.hold().is_none());
        });
        let capture = CaptureLayer::new();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        primitive.hold_threshold = None;
        assert!(primitive.hold().is_none());
        primitive.hold_threshold = Some(Duration::MAX);
        drop(primitive.hold());
        primitive.hold_threshold = Some(Duration::ZERO);
        if !TRACE_COMPILED_IN {
            assert!(primitive.hold().is_none());
            assert!(capture.spans().is_empty());
            return;
        }
        let hold = primitive.hold().unwrap();
        assert!(capture.spans().is_empty());
        drop(hold);
        let records = capture.records();
        assert_eq!(capture.spans()[0].0, "sync.hold");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].field("sync.name"), Some("test.blocking"));
        assert_eq!(records[0].field("sync.kind"), Some("pool"));
        assert!(records[0].field("sync.hold_ms").is_some());
    }
}
