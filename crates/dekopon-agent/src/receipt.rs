use std::sync::Arc;

use dekopon_concurrency::Mutex;
use dekopon_telemetry::TraceContextParts;
use tracing::Span;

#[must_use]
pub fn message_id(send: TraceContextParts) -> String {
    format!("{:016x}", u64::from_be_bytes(send.span_id))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Sent {
    send: TraceContextParts,
    to: String,
}

impl Sent {
    #[must_use]
    pub const fn new(send: TraceContextParts, to: String) -> Self {
        Self { send, to }
    }
}

#[derive(Clone, Copy, Debug)]
enum Reading {
    Offered,
    Waiting,
    Recorded,
}

#[derive(Debug)]
struct Message {
    sent: Sent,
    reader: Option<TraceContextParts>,
    reading: Mutex<Reading>,
}

enum Outcome {
    Read,
    Unread,
}

#[derive(Clone, Debug)]
pub struct ReadReceipt(Arc<Message>);

impl PartialEq for ReadReceipt {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ReadReceipt {}

impl ReadReceipt {
    #[must_use]
    pub fn offered(sent: Sent, reader: &Span) -> Self {
        Self::new(sent, reader, Reading::Offered)
    }

    #[must_use]
    pub fn accepted(sent: Sent, reader: &Span) -> Self {
        Self::new(sent, reader, Reading::Waiting)
    }

    fn new(sent: Sent, reader: &Span, reading: Reading) -> Self {
        Self(Arc::new(Message {
            sent,
            reader: dekopon_telemetry::span_trace_context(reader),
            reading: Mutex::new("message.reading", reading),
        }))
    }

    #[must_use]
    pub fn was_accepted(&self) -> bool {
        match *self.0.reading.lock() {
            Reading::Offered => false,
            Reading::Waiting | Reading::Recorded => true,
        }
    }

    pub fn accept(&self) {
        let mut reading = self.0.reading.lock();
        match *reading {
            Reading::Offered => *reading = Reading::Waiting,
            // The reader can take a message before the sender is told where it landed.
            Reading::Waiting | Reading::Recorded => {}
        }
    }

    pub(crate) fn read(&self) {
        let before = std::mem::replace(&mut *self.0.reading.lock(), Reading::Recorded);
        match before {
            Reading::Offered | Reading::Waiting => self.0.record(Outcome::Read),
            Reading::Recorded => {}
        }
    }
}

impl Message {
    fn record(&self, outcome: Outcome) {
        let (reader, label) = match outcome {
            Outcome::Read => (Span::current(), "read"),
            Outcome::Unread => (Span::none(), "unread"),
        };
        let span = tracing::info_span!(
            parent: &reader,
            "agent.message.read",
            agent.message.id = message_id(self.sent.send),
            agent.message.to = self.sent.to,
            agent.message.outcome = label,
        );
        if let Outcome::Unread = outcome
            && let Some(reader) = self.reader
            && let Err(error) = dekopon_telemetry::parent_remote(&span, reader)
        {
            tracing::debug!(name: "agent.message.read.parent.ignored", %error, "agent.message.read.parent.ignored");
        }
        dekopon_telemetry::link_remote(&span, self.sent.send);
    }
}

impl Drop for Message {
    fn drop(&mut self) {
        let reading = *self.reading.lock();
        match reading {
            Reading::Waiting => self.record(Outcome::Unread),
            Reading::Offered | Reading::Recorded => {}
        }
    }
}
