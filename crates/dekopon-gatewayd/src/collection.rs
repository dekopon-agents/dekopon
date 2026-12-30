use crate::{session::MessageOutcome, transport::InboundMessage};

pub(crate) struct Dispositions {
    pub(crate) spans: Vec<tracing::Span>,
    pub(crate) deliveries: Vec<crate::wake::DeliveryTicket>,
}

impl Dispositions {
    pub(crate) const fn new(spans: Vec<tracing::Span>) -> Self {
        Self {
            spans,
            deliveries: Vec::new(),
        }
    }

    pub(crate) fn absorb(&mut self, other: &mut Self) {
        self.spans.append(&mut other.spans);
        self.deliveries.append(&mut other.deliveries);
    }

    pub(crate) fn stopped(&mut self) {
        for receipt in self.spans.drain(..) {
            disposition(&receipt, "stopped");
        }
    }

    pub(crate) fn finish(mut self, outcome: MessageOutcome) {
        let taking = match outcome {
            MessageOutcome::Steered
            | MessageOutcome::Answered
            | MessageOutcome::ReplyFailed
            | MessageOutcome::Failed
            | MessageOutcome::Declined => dekopon_telemetry::current_trace_context(),
            MessageOutcome::Refused
            | MessageOutcome::Cancelled
            | MessageOutcome::Unauthorized
            | MessageOutcome::FollowInactive
            | MessageOutcome::Queued
            | MessageOutcome::Busy
            | MessageOutcome::RouteLost
            | MessageOutcome::Unrouted => None,
        };
        for receipt in self.spans.drain(..) {
            let other = taking.filter(|turn| {
                dekopon_telemetry::span_trace_context(&receipt)
                    .is_some_and(|input| input.trace_id != turn.trace_id)
            });
            record(&receipt, outcome.label(), other);
        }
    }
}

impl Drop for Dispositions {
    fn drop(&mut self) {
        for receipt in &self.spans {
            disposition(receipt, "abandoned");
        }
    }
}

pub(crate) fn record_received(message: &InboundMessage) {
    tracing::info!(
        name: "gateway.message.received",
        target: "dekopon_gatewayd::audit",
        { audit.event = "gateway.message.received",
        subject = %message.subject,
        channel = message.conversation.id.as_str(),
        text = message.text.as_str(), },
        "gateway.message.received"
    );
}

pub(crate) fn disposition(receipt: &tracing::Span, outcome: &'static str) {
    record(receipt, outcome, None);
}

fn record(
    receipt: &tracing::Span,
    outcome: &'static str,
    taking: Option<dekopon_telemetry::TraceContextParts>,
) {
    receipt.in_scope(|| {
        tracing::info!(
            name: "gateway.input.disposition",
            outcome,
            answered_by.trace_id =
                taking.map(|parts| format!("{:032x}", u128::from_be_bytes(parts.trace_id))),
            "gateway.input.disposition"
        )
    });
}
