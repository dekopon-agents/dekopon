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
        for receipt in self.spans.drain(..) {
            disposition(&receipt, outcome.label());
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
        target: "dekopon_gatewayd::audit",
        { audit.event = "gateway.message.received",
        subject = %message.subject,
        channel = message.conversation.id.as_str(),
        text = message.text.as_str(), },
        "gateway.message.received"
    );
}

pub(crate) fn disposition(receipt: &tracing::Span, outcome: &'static str) {
    receipt.in_scope(|| {
        tracing::info!(
            event = "gateway_input_disposition",
            outcome,
            "gateway.input.disposition"
        )
    });
}
