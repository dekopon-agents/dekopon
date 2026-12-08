use std::{collections::BTreeMap, time::Duration};

use dekopon_broker_protocol::ChatTransportKind;
use tokio::time::Instant;

use crate::{
    asset::MAX_ASSETS_PER_MESSAGE,
    config::TransportConfig,
    follow,
    routes::BoundRoute,
    session::MessageOutcome,
    transport::{CancelRequest, InboundMessage, MAX_INBOUND_TEXT_BYTES, ReplyTarget},
};

const MAX_ENVELOPES: usize = 8;
const TELEGRAM_GROUP_WINDOW: Duration = Duration::from_secs(3);

pub(crate) struct Collector {
    windows: BTreeMap<String, CollectionWindow>,
    capacity: usize,
    pending: Vec<Batch>,
}

#[derive(Clone, Copy)]
struct CollectionWindow {
    quiet: Duration,
    max_wait: Duration,
}

struct Batch {
    route: RouteIdentity,
    deadline: Instant,
    hard_deadline: Instant,
    members: Vec<InboundMessage>,
}

#[derive(Clone, PartialEq)]
pub(crate) struct RouteIdentity(String);

impl RouteIdentity {
    pub(crate) fn of(route: &BoundRoute, message: &InboundMessage) -> Self {
        Self(follow::follow_key(
            &route.transport,
            route.agent.as_str(),
            &route.conversation,
            &message.conversation.key(),
        ))
    }
}

pub(crate) enum Offered {
    Pending,
    Immediate(InboundMessage),
    Refused(InboundMessage, &'static str),
}

impl Collector {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub(crate) fn new(transports: &[TransportConfig], capacity: usize) -> Self {
        Self {
            windows: transports
                .iter()
                .filter_map(|transport| match transport {
                    TransportConfig::WhatsappCloudApi {
                        name,
                        debounce_ms,
                        debounce_max_wait_ms,
                        ..
                    } => Some((
                        name.clone(),
                        CollectionWindow {
                            quiet: Duration::from_millis(u64::from(*debounce_ms)),
                            max_wait: Duration::from_millis(u64::from(*debounce_max_wait_ms)),
                        },
                    )),
                    _ => None,
                })
                .collect(),
            capacity,
            pending: Vec::new(),
        }
    }

    pub(crate) fn resize(&mut self, capacity: usize) {
        self.capacity = capacity;
    }

    #[cfg(test)]
    pub(crate) fn pending_for_test(&self) -> usize {
        self.pending.len()
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.pending.iter().map(|batch| batch.deadline).min()
    }

    pub(crate) fn is_native_continuation(
        &self,
        route: &RouteIdentity,
        message: &InboundMessage,
    ) -> bool {
        message.transport_kind == ChatTransportKind::Telegram
            && message.native_group.is_some()
            && self.pending.iter().any(|batch| {
                batch.route == *route
                    && batch.deadline > Instant::now()
                    && compatible(&batch.members[0], message)
                    && batch.members[0].native_group == message.native_group
            })
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub(crate) fn offer(&mut self, route: RouteIdentity, message: InboundMessage) -> Offered {
        if let Some(refusal) = message.input_refusal {
            message.receive_span.in_scope(|| record_received(&message));
            return Offered::Refused(message, refusal.reason());
        }
        if message.asset_overflow || message.assets.len() > MAX_ASSETS_PER_MESSAGE {
            message.receive_span.in_scope(|| record_received(&message));
            return Offered::Refused(message, "input-limit");
        }
        let window = match message.transport_kind {
            ChatTransportKind::Whatsapp => self
                .windows
                .get(&message.transport)
                .copied()
                .filter(|window| !window.quiet.is_zero()),
            ChatTransportKind::Telegram if message.native_group.is_some() => {
                Some(CollectionWindow {
                    quiet: TELEGRAM_GROUP_WINDOW,
                    max_wait: TELEGRAM_GROUP_WINDOW,
                })
            }
            _ => None,
        };
        let Some(window) = window else {
            return Offered::Immediate(message);
        };
        if let Some(batch) = self
            .pending
            .iter_mut()
            .find(|batch| batch.route == route && compatible(&batch.members[0], &message))
        {
            message.receive_span.in_scope(|| record_received(&message));
            if batch.members[0].native_group != message.native_group {
                return Offered::Refused(message, "incompatible-group");
            }
            let assets: usize = batch.members.iter().map(|member| member.assets.len()).sum();
            if batch.members.len() == MAX_ENVELOPES
                || assets + message.assets.len() > MAX_ASSETS_PER_MESSAGE
                || combined_text(batch.members.iter().chain(std::iter::once(&message))).len()
                    > MAX_INBOUND_TEXT_BYTES
            {
                return Offered::Refused(message, "batch-limit");
            }
            if message.transport_kind == ChatTransportKind::Whatsapp {
                let Some(deadline) = message.received_at.checked_add(window.quiet) else {
                    return Offered::Refused(message, "deadline-overflow");
                };
                batch.deadline = batch.deadline.max(deadline.min(batch.hard_deadline));
            }
            batch.members.push(message);
            return Offered::Pending;
        }
        if message.assets.is_empty() && message.native_group.is_none() {
            return Offered::Immediate(message);
        }
        message.receive_span.in_scope(|| record_received(&message));
        if message.text.len() > MAX_INBOUND_TEXT_BYTES {
            return Offered::Refused(message, "input-limit");
        }
        if self.pending.len() >= self.capacity {
            return Offered::Refused(message, "collection-full");
        }
        let Some(deadline) = message.received_at.checked_add(window.quiet) else {
            return Offered::Refused(message, "deadline-overflow");
        };
        let Some(hard_deadline) = message.received_at.checked_add(window.max_wait) else {
            return Offered::Refused(message, "deadline-overflow");
        };
        self.pending.push(Batch {
            route,
            deadline: deadline.min(hard_deadline),
            hard_deadline,
            members: vec![message],
        });
        Offered::Pending
    }

    #[cfg(test)]
    pub(crate) fn take_due(&mut self, now: Instant) -> Vec<InboundMessage> {
        self.take_due_routed(now)
            .into_iter()
            .map(|(_, message)| message)
            .collect()
    }

    pub(crate) fn take_due_routed(&mut self, now: Instant) -> Vec<(RouteIdentity, InboundMessage)> {
        let mut ready = Vec::new();
        let mut index = 0;
        while index < self.pending.len() {
            if self.pending[index].deadline <= now {
                let batch = self.pending.remove(index);
                ready.push((batch.route.clone(), batch.assemble()));
            } else {
                index += 1;
            }
        }
        ready
    }

    pub(crate) fn cancel(&mut self, request: &CancelRequest) -> bool {
        self.cancel_owner_work(request, crate::transport::OwnerStop::All)
    }

    pub(crate) fn cancel_owner_work(
        &mut self,
        request: &CancelRequest,
        scope: crate::transport::OwnerStop,
    ) -> bool {
        let mut cancelled = false;
        self.pending.retain(|batch| {
            let lead = &batch.members[0];
            let owned = scope.includes(
                lead.received_at.into_std(),
                matches!(lead.message_id, crate::transport::MessageId::Follow(..)),
            ) && lead.transport == request.transport
                && lead.conversation.key() == request.conversation_id
                && lead.subject.name().canonical() == request.subject;
            if owned {
                cancelled = true;
                for member in &batch.members {
                    disposition(&member.receive_span, "stopped");
                }
            }
            !owned
        });
        cancelled
    }

    pub(crate) fn shutdown(&mut self) {
        for batch in self.pending.drain(..) {
            for member in batch.members {
                disposition(&member.receive_span, "shutdown");
            }
        }
    }
}

fn compatible(left: &InboundMessage, right: &InboundMessage) -> bool {
    left.subject == right.subject
        && left.transport == right.transport
        && left.transport_kind == right.transport_kind
        && left.conversation == right.conversation
        && audience(&left.reply) == audience(&right.reply)
}

// Native reply-to message IDs differ among group members; audience coordinates must not.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn audience(reply: &ReplyTarget) -> ReplyTarget {
    match reply {
        ReplyTarget::Telegram {
            chat_id,
            message_thread_id,
            ..
        } => ReplyTarget::Telegram {
            chat_id: *chat_id,
            message_thread_id: *message_thread_id,
            reply_to: None,
        },
        other => other.clone(),
    }
}

pub(crate) fn combined_text<'a>(members: impl Iterator<Item = &'a InboundMessage>) -> String {
    members
        .enumerate()
        .map(|(index, member)| {
            format!(
                "[Input {}; {} attachments; caption {}]\n{}\n",
                index + 1,
                member.assets.len(),
                if member.text.is_empty() {
                    "absent"
                } else {
                    "present"
                },
                member.text
            )
        })
        .collect()
}

impl Batch {
    fn assemble(mut self) -> InboundMessage {
        let text = (self.members.len() > 1).then(|| combined_text(self.members.iter()));
        let receipts = self
            .members
            .iter()
            .map(|member| member.receive_span.clone())
            .collect();
        let mut lead = self.members.remove(0);
        for member in self.members {
            lead.assets.extend(member.assets);
        }
        if let Some(text) = text {
            lead.text = text;
        }
        lead.constituents = receipts;
        lead
    }
}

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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        asset::PendingAsset,
        transport::{MessageId, receive_span},
    };
    use dekopon_broker_protocol::{Conversation, ConversationKind};

    pub(crate) fn route(agent: &str) -> RouteIdentity {
        RouteIdentity(follow::follow_key(
            "wa",
            agent,
            &serde_yaml::from_str("kind: [directMessage]").unwrap(),
            &message(0, "").conversation.key(),
        ))
    }

    fn message(photos: usize, text: &str) -> InboundMessage {
        InboundMessage {
            control_text: None,
            slack_private_follow: false,
            slack_room_text: None,
            trigger_instructions: None,
            transport: "wa".into(),
            transport_kind: ChatTransportKind::Whatsapp,
            subject: dekopon_core::AttestedSubject::one(
                "drn:whatsapp:number::15551234567".parse().expect("subject"),
            )
            .unwrap(),
            conversation: Conversation {
                kind: ConversationKind::DirectMessage,
                container: Some("123:456".into()),
                id: "15551234567".into(),
                thread: None,
            },
            message_id: MessageId::Native("wamid.test".to_owned()),
            text: text.into(),
            assets: (0..photos)
                .map(|_| PendingAsset {
                    name: "photo.jpg".into(),
                    mime: "image/jpeg".into(),
                    size: Some(12),
                    source: None,
                })
                .collect(),
            asset_overflow: false,
            input_refusal: None,
            addressed: None,
            thread_continuation: None,
            reply: ReplyTarget::WhatsApp {
                recipient: "15551234567".into(),
            },
            liveness: None,
            receive_span: receive_span(ChatTransportKind::Whatsapp),
            received_at: Instant::now(),
            native_group: None,
            constituents: Vec::new(),
            folded: Vec::new(),
        }
    }
    #[tokio::test(start_paused = true)]
    async fn collection_reorder_joins_the_same_agent_without_reassigning_another_agent() {
        let mut collector = collector(30, 3);
        assert!(matches!(
            collector.offer(route("first"), message(1, "one")),
            Offered::Pending
        ));
        assert!(matches!(
            collector.offer(route("second"), message(1, "other")),
            Offered::Pending
        ));
        assert!(matches!(
            collector.offer(route("first"), message(1, "two")),
            Offered::Pending
        ));
        assert_eq!(collector.pending.len(), 2);
        tokio::time::sleep(Duration::from_millis(35)).await;
        let batches = collector.take_due(Instant::now());
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].assets.len(), 2);
        assert_eq!(batches[1].assets.len(), 1);
    }

    fn collector(millis: u64, capacity: usize) -> Collector {
        Collector {
            windows: BTreeMap::from([(
                "wa".into(),
                CollectionWindow {
                    quiet: Duration::from_millis(millis),
                    max_wait: Duration::from_secs(15),
                },
            )]),
            capacity,
            pending: Vec::new(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn media_first_quiet_window_collects_three_photos_and_prompt() {
        for millis in [3000, 900] {
            let mut collector = collector(millis, 4);
            assert!(matches!(
                collector.offer(route("a"), message(0, "text first")),
                Offered::Immediate(_)
            ));
            let start = Instant::now();
            assert!(matches!(
                collector.offer(route("a"), message(1, "caption")),
                Offered::Pending
            ));
            tokio::time::advance(Duration::from_millis(millis - 1)).await;
            for _ in 0..2 {
                assert!(matches!(
                    collector.offer(route("a"), message(1, "")),
                    Offered::Pending
                ));
            }
            assert!(matches!(
                collector.offer(route("a"), message(0, "edit these")),
                Offered::Pending
            ));
            assert_eq!(
                collector.deadline(),
                Some(start + Duration::from_millis(2 * millis - 1))
            );
            assert!(collector.take_due(Instant::now()).is_empty());
            tokio::time::advance(Duration::from_millis(millis)).await;
            let ready = collector.take_due(Instant::now());
            assert_eq!(ready.len(), 1);
            assert_eq!(ready[0].assets.len(), 3);
            assert_eq!(ready[0].constituents.len(), 4);
            assert!(ready[0].text.contains("caption absent"));
            assert!(ready[0].text.ends_with("edit these\n"));
            assert_eq!(collector.deadline(), None);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn sustained_burst_dispatches_at_configured_hard_deadline_not_after_last_receipt() {
        for (quiet, maximum) in [(5000, 15000), (900, 2400)] {
            let mut collector = collector(quiet, 4);
            collector.windows.get_mut("wa").unwrap().max_wait = Duration::from_millis(maximum);
            let start = Instant::now();
            assert!(matches!(
                collector.offer(route("a"), message(1, "")),
                Offered::Pending
            ));
            for _ in 0..3 {
                tokio::time::advance(Duration::from_millis(quiet - 1)).await;
                assert!(collector.take_due(Instant::now()).is_empty());
                assert!(matches!(
                    collector.offer(route("a"), message(1, "")),
                    Offered::Pending
                ));
                if Instant::now() + Duration::from_millis(quiet)
                    >= start + Duration::from_millis(maximum)
                {
                    break;
                }
            }
            let deadline = start + Duration::from_millis(maximum);
            assert_eq!(collector.deadline(), Some(deadline));
            assert!(
                collector
                    .take_due(deadline - Duration::from_nanos(1))
                    .is_empty()
            );
            assert_eq!(collector.take_due(deadline).len(), 1);
            assert!(
                collector
                    .take_due(deadline + Duration::from_nanos(1))
                    .is_empty()
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn another_actor_and_refused_overflow_do_not_extend_a_quiet_deadline() {
        let mut collector = collector(5000, 4);
        let start = Instant::now();
        assert!(matches!(
            collector.offer(route("a"), message(32, "")),
            Offered::Pending
        ));
        tokio::time::advance(Duration::from_secs(4)).await;
        assert!(matches!(
            collector.offer(route("a"), message(1, "")),
            Offered::Refused(_, "batch-limit")
        ));
        let mut other = message(1, "");
        other.subject = dekopon_core::AttestedSubject::one(
            "drn:whatsapp:number::15557654321".parse().expect("subject"),
        )
        .unwrap();
        assert!(matches!(
            collector.offer(route("a"), other),
            Offered::Pending
        ));
        assert_eq!(collector.deadline(), Some(start + Duration::from_secs(5)));
        assert_eq!(
            collector.take_due(start + Duration::from_secs(5))[0]
                .assets
                .len(),
            32
        );
        assert_eq!(collector.deadline(), Some(start + Duration::from_secs(9)));
    }

    #[tokio::test(start_paused = true)]
    async fn zero_bypasses_collection_and_native_transport_policies_are_independent() {
        for millis in [0, 3000, 8000] {
            let mut collector = collector(millis, 4);
            let result = collector.offer(route("a"), message(1, ""));
            assert_eq!(matches!(result, Offered::Immediate(_)), millis == 0);
            for kind in [
                ChatTransportKind::Fauxlack,
                ChatTransportKind::Slack,
                ChatTransportKind::Discord,
                ChatTransportKind::Local,
                ChatTransportKind::Telegram,
            ] {
                let mut incoming = message(3, "native array");
                incoming.transport_kind = kind;
                assert!(
                    matches!(collector.offer(route("b"), incoming), Offered::Immediate(message) if message.assets.len() == 3)
                );
            }
            let mut group = message(1, "caption");
            group.transport_kind = ChatTransportKind::Telegram;
            group.native_group = Some("album".into());
            let start = Instant::now();
            assert!(matches!(
                collector.offer(route("c"), group.clone()),
                Offered::Pending
            ));
            assert!(matches!(
                collector.offer(route("c"), group.clone()),
                Offered::Pending
            ));
            group.native_group = Some("other".into());
            assert!(matches!(
                collector.offer(route("c"), group),
                Offered::Refused(_, "incompatible-group")
            ));
            let ready = collector.take_due(start + TELEGRAM_GROUP_WINDOW);
            let group = ready
                .iter()
                .find(|message| message.transport_kind == ChatTransportKind::Telegram)
                .unwrap();
            assert_eq!(group.assets.len(), 2);
        }
    }

    #[test]
    fn a_thirty_third_attachment_in_one_message_is_refused_input_limit() {
        let mut collector = collector(0, 4);
        assert!(matches!(
            collector.offer(route("a"), message(33, "files")),
            Offered::Refused(_, "input-limit")
        ));
    }

    #[test]
    fn immediate_truncated_text_bypasses_collection_limits_but_not_native_overflow() {
        let text = crate::transport::bound_inbound(&"é".repeat(MAX_INBOUND_TEXT_BYTES));
        assert!(text.len() > MAX_INBOUND_TEXT_BYTES);
        assert!(text.ends_with("[message truncated by the gateway]"));
        for millis in [0, 3000] {
            for kind in [
                ChatTransportKind::Local,
                ChatTransportKind::Fauxlack,
                ChatTransportKind::Slack,
                ChatTransportKind::Discord,
                ChatTransportKind::Telegram,
                ChatTransportKind::Whatsapp,
            ] {
                let mut collector = collector(millis, 4);
                let mut input = message(0, &text);
                input.transport_kind = kind;
                assert!(matches!(
                    collector.offer(route("a"), input.clone()),
                    Offered::Immediate(message) if message.text == text
                ));
                input.assets = message(3, "").assets;
                if kind != ChatTransportKind::Whatsapp || millis == 0 {
                    assert!(matches!(
                        collector.offer(route("a"), input.clone()),
                        Offered::Immediate(message) if message.text == text && message.assets.len() == 3
                    ));
                } else {
                    assert!(matches!(
                        collector.offer(route("a"), input.clone()),
                        Offered::Refused(_, "input-limit")
                    ));
                }
                input.asset_overflow = true;
                assert!(matches!(
                    collector.offer(route("a"), input),
                    Offered::Refused(_, "input-limit")
                ));
                assert!(collector.deadline().is_none());
            }
        }
        let mut collector = collector(3000, 4);
        assert!(matches!(
            collector.offer(route("a"), message(1, "")),
            Offered::Pending
        ));
        assert!(matches!(
            collector.offer(route("a"), message(0, &text)),
            Offered::Refused(_, "batch-limit")
        ));
        let ready = collector.take_due(collector.deadline().unwrap());
        assert_eq!(ready[0].assets.len(), 1);
        assert!(ready[0].text.is_empty());
    }

    #[test]
    fn native_group_ignores_member_reply_ids_but_never_associates_standalone_text_or_other_actors()
    {
        let mut collector = collector(0, 4);
        let mut member = message(1, "caption");
        member.transport_kind = ChatTransportKind::Telegram;
        member.subject = dekopon_core::AttestedSubject::one(
            "drn:telegram:user::123456".parse().expect("subject"),
        )
        .unwrap();
        member.native_group = Some("same-label".into());
        member.reply = ReplyTarget::Telegram {
            chat_id: 123,
            reply_to: Some(1),
            message_thread_id: Some(45),
        };
        assert!(matches!(
            collector.offer(route("a"), member.clone()),
            Offered::Pending
        ));
        member.reply = ReplyTarget::Telegram {
            chat_id: 123,
            reply_to: Some(2),
            message_thread_id: Some(45),
        };
        assert!(matches!(
            collector.offer(route("a"), member.clone()),
            Offered::Pending
        ));
        let mut text = member.clone();
        text.assets.clear();
        text.native_group = None;
        assert!(matches!(
            collector.offer(route("a"), text),
            Offered::Immediate(_)
        ));
        member.subject = dekopon_core::AttestedSubject::one(
            "drn:telegram:user::654321".parse().expect("subject"),
        )
        .unwrap();
        assert!(matches!(
            collector.offer(route("a"), member),
            Offered::Pending
        ));
        assert_eq!(collector.pending.len(), 2);
        assert_eq!(collector.pending[0].members.len(), 2);
    }

    #[test]
    fn exact_envelope_asset_and_utf8_text_bounds_refuse_only_new_input() {
        let mut envelopes = collector(3000, 1);
        for _ in 0..8 {
            assert!(matches!(
                envelopes.offer(route("a"), message(1, "")),
                Offered::Pending
            ));
        }
        assert!(matches!(
            envelopes.offer(route("a"), message(1, "")),
            Offered::Refused(_, "batch-limit")
        ));
        assert_eq!(envelopes.pending[0].members.len(), 8);
        let mut assets = collector(3000, 1);
        assert!(matches!(
            assets.offer(route("a"), message(32, "")),
            Offered::Pending
        ));
        assert!(matches!(
            assets.offer(route("a"), message(1, "")),
            Offered::Refused(_, "batch-limit")
        ));
        assert!(matches!(
            assets.offer(route("a"), message(33, "")),
            Offered::Refused(_, "input-limit")
        ));
        let mut text = collector(3000, 1);
        let first = message(1, "caption");
        let second = message(0, "é");
        let overhead = combined_text([&first, &second].into_iter()).len() - second.text.len();
        let exact = format!(
            "{}{}",
            "é".repeat((MAX_INBOUND_TEXT_BYTES - overhead) / 2),
            "x".repeat((MAX_INBOUND_TEXT_BYTES - overhead) % 2)
        );
        assert!(matches!(text.offer(route("a"), first), Offered::Pending));
        assert!(matches!(
            text.offer(route("a"), message(0, &exact)),
            Offered::Pending
        ));
        assert!(matches!(
            text.offer(route("a"), message(0, "x")),
            Offered::Refused(_, "batch-limit")
        ));
        let batch = text.pending.remove(0).assemble();
        assert_eq!(batch.text.len(), MAX_INBOUND_TEXT_BYTES);
    }

    #[test]
    fn actor_route_transport_conversation_thread_and_reply_audience_are_isolated() {
        let first = message(1, "");
        for axis in 0..7 {
            let mut collector = collector(3000, 8);
            assert!(matches!(
                collector.offer(route("a"), first.clone()),
                Offered::Pending
            ));
            let mut other = first.clone();
            let mut agent = "a";
            match axis {
                0 => {
                    other.subject = dekopon_core::AttestedSubject::one(
                        "drn:whatsapp:number::15557654321".parse().expect("subject"),
                    )
                    .unwrap()
                }
                1 => agent = "b",
                2 => {
                    other.transport = "wa-other".into();
                    collector.windows.insert(
                        other.transport.clone(),
                        CollectionWindow {
                            quiet: Duration::from_secs(5),
                            max_wait: Duration::from_secs(15),
                        },
                    );
                }
                3 => other.conversation.id = "another".into(),
                4 => other.conversation.thread = Some("topic".into()),
                5 => other.conversation.container = Some("987:654".into()),
                _ => {
                    other.reply = ReplyTarget::WhatsApp {
                        recipient: "15557654321".into(),
                    }
                }
            }
            assert!(matches!(
                collector.offer(route(agent), other),
                Offered::Pending
            ));
            assert_eq!(collector.pending.len(), 2);
        }
    }

    #[test]
    fn a_capacity_lowered_below_pending_keeps_them_and_refuses_new_batches() {
        let mut collector = collector(3000, 2);
        for agent in ["a", "b"] {
            assert!(matches!(
                collector.offer(route(agent), message(1, "")),
                Offered::Pending
            ));
        }
        collector.resize(1);
        assert!(matches!(
            collector.offer(route("c"), message(1, "")),
            Offered::Refused(_, "collection-full")
        ));
        assert_eq!(collector.pending.len(), 2);
    }

    #[test]
    fn capacity_stop_and_shutdown_dispose_without_a_deferred_queue() {
        let mut collector = collector(3000, 1);
        let first = message(1, "");
        assert!(matches!(
            collector.offer(route("a"), first.clone()),
            Offered::Pending
        ));
        assert!(matches!(
            collector.offer(route("b"), first.clone()),
            Offered::Refused(_, "collection-full")
        ));
        let mut request = CancelRequest {
            transport: first.transport.clone(),
            conversation_id: first.conversation.key(),
            subject: "drn:whatsapp:number::15557654321".into(),
            via: dekopon_agent::CancelVia::StopReply,
        };
        assert!(!collector.cancel(&request));
        request.subject = first.subject.name().canonical();
        assert!(collector.cancel(&request));
        assert_eq!(collector.deadline(), None);
        assert!(matches!(
            collector.offer(route("a"), first),
            Offered::Pending
        ));
        collector.shutdown();
        assert!(
            collector
                .take_due(Instant::now() + Duration::from_secs(60))
                .is_empty()
        );
    }
}
