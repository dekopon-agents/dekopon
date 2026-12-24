use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::SystemTime,
};

use dekopon_broker_protocol::{ChatTransportKind, TraceParent};
use dekopon_concurrency::{Mutex, Queue, Receiver, Refuse, Sender, offload};
use dekopon_core::TransportId;
use dekopon_telemetry::TraceContextParts;
use tokio::{
    sync::{oneshot, watch},
    task::AbortHandle,
    time::{Instant, timeout_at},
};

use crate::{
    collection::disposition,
    follow::FollowTable,
    store::{Change, ConversationKey, DurableStore, MessageRow, SavedId, StoreFailed, millis},
    transport::{
        CancelRequest, InboundMessage, MessageId, OwnerStop, ThreadClaim, ThreadOwnership,
        TransportError, TransportEvent, github, receive_span, slack::question::Press,
    },
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Phase {
    Serving,
    Stopping,
}

#[derive(Debug)]
struct Reads {
    phase: Phase,
    open: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct Intake(Arc<watch::Sender<Reads>>);

impl Default for Intake {
    fn default() -> Self {
        Self(Arc::new(watch::Sender::new(Reads {
            phase: Phase::Serving,
            open: 0,
        })))
    }
}

impl Intake {
    // One update takes the phase and counts the read, so a stop either sees this read or is seen by it.
    pub(crate) fn begin(&self) -> Reading {
        let mut phase = Phase::Serving;
        self.0.send_modify(|reads| {
            reads.open += 1;
            phase = reads.phase;
        });
        Reading {
            intake: self.clone(),
            phase,
        }
    }

    pub(crate) fn phase(&self) -> Phase {
        self.0.borrow().phase
    }

    pub(crate) fn stop(&self) {
        self.0.send_modify(|reads| reads.phase = Phase::Stopping);
    }

    pub(crate) async fn quiet(&self) {
        let mut reads = self.0.subscribe();
        // Only a dropped sender ends this early, and `self` holds it.
        drop(reads.wait_for(|reads| reads.open == 0).await);
    }
}

#[must_use = "a read is counted until this is dropped"]
#[derive(Debug)]
pub(crate) struct Reading {
    intake: Intake,
    phase: Phase,
}

impl Reading {
    pub(crate) const fn phase(&self) -> Phase {
        self.phase
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        self.intake.0.send_modify(|reads| reads.open -= 1);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Kept {
    Done,
    NotSaved,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OnStop {
    Close,
    KeepListening,
}

#[derive(Default)]
pub(crate) struct Listeners {
    keeping: Vec<AbortHandle>,
    closing: Vec<AbortHandle>,
}

impl Listeners {
    pub(crate) fn add(&mut self, on_stop: OnStop, reader: AbortHandle) {
        match on_stop {
            OnStop::Close => self.closing.push(reader),
            OnStop::KeepListening => self.keeping.push(reader),
        }
    }

    pub(crate) fn close_unsaved(&self) {
        self.closing.iter().for_each(AbortHandle::abort);
    }

    pub(crate) fn close(&self) {
        self.close_unsaved();
        self.keeping.iter().for_each(AbortHandle::abort);
    }
}

pub(crate) type Row = (ConversationKey, SavedId);

#[derive(Debug)]
struct OpenRow {
    row: Row,
    finished: Sender<Row, Refuse>,
}

impl Drop for OpenRow {
    fn drop(&mut self) {
        // The queue holds every restored row, so a refusal means the gateway has stopped reading
        // it; the row then stays for the next start.
        drop(self.finished.try_send(self.row.clone()));
    }
}

#[derive(Debug)]
struct Frame {
    text: String,
    received_in: Option<TraceContextParts>,
    row: Option<OpenRow>,
}

#[derive(Clone, Debug)]
pub(crate) struct Original(Arc<Frame>);

impl Original {
    pub(crate) fn of(frame: &impl serde::Serialize, received: &tracing::Span) -> Option<Self> {
        match serde_json::to_string(frame) {
            Ok(text) => Some(Self(Arc::new(Frame {
                text,
                received_in: dekopon_telemetry::span_trace_context(received),
                row: None,
            }))),
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "gateway_original_unwritable",
                    class: "json",
                    error: &error
                );
                None
            }
        }
    }

    pub(crate) fn parse<T: serde::de::DeserializeOwned>(&self) -> Result<T, TransportError> {
        serde_json::from_str(&self.0.text).map_err(TransportError::MalformedResponse)
    }

    pub(crate) fn is_restored(&self) -> bool {
        self.0.row.is_some()
    }

    fn record(&self, id: SavedId, saved_at_ms: u64) -> MessageRow {
        MessageRow {
            id,
            saved_at_ms,
            frame: self.0.text.clone(),
            received_in: self.0.received_in.and_then(|parts| {
                TraceParent::new(parts.trace_id, parts.span_id, parts.flags).ok()
            }),
        }
    }
}

pub(crate) struct Saved {
    row: Row,
    record: MessageRow,
    finished: Sender<Row, Refuse>,
}

impl Saved {
    pub(crate) fn open(self, kind: ChatTransportKind) -> (Original, tracing::Span) {
        let received = receive_span(kind);
        let received_in = self.record.received_in.map(|parent| TraceContextParts {
            trace_id: parent.trace_id(),
            span_id: parent.parent_id(),
            flags: parent.flags(),
        });
        if let Some(parts) = received_in
            && let Err(error) = dekopon_telemetry::parent_remote(&received, parts)
        {
            tracing::debug!(event = "gateway_message_trace_unlinked", error = %error, "gateway.message.trace.unlinked");
        }
        let original = Original(Arc::new(Frame {
            text: self.record.frame,
            received_in,
            row: Some(OpenRow {
                row: self.row,
                finished: self.finished,
            }),
        }));
        (original, received)
    }
}

pub(crate) struct Resume {
    intake: Intake,
    saved: BTreeMap<String, VecDeque<Saved>>,
}

impl Resume {
    pub(crate) fn new(
        intake: Intake,
        mut rows: Vec<(ConversationKey, MessageRow)>,
    ) -> (Self, Restart) {
        rows.sort_by_key(|(_, record)| record.id);
        let last = rows.last().map_or_else(SavedId::default, |(_, row)| row.id);
        let (finished, receiver) = Queue::refusing("gateway.restored", rows.len().max(1));
        if !rows.is_empty() {
            tracing::info!(
                event = "gateway_messages_resumed",
                message.count = rows.len(),
                "gateway.messages.resumed"
            );
        }
        let mut saved = BTreeMap::<String, VecDeque<Saved>>::new();
        for (key, record) in rows {
            let Some(transport) = key.transport() else {
                continue;
            };
            saved
                .entry(transport.to_string())
                .or_default()
                .push_back(Saved {
                    row: (key, record.id),
                    record,
                    finished: finished.clone(),
                });
        }
        let restart = Restart {
            intake: intake.clone(),
            listeners: Listeners::default(),
            finished: Some(receiver),
            waiting: Mutex::new(
                "gateway.restart",
                Waiting {
                    last,
                    ..Waiting::default()
                },
            ),
        };
        (Self { intake, saved }, restart)
    }

    pub(crate) const fn intake(&self) -> &Intake {
        &self.intake
    }

    pub(crate) fn saved(&mut self, transport: &str) -> VecDeque<Saved> {
        self.saved.remove(transport).unwrap_or_default()
    }

    pub(crate) fn inbox(&mut self, transport: &str) -> Inbox {
        Inbox {
            intake: self.intake.clone(),
            saved: self.saved(transport),
            ..Inbox::default()
        }
    }
}

#[derive(Default)]
pub(crate) struct Inbox {
    intake: Intake,
    saved: VecDeque<Saved>,
    reading: Option<Reading>,
    unsettled: Vec<oneshot::Receiver<Kept>>,
}

impl Inbox {
    pub(crate) const fn intake(&self) -> &Intake {
        &self.intake
    }

    pub(crate) fn next_saved(&mut self) -> Option<Saved> {
        self.saved.pop_front()
    }

    pub(crate) fn begin(&mut self) -> Phase {
        let reading = self.intake.begin();
        let phase = reading.phase();
        self.reading = Some(reading);
        phase
    }

    pub(crate) fn finish(&mut self) {
        self.reading = None;
        self.unsettled.clear();
    }

    pub(crate) fn hold(&mut self, event: TransportEvent) -> TransportEvent {
        let (kept, settled) = oneshot::channel();
        self.unsettled.push(settled);
        TransportEvent::Unacknowledged(Box::new(event), kept)
    }

    pub(crate) async fn settled(&mut self) -> Kept {
        settled(std::mem::take(&mut self.unsettled)).await
    }
}

pub(crate) async fn settled(messages: Vec<oneshot::Receiver<Kept>>) -> Kept {
    let mut all = Kept::Done;
    for kept in messages {
        match dekopon_concurrency::wait("gateway.saved", kept).await {
            Ok(Kept::Done) => {}
            Ok(Kept::NotSaved) | Err(_) => all = Kept::NotSaved,
        }
    }
    all
}

pub(crate) enum Arrival {
    Message(Box<InboundMessage>),
    Late(Box<InboundMessage>),
    Delivery(Box<InboundMessage>, github::AdmissionTicket),
    Due(Box<InboundMessage>),
    Question(Box<Press>),
}

impl Arrival {
    pub(crate) fn message(&self) -> Option<&InboundMessage> {
        match self {
            Self::Message(message)
            | Self::Late(message)
            | Self::Delivery(message, _)
            | Self::Due(message) => Some(message),
            Self::Question(_) => None,
        }
    }

    fn into_message(self) -> Option<InboundMessage> {
        match self {
            Self::Message(message)
            | Self::Late(message)
            | Self::Delivery(message, _)
            | Self::Due(message) => Some(*message),
            Self::Question(_) => None,
        }
    }

    pub(crate) fn is_restored(&self) -> bool {
        self.message().is_some_and(InboundMessage::is_restored)
    }
}

pub(crate) struct Held {
    rows: Vec<Row>,
    pub(crate) message: InboundMessage,
}

#[derive(Default)]
struct Waiting {
    ready: VecDeque<Arrival>,
    held: Vec<Held>,
    dropped: Vec<Held>,
    last: SavedId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Unsaved {
    NoOriginal,
    Store,
}

pub(crate) struct Restart {
    intake: Intake,
    pub(crate) listeners: Listeners,
    finished: Option<Receiver<Row>>,
    waiting: Mutex<Waiting>,
}

impl Default for Restart {
    fn default() -> Self {
        Resume::new(Intake::default(), Vec::new()).1
    }
}

impl Restart {
    pub(crate) const fn intake(&self) -> &Intake {
        &self.intake
    }

    pub(crate) fn take_finished(&mut self) -> Option<Receiver<Row>> {
        self.finished.take()
    }

    pub(crate) fn queue(&self, arrival: Arrival) {
        self.waiting.lock().ready.push_back(arrival);
    }

    pub(crate) fn next_ready(
        &self,
        has_room: impl FnOnce(&InboundMessage) -> bool,
    ) -> Option<Arrival> {
        let mut waiting = self.waiting.lock();
        waiting
            .ready
            .pop_front_if(|next| next.message().is_none_or(has_room))
    }

    pub(crate) fn take_ready(&self) -> Vec<InboundMessage> {
        std::mem::take(&mut self.waiting.lock().ready)
            .into_iter()
            .filter_map(Arrival::into_message)
            .collect()
    }

    pub(crate) fn held(&self) -> usize {
        let waiting = self.waiting.lock();
        waiting.held.iter().map(|held| held.rows.len()).sum()
    }

    pub(crate) fn take_dropped(&self) -> Vec<Held> {
        std::mem::take(&mut self.waiting.lock().dropped)
    }

    pub(crate) fn holds(&self, late: &InboundMessage) -> bool {
        self.waiting.lock().held.iter().any(|held| {
            same_sender(&held.message, late)
                && held.message.message_id.native_id() == late.message_id.native_id()
        })
    }

    pub(crate) fn cancel(&self, request: &CancelRequest, scope: OwnerStop) -> Vec<InboundMessage> {
        // A followed line belongs to its thread, whose own stop ends the follow it is read under.
        let stopped = |message: &InboundMessage| {
            !matches!(message.message_id, MessageId::Follow(..))
                && message.transport == request.transport
                && scope.includes(message.received_at.into_std(), false)
                && request.is_from(message.subject.name(), &message.conversation)
        };
        let mut waiting = self.waiting.lock();
        let (cancelled, ready): (Vec<_>, Vec<_>) = std::mem::take(&mut waiting.ready)
            .into_iter()
            .partition(|next| next.message().is_some_and(stopped));
        waiting.ready = ready.into();
        let mut cancelled: Vec<_> = cancelled
            .into_iter()
            .filter_map(Arrival::into_message)
            .collect();
        let dropped: Vec<_> = waiting
            .held
            .extract_if(.., |held| stopped(&held.message))
            .collect();
        cancelled.extend(dropped.iter().map(|held| held.message.clone()));
        waiting.dropped.extend(dropped);
        for message in &cancelled {
            disposition(&message.receive_span, "stopped");
        }
        cancelled
    }

    pub(crate) async fn save(
        &self,
        saving: &Saving,
        message: InboundMessage,
        listening: Listening,
    ) -> Result<(), Unsaved> {
        let Ok(transport) = message.transport.parse::<TransportId>() else {
            return Err(Unsaved::NoOriginal);
        };
        if message.originals.is_empty() {
            return Err(Unsaved::NoOriginal);
        }
        let key = ConversationKey::of(&transport, &message.conversation);
        let saved_at_ms = millis(SystemTime::now());
        let mut rows = Vec::with_capacity(message.originals.len());
        let mut changes = Vec::new();
        for original in &message.originals {
            if let Some(open) = &original.0.row {
                rows.push(open.row.clone());
                continue;
            }
            let id = {
                let mut waiting = self.waiting.lock();
                waiting.last = waiting.last.next();
                waiting.last
            };
            changes.push((
                key.clone(),
                Change::PutMessage(original.record(id, saved_at_ms)),
            ));
            rows.push((key.clone(), id));
        }
        let store = Arc::clone(&saving.store);
        saving
            .within(offloaded(move || listening.commit(&store, key, changes)))
            .await
            .map_err(|StoreFailed| Unsaved::Store)?;
        self.waiting.lock().held.push(Held { rows, message });
        Ok(())
    }
}

pub(crate) async fn forget(
    store: &Arc<DurableStore>,
    rows: impl IntoIterator<Item = Row>,
) -> Result<(), StoreFailed> {
    let removals = rows
        .into_iter()
        .map(|(key, id)| (key, Change::RemoveMessage(id)))
        .collect();
    let store = Arc::clone(store);
    offloaded(move || store.commit(removals)).await
}

// A oneShot route keeps these in memory only, and without them the next start would drop a saved
// line that nobody addressed to the agent.
#[derive(Default)]
pub(crate) struct Listening {
    pub(crate) follow: Option<(Arc<FollowTable>, String)>,
    pub(crate) ownership: Option<(Arc<dyn ThreadOwnership>, ThreadClaim)>,
}

impl Listening {
    fn commit(
        self,
        store: &DurableStore,
        key: ConversationKey,
        mut changes: Vec<(ConversationKey, Change)>,
    ) -> Result<(), StoreFailed> {
        if let Some((ownership, claim)) = self.ownership
            && ownership.owns(&claim)
        {
            changes.push((key.clone(), Change::Claim(claim)));
        }
        match self.follow {
            Some((table, follow)) => table.commit_following(store, &follow, key, changes),
            None => store.commit(changes),
        }
    }
}

pub(crate) struct Saving {
    pub(crate) store: Arc<DurableStore>,
    pub(crate) until: Instant,
}

impl Saving {
    async fn within(
        &self,
        write: impl Future<Output = Result<(), StoreFailed>>,
    ) -> Result<(), StoreFailed> {
        match timeout_at(self.until, write).await {
            Ok(committed) => committed,
            Err(_) => {
                dekopon_core::error_event!(
                    event: "gateway_message_save_failed",
                    class: "shutdown-timeout"
                );
                Err(StoreFailed)
            }
        }
    }

    pub(crate) async fn forget(
        &self,
        rows: impl IntoIterator<Item = Row>,
    ) -> Result<(), StoreFailed> {
        self.within(forget(&self.store, rows)).await
    }

    pub(crate) async fn forget_held(&self, held: &[Held]) -> Result<(), StoreFailed> {
        self.forget(held.iter().flat_map(|held| held.rows.clone()))
            .await
    }
}

pub(crate) async fn finished_row(rows: &mut Option<Receiver<Row>>) -> Option<Row> {
    rows.as_mut()?.recv().await
}

async fn offloaded(
    write: impl FnOnce() -> Result<(), StoreFailed> + Send + 'static,
) -> Result<(), StoreFailed> {
    match offload(write).await {
        Ok(committed) => committed,
        Err(error) => {
            dekopon_core::error_event!(
                event: "gateway_message_save_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            );
            Err(StoreFailed)
        }
    }
}

pub(crate) fn unreadable(transport: &str, received: &tracing::Span, error: &TransportError) {
    received.in_scope(|| {
        dekopon_core::warn_event!(
            event: "gateway_messages_dropped",
            class: error.category(),
            error: error,
            transport = %transport
        );
    });
}

fn same_sender(left: &InboundMessage, right: &InboundMessage) -> bool {
    left.transport == right.transport
        && left.subject == right.subject
        && left.conversation == right.conversation
}
