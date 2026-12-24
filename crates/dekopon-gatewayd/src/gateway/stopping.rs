use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

use dekopon_broker_protocol::ConversationKind;
use tokio::{
    task::JoinSet,
    time::{Instant, sleep_until},
};

use super::{Gateway, observe_tick};
use crate::{
    collection::disposition,
    follow, observe_session,
    restart::{Arrival, Kept, Listening, Row, Saving, Unsaved, finished_row},
    store::StoreFailed,
    transport::{InboundMessage, MessageId, Status, TransportEvent, github::Acked},
    wake,
};

// Dropping this ends the working signs still being sent, so they never lengthen a stop.
pub(super) struct Stopping {
    pub(super) saving: Option<Saving>,
    pub(super) receiver: dekopon_concurrency::Receiver<TransportEvent>,
    pub(super) sessions: JoinSet<()>,
    pub(super) controls: JoinSet<()>,
    pub(super) ticks: JoinSet<wake::TickEnd>,
    pub(super) signs: JoinSet<()>,
    pub(super) follow_pending: follow::Debounce,
    pub(super) finished: Option<dekopon_concurrency::Receiver<Row>>,
}

#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TurnsEnd {
    Ended,
    TimeUp,
}

impl Gateway {
    pub(super) fn control(
        &mut self,
        sessions: &mut JoinSet<()>,
        controls: &mut JoinSet<()>,
        follow_pending: &mut follow::Debounce,
        event: TransportEvent,
    ) -> Option<Arrival> {
        match event {
            TransportEvent::Connected { name, identity } => {
                Arc::make_mut(&mut self.identities).insert(name, identity);
            }
            TransportEvent::Message(message) => return Some(Arrival::Message(message)),
            TransportEvent::Unacknowledged(event, _) => {
                return self.control(sessions, controls, follow_pending, *event);
            }
            TransportEvent::LateForward(late) => return Some(Arrival::Late(late)),
            TransportEvent::Delivery(message, ticket) => {
                return Some(Arrival::Delivery(message, ticket));
            }
            TransportEvent::Question(press) => return Some(Arrival::Question(press)),
            TransportEvent::FollowLeave {
                transport,
                conversation,
                subject,
                invitation,
                private_thread,
                received,
            } => {
                let generation = self.active.load();
                for route in generation.routes.follow_routes(&transport, &conversation) {
                    received.in_scope(|| {
                        if conversation.kind == ConversationKind::GroupDirectMessage
                            || private_thread
                        {
                            self.stop_group_follow(
                                controls,
                                route,
                                &conversation,
                                &subject,
                                (invitation, follow::LeaveCause::Reaction, None),
                            );
                        } else {
                            self.leave_follow(
                                sessions,
                                follow_pending,
                                route.follow_key(&conversation),
                                route.route_index,
                                follow::LeaveCause::Reaction,
                            );
                        }
                    });
                }
            }
            TransportEvent::CancelRequested(request) => self.stop_by_button(controls, &request),
        }
        None
    }

    pub(super) fn start(
        &self,
        sessions: &mut JoinSet<()>,
        controls: &mut JoinSet<()>,
        follow_pending: &mut follow::Debounce,
        arrival: Arrival,
    ) {
        match arrival {
            Arrival::Message(message) => {
                let received = message.receive_span.clone();
                received.in_scope(|| {
                    self.dispatch_group_stop(controls, &message);
                    self.dispatch(sessions, follow_pending, *message);
                });
            }
            Arrival::Late(late) => {
                if let Err(late) = self.runner.gate.enrich(late) {
                    late.unheld();
                }
            }
            Arrival::Delivery(message, ticket) => {
                let received = message.receive_span.clone();
                received.in_scope(|| self.dispatch_delivery(sessions, *message, ticket));
            }
            Arrival::Due(message) => self.start_due(sessions, follow_pending, *message),
            Arrival::Question(press) => {
                let Some(driver) = self.drivers.get(&press.transport).cloned() else {
                    return;
                };
                let Some(slack) = driver.slack() else {
                    return;
                };
                let received = press.received.clone();
                let generation = self.active.load();
                if let Some(resolution) = slack.answer_question(*press, &generation.routes) {
                    let driver = Arc::clone(&driver);
                    let edit = resolution.edit;
                    controls.spawn(tracing::Instrument::instrument(
                        async move {
                            if let Some(slack) = driver.slack() {
                                slack.close_question(edit).await;
                            }
                        },
                        received.clone(),
                    ));
                    if let Some(message) = resolution.message {
                        received.in_scope(|| self.start_session(sessions, &generation, message));
                    }
                }
            }
        }
    }

    pub(super) fn start_due(
        &self,
        sessions: &mut JoinSet<()>,
        follow_pending: &mut follow::Debounce,
        message: InboundMessage,
    ) {
        let generation = self.active.load();
        if !matches!(message.message_id, MessageId::Follow(..)) {
            self.start_session(sessions, &generation, message);
            return;
        }
        if let Some(route) = generation.routes.route(&message)
            && route.supports_follow(&message.conversation)
            && let Some(table) = self.runner.follow.as_ref()
        {
            let key = route.follow_key(&message.conversation);
            match table.ticket(&key, SystemTime::now()) {
                ticket @ follow::FollowTicket::Active { .. } => {
                    if ticket.admits(&message.message_id) {
                        self.start_session(sessions, &generation, message);
                    }
                }
                follow::FollowTicket::Lapsed => message.receive_span.in_scope(|| {
                    self.leave_follow(
                        sessions,
                        follow_pending,
                        key,
                        route.route_index,
                        follow::LeaveCause::Lapse,
                    );
                }),
                follow::FollowTicket::Absent => {}
            }
        }
    }

    pub(super) fn begin_stop(&self, stopping: &mut Stopping, grace: Duration) {
        tracing::info!(
            event = "gateway_stopping",
            session.count = stopping.sessions.len(),
            grace_ms = u64::try_from(grace.as_millis()).unwrap_or(u64::MAX),
            "gateway.stopping"
        );
        if stopping.saving.is_some() {
            self.restart.listeners.close_unsaved();
            self.restart.intake().stop();
            // Closing the line tells whoever still waits in it to send their message again.
            self.runner.gate.begin_withholding();
        } else {
            self.restart.listeners.close();
        }
        self.runner.gate.close_line();
    }

    pub(super) async fn save_waiting(&self, stopping: &mut Stopping) {
        self.save_withheld(stopping).await;
        let waiting = self
            .restart
            .take_ready()
            .into_iter()
            .chain(stopping.follow_pending.take_all());
        for message in waiting {
            // What isn't saved is logged where the save was refused.
            self.save(stopping, message).await;
        }
    }

    pub(super) async fn save_withheld(&self, stopping: &mut Stopping) {
        if stopping.saving.is_none() {
            return;
        }
        for arrival in self.runner.gate.take_withheld() {
            self.keep_arrival(stopping, arrival).await;
        }
    }

    pub(super) async fn turns_end(&mut self, stopping: &mut Stopping, until: Instant) -> TurnsEnd {
        loop {
            if stopping.ticks.is_empty()
                && stopping.sessions.is_empty()
                && stopping.controls.is_empty()
            {
                return TurnsEnd::Ended;
            }
            tokio::select! {
                biased;
                () = sleep_until(until) => return TurnsEnd::TimeUp,
                // The store keeps a fired wake pending and offers it again at the next start.
                Some(result) = stopping.ticks.join_next() => drop(observe_tick(result)),
                Some(result) = stopping.sessions.join_next() => {
                    observe_session(result);
                    self.save_withheld(stopping).await;
                }
                Some(result) = stopping.controls.join_next() => observe_session(result),
                Some(row) = finished_row(&mut stopping.finished), if stopping.saving.is_some() => {
                    self.forget(stopping, row).await;
                }
                Some(event) = stopping.receiver.recv(), if stopping.saving.is_some() => {
                    self.keep(stopping, event).await;
                }
            }
        }
    }

    pub(super) async fn abandon_turns(&self, stopping: &mut Stopping) {
        dekopon_core::warn_event!(
            event: "gateway_sessions_abandoned",
            class: "shutdown-timeout"
        );
        stopping.sessions.abort_all();
        stopping.controls.abort_all();
        while let Some(result) = stopping.controls.join_next().await {
            observe_session(result);
        }
        while let Some(result) = stopping.sessions.join_next().await {
            observe_session(result);
        }
    }

    pub(super) async fn stop_listening(&mut self, stopping: &mut Stopping, deadline: Instant) {
        let intake = self.restart.intake().clone();
        let quiet = intake.quiet();
        tokio::pin!(quiet);
        while stopping.saving.is_some() {
            tokio::select! {
                biased;
                () = sleep_until(deadline) => break,
                Some(row) = finished_row(&mut stopping.finished) => {
                    self.forget(stopping, row).await;
                }
                Some(event) = stopping.receiver.recv() => self.keep(stopping, event).await,
                () = &mut quiet => break,
            }
        }
        self.restart.listeners.close();
        // A reader can hand over its last message between the queue's look and the readers' one.
        while Instant::now() < deadline
            && let Ok(event) = stopping.receiver.try_recv()
        {
            self.keep(stopping, event).await;
        }
        self.report_saved();
    }

    fn report_saved(&self) {
        let saved = self.restart.held();
        if saved > 0 {
            tracing::info!(
                event = "gateway_messages_saved",
                message.count = saved,
                "gateway.messages.saved"
            );
        }
    }

    async fn keep(&mut self, stopping: &mut Stopping, event: TransportEvent) {
        let (event, kept) = event.take_receipt();
        let arrival = self.control(
            &mut stopping.sessions,
            &mut stopping.controls,
            &mut stopping.follow_pending,
            event,
        );
        let saved = match arrival {
            Some(arrival) => self.keep_arrival(stopping, arrival).await,
            None => Kept::Done,
        };
        // A stop is acknowledged only once no saved message it ended can run again.
        let forgotten = self.forget_dropped(stopping).await;
        answer(
            kept,
            match (saved, forgotten) {
                (Kept::Done, Kept::Done) => Kept::Done,
                (Kept::NotSaved, _) | (_, Kept::NotSaved) => Kept::NotSaved,
            },
        );
    }

    async fn keep_arrival(&self, stopping: &mut Stopping, arrival: Arrival) -> Kept {
        match arrival {
            Arrival::Message(message) => {
                let received = message.receive_span.clone();
                let screened = received.in_scope(|| {
                    self.dispatch_group_stop(&mut stopping.controls, &message);
                    self.screen(
                        &mut stopping.sessions,
                        &mut stopping.follow_pending,
                        *message,
                    )
                });
                match screened {
                    Some(screened) => self.save(stopping, screened.into_message()).await,
                    None => Kept::Done,
                }
            }
            Arrival::Late(late) => match self.runner.gate.enrich(late) {
                Ok(()) => Kept::Done,
                // The message it belongs to is saved and stays answerable without it.
                Err(late) if self.restart.holds(&late) => self.save(stopping, *late).await,
                Err(late) => {
                    late.unheld();
                    Kept::Done
                }
            },
            Arrival::Delivery(message, ticket) => {
                if !self.lists_github(&self.active.load(), &message) {
                    ticket.answer(Acked::Ignored);
                    return Kept::Done;
                }
                let saved = self.save(stopping, *message).await;
                ticket.answer(match saved {
                    Kept::Done => Acked::Queued,
                    Kept::NotSaved => Acked::Busy,
                });
                saved
            }
            Arrival::Due(message) => self.save(stopping, *message).await,
            Arrival::Question(press) => {
                disposition(&press.received, "shutdown");
                Kept::Done
            }
        }
    }

    async fn save(&self, stopping: &mut Stopping, message: InboundMessage) -> Kept {
        let received = message.receive_span.clone();
        let Some(saving) = &stopping.saving else {
            disposition(&received, "shutdown");
            return Kept::NotSaved;
        };
        let sign = self.sign(&message, Status::Working);
        let listening = self.listening(&message);
        match self.restart.save(saving, message, listening).await {
            Ok(()) => {
                disposition(&received, "saved");
                stopping.signs.spawn(sign);
                Kept::Done
            }
            Err(unsaved) => {
                disposition(&received, "shutdown");
                match unsaved {
                    Unsaved::NoOriginal => {}
                    Unsaved::Store => self.stop_saving(stopping),
                }
                Kept::NotSaved
            }
        }
    }

    fn listening(&self, message: &InboundMessage) -> Listening {
        let generation = self.active.load();
        Listening {
            follow: generation
                .routes
                .route(message)
                .filter(|route| route.supports_follow(&message.conversation))
                .map(|route| route.follow_key(&message.conversation))
                .and_then(|key| Some((Arc::clone(self.runner.follow.as_ref()?), key))),
            ownership: message.thread_continuation.as_ref().and_then(|thread| {
                let ownership = self.runner.thread_ownership.get(&message.transport)?;
                Some((Arc::clone(ownership), thread.claim.clone()))
            }),
        }
    }

    async fn forget(&self, stopping: &mut Stopping, row: Row) {
        if let Some(saving) = &stopping.saving
            && saving.forget([row]).await == Err(StoreFailed)
        {
            self.stop_saving(stopping);
        }
    }

    async fn forget_dropped(&self, stopping: &mut Stopping) -> Kept {
        let dropped = self.restart.take_dropped();
        if dropped.is_empty() {
            return Kept::Done;
        }
        let Some(saving) = &stopping.saving else {
            return Kept::NotSaved;
        };
        if saving.forget_held(&dropped).await == Err(StoreFailed) {
            self.stop_saving(stopping);
            return Kept::NotSaved;
        }
        for held in &dropped {
            stopping.signs.spawn(self.sign(&held.message, Status::Idle));
        }
        Kept::Done
    }

    fn stop_saving(&self, stopping: &mut Stopping) {
        stopping.saving = None;
        self.restart.listeners.close();
    }

    fn sign(
        &self,
        message: &InboundMessage,
        status: Status,
    ) -> impl Future<Output = ()> + Send + use<> {
        let shown = self
            .active
            .load()
            .routes
            .route(message)
            .and_then(|route| route.indicators.get(&message.conversation.kind).cloned())
            .zip(message.liveness.clone())
            .zip(self.drivers.get(&message.transport).cloned());
        async move {
            if let Some(((resolved, target), driver)) = shown {
                crate::progress::show_status(&*driver, &resolved.settings, &target, status).await;
            }
        }
    }
}

pub(super) fn answer(kept: Option<tokio::sync::oneshot::Sender<Kept>>, outcome: Kept) {
    if let Some(kept) = kept
        && kept.send(outcome).is_err()
    {
        tracing::debug!(event = "gateway_saved_unread", "gateway.saved.unread");
    }
}
