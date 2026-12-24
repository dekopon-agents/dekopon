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
    INBOUND_BUFFER, cancel_session,
    collection::{Collector, disposition},
    config::GithubEvent,
    follow, observe_session,
    restart::{self, Arrival, Kept, Unsaved},
    store::{DurableStore, StoreFailed},
    transport::{InboundMessage, MessageId, OwnerStop, Status, TransportEvent, github::Acked},
    via_label, wake,
};

const LAST_READS: Duration = Duration::from_secs(2);

// Dropping this ends the working signs still being sent, so they never lengthen a stop.
pub(super) struct Stopping {
    pub(super) store: Option<Arc<DurableStore>>,
    pub(super) receiver: dekopon_concurrency::Receiver<TransportEvent>,
    pub(super) sessions: JoinSet<()>,
    pub(super) controls: JoinSet<()>,
    pub(super) ticks: JoinSet<wake::TickEnd>,
    pub(super) signs: JoinSet<()>,
    pub(super) collector: Collector,
    pub(super) follow_pending: follow::Debounce,
    pub(super) arrived: usize,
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
        collector: &mut Collector,
        follow_pending: &mut follow::Debounce,
        event: TransportEvent,
    ) -> Option<Arrival> {
        match event {
            TransportEvent::Connected { name, identity } => {
                Arc::make_mut(&mut self.identities).insert(name, identity);
            }
            TransportEvent::Message(message) => return Some(Arrival::Message(message, None)),
            TransportEvent::Unacknowledged(message, kept) => {
                return Some(Arrival::Message(message, Some(kept)));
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
            TransportEvent::CancelRequested(request) => {
                self.cancel_questions(controls, &request, OwnerStop::All);
                let saved_dropped = self.restart.cancel(&request, OwnerStop::All);
                if collector.cancel(&request) || saved_dropped {
                    tracing::info!(
                        event = "gateway_input_stop_requested",
                        transport = %request.transport,
                        via = via_label(request.via),
                        "gateway.input.stop.requested"
                    );
                }
                cancel_session(&self.runner, &request);
            }
        }
        None
    }

    pub(super) fn start(
        &self,
        sessions: &mut JoinSet<()>,
        controls: &mut JoinSet<()>,
        collector: &mut Collector,
        follow_pending: &mut follow::Debounce,
        arrival: Arrival,
    ) {
        match arrival {
            Arrival::Message(message, kept) => {
                let received = message.receive_span.clone();
                received.in_scope(|| {
                    self.dispatch_group_stop(controls, &message);
                    self.dispatch(sessions, collector, follow_pending, *message);
                });
                answer(kept, Kept::Done);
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

    pub(super) fn has_room(&self, message: &InboundMessage) -> bool {
        // A subscribed event needs its conversation to itself before it can become a wake.
        let subscribed = match (&self.runner.wakes, &message.message_id) {
            (Some(store), MessageId::Github(batch))
                if batch.lead().event == GithubEvent::PullRequest =>
            {
                self.active
                    .load()
                    .routes
                    .route(message)
                    .is_some_and(|route| store.matches_subscription(&route.agent, batch.lead()))
            }
            _ => false,
        };
        if subscribed {
            self.runner.gate.is_free(message)
        } else {
            self.runner.gate.has_room(message)
        }
    }

    pub(super) fn begin_stop(&self, stopping: &mut Stopping, grace: Duration) {
        tracing::info!(
            event = "gateway_stopping",
            session.count = stopping.sessions.len(),
            grace_ms = u64::try_from(grace.as_millis()).unwrap_or(u64::MAX),
            "gateway.stopping"
        );
        if stopping.store.is_some() {
            self.restart.listeners.close_unsaved();
            self.restart.intake().stop();
        } else {
            self.restart.listeners.close();
        }
    }

    pub(super) async fn save_waiting(
        &self,
        stopping: &mut Stopping,
        finished: Option<dekopon_concurrency::Receiver<restart::Row>>,
    ) {
        let mut taken_up = Vec::new();
        if let Some(mut finished) = finished {
            while let Ok(row) = finished.try_recv() {
                taken_up.push(row);
            }
        }
        if let Some(store) = stopping.store.clone()
            && restart::forget(&store, taken_up).await == Err(StoreFailed)
        {
            self.stop_saving(stopping);
        }
        let waiting = self
            .restart
            .take_ready()
            .into_iter()
            .chain(stopping.collector.take_all())
            .chain(stopping.follow_pending.take_all());
        for message in waiting {
            // What isn't saved is logged where the save was refused.
            self.save(stopping, message).await;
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
                // A tick that fires here has already retired its row, so its wake must still start.
                Some(result) = stopping.ticks.join_next() => {
                    if let Some(fired) = observe_tick(result) {
                        self.start_wake(&mut stopping.sessions, fired);
                    }
                }
                Some(result) = stopping.sessions.join_next() => observe_session(result),
                Some(result) = stopping.controls.join_next() => observe_session(result),
                Some(event) = stopping.receiver.recv(), if stopping.store.is_some() => {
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
        while let Some(result) = stopping.ticks.join_next().await {
            if let Some(fired) = observe_tick(result) {
                self.start_wake(&mut stopping.sessions, fired);
            }
        }
        while let Some(result) = stopping.sessions.join_next().await {
            observe_session(result);
        }
    }

    pub(super) async fn stop_listening(&mut self, stopping: &mut Stopping, deadline: Instant) {
        if stopping.store.is_none() {
            self.report_saved();
            return;
        }
        let intake = self.restart.intake().clone();
        let quiet = intake.quiet();
        tokio::pin!(quiet);
        let until = deadline.min(Instant::now() + LAST_READS);
        loop {
            tokio::select! {
                biased;
                Some(event) = stopping.receiver.recv() => self.keep(stopping, event).await,
                () = &mut quiet => break,
                () = sleep_until(until) => break,
            }
        }
        self.restart.listeners.close();
        while let Ok(event) = stopping.receiver.try_recv() {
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
        let arrival = self.control(
            &mut stopping.sessions,
            &mut stopping.controls,
            &mut stopping.collector,
            &mut stopping.follow_pending,
            event,
        );
        match arrival {
            None => {}
            Some(Arrival::Message(message, kept)) => {
                let received = message.receive_span.clone();
                let screened = received.in_scope(|| {
                    self.dispatch_group_stop(&mut stopping.controls, &message);
                    self.screen(
                        &mut stopping.sessions,
                        &mut stopping.collector,
                        &mut stopping.follow_pending,
                        *message,
                    )
                });
                let outcome = match screened {
                    Some(screened) => self.save_arrival(stopping, screened.into_message()).await,
                    None => Kept::Done,
                };
                answer(kept, outcome);
            }
            Some(Arrival::Late(late)) => {
                if let Err(late) = self.runner.gate.enrich(late) {
                    if self.restart.holds(&late) {
                        // The message it belongs to is saved and stays answerable without it.
                        self.save_arrival(stopping, *late).await;
                    } else {
                        late.unheld();
                    }
                }
            }
            Some(Arrival::Delivery(message, ticket)) => {
                if !self.lists_github(&self.active.load(), &message) {
                    ticket.answer(Acked::Ignored);
                    return;
                }
                ticket.answer(match self.save_arrival(stopping, *message).await {
                    Kept::Done => Acked::Queued,
                    Kept::NotSaved => Acked::Busy,
                });
            }
            Some(Arrival::Due(message)) => {
                self.save(stopping, *message).await;
            }
            Some(Arrival::Question(press)) => disposition(&press.received, "shutdown"),
        }
        self.forget_dropped(stopping).await;
    }

    async fn save_arrival(&self, stopping: &mut Stopping, message: InboundMessage) -> Kept {
        if stopping.arrived == INBOUND_BUFFER {
            dekopon_core::warn_event!(event: "gateway_saving_stopped", class: "full");
            self.stop_saving(stopping);
        }
        stopping.arrived += 1;
        self.save(stopping, message).await
    }

    async fn save(&self, stopping: &mut Stopping, message: InboundMessage) -> Kept {
        let received = message.receive_span.clone();
        let Some(store) = stopping.store.clone() else {
            disposition(&received, "shutdown");
            return Kept::NotSaved;
        };
        let sign = self.sign(&message, Status::Working);
        match self.restart.save(&store, message).await {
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

    async fn forget_dropped(&self, stopping: &mut Stopping) {
        let dropped = self.restart.take_dropped();
        let Some(store) = stopping.store.clone() else {
            return;
        };
        if restart::forget_held(&store, &dropped).await == Err(StoreFailed) {
            self.stop_saving(stopping);
        }
        for held in &dropped {
            stopping.signs.spawn(self.sign(&held.message, Status::Idle));
        }
    }

    fn stop_saving(&self, stopping: &mut Stopping) {
        stopping.store = None;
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

fn answer(kept: Option<tokio::sync::oneshot::Sender<Kept>>, outcome: Kept) {
    if let Some(kept) = kept
        && kept.send(outcome).is_err()
    {
        tracing::debug!(event = "gateway_saved_unread", "gateway.saved.unread");
    }
}
