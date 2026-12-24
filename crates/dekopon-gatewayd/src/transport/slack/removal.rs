use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use dekopon_concurrency::Mutex;
use dekopon_telemetry::TraceContextParts;
use reqwest::{RequestBuilder, StatusCode};
use serde_json::Value;
use tokio::{runtime::Handle, sync::oneshot, task::JoinSet, time::Instant};
use tracing::{Instrument as _, Span, instrument::WithSubscriber as _};

use super::{
    LIVENESS_REQUEST_TIMEOUT, PROGRESS_MIN_EDIT_INTERVAL, Tracked, check_ok, request, retry_after,
};
use crate::transport::{TransportError, request_failed};

const MAX_SECOND_TRIES: usize = 64;
// Slack allows one app about 50 edits a minute in a workspace; this shares out 40.
const EDIT_SHARE: Duration = Duration::from_millis(1500);

#[derive(Default)]
pub(super) struct WorkingCards(Arc<AtomicU32>);

impl WorkingCards {
    pub(super) fn join(&self) -> WorkingCard {
        self.0.fetch_add(1, Ordering::Relaxed);
        WorkingCard(Arc::clone(&self.0))
    }
}

pub(crate) struct WorkingCard(Arc<AtomicU32>);

impl WorkingCard {
    pub(crate) fn pace(&self) -> Duration {
        (EDIT_SHARE * self.0.load(Ordering::Relaxed)).max(PROGRESS_MIN_EDIT_INTERVAL)
    }
}

impl Drop for WorkingCard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(super) struct Pauses(Mutex<HashMap<String, Instant>>);

impl Pauses {
    pub(super) fn new() -> Self {
        Self(Mutex::new("slack.pauses", HashMap::new()))
    }

    pub(super) fn until(&self, method: &str) -> Option<Instant> {
        let until = *self.0.lock().get(method)?;
        (until > Instant::now()).then_some(until)
    }

    pub(super) fn begin(&self, method: &str, refused: &request::Answer) {
        let wait = retry_after(refused.headers());
        let asked = Instant::now() + wait;
        self.0
            .lock()
            .entry(method.to_owned())
            .and_modify(|until| *until = asked.max(*until))
            .or_insert(asked);
        refused.span().in_scope(|| {
            dekopon_core::warn_event!(
                event: "gateway_slack_cooldown_started",
                class: "rate-limited",
                slack.method = method,
                cooldown_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX)
            );
        });
    }

    pub(super) async fn call(
        &self,
        method: &str,
        request: RequestBuilder,
    ) -> Result<Value, TransportError> {
        if self.until(method).is_some() {
            return Err(TransportError::ProgressCooldown);
        }
        let response = request::send(method, LIVENESS_REQUEST_TIMEOUT, request)
            .await
            .map_err(request_failed)?;
        if response.status() == StatusCode::TOO_MANY_REQUESTS {
            self.begin(method, &response);
            return Err(TransportError::Service {
                code: "ratelimited".into(),
            });
        }
        check_ok(response).await
    }
}

// A mark a later turn may want on the screen again, which a second try must then leave there.
pub(super) struct Mark {
    pub(super) shown: Arc<Mutex<Tracked<()>>>,
    pub(super) key: String,
}

struct SecondTry {
    pauses: Arc<Pauses>,
    method: &'static str,
    request: RequestBuilder,
    mark: Option<Mark>,
    trace: Option<TraceContextParts>,
}

impl SecondTry {
    async fn run(self) {
        while let Some(until) = self.pauses.until(self.method) {
            tokio::time::sleep_until(until).await;
        }
        if let Some(mark) = &self.mark
            && mark.shown.lock().get(&mark.key).is_some()
        {
            return;
        }
        // A local parent would hold the finished turn's span open until this ends.
        let span = tracing::info_span!(
            parent: None,
            "slack.second_try",
            slack.method = self.method,
        );
        join_trace(&span, self.trace);
        async {
            if let Err(error) = self.pauses.call(self.method, self.request).await
                && !already_gone(&error)
            {
                dekopon_core::warn_event!(
                    event: "gateway_slack_mark_left",
                    class: error.category(),
                    error: &error,
                    slack.method = self.method
                );
            }
        }
        .instrument(span)
        .await;
    }
}

fn join_trace(span: &Span, trace: Option<TraceContextParts>) {
    if let Some(trace) = trace
        && let Err(error) = dekopon_telemetry::parent_remote(span, trace)
    {
        tracing::debug!(
            event = "gateway_slack_second_try_trace_parent_ignored",
            error = %error,
            "gateway.slack.second_try.trace.parent.ignored"
        );
    }
}

// Stopping a stream sets the agent's session to active, so while the turn works the stop says so.
pub(super) struct StreamRemoval {
    pub(super) stop_working: RequestBuilder,
    pub(super) stop: RequestBuilder,
    pub(super) delete: RequestBuilder,
    pub(super) working: Mark,
}

impl StreamRemoval {
    async fn run(self, pauses: Arc<Pauses>) -> Result<(), TransportError> {
        let stop = || {
            if self.working.shown.lock().get(&self.working.key).is_some() {
                &self.stop_working
            } else {
                &self.stop
            }
        };
        if let Err(error) = twice(&pauses, "chat.stopStream", stop).await {
            tracing::debug!(
                event = "gateway_slack_stream_stop_failed",
                category = error.category(),
                "gateway.slack.stream.stop.failed"
            );
        }
        match twice(&pauses, "chat.delete", || &self.delete).await {
            Err(error) if !already_gone(&error) => {
                dekopon_core::warn_event!(
                    event: "gateway_slack_mark_left",
                    class: error.category(),
                    error: &error,
                    slack.method = "chat.delete"
                );
                Err(error)
            }
            Ok(()) | Err(_) => Ok(()),
        }
    }
}

async fn twice<'a>(
    pauses: &Pauses,
    method: &'static str,
    request: impl Fn() -> &'a RequestBuilder,
) -> Result<(), TransportError> {
    let mut again = true;
    loop {
        while let Some(until) = pauses.until(method) {
            tokio::time::sleep_until(until).await;
        }
        let request = request().try_clone().ok_or(TransportError::Response)?;
        match pauses.call(method, request).await {
            Err(error) if again && worth_a_second_try(&error) => again = false,
            called => return called.map(|_| ()),
        }
    }
}

// Spawns its second try when dropped unsettled, since a caller's deadline drops the first one.
struct FirstTry<'a> {
    removals: &'a Removals,
    runtime: Handle,
    second: Option<SecondTry>,
}

impl Drop for FirstTry<'_> {
    fn drop(&mut self) {
        if let Some(second) = self.second.take() {
            self.removals
                .spawn(second.method, second.run(), &self.runtime);
        }
    }
}

// The tasks hold none of the driver, so dropping the driver ends them.
pub(super) struct Removals(Mutex<JoinSet<()>>);

impl Removals {
    pub(super) fn new() -> Self {
        Self(Mutex::new("slack.removals", JoinSet::new()))
    }

    pub(super) async fn call(
        &self,
        pauses: &Arc<Pauses>,
        method: &'static str,
        request: RequestBuilder,
        mark: Option<Mark>,
        again: Again,
    ) -> Result<(), TransportError> {
        let mut first = FirstTry {
            removals: self,
            runtime: Handle::current(),
            second: request.try_clone().map(|request| SecondTry {
                pauses: Arc::clone(pauses),
                method,
                request,
                mark,
                trace: dekopon_telemetry::current_trace_context(),
            }),
        };
        let called = pauses.call(method, request).await;
        if !called.as_ref().is_err_and(|error| again.after(error)) {
            first.second = None;
        }
        called.map(|_| ())
    }

    pub(super) fn withdraw(
        &self,
        pauses: &Arc<Pauses>,
        removal: StreamRemoval,
    ) -> oneshot::Receiver<Result<(), TransportError>> {
        let (removed, done) = oneshot::channel();
        let span = tracing::info_span!(parent: None, "slack.stream_removal");
        join_trace(&span, dekopon_telemetry::current_trace_context());
        let run = removal.run(Arc::clone(pauses));
        let run = async move {
            if removed.send(run.await).is_err() {
                tracing::debug!(
                    event = "gateway_slack_stream_removal_unobserved",
                    "gateway.slack.stream.removal.unobserved"
                );
            }
        };
        self.spawn("chat.delete", run.instrument(span), &Handle::current());
        done
    }

    fn spawn(
        &self,
        method: &'static str,
        task: impl Future<Output = ()> + Send + 'static,
        runtime: &Handle,
    ) {
        let mut tasks = self.0.lock();
        while let Some(ended) = tasks.try_join_next() {
            if let Err(error) = ended {
                dekopon_core::error_event!(
                    event: "gateway_slack_second_try_failed",
                    class: dekopon_core::TaskOutcome::from_join_error(error).category()
                );
            }
        }
        if tasks.len() >= MAX_SECOND_TRIES {
            dekopon_core::warn_event!(
                event: "gateway_slack_mark_left",
                class: "full",
                slack.method = method
            );
            return;
        }
        tasks.spawn_on(task.with_current_subscriber(), runtime);
    }
}

#[derive(Clone, Copy)]
pub(super) enum Again {
    AfterThrottleOrTimeout,
    AfterAnyRefusal,
}

impl Again {
    fn after(self, error: &TransportError) -> bool {
        match self {
            Self::AfterThrottleOrTimeout => worth_a_second_try(error),
            Self::AfterAnyRefusal => !already_gone(error),
        }
    }
}

pub(super) fn worth_a_second_try(error: &TransportError) -> bool {
    if let TransportError::Service { code } = error {
        code == "ratelimited"
    } else {
        timed_out(error) || matches!(error, TransportError::ProgressCooldown)
    }
}

pub(super) fn timed_out(error: &TransportError) -> bool {
    matches!(
        error,
        TransportError::Request(source)
            if source
                .downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_timeout)
    )
}

pub(super) fn already_gone(error: &TransportError) -> bool {
    matches!(
        error,
        TransportError::Service { code }
            if matches!(code.as_str(), "no_reaction" | "message_not_found")
    )
}
