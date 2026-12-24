use std::{collections::HashMap, sync::Arc};

use dekopon_concurrency::Mutex;
use dekopon_telemetry::TraceContextParts;
use reqwest::{RequestBuilder, StatusCode};
use serde_json::Value;
use tokio::{runtime::Handle, task::JoinSet, time::Instant};
use tracing::{Instrument as _, instrument::WithSubscriber as _};

use super::{LIVENESS_REQUEST_TIMEOUT, Tracked, check_ok, request, retry_after};
use crate::transport::{TransportError, request_failed};

const MAX_SECOND_TRIES: usize = 64;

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
        if let Some(trace) = self.trace
            && let Err(error) = dekopon_telemetry::parent_remote(&span, trace)
        {
            tracing::debug!(
                event = "gateway_slack_second_try_trace_parent_ignored",
                error = %error,
                "gateway.slack.second_try.trace.parent.ignored"
            );
        }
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

// Spawns its second try when dropped unsettled, since a caller's deadline drops the first one.
struct FirstTry<'a> {
    removals: &'a Removals,
    runtime: Handle,
    second: Option<SecondTry>,
}

impl Drop for FirstTry<'_> {
    fn drop(&mut self) {
        if let Some(second) = self.second.take() {
            self.removals.spawn(second, &self.runtime);
        }
    }
}

// The tasks hold none of the driver, so dropping the driver ends them.
pub(super) struct Removals(Mutex<JoinSet<()>>);

impl Removals {
    pub(super) fn new() -> Self {
        Self(Mutex::new("slack.removals", JoinSet::new()))
    }

    pub(super) async fn remove(
        &self,
        pauses: &Arc<Pauses>,
        method: &'static str,
        request: RequestBuilder,
        mark: Option<Mark>,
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
        let removed = pauses.call(method, request).await;
        if !removed.as_ref().is_err_and(worth_a_second_try) {
            first.second = None;
        }
        removed.map(|_| ())
    }

    fn spawn(&self, second: SecondTry, runtime: &Handle) {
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
                slack.method = second.method
            );
            return;
        }
        tasks.spawn_on(second.run().with_current_subscriber(), runtime);
    }
}

fn worth_a_second_try(error: &TransportError) -> bool {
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

fn already_gone(error: &TransportError) -> bool {
    matches!(
        error,
        TransportError::Service { code }
            if matches!(code.as_str(), "no_reaction" | "message_not_found")
    )
}
