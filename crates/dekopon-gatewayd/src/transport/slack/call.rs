use std::{collections::HashMap, time::Duration};

use dekopon_concurrency::Mutex;
use dekopon_process::CancelSignal;
use reqwest::{RequestBuilder, StatusCode};
use serde_json::Value;
use tokio::time::{Instant, sleep_until};

use super::{
    CONNECT_RETRY_DELAYS, DEFAULT_PROGRESS_COOLDOWN, LIVENESS_REQUEST_TIMEOUT,
    MAX_PROGRESS_COOLDOWN, request, slack_error,
};
use crate::transport::{
    PostFate, TransportError,
    receipt::{Attempt, Sending},
    request_failed,
};

#[derive(Clone, Copy)]
pub(super) enum Manner<'a> {
    Now,
    Wait {
        stop: &'a CancelSignal,
        again: Retry,
    },
}

#[derive(Clone, Copy)]
pub(super) enum Retry {
    Never,
    Throttled,
    // For a new message: also after a connection that never opened.
    Post,
    // Only for a call that is harmless to repeat.
    ThrottledOrUnclear,
}

pub(super) struct Call<'a, 'r> {
    pub(super) method: &'a str,
    pub(super) limit: Duration,
    pub(super) manner: Manner<'a>,
    pub(super) max_bytes: usize,
    pub(super) rate_limit_wait: Option<&'a mut Duration>,
    // Kept current at every await, for a caller whose deadline may drop the call.
    pub(super) sending: Option<&'a mut Sending<'r>>,
}

impl<'a> Call<'a, '_> {
    pub(super) fn now(method: &'a str) -> Self {
        Self {
            method,
            limit: LIVENESS_REQUEST_TIMEOUT,
            manner: Manner::Now,
            max_bytes: usize::MAX,
            rate_limit_wait: None,
            sending: None,
        }
    }

    pub(super) fn waiting(method: &'a str, stop: &'a CancelSignal, again: Retry) -> Self {
        Self {
            manner: Manner::Wait { stop, again },
            ..Self::now(method)
        }
    }
}

#[derive(Debug)]
pub(super) enum Failed {
    Refused {
        error: TransportError,
        needed_scope: Option<String>,
    },
    Unclear(TransportError),
    Paused,
    Stopped,
}

impl Failed {
    pub(super) fn into_parts(self) -> (PostFate, TransportError) {
        match self {
            Self::Refused { error, .. } => (PostFate::Refused, error),
            Self::Unclear(error) => (PostFate::Unconfirmed, error),
            Self::Paused => (PostFate::Refused, TransportError::ProgressCooldown),
            Self::Stopped => (PostFate::Refused, TransportError::AnswerStopped),
        }
    }
}

impl From<Failed> for TransportError {
    fn from(failed: Failed) -> Self {
        failed.into_parts().1
    }
}

enum Tried {
    Done(Value),
    Throttled(Duration),
    Unconnected(TransportError),
    Refused {
        error: TransportError,
        needed_scope: Option<String>,
    },
    Unclear(TransportError),
}

impl Tried {
    const fn attempt(&self) -> Attempt {
        match self {
            Self::Done(_) | Self::Unclear(_) => Attempt::Unconfirmed,
            Self::Throttled(_) | Self::Unconnected(_) | Self::Refused { .. } => Attempt::Held,
        }
    }
}

struct Waiting<'a> {
    started: Instant,
    total: &'a mut Duration,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        *self.total += self.started.elapsed();
    }
}

pub(super) struct Pauses {
    deadlines: Mutex<HashMap<String, Instant>>,
    #[cfg(test)]
    waiting: tokio::sync::Notify,
}

#[cfg(test)]
impl super::SlackReplier {
    pub(crate) async fn waiting_on_pause(&self) {
        self.pauses.waiting.notified().await;
    }
}

impl Pauses {
    pub(super) fn new() -> Self {
        Self {
            deadlines: Mutex::new("slack.pauses", HashMap::new()),
            #[cfg(test)]
            waiting: tokio::sync::Notify::new(),
        }
    }

    pub(super) fn until(&self, method: &str) -> Option<Instant> {
        let until = *self.deadlines.lock().get(method)?;
        (until > Instant::now()).then_some(until)
    }

    // `request` is asked before each try, after any wait; `None` means it is no longer wanted.
    pub(super) async fn send(
        &self,
        call: Call<'_, '_>,
        request: impl Fn() -> Option<RequestBuilder>,
    ) -> Result<Value, Failed> {
        let Call {
            method,
            limit,
            manner,
            max_bytes,
            mut rate_limit_wait,
            mut sending,
        } = call;
        let mut connect_delays = CONNECT_RETRY_DELAYS.iter().enumerate();
        let (mut throttled, mut unclear) = (false, false);
        loop {
            match manner {
                Manner::Now if self.until(method).is_some() => return Err(Failed::Paused),
                Manner::Now => {}
                Manner::Wait { stop, .. } => {
                    while let Some(until) = self.until(method) {
                        let _waiting = rate_limit_wait.as_deref_mut().map(|total| Waiting {
                            started: Instant::now(),
                            total,
                        });
                        #[cfg(test)]
                        self.waiting.notify_one();
                        wait(until, stop).await?;
                    }
                    if stop.is_cancelled() {
                        return Err(Failed::Stopped);
                    }
                }
            }
            let Some(builder) = request() else {
                return Err(Failed::Stopped);
            };
            if let Some(sending) = &mut sending {
                sending.mark(Attempt::Unconfirmed);
            }
            let tried = self.attempt(method, limit, max_bytes, builder).await;
            if !unclear && let Some(sending) = &mut sending {
                sending.mark(tried.attempt());
            }
            let (error, needed_scope) = match (tried, manner) {
                (Tried::Done(body), _) => return Ok(body),
                (
                    Tried::Throttled(pause),
                    Manner::Wait {
                        again: again @ (Retry::Throttled | Retry::Post | Retry::ThrottledOrUnclear),
                        ..
                    },
                ) if !std::mem::replace(&mut throttled, true) => {
                    if let Retry::Post = again {
                        dekopon_core::warn_event!(
                            event: "gateway_reply_rate_limited",
                            class: "rate-limited",
                            transport = "slack",
                            retry_after_seconds = pause.as_secs()
                        );
                    }
                    continue;
                }
                (
                    Tried::Unconnected(error),
                    Manner::Wait {
                        stop,
                        again: Retry::Post,
                    },
                ) => {
                    let Some((retry, delay)) = connect_delays.next() else {
                        return Err(Failed::Refused {
                            error,
                            needed_scope: None,
                        });
                    };
                    dekopon_core::warn_event!(
                        event: "gateway_slack_post_retried",
                        class: "connect",
                        retry = retry + 1,
                        delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)
                    );
                    wait(Instant::now() + *delay, stop).await?;
                    continue;
                }
                (
                    Tried::Unclear(error),
                    Manner::Wait {
                        again: Retry::ThrottledOrUnclear,
                        ..
                    },
                ) if !std::mem::replace(&mut unclear, true) => {
                    dekopon_core::warn_event!(
                        event: "gateway_slack_call_repeated",
                        class: error.category(),
                        error: &error,
                        slack.method = method
                    );
                    continue;
                }
                (Tried::Unclear(error), _) => return Err(Failed::Unclear(error)),
                (Tried::Throttled(_), _) => (
                    TransportError::Service {
                        code: "ratelimited".into(),
                    },
                    None,
                ),
                (Tried::Unconnected(error), _) => (error, None),
                (
                    Tried::Refused {
                        error,
                        needed_scope,
                    },
                    _,
                ) => (error, needed_scope),
            };
            // An earlier try that was lost may have happened, whatever Slack says to this one.
            return Err(if unclear {
                Failed::Unclear(error)
            } else {
                Failed::Refused {
                    error,
                    needed_scope,
                }
            });
        }
    }

    async fn attempt(
        &self,
        method: &str,
        limit: Duration,
        max_bytes: usize,
        builder: RequestBuilder,
    ) -> Tried {
        match request::send(method, limit, builder).await {
            Ok(answer) if answer.status() == StatusCode::TOO_MANY_REQUESTS => {
                Tried::Throttled(self.begin(method, &answer))
            }
            Ok(answer) => judge(answer, max_bytes).await,
            // Only a connection that never opened proves Slack never saw the request.
            Err(error) if error.is_connect() => Tried::Unconnected(request_failed(error)),
            Err(error) => Tried::Unclear(request_failed(error)),
        }
    }

    fn begin(&self, method: &str, refused: &request::Answer) -> Duration {
        let pause = request::requested_wait(refused.headers())
            .unwrap_or(DEFAULT_PROGRESS_COOLDOWN)
            .min(MAX_PROGRESS_COOLDOWN);
        let asked = Instant::now() + pause;
        self.deadlines
            .lock()
            .entry(method.to_owned())
            .and_modify(|until| *until = asked.max(*until))
            .or_insert(asked);
        refused.span().in_scope(|| {
            dekopon_core::warn_event!(
                event: "gateway_slack_cooldown_started",
                class: "rate-limited",
                slack.method = method,
                cooldown_ms = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX)
            );
        });
        pause
    }
}

async fn wait(until: Instant, stop: &CancelSignal) -> Result<(), Failed> {
    tokio::select! {
        biased;
        () = stop.cancelled() => Err(Failed::Stopped),
        () = sleep_until(until) => Ok(()),
    }
}

async fn judge(answer: request::Answer, max_bytes: usize) -> Tried {
    let status = answer.status();
    let read = answer.json(max_bytes).await;
    if !status.is_success() {
        let error = TransportError::Service {
            code: dekopon_core::RemoteText::numbered("http-", i64::from(status.as_u16())),
        };
        return if status.is_client_error() {
            Tried::Refused {
                error,
                needed_scope: None,
            }
        } else {
            Tried::Unclear(error)
        };
    }
    let reply = match read {
        Ok(reply) => reply,
        Err(error) => return Tried::Unclear(error),
    };
    match reply["ok"].as_bool() {
        Some(true) => Tried::Done(reply),
        Some(false) => {
            let code = slack_error(&reply);
            if let Some(messages) = reply["response_metadata"]["messages"].as_array() {
                let said = dekopon_core::RemoteText::new(
                    messages
                        .iter()
                        .map(|message| message.as_str().unwrap_or_default())
                        .collect::<Vec<_>>()
                        .join("\n"),
                );
                dekopon_core::warn_event!(
                    event: "gateway_slack_post_refused",
                    class: "service",
                    slack.error = &*code.logged(),
                    slack.messages = &*said.logged()
                );
            }
            // chat.postMessage documents that these two may have partly succeeded.
            let partly = matches!(code.as_str(), "internal_error" | "fatal_error");
            let error = TransportError::Service { code };
            if partly {
                Tried::Unclear(error)
            } else {
                Tried::Refused {
                    error,
                    needed_scope: reply["needed"]
                        .as_str()
                        .map(str::trim)
                        .filter(|scope| !scope.is_empty())
                        .map(|scope| dekopon_core::bounded_attribute(scope).into_owned()),
                }
            }
        }
        None => Tried::Unclear(TransportError::Response),
    }
}

#[tokio::test(start_paused = true)]
async fn a_post_counts_the_extension_of_a_pause_already_in_progress() {
    let pauses = Pauses::new();
    let method = "chat.postMessage";
    let start = Instant::now();
    let pause_until = |seconds| {
        pauses
            .deadlines
            .lock()
            .insert(method.to_owned(), start + Duration::from_secs(seconds));
    };
    pause_until(3);
    tokio::time::advance(Duration::from_secs(1)).await;
    let stop = CancelSignal::never();
    let mut waited = Duration::ZERO;
    let call = Call {
        rate_limit_wait: Some(&mut waited),
        ..Call::waiting(method, &stop, Retry::Post)
    };
    let (result, ()) = tokio::join!(
        biased;
        pauses.send(call, || None),
        async { pause_until(6) },
    );
    assert!(matches!(result, Err(Failed::Stopped)));
    assert_eq!(waited.as_secs(), 5);
}
