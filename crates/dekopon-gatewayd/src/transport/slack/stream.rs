use std::sync::Arc;

use dekopon_process::CancelSignal;
use serde_json::{Value, json};
use thiserror::Error;
use tokio::{
    sync::{mpsc::error::TrySendError, oneshot},
    time::Instant,
};

use super::{
    DEFAULT_PROGRESS_COOLDOWN, PostFailure, SlackReplier, Tables, TextPosts, answer_blocks,
    call::{Call, Failed, Retry},
    footer_uuid, notification_text,
    removal::{Mark, Removal, StreamRemoval},
};
use crate::transport::{
    LivenessTarget, MessageRef, OutboundReply, PostFate, ReplyTarget, TransportError,
};

#[derive(Debug)]
pub(crate) enum StreamFailure {
    Held(Instant),
    StoppedByReader,
    Closed,
    MayHaveLanded(TransportError),
    Refused(TransportError),
}

pub(super) const STOPPED_BY_USER: &str = "stopped_by_user";

pub(super) struct ReaderStop {
    pub(super) user_id: String,
    pub(super) conversation_id: String,
    pub(super) through: Instant,
}

#[derive(Debug, Error)]
pub(crate) enum StopNotPassedOn {
    #[error("the target is not a Slack thread")]
    OtherChat,
    #[error("too many Stops are waiting")]
    Full,
    #[error("the connection is gone")]
    Closed,
}

impl StopNotPassedOn {
    pub(crate) const fn category(&self) -> &'static str {
        match self {
            Self::OtherChat => "other-chat",
            Self::Full => "full",
            Self::Closed => "closed",
        }
    }
}

impl StreamFailure {
    pub(crate) fn category(&self) -> &'static str {
        match self {
            Self::Held(_) => "rate-limited",
            Self::StoppedByReader => "stopped-by-reader",
            Self::Closed => "closed",
            Self::MayHaveLanded(error) | Self::Refused(error) => error.category(),
        }
    }
}

impl SlackReplier {
    // Slack streams only into a thread, and a classic direct message is answered outside any.
    pub(crate) fn streams_to(target: &LivenessTarget, reply: &ReplyTarget) -> bool {
        matches!(target, LivenessTarget::Slack { .. })
            && matches!(
                reply,
                ReplyTarget::Slack {
                    thread_ts: Some(_),
                    ..
                }
            )
    }

    pub(crate) async fn start_stream(
        &self,
        target: &LivenessTarget,
        text: &str,
    ) -> Result<MessageRef, StreamFailure> {
        let LivenessTarget::Slack {
            channel_id,
            thread_ts,
            initiator_user_id,
            initiator_team_id,
            ..
        } = target
        else {
            return Err(StreamFailure::Refused(TransportError::Response));
        };
        let body = json!({
            "channel": channel_id,
            "thread_ts": thread_ts,
            "recipient_user_id": initiator_user_id,
            "recipient_team_id": initiator_team_id,
            "markdown_text": text,
        });
        let answer = self
            .stream_call(Call::now("chat.startStream"), &body)
            .await?;
        match (answer["channel"].as_str(), answer["ts"].as_str()) {
            (Some(channel), Some(ts))
                if channel == channel_id && super::canonical_timestamp(ts) =>
            {
                Ok(MessageRef {
                    target: target.clone(),
                    id: ts.to_owned(),
                })
            }
            _ => Err(StreamFailure::MayHaveLanded(TransportError::Response)),
        }
    }

    pub(crate) async fn append_stream(
        &self,
        message: &MessageRef,
        text: &str,
    ) -> Result<(), StreamFailure> {
        let mut body = message_body(message).map_err(StreamFailure::Refused)?;
        body["markdown_text"] = json!(text);
        self.stream_call(Call::now("chat.appendStream"), &body)
            .await
            .map(|_| ())
    }

    pub(crate) async fn stop_stream(
        &self,
        message: &MessageRef,
        rest: &str,
    ) -> Result<(), StreamFailure> {
        let mut body = message_body(message).map_err(StreamFailure::Refused)?;
        if !rest.is_empty() {
            body["markdown_text"] = json!(rest);
        }
        if self.shows_working(message) {
            body["session_status"] = json!("processing");
        }
        self.end_call("chat.stopStream", &body).await.map(|_| ())
    }

    pub(crate) fn fits_one_message(&self, reply: &OutboundReply) -> bool {
        let posts = TextPosts {
            driver: self,
            reply,
        };
        !reply.text.trim().is_empty() && posts.fits_a_share()
    }

    // `chat.update` takes the blocks an answer is posted with, so the two look the same.
    pub(crate) async fn finish_stream(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), StreamFailure> {
        let blocks = answer_blocks(
            &reply.text,
            reply.footer.as_ref(),
            Tables::Wrapped,
            footer_uuid,
        )
        .map_err(StreamFailure::Refused)?;
        let body = update_body(message, &reply.text, blocks).map_err(StreamFailure::Refused)?;
        self.end_call("chat.update", &body).await.map(|_| ())
    }

    // Nothing when Slack refuses the edit, so that the caller posts the text as a new message.
    pub(super) async fn replace_kept(
        &self,
        message: &MessageRef,
        text: &str,
        blocks: &Value,
        stop: &CancelSignal,
        sending: &mut super::Sending<'_>,
    ) -> Result<Option<String>, PostFailure> {
        const METHOD: &str = "chat.update";
        let refused = |error| PostFailure::Lost(PostFate::Refused, error);
        let body = update_body(message, text, blocks.clone()).map_err(refused)?;
        let request = self.json_request(METHOD, &body).map_err(refused)?;
        let call = Call {
            sending: Some(sending),
            ..Call::waiting(METHOD, stop, Retry::Throttled)
        };
        match self.pauses.send(call, || request.try_clone()).await {
            Ok(_) => Ok(Some(message.id.clone())),
            Err(Failed::Stopped) => Err(PostFailure::Stopped),
            Err(Failed::Unclear(error)) => Err(PostFailure::Lost(PostFate::Unconfirmed, error)),
            Err(failed @ (Failed::Paused | Failed::Refused { .. })) => {
                let error = TransportError::from(failed);
                tracing::debug!(
                    event = "gateway_slack_kept_message_not_replaced",
                    category = error.category(),
                    error = %error,
                    "gateway.slack.kept_message.not_replaced"
                );
                Ok(None)
            }
        }
    }

    pub(crate) fn remember_streamed(&self, message: &MessageRef, reply: &OutboundReply) {
        if let LivenessTarget::Slack {
            channel_id,
            thread_ts,
            ..
        } = &message.target
        {
            self.remember_answer(
                channel_id,
                &message.id,
                &reply.text,
                reply.slack_turn.as_ref(),
            );
            self.remember_posted(channel_id, Some(thread_ts), &message.id);
        }
    }

    // The removal goes on by itself, and the receiver says when it is over.
    pub(crate) fn withdraw_stream(
        &self,
        message: &MessageRef,
    ) -> Result<oneshot::Receiver<Result<Removal, TransportError>>, TransportError> {
        let body = message_body(message)?;
        let mut still_working = body.clone();
        still_working["session_status"] = json!("processing");
        let removal = StreamRemoval {
            stop_working: self.json_request("chat.stopStream", &still_working)?,
            stop: self.json_request("chat.stopStream", &body)?,
            delete: self.json_request("chat.delete", &body)?,
            working: Mark {
                shown: Arc::clone(&self.working_threads),
                key: working_key(&message.target)?,
            },
        };
        Ok(self.removals.withdraw(&self.pauses, removal))
    }

    // Slack takes the Stop inside a stream itself, and only its next answer to a call says so.
    pub(crate) fn reader_stopped(
        &self,
        target: &LivenessTarget,
        through: Instant,
    ) -> Result<(), StopNotPassedOn> {
        let LivenessTarget::Slack {
            initiator_user_id,
            conversation_id,
            ..
        } = target
        else {
            return Err(StopNotPassedOn::OtherChat);
        };
        self.reader_stops
            .try_send(ReaderStop {
                user_id: initiator_user_id.clone(),
                conversation_id: conversation_id.clone(),
                through,
            })
            .map_err(|error| match error {
                TrySendError::Full(_) => StopNotPassedOn::Full,
                TrySendError::Closed(_) => StopNotPassedOn::Closed,
            })
    }

    fn shows_working(&self, message: &MessageRef) -> bool {
        working_key(&message.target)
            .is_ok_and(|key| self.working_threads.lock().get(&key).is_some())
    }

    // The end of an answer waits out a 429, since a second message would show the text twice.
    async fn end_call(&self, method: &str, body: &Value) -> Result<Value, StreamFailure> {
        let never = CancelSignal::never();
        self.stream_call(Call::waiting(method, &never, Retry::Throttled), body)
            .await
    }

    async fn stream_call(&self, call: Call<'_, '_>, body: &Value) -> Result<Value, StreamFailure> {
        let method = call.method;
        let request = self
            .json_request(method, body)
            .map_err(StreamFailure::Refused)?;
        let held = || {
            let pause = self.paused_until(method);
            StreamFailure::Held(pause.unwrap_or(Instant::now() + DEFAULT_PROGRESS_COOLDOWN))
        };
        let sent = self.pauses.send(call, || request.try_clone()).await;
        sent.map_err(|failed| match failed {
            Failed::Paused => held(),
            Failed::Unclear(error) => StreamFailure::MayHaveLanded(error),
            Failed::Refused { error, .. } => {
                if let TransportError::Service { code } = &error {
                    match code.as_str() {
                        "ratelimited" => held(),
                        STOPPED_BY_USER => StreamFailure::StoppedByReader,
                        "message_not_in_streaming_state" => StreamFailure::Closed,
                        _ => StreamFailure::Refused(error),
                    }
                } else {
                    StreamFailure::Refused(error)
                }
            }
            Failed::Stopped => StreamFailure::Refused(failed.into()),
        })
    }
}

fn message_body(message: &MessageRef) -> Result<Value, TransportError> {
    let LivenessTarget::Slack { channel_id, .. } = &message.target else {
        return Err(TransportError::Response);
    };
    Ok(json!({ "channel": channel_id, "ts": message.id }))
}

fn update_body(message: &MessageRef, text: &str, blocks: Value) -> Result<Value, TransportError> {
    let mut body = message_body(message)?;
    body["text"] = json!(notification_text(text));
    body["blocks"] = blocks;
    Ok(body)
}

// The key the agent status is kept under.
fn working_key(target: &LivenessTarget) -> Result<String, TransportError> {
    let LivenessTarget::Slack {
        channel_id,
        thread_ts,
        ..
    } = target
    else {
        return Err(TransportError::Response);
    };
    Ok(format!("{channel_id}:{thread_ts}"))
}
