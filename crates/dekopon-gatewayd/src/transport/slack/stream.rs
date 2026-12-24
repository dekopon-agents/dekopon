use std::sync::Arc;

use serde_json::{Value, json};
use tokio::time::Instant;

use super::{
    DEFAULT_PROGRESS_COOLDOWN, PROGRESS_MAX_CHARS, SlackReplier, Tables, TextPosts, answer_blocks,
    footer_uuid,
    removal::{Mark, StreamRemoval},
};
use crate::transport::{
    LivenessTarget, MessageRef, OutboundReply, PostFate, ReplyTarget, TransportError,
};

// Slack counts every start, append and stop of one stream toward this.
pub(crate) const STREAM_MAX_CHARS: usize = super::MARKDOWN_MAX_CHARS;

#[derive(Debug)]
pub(crate) enum StreamFailure {
    Held(Instant),
    StoppedByReader,
    Closed,
    MayHaveLanded(TransportError),
    Refused(TransportError),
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
        let answer = self.stream_call("chat.startStream", &body).await?;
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
        self.stream_call("chat.appendStream", &body)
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
        self.stream_call("chat.stopStream", &body).await.map(|_| ())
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
        let mut body = message_body(message).map_err(StreamFailure::Refused)?;
        let shown: String = reply.text.chars().take(PROGRESS_MAX_CHARS).collect();
        body["text"] = json!(shown);
        body["blocks"] = answer_blocks(
            &reply.text,
            reply.footer.as_ref(),
            Tables::Wrapped,
            footer_uuid,
        )
        .map_err(StreamFailure::Refused)?;
        self.stream_call("chat.update", &body).await.map(|_| ())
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

    // Returns once the message is gone, or as soon as Slack asks for a wait that the removal then
    // sits out on its own.
    pub(crate) async fn withdraw_stream(&self, message: &MessageRef) -> Result<(), TransportError> {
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
        self.removals.withdraw(&self.pauses, removal).await;
        Ok(())
    }

    fn shows_working(&self, message: &MessageRef) -> bool {
        working_key(&message.target)
            .is_ok_and(|key| self.working_threads.lock().get(&key).is_some())
    }

    async fn stream_call(&self, method: &str, body: &Value) -> Result<Value, StreamFailure> {
        self.change_message(method, body).await.map_err(|error| {
            let held = || {
                let pause = self.paused_until(method);
                StreamFailure::Held(pause.unwrap_or(Instant::now() + DEFAULT_PROGRESS_COOLDOWN))
            };
            if let TransportError::ProgressCooldown = error {
                held()
            } else if let TransportError::Undelivered {
                fate: PostFate::Unconfirmed,
                source,
                ..
            } = error
            {
                StreamFailure::MayHaveLanded(*source)
            } else if let TransportError::Service { code } = &error {
                match code.as_str() {
                    "ratelimited" => held(),
                    "stopped_by_user" => StreamFailure::StoppedByReader,
                    "message_not_in_streaming_state" => StreamFailure::Closed,
                    _ => StreamFailure::Refused(error),
                }
            } else {
                StreamFailure::Refused(error)
            }
        })
    }
}

fn message_body(message: &MessageRef) -> Result<Value, TransportError> {
    let LivenessTarget::Slack { channel_id, .. } = &message.target else {
        return Err(TransportError::Response);
    };
    Ok(json!({ "channel": channel_id, "ts": message.id }))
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
