use dekopon_agent::prompt::Question;
use dekopon_core::AgentId;

use super::{
    Arrival, AttestedSubject, CancelRequest, ChatTransportKind, Conversation, InboundMessage,
    LivenessTarget, MessageId, ReplyTarget, SlackReplier, SlackTransport, Span, Subject,
    TransportError, Value, arrival, bound_inbound, canonical_timestamp, json, record_conversation,
};

const ACTION: &str = "dekopon-answer-";

#[derive(Debug)]
pub(crate) struct Pending {
    pub question: Question,
    pub request: String,
    pub agent: AgentId,
    pub received: std::time::Instant,
    pub conversation: Conversation,
    pub subject: Subject,
    pub room: bool,
    pub private_follow: bool,
}

pub(super) enum State {
    Posting(Box<Pending>),
    Open {
        timestamp: String,
        task: Box<Pending>,
    },
    Closed,
}

#[derive(Debug)]
pub(crate) struct Press {
    pub transport: String,
    pub received: Span,
    arrival: Option<Arrival>,
    key: String,
    subject: AttestedSubject,
    channel: String,
    thread: Option<String>,
    timestamp: String,
    action_ts: String,
    user: String,
    index: usize,
}

impl SlackTransport {
    pub(super) fn question_press(
        &self,
        frame: &Value,
        received: &Span,
    ) -> Result<Option<Press>, TransportError> {
        let payload = &frame["payload"];
        let Some([action]) = payload["actions"].as_array().map(Vec::as_slice) else {
            return Ok(None);
        };
        let message = &payload["message"];
        let (
            Some(team),
            Some(user),
            Some(channel),
            Some(ts),
            Some(action_ts),
            Some(value),
            Some(id),
        ) = (
            self.team_id.as_deref(),
            payload["user"]["id"].as_str(),
            payload["channel"]["id"].as_str(),
            message["ts"].as_str(),
            action["action_ts"].as_str(),
            action["value"].as_str(),
            action["action_id"].as_str(),
        )
        else {
            return Ok(None);
        };
        let Some((owner, source)) = value.split_once(':') else {
            return Ok(None);
        };
        let Some(index) = id
            .strip_prefix(ACTION)
            .and_then(|s| s.parse::<usize>().ok())
        else {
            return Ok(None);
        };
        if payload["type"] != "block_actions"
            || frame["envelope_id"].as_str().is_none()
            || payload["team"]["id"].as_str().is_some_and(|id| id != team)
            || message["user"].as_str() != self.identity.user_id.as_deref()
            || owner != user
            || !canonical_timestamp(ts)
            || !canonical_timestamp(source)
            || !canonical_timestamp(action_ts)
        {
            return Ok(None);
        }
        let subject = Subject::slack_user(team, user).map_err(TransportError::Subject)?;
        received.record("subject", tracing::field::display(&subject));
        received.record("message.id", action_ts);
        Ok(Some(Press {
            transport: self.name.clone(),
            received: received.clone(),
            arrival: arrival(action_ts, tokio::time::Instant::now()),
            key: format!("{channel}:{source}"),
            subject: AttestedSubject::one(subject).map_err(TransportError::Subject)?,
            channel: channel.to_owned(),
            thread: message["thread_ts"]
                .as_str()
                .filter(|root| *root != ts)
                .map(str::to_owned),
            timestamp: ts.to_owned(),
            action_ts: action_ts.to_owned(),
            user: user.to_owned(),
            index,
        }))
    }
}

fn section(text: &str) -> Value {
    json!({"type":"section", "text":{"type":"plain_text", "text":text, "emoji":false}})
}

fn blocks(question: &Question) -> Vec<Value> {
    let mut blocks = vec![section(&question.question)];
    if let Some(code) = &question.snippet {
        blocks.push(json!({"type":"rich_text","elements":[
            {"type":"rich_text_preformatted","elements":[{"type":"text","text":code}]}
        ]}));
    }
    if let Some(url) = &question.diff_url {
        blocks.push(json!({"type":"rich_text","elements":[
            {"type":"rich_text_section","elements":[{"type":"link","url":url,"text":"Full diff"}]}
        ]}));
    }
    blocks
}

impl SlackReplier {
    pub(crate) async fn ask(
        &self,
        target: &LivenessTarget,
        task: Box<Pending>,
    ) -> Result<(), TransportError> {
        let LivenessTarget::Slack {
            channel_id,
            initiator_user_id,
            message_ts,
            ..
        } = target
        else {
            return Err(TransportError::Response);
        };
        let mut content = blocks(&task.question);
        let buttons = task
            .question
            .choices
            .iter()
            .enumerate()
            .map(|(index, label)| {
                json!({
                    "type":"button", "action_id":format!("{ACTION}{index}"),
                    "text":{"type":"plain_text","text":label,"emoji":false},
                    "value":format!("{initiator_user_id}:{message_ts}")
                })
            })
            .collect::<Vec<_>>();
        content.push(json!({"type":"actions","elements":buttons}));
        let mut body = json!({"channel":channel_id,"text":task.question.text(),"blocks":content,
            "mrkdwn":false,"unfurl_links":false,"unfurl_media":false});
        if let Some(thread) = &task.conversation.thread {
            body["thread_ts"] = json!(thread);
        }
        let key = format!("{channel_id}:{message_ts}");
        self.questions
            .lock()
            .insert(key.clone(), State::Posting(task));
        let posted = self.liveness_call("chat.postMessage", &body).await;
        let cancelled = {
            let mut questions = self.questions.lock();
            let state = questions.take(&key);
            let response = posted?;
            let timestamp = response["ts"]
                .as_str()
                .filter(|ts| canonical_timestamp(ts))
                .ok_or(TransportError::Response)?;
            if response["channel"] != *channel_id {
                return Err(TransportError::Response);
            }
            match state {
                Some(State::Posting(task)) => {
                    questions.insert(
                        key,
                        State::Open {
                            timestamp: timestamp.to_owned(),
                            task,
                        },
                    );
                    None
                }
                Some(State::Closed | State::Open { .. }) | None => {
                    questions.insert(key, State::Closed);
                    Some(closed(channel_id, timestamp, "Question cancelled."))
                }
            }
        };
        if let Some(edit) = cancelled {
            self.close_question(edit).await;
        }
        Ok(())
    }

    pub(crate) fn cancel_questions(
        &self,
        request: &CancelRequest,
        scope: crate::transport::OwnerStop,
    ) -> Vec<Value> {
        let mut edits = Vec::new();
        for (_, state) in &mut self.questions.lock().entries {
            let task = match state {
                State::Posting(task) | State::Open { task, .. } => task,
                State::Closed => continue,
            };
            if !request.is_from(&task.subject, &task.conversation)
                || !scope.includes(task.received, false)
            {
                continue;
            }
            if let State::Open { timestamp, task } = state {
                edits.push(closed(
                    &task.conversation.id.to_ascii_uppercase(),
                    timestamp,
                    "Question cancelled.",
                ));
            }
            *state = State::Closed;
        }
        edits
    }

    pub(crate) fn answer_question(
        &self,
        press: Press,
        routes: &crate::routes::RoutingTable,
    ) -> Option<Resolution> {
        let task = {
            let mut questions = self.questions.lock();
            match questions.get(&press.key) {
                Some(State::Open { timestamp, task }) => {
                    if timestamp != &press.timestamp
                        || task.subject != *press.subject.name()
                        || task.conversation.thread != press.thread
                        || press.index >= task.question.choices.len()
                    {
                        return None;
                    }
                }
                Some(State::Posting(_) | State::Closed) => return None,
                None => {}
            }
            let state = questions.take(&press.key);
            questions.insert(press.key, State::Closed);
            match state {
                Some(State::Open { task, .. }) => Some(task),
                Some(State::Posting(_) | State::Closed) | None => None,
            }
        };
        let Some(task) = task.filter(|task| {
            routes
                .find(&press.transport, &task.conversation, press.subject.name())
                .is_some_and(|(_, route)| route.agent == task.agent)
        }) else {
            return Some(Resolution {
                edit: closed(
                    &press.channel,
                    &press.timestamp,
                    "This question has lapsed.",
                ),
                message: None,
            });
        };
        let label = task.question.choices.get(press.index)?;
        let answer = format!("Selected: {label}");
        let mut content = blocks(&task.question);
        content.push(section(&answer));
        let edit = json!({
            "channel": press.channel, "ts": press.timestamp, "mrkdwn": false,
            "text": format!("{}\n{answer}", task.question.text()), "blocks": content,
        });
        let text = bound_inbound(&format!(
            "Continue the original task with this decision.\nQuestion: {}\n{answer}\nOriginal request:\n{}",
            task.question.text(),
            task.request
        ));
        let conversation_id = task.conversation.key();
        record_conversation(&press.received, &task.conversation);
        let message = InboundMessage {
            transport: press.transport,
            transport_kind: ChatTransportKind::Slack,
            subject: press.subject,
            conversation: task.conversation,
            message_id: MessageId::QuestionAnswer(press.action_ts.clone()),
            slack_room_text: task
                .room
                .then_some(crate::transport::SlackRoomText::Authored(answer)),
            slack_private_follow: task.private_follow,
            text,
            control_text: None,
            trigger_instructions: None,
            assets: Vec::new(),
            asset_overflow: false,
            input_refusal: None,
            addressed: Some(true),
            thread_continuation: None,
            liveness: Some(LivenessTarget::Slack {
                channel_id: press.channel.clone(),
                thread_ts: press.thread.clone().unwrap_or(press.timestamp),
                message_ts: press.action_ts,
                initiator_user_id: press.user,
                conversation_id,
            }),
            reply: ReplyTarget::Slack {
                channel: press.channel,
                thread_ts: press.thread,
            },
            receive_span: press.received,
            received_at: tokio::time::Instant::now(),
            arrival: press.arrival,
            native_group: None,
            constituents: Vec::new(),
            earlier: Vec::new(),
            tracking: Default::default(),
        };
        Some(Resolution {
            edit,
            message: Some(message),
        })
    }

    pub(crate) async fn close_question(&self, edit: Value) {
        if let Err(error) = self.liveness_call("chat.update", &edit).await {
            dekopon_core::warn_event!(
                event: "slack_question_edit_failed",
                class: error.category(),
                error: &error
            );
        }
    }
}

pub(crate) struct Resolution {
    pub edit: Value,
    pub message: Option<InboundMessage>,
}

fn closed(channel: &str, timestamp: &str, text: &str) -> Value {
    json!({"channel":channel, "ts":timestamp, "text":text, "blocks":[section(text)]})
}
