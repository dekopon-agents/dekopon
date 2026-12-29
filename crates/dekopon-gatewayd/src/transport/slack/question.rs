use dekopon_agent::prompt::Question;
use dekopon_broker_protocol::ConversationKind;
use dekopon_core::AgentId;
use dekopon_process::{CancelHandle, CancelSignal};
use dekopon_shell::QuestionKind;
use serde::{Deserialize, Serialize};

use super::{
    Arrival, AttestedSubject, CancelRequest, ChatTransportKind, Conversation, InboundMessage,
    LivenessTarget, MessageId, NOTIFICATION_MAX_LENGTH, Ordering, PostFailure, PostFate,
    ReplyTarget, SlackReplier, SlackTransport, Span, Subject, TransportError, Value, arrival,
    bound_inbound,
    call::{Call, Failed, Retry},
    canonical_timestamp, json, notification_length, notification_prefix, notification_text,
    push_decoded, record_conversation,
    removal::already_gone,
};
use crate::{
    collection::disposition,
    routes::{BoundRoute, RoutingTable},
    session::{self, SessionRunner},
    settings::{Patch, RepeatChoice},
    store::SettingsWriteError,
};

const ACTION: &str = "dekopon-answer-";
const CANCELLED: &str = "Question cancelled.";

#[derive(Debug)]
pub(crate) struct Pending {
    pub question: Question,
    pub request: String,
    pub request_name: Option<String>,
    pub agent: AgentId,
    pub received: std::time::Instant,
    pub conversation: Conversation,
    pub subject: Subject,
    pub user_id: Option<String>,
    pub room: bool,
    pub private_follow: bool,
}

#[derive(Default)]
struct Decision {
    save: Option<RepeatChoice>,
    repeat_once: Option<[u8; 32]>,
    instruction: &'static str,
}

impl Pending {
    fn decision(&self, index: usize, label: &str) -> Option<Decision> {
        let proposal = match self.question.kind {
            QuestionKind::Ask => return Some(Decision::default()),
            QuestionKind::RepeatingWakes => None,
            QuestionKind::ConfirmRepeat(proposal) => Some(proposal),
        };
        let &(expected, choice) = crate::wake::REPEAT_ANSWERS.get(index)?;
        if label != expected {
            return None;
        }
        let instruction = match choice {
            Some(RepeatChoice::Yes) => {
                "\nSet the proposed reminder or watch now. The gateway saved Yes."
            }
            None => {
                "\nRun the proposed wake command now with --asked for this one only. No preference was saved."
            }
            Some(RepeatChoice::NotFor30Days | RepeatChoice::Never) => {
                "\nThe gateway saved this choice. Go on without setting the reminder or watch."
            }
        };
        Some(Decision {
            save: choice,
            repeat_once: proposal.filter(|_| choice.is_none()),
            instruction,
        })
    }
}

pub(super) enum State {
    Posting {
        task: Box<Pending>,
        stop: CancelHandle,
    },
    Open {
        timestamp: String,
        task: Box<Pending>,
    },
    Unconfirmed(Box<Pending>),
    Answering {
        timestamp: String,
        task: Box<Pending>,
    },
    // Stopped while its post was on its way or unconfirmed: whoever sent it, or the next press, edits the message.
    Stopped,
    // Stopped while its choice was on its way: only `settle_answer` may close it, or the choice's turn would start.
    AnswerStopped,
    Closed,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Origin {
    #[serde(default)]
    question_kind: QuestionKind,
    agent: AgentId,
    kind: ConversationKind,
    room: bool,
    private_follow: bool,
}

#[derive(Debug, thiserror::Error)]
enum Unreadable {
    #[error("the button does not say who asked")]
    NoOrigin,
    #[error("the button's origin does not parse")]
    Origin(#[from] serde_json::Error),
    #[error("the message does not show a question")]
    Blocks,
    #[error("the message has no buttons left")]
    NoButtons,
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
    team: String,
    index: usize,
    shown: Result<Box<Pending>, Unreadable>,
}

impl Press {
    fn answers(&self, task: &Pending) -> bool {
        task.subject == *self.subject.name()
            && task.conversation.thread == self.thread
            && self.index < task.question.choices.len()
    }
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
        let mut parts = value.splitn(4, ':');
        let (Some(owner), Some(message_ts)) = (parts.next(), parts.next()) else {
            return Ok(None);
        };
        let number = parts.next().unwrap_or_default();
        let origin = parts.next();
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
            || !canonical_timestamp(message_ts)
            || !canonical_timestamp(action_ts)
        {
            return Ok(None);
        }
        let subject = Subject::slack_user(team, user).map_err(TransportError::Subject)?;
        received.record("subject", tracing::field::display(&subject));
        received.record("message.id", action_ts);
        let thread = message["thread_ts"]
            .as_str()
            .filter(|root| *root != ts)
            .map(str::to_owned);
        let place = |kind| Conversation {
            kind,
            container: Some(team.to_ascii_lowercase()),
            id: channel.to_ascii_lowercase(),
            thread: thread.clone(),
        };
        let shown = pending(origin, &message["blocks"], index, &subject, place);
        Ok(Some(Press {
            transport: self.name.clone(),
            received: received.clone(),
            arrival: arrival(action_ts, tokio::time::Instant::now()),
            key: format!("{channel}:{message_ts}:{number}"),
            subject: AttestedSubject::one(subject).map_err(TransportError::Subject)?,
            channel: channel.to_owned(),
            thread,
            timestamp: ts.to_owned(),
            action_ts: action_ts.to_owned(),
            user: user.to_owned(),
            team: team.to_owned(),
            index,
            shown,
        }))
    }
}

fn pending(
    origin: Option<&str>,
    blocks: &Value,
    index: usize,
    subject: &Subject,
    place: impl FnOnce(ConversationKind) -> Conversation,
) -> Result<Box<Pending>, Unreadable> {
    if let Some(last) = blocks.as_array().and_then(|blocks| blocks.last())
        && last["type"] != "actions"
    {
        return Err(Unreadable::NoButtons);
    }
    let origin: Origin = serde_json::from_str(origin.ok_or(Unreadable::NoOrigin)?)?;
    let question = shown_question(blocks, origin.question_kind)
        .filter(|question| index < question.choices.len())
        .ok_or(Unreadable::Blocks)?;
    Ok(Box::new(Pending {
        request_name: Some(crate::gateway::stop::prefix(&question.question)),
        question,
        request: String::new(),
        agent: origin.agent,
        received: std::time::Instant::now(),
        conversation: place(origin.kind),
        subject: subject.clone(),
        user_id: None,
        room: origin.room,
        private_follow: origin.private_follow,
    }))
}

// Slack may escape its three entities in the plain_text it returns; rich_text comes back as it was sent.
fn plain_text(holder: &Value) -> Option<String> {
    let raw = holder["text"]["text"].as_str()?;
    let mut text = String::with_capacity(raw.len());
    push_decoded(&mut text, raw);
    Some(text)
}

fn shown_question(blocks: &Value, kind: QuestionKind) -> Option<Question> {
    let (buttons, body) = blocks.as_array()?.split_last()?;
    let mut extras = body.iter().peekable();
    let mut question = String::new();
    while let Some(block) = extras.next_if(|block| block["type"] == "section") {
        if block["text"]["type"] != "plain_text" {
            return None;
        }
        push_decoded(&mut question, block["text"]["text"].as_str()?);
    }
    if question.is_empty() {
        return None;
    }
    let mut shown = Question {
        kind,
        question,
        choices: buttons["elements"]
            .as_array()?
            .iter()
            .map(plain_text)
            .collect::<Option<_>>()?,
        snippet: None,
        diff_url: None,
    };
    for extra in extras {
        let [element] = extra["elements"].as_array()?.as_slice() else {
            return None;
        };
        let parts = element["elements"].as_array()?.iter();
        match element["type"].as_str()? {
            "rich_text_preformatted" => {
                shown.snippet = Some(
                    parts
                        .map(|part| part["text"].as_str())
                        .collect::<Option<_>>()?,
                );
            }
            "rich_text_section" => {
                shown.diff_url = Some(
                    parts
                        .map(|part| part["url"].as_str())
                        .collect::<Option<_>>()?,
                );
            }
            _ => return None,
        }
    }
    Some(shown)
}

fn section(text: &str) -> Value {
    json!({"type":"section", "text":{"type":"plain_text", "text":text, "emoji":false}})
}

fn notification(kind: QuestionKind, text: &str, answer: Option<&str>) -> String {
    let selection = answer.map_or_else(String::new, |answer| format!("\n{answer}"));
    let limit = match kind {
        QuestionKind::Ask => return format!("{}{selection}", notification_text(text)),
        QuestionKind::RepeatingWakes | QuestionKind::ConfirmRepeat(_) => {
            NOTIFICATION_MAX_LENGTH.saturating_sub(notification_length(&selection))
        }
    };
    let shown = notification_prefix(text, limit);
    if shown.len() < text.len()
        && let Some((proposal, consent)) = text.rsplit_once("\n\n")
    {
        let tail = format!("\n[Proposal shortened.]\n\n{consent}");
        if let Some(room) = limit.checked_sub(notification_length(&tail)) {
            let prefix = notification_prefix(proposal, room);
            return format!("{prefix}{tail}{selection}");
        }
    }
    format!("{shown}{selection}")
}

fn blocks(question: &Question) -> Vec<Value> {
    const SECTION_MAX_CHARS: usize = 3_000;
    let mut blocks = Vec::new();
    let mut rest = question.question.as_str();
    while let Some((limit, _)) = rest.char_indices().nth(SECTION_MAX_CHARS) {
        let end = rest[..limit].rfind('\n').map_or(limit, |at| at + 1);
        blocks.push(section(&rest[..end]));
        rest = &rest[end..];
    }
    blocks.push(section(rest));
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
    ) -> Result<String, TransportError> {
        let LivenessTarget::Slack {
            channel_id,
            initiator_user_id,
            message_ts,
            ..
        } = target
        else {
            return Err(TransportError::Response);
        };
        let user = task.user_id.as_deref().unwrap_or(initiator_user_id);
        let origin = json!(Origin {
            question_kind: task.question.kind,
            agent: task.agent.clone(),
            kind: task.conversation.kind,
            room: task.room,
            private_follow: task.private_follow,
        });
        // A turn and the jobs it started can each ask about the same message.
        let source = format!(
            "{message_ts}:{}",
            self.questions_asked.fetch_add(1, Ordering::Relaxed)
        );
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
                    "value":format!("{user}:{source}:{origin}")
                })
            })
            .collect::<Vec<_>>();
        content.push(json!({"type":"actions","elements":buttons}));
        let text = notification(task.question.kind, &task.question.text(), None);
        let mut body = json!({"channel":channel_id,"text":text,"blocks":content,
            "mrkdwn":false,"unfurl_links":false,"unfurl_media":false});
        if let Some(thread) = &task.conversation.thread {
            body["thread_ts"] = json!(thread);
        }
        let key = format!("{channel_id}:{source}");
        let (stop, stopped) = CancelSignal::pair();
        self.questions
            .lock()
            .insert(key.clone(), State::Posting { task, stop });
        // A stop ends only the waits between tries: a try already on its way may reach Slack with
        // live buttons, so it is followed to its end and the closed entry has it edited.
        let posted = self
            .post_message(channel_id, &body, &stopped, None, None)
            .await;
        let timestamp;
        let cancelled = {
            let mut questions = self.questions.lock();
            let state = questions.take(&key);
            timestamp = match posted {
                Ok(timestamp) => timestamp,
                Err(failure) => {
                    if let PostFailure::Lost(PostFate::Unconfirmed, _) = &failure
                        && let Some(state) = state
                    {
                        let kept = match state {
                            State::Posting { task, .. } => State::Unconfirmed(task),
                            State::Open { .. }
                            | State::Unconfirmed(_)
                            | State::Answering { .. }
                            | State::Stopped
                            | State::AnswerStopped
                            | State::Closed => state,
                        };
                        questions.insert(key, kept);
                    }
                    return Err(failure.into_error());
                }
            };
            match state {
                Some(State::Posting { task, .. }) => {
                    questions.insert(
                        key,
                        State::Open {
                            timestamp: timestamp.clone(),
                            task,
                        },
                    );
                    None
                }
                Some(
                    State::Open { .. }
                    | State::Unconfirmed(_)
                    | State::Answering { .. }
                    | State::Stopped
                    | State::AnswerStopped
                    | State::Closed,
                )
                | None => {
                    questions.insert(key, State::Closed);
                    Some(closed(channel_id, &timestamp, CANCELLED))
                }
            }
        };
        if let Some(edit) = cancelled {
            self.close_question(edit).await;
        }
        Ok(timestamp)
    }

    pub(crate) fn cancel_questions(
        &self,
        request: &CancelRequest,
        scope: crate::transport::OwnerStop,
    ) -> (usize, Vec<Value>) {
        let mut closed_now = 0;
        let mut edits = Vec::new();
        for (_, state) in &mut self.questions.lock().entries {
            let task = match state {
                State::Posting { task, .. }
                | State::Open { task, .. }
                | State::Answering { task, .. }
                | State::Unconfirmed(task) => task,
                State::Stopped | State::AnswerStopped | State::Closed => continue,
            };
            if !request.is_from(&task.subject, &task.conversation)
                || !scope.includes(task.received, false)
            {
                continue;
            }
            closed_now += 1;
            *state = match state {
                State::Open { timestamp, task } => {
                    edits.push(closed(
                        task.conversation.id.to_ascii_uppercase(),
                        timestamp,
                        CANCELLED,
                    ));
                    State::Closed
                }
                State::Posting { stop, .. } => {
                    stop.cancel();
                    State::Stopped
                }
                State::Unconfirmed(_) => State::Stopped,
                State::Answering { .. } => State::AnswerStopped,
                State::Stopped | State::AnswerStopped | State::Closed => continue,
            };
        }
        (closed_now, edits)
    }

    pub(crate) fn answer_question(
        &self,
        press: Press,
        routes: &RoutingTable,
    ) -> Option<Resolution> {
        let known = {
            let mut questions = self.questions.lock();
            let takes = match questions.get(&press.key) {
                Some(State::Open { timestamp, task }) => {
                    *timestamp == press.timestamp && press.answers(task)
                }
                Some(State::Unconfirmed(task)) => press.answers(task),
                Some(
                    State::Posting { .. }
                    | State::Answering { .. }
                    | State::AnswerStopped
                    | State::Closed,
                ) => false,
                Some(State::Stopped) | None => true,
            };
            if !takes {
                return None;
            }
            let state = questions.take(&press.key);
            questions.insert(press.key.clone(), State::Closed);
            match state {
                Some(State::Open { task, .. } | State::Unconfirmed(task)) => Some(task),
                Some(State::Stopped) => {
                    return Some(Resolution {
                        key: press.key,
                        edit: closed(&press.channel, &press.timestamp, CANCELLED),
                        message: None,
                        choice: None,
                    });
                }
                Some(
                    State::Posting { .. }
                    | State::Answering { .. }
                    | State::AnswerStopped
                    | State::Closed,
                )
                | None => None,
            }
        };
        let task = match known.map_or(press.shown, Ok) {
            Ok(task) => Some(task),
            Err(error) => {
                press.received.in_scope(|| {
                    tracing::info!(
                        event = "slack_question_unreadable",
                        error = dekopon_core::error_chain(&error),
                        "slack.question.unreadable"
                    );
                });
                match error {
                    Unreadable::NoButtons => return None,
                    Unreadable::NoOrigin | Unreadable::Origin(_) | Unreadable::Blocks => None,
                }
            }
        };
        let Some((task, route)) = task.and_then(|task| {
            let (_, route) =
                routes.find(&press.transport, &task.conversation, press.subject.name())?;
            (route.agent == task.agent).then_some((task, route))
        }) else {
            return Some(Resolution {
                key: press.key,
                edit: closed(
                    &press.channel,
                    &press.timestamp,
                    "This question has lapsed.",
                ),
                message: None,
                choice: None,
            });
        };
        let label = task.question.choices.get(press.index)?;
        let decision = task.decision(press.index, label)?;
        let answer = format!("Selected: {label}");
        let question = task.question.text();
        let mut content = blocks(&task.question);
        content.push(section(&answer));
        let edit = json!({
            "channel": press.channel, "ts": press.timestamp, "mrkdwn": false,
            "text": notification(task.question.kind, &question, Some(&answer)), "blocks": content,
        });
        let mut text = format!(
            "Continue the original task with this decision.\nQuestion: {question}\n{answer}"
        );
        text.push_str(decision.instruction);
        if !task.request.is_empty() {
            text.push_str("\nOriginal request:\n");
            text.push_str(&task.request);
        }
        let request_name = task
            .request_name
            .clone()
            .unwrap_or_else(|| crate::gateway::stop::prefix(&task.request));
        let conversation = task.conversation.clone();
        let room = task.room;
        let private_follow = task.private_follow;
        let conversation_id = conversation.key();
        record_conversation(&press.received, &conversation);
        self.questions.lock().insert(
            press.key.clone(),
            State::Answering {
                timestamp: press.timestamp.clone(),
                task,
            },
        );
        let message = InboundMessage {
            transport: press.transport,
            transport_kind: ChatTransportKind::Slack,
            subject: press.subject,
            conversation,
            message_id: MessageId::question_answer(press.action_ts.clone(), decision.repeat_once),
            slack_room_text: room.then_some(crate::transport::SlackRoomText::Authored(answer)),
            slack_private_follow: private_follow,
            text: bound_inbound(&text),
            comment: None,
            control_text: None,
            request_name: Some(request_name),
            trigger_instructions: None,
            assets: Vec::new(),
            asset_overflow: false,
            input_refusal: None,
            addressed: Some(true),
            mentions_only_others: false,
            thread_continuation: None,
            liveness: Some(LivenessTarget::Slack {
                channel_id: press.channel.clone(),
                thread_ts: press.thread.clone().unwrap_or(press.timestamp),
                message_ts: press.action_ts,
                initiator_user_id: press.user,
                initiator_team_id: press.team,
                conversation_id,
            }),
            reply: ReplyTarget::Slack {
                channel: press.channel,
                thread_ts: press.thread,
            },
            receive_span: press.received,
            received_at: tokio::time::Instant::now(),
            arrival: press.arrival,
            tracking: Default::default(),
        };
        Some(Resolution {
            key: press.key,
            edit,
            message: Some(message),
            choice: decision.save.map(|choice| RepeatDecision {
                choice,
                route: route.clone(),
            }),
        })
    }

    // The buttons outlive this process, so a turn that starts before Slack has taken them away
    // could be started again after a restart.
    pub(crate) async fn show_answer(
        &self,
        key: String,
        edit: Value,
        message: InboundMessage,
        choice: Option<RepeatDecision>,
        runner: &SessionRunner,
    ) -> Shown {
        // A full queue can turn away the next turn after Slack has removed the buttons.
        let edited = if let Some(choice) = choice
            && let Err(error) = save_choice(runner, &message, choice).await
        {
            dekopon_core::warn_event!(
                event: "repeat_choice_write_failed",
                class: "settings",
                error: &error
            );
            Edited::Unsaved
        } else {
            self.edit_question(&edit).await
        };
        Shown {
            key,
            edit,
            message,
            edited,
        }
    }

    pub(crate) fn settle_answer(&self, shown: Shown) -> Settled {
        let Shown {
            key,
            edit,
            message,
            edited,
        } = shown;
        let refusal = match edited {
            Edited::Refused => Some("question-edit-refused"),
            Edited::Unsaved => Some("repeat-choice-unsaved"),
            Edited::MayShow => None,
        };
        let stopped = {
            let mut questions = self.questions.lock();
            match (questions.take(&key), refusal.is_some()) {
                (Some(State::Stopped | State::AnswerStopped), _) => {
                    questions.insert(key, State::Closed);
                    true
                }
                (Some(State::Answering { timestamp, task }), true) => {
                    questions.insert(key, State::Open { timestamp, task });
                    false
                }
                // The capacity dropped it, and the next press brings the question again.
                (None, true) => false,
                (
                    Some(
                        State::Posting { .. }
                        | State::Open { .. }
                        | State::Unconfirmed(_)
                        | State::Closed,
                    ),
                    true,
                )
                | (_, false) => {
                    questions.insert(key, State::Closed);
                    false
                }
            }
        };
        if stopped {
            disposition(&message.receive_span, "stopped");
            return Settled::Stopped {
                edit: closed(&edit["channel"], &edit["ts"], CANCELLED),
                received: message.receive_span,
            };
        }
        if let Some(reason) = refusal {
            disposition(&message.receive_span, reason);
            return Settled::Refused;
        }
        Settled::Start(Box::new(message))
    }

    pub(crate) async fn close_question(&self, edit: Value) {
        self.edit_question(&edit).await;
    }

    async fn edit_question(&self, edit: &Value) -> Edited {
        const METHOD: &str = "chat.update";
        let never = CancelSignal::never();
        let call = Call::waiting(METHOD, &never, Retry::ThrottledOrUnclear);
        let sent = match self.json_request(METHOD, edit) {
            Ok(request) => self.pauses.send(call, || request.try_clone()).await,
            Err(error) => Err(Failed::Refused {
                error,
                needed_scope: None,
            }),
        };
        let Err(failed) = sent else {
            return Edited::MayShow;
        };
        let (fate, error) = failed.into_parts();
        dekopon_core::warn_event!(
            event: "slack_question_edit_failed",
            class: error.category(),
            error: &error
        );
        match fate {
            PostFate::Unconfirmed => Edited::MayShow,
            PostFate::Refused if already_gone(&error) => Edited::MayShow,
            PostFate::Refused => Edited::Refused,
        }
    }
}

pub(crate) struct Shown {
    key: String,
    edit: Value,
    message: InboundMessage,
    edited: Edited,
}

pub(crate) enum Settled {
    Start(Box<InboundMessage>),
    Stopped { edit: Value, received: Span },
    Refused,
}

enum Edited {
    Unsaved,
    MayShow,
    Refused,
}

pub(crate) struct Resolution {
    pub key: String,
    pub edit: Value,
    pub message: Option<InboundMessage>,
    pub choice: Option<RepeatDecision>,
}

pub(crate) struct RepeatDecision {
    choice: RepeatChoice,
    route: BoundRoute,
}

#[derive(Debug, thiserror::Error)]
enum SaveError {
    #[error("the gateway has no settings store")]
    NoStore,
    #[error("the broker supplied no principal for the answer")]
    NoPrincipal,
    #[error(transparent)]
    Session(#[from] Box<session::SessionError>),
    #[error(transparent)]
    Task(#[from] dekopon_concurrency::OffloadError),
    #[error(transparent)]
    Settings(#[from] SettingsWriteError),
}

async fn save_choice(
    runner: &SessionRunner,
    message: &InboundMessage,
    RepeatDecision { choice, route }: RepeatDecision,
) -> Result<(), SaveError> {
    let store = runner.durable.clone().ok_or(SaveError::NoStore)?;
    let leg = session::connect(runner, &route, message)
        .await
        .map_err(Box::new)?;
    let principal = leg
        .participant()
        .ok_or(SaveError::NoPrincipal)?
        .principal
        .clone();
    let agent = route.agent;
    dekopon_concurrency::offload(move || {
        store.patch_settings(&principal, &agent, Patch::repeating_wakes(choice))
    })
    .await??;
    Ok(())
}

fn closed(channel: impl Serialize, timestamp: impl Serialize, text: &str) -> Value {
    json!({"channel":channel, "ts":timestamp, "text":text, "blocks":[section(text)]})
}
