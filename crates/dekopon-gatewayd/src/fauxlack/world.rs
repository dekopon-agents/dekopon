use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dekopon_broker_protocol::ConversationKind;
use dekopon_concurrency::{Backpressure, Mutex, Refuse, Semaphore, Sender};
use dekopon_core::Subject;
use thiserror::Error;
use tokio::sync::watch;

use crate::{
    config::ConfigProblem,
    message_status::Tracking,
    transport::{CallLine, TransportIdentity},
};

pub(crate) const KEPT_MESSAGES: usize = 512;
pub(crate) const KEPT_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone)]
pub struct Fauxlack(Arc<World>);
struct World {
    servers: BTreeMap<String, Server>,
}
#[derive(Clone)]
pub struct Server(Arc<ServerData>);
struct ServerData {
    id: String,
    facts: Facts,
    state: Mutex<State>,
    posting: Semaphore<Backpressure>,
    changed: watch::Sender<u64>,
}
pub(crate) struct Facts {
    pub users: BTreeMap<String, Person>,
    pub containers: BTreeMap<String, Container>,
    pub files: BTreeMap<String, Arc<File>>,
}
pub(crate) struct Person {
    pub name: String,
    pub bot: bool,
    pub subject: Subject,
}
pub(crate) struct Container {
    pub name: Option<String>,
    pub kind: ConversationKind,
    pub members: Vec<String>,
}
struct State {
    next_message: u64,
    next_file: u64,
    completion: u64,
    messages: BTreeMap<u64, Row>,
    attachments: BTreeMap<String, Attachment>,
}
enum Attachment {
    Here(Sender<Delivery, Backpressure>),
    Left,
}
impl Attachment {
    fn sender(&self) -> Option<&Sender<Delivery, Backpressure>> {
        match self {
            Self::Here(sender) => Some(sender),
            Self::Left => None,
        }
    }
}
impl State {
    // The oldest go first, but never the one just written nor what a running turn or its command
    // still needs.
    fn trim(&mut self, written: u64) {
        let mut count = self.messages.len();
        let mut bytes: usize = self.messages.values().map(Row::bytes).sum();
        self.messages.retain(|number, row| {
            let kept = (count <= KEPT_MESSAGES && bytes <= KEPT_BYTES)
                || *number == written
                || row.needed();
            if !kept {
                count -= 1;
                bytes -= row.bytes();
            }
            kept
        });
    }
    fn needed_bytes(&self) -> usize {
        self.messages
            .values()
            .filter(|row| row.needed())
            .map(|row| file_bytes(&row.message.files))
            .sum()
    }
}
struct Row {
    message: Message,
    state: MessageState,
    steps: Option<Sender<Step, Refuse>>,
    // Owes something while a turn or a command still works on the post this is or answers.
    asked: Weak<()>,
}
impl Row {
    fn bytes(&self) -> usize {
        self.message.text.len() + file_bytes(&self.message.files)
    }
    fn needed(&self) -> bool {
        self.asked.strong_count() > 0
            || match self.state {
                MessageState::Progress => true,
                MessageState::Posted | MessageState::Final(_) => false,
            }
    }
}
fn file_bytes(files: &[Arc<File>]) -> usize {
    files.iter().map(|file| file.bytes.len()).sum()
}
pub(crate) enum Delivery {
    Posted {
        message: Message,
        arrival: Option<Arrival>,
    },
    Stopped(Message),
}
pub(crate) struct Arrival {
    pub received: tracing::Span,
    pub tracking: Tracking,
}
pub(crate) struct Step {
    pub agent: String,
    pub call: serde_json::Value,
}
#[derive(Default)]
pub(crate) struct Watch {
    pub arrivals: BTreeMap<String, Arrival>,
    pub steps: Option<Sender<Step, Refuse>>,
    pub asked: Weak<()>,
}
enum MessageState {
    Posted,
    Progress,
    Final(u64),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct File {
    pub id: String,
    pub name: String,
    pub mime: String,
    pub bytes: Vec<u8>,
}
#[derive(Clone, Debug)]
pub struct Message {
    pub id: String,
    pub author: String,
    pub container: String,
    pub thread: Option<String>,
    pub text: String,
    pub context: Option<String>,
    pub files: Vec<Arc<File>>,
    pub(crate) answers: Option<String>,
}
#[derive(Clone)]
pub struct User {
    server: Server,
    id: String,
}
#[derive(Clone)]
pub struct Posted {
    message: Message,
    thread: Thread,
}
#[derive(Clone)]
pub struct Thread {
    server: Server,
    container: String,
    root: Option<String>,
    cursor: Arc<Mutex<u64>>,
}
pub struct Transcript {
    pub messages: Vec<Message>,
}
impl Transcript {
    pub fn authors(&self) -> Vec<&str> {
        self.messages
            .iter()
            .map(|message| message.author.as_str())
            .collect()
    }
}
#[derive(Debug, Error)]
pub enum PostError {
    #[error("user is not a member")]
    NotAMember,
    #[error("unknown container")]
    UnknownContainer,
    #[error("unknown file")]
    UnknownFile,
    #[error("the gateway is stopping, so nothing would answer; post again once it is back")]
    Stopping,
    #[error(
        "running turns hold the {} MiB of files it keeps; try again when one has ended",
        KEPT_BYTES / (1024 * 1024)
    )]
    Full,
    #[error(transparent)]
    Closed(#[from] dekopon_concurrency::Closed),
}

impl std::fmt::Debug for Fauxlack {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fauxlack")
            .field("servers", &self.0.servers.keys())
            .finish()
    }
}
impl Fauxlack {
    pub(crate) fn new(facts: BTreeMap<String, Facts>) -> Self {
        let (changed, _) = watch::channel(0);
        // Stored history and reminders name threads and files by these ids, so no start may give out
        // one that an earlier start did.
        let first = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_millis()).unwrap_or_default()
            });
        let servers = facts
            .into_iter()
            .map(|(id, facts)| {
                let state = State {
                    next_message: first,
                    next_file: first,
                    completion: 0,
                    messages: BTreeMap::new(),
                    attachments: BTreeMap::new(),
                };
                (
                    id.clone(),
                    Server(Arc::new(ServerData {
                        id,
                        facts,
                        state: Mutex::new("fauxlack.state", state),
                        posting: Semaphore::backpressure("fauxlack.posting", 1),
                        changed: changed.clone(),
                    })),
                )
            })
            .collect();
        Self(Arc::new(World { servers }))
    }
    pub fn server(&self, id: &str) -> Server {
        self.find(id)
            .unwrap_or_else(|| panic!("unknown fauxlack server {id}"))
    }
    pub(crate) fn find(&self, id: &str) -> Option<Server> {
        self.0.servers.get(id).cloned()
    }
    pub(crate) fn servers(&self) -> &BTreeMap<String, Server> {
        &self.0.servers
    }
    pub(crate) fn validate(
        &self,
        name: &str,
        server: &str,
        bot: &str,
        problems: &mut Vec<ConfigProblem>,
    ) {
        match self.0.servers.get(server) {
            None => problems.push(ConfigProblem::FauxlackServer {
                name: name.into(),
                server: server.into(),
            }),
            Some(server) => match server.0.facts.users.get(bot) {
                None => problems.push(ConfigProblem::FauxlackBot {
                    name: name.into(),
                    bot: bot.into(),
                }),
                Some(user) if !user.bot => problems.push(ConfigProblem::FauxlackNotBot {
                    name: name.into(),
                    bot: bot.into(),
                }),
                Some(_) => {}
            },
        }
    }
}
impl Server {
    pub fn user(&self, id: &str) -> User {
        assert!(
            self.0.facts.users.contains_key(id),
            "unknown fauxlack user {id}"
        );
        User {
            server: self.clone(),
            id: id.into(),
        }
    }
    pub async fn attached(&self, bot: &str) -> Result<(), tokio::time::error::Elapsed> {
        tokio::time::timeout(Duration::from_secs(30), self.until_attached(bot)).await
    }
    #[expect(
        clippy::let_underscore_must_use,
        reason = "the wait fails only when the sender is gone, and self holds it"
    )]
    pub(crate) async fn until_attached(&self, bot: &str) {
        let _ = self
            .changes()
            .wait_for(|_| {
                let state = self.0.state.lock();
                state
                    .attachments
                    .get(bot)
                    .and_then(Attachment::sender)
                    .is_some()
            })
            .await;
    }
    pub(crate) fn changes(&self) -> watch::Receiver<u64> {
        self.0.changed.subscribe()
    }
    pub fn transcript(&self) -> Transcript {
        self.snapshot(|_| true)
    }
    pub fn channel_name(&self, id: &str) -> Option<&str> {
        self.container(id)?.name.as_deref()
    }
    pub(crate) fn id(&self) -> &str {
        &self.0.id
    }
    pub(crate) fn people(&self) -> &BTreeMap<String, Person> {
        &self.0.facts.users
    }
    pub(crate) fn containers(&self) -> &BTreeMap<String, Container> {
        &self.0.facts.containers
    }
    pub(crate) fn person(&self, id: &str) -> Option<&Person> {
        self.0.facts.users.get(id)
    }
    pub(crate) fn container(&self, id: &str) -> Option<&Container> {
        self.0.facts.containers.get(id)
    }
    pub(crate) fn attach(
        &self,
        bot: &str,
    ) -> Option<(TransportIdentity, dekopon_concurrency::Receiver<Delivery>)> {
        let user = self.person(bot)?;
        if !user.bot {
            return None;
        }
        let identity = user.identity(bot);
        let (sender, receiver) =
            dekopon_concurrency::Queue::backpressure("fauxlack.attachments", 64);
        let mut state = self.0.state.lock();
        if state
            .attachments
            .get(bot)
            .and_then(Attachment::sender)
            .is_some()
        {
            return None;
        }
        state
            .attachments
            .insert(bot.into(), Attachment::Here(sender));
        drop(state);
        self.bump();
        Some((identity, receiver))
    }
    pub(crate) fn agents(&self) -> Vec<String> {
        self.0.state.lock().attachments.keys().cloned().collect()
    }
    // The gateway drops a message that mentions no agent, except in a direct message.
    pub(crate) fn addressed(&self, container: &Container, text: &str) -> Vec<String> {
        let mut agents = self.agents();
        agents.retain(|agent| {
            container.members.contains(agent)
                && match container.kind {
                    ConversationKind::DirectMessage => true,
                    ConversationKind::Channel
                    | ConversationKind::Thread
                    | ConversationKind::GroupDirectMessage => self
                        .person(agent)
                        .is_some_and(|person| person.identity(agent).is_addressed(text)),
                }
        });
        agents
    }
    pub(crate) async fn stop(&self, message: &Message, agent: &str) -> Result<(), PostError> {
        let attached = {
            let state = self.0.state.lock();
            state
                .attachments
                .get(agent)
                .and_then(Attachment::sender)
                .cloned()
        };
        attached
            .ok_or(PostError::Stopping)?
            .send(Delivery::Stopped(message.clone()))
            .await
            .map_err(|_undelivered| PostError::Stopping)
    }
    pub(crate) fn step(&self, asked: &str, agent: &str, call: &CallLine<'_>) {
        let steps = number(asked).and_then(|number| {
            let state = self.0.state.lock();
            state.messages.get(&number)?.steps.clone()
        });
        let Some(steps) = steps else { return };
        let sent = serde_json::to_value(call).map(|call| {
            steps.try_send(Step {
                agent: agent.into(),
                call,
            })
        });
        match sent {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::debug!(%error, "gateway.fauxlack.step.dropped"),
            Err(error) => tracing::debug!(%error, "gateway.fauxlack.step.unrendered"),
        }
    }
    // What agents have completed in answer to a post since `after`, oldest first.
    pub(crate) fn answers(&self, asked: &str, after: u64) -> Vec<(u64, Message)> {
        let mut answers: Vec<_> = self
            .0
            .state
            .lock()
            .messages
            .values()
            .filter(|row| row.message.answers.as_deref() == Some(asked))
            .filter_map(|row| match row.state {
                MessageState::Final(completed) if completed > after => {
                    Some((completed, row.message.clone()))
                }
                MessageState::Final(_) | MessageState::Posted | MessageState::Progress => None,
            })
            .collect();
        answers.sort_by_key(|(completed, _)| *completed);
        answers
    }
    pub(crate) fn detach(&self, bot: &str) {
        self.0
            .state
            .lock()
            .attachments
            .insert(bot.into(), Attachment::Left);
        self.bump();
    }
    fn bump(&self) {
        self.0.changed.send_modify(|revision| *revision += 1);
    }
    pub(crate) fn snapshot(&self, filter: impl Fn(&Message) -> bool) -> Transcript {
        Transcript {
            messages: self
                .0
                .state
                .lock()
                .messages
                .values()
                .filter_map(|row| {
                    let visible = match row.state {
                        MessageState::Posted | MessageState::Final(_) => true,
                        MessageState::Progress => false,
                    };
                    (visible && filter(&row.message)).then(|| row.message.clone())
                })
                .collect(),
        }
    }
    pub(crate) async fn publish(&self, draft: Draft<'_>) -> Result<Posted, PostError> {
        self.publish_watched(draft, Watch::default()).await
    }
    pub(crate) async fn publish_watched(
        &self,
        draft: Draft<'_>,
        Watch {
            mut arrivals,
            steps,
            asked,
        }: Watch,
    ) -> Result<Posted, PostError> {
        let Draft {
            author,
            container,
            thread,
            text,
            context,
            files,
            answers,
            publication,
        } = draft;
        let facts = self
            .container(container)
            .ok_or(PostError::UnknownContainer)?;
        if !facts.members.iter().any(|member| member == author) {
            return Err(PostError::NotAMember);
        }
        let _admission = self.0.posting.acquire().await?;
        let (posted, deliveries) = {
            let mut state = self.0.state.lock();
            match publication {
                Publication::Posted => {
                    if state
                        .attachments
                        .values()
                        .any(|agent| agent.sender().is_none())
                    {
                        return Err(PostError::Stopping);
                    }
                    let bytes = file_bytes(&files);
                    if bytes > 0 && state.needed_bytes() + bytes > KEPT_BYTES {
                        return Err(PostError::Full);
                    }
                }
                // What a turn already answers is taken to the end.
                Publication::Progress | Publication::Final => {}
            }
            let asked = answers
                .and_then(number)
                .and_then(|number| state.messages.get(&number))
                .map_or(asked, |row| Weak::clone(&row.asked));
            state.next_message += 1;
            let number = state.next_message;
            let id = format!("m{number}");
            let root = match facts.kind {
                ConversationKind::Channel | ConversationKind::Thread => {
                    Some(thread.unwrap_or(&id).to_owned())
                }
                ConversationKind::DirectMessage | ConversationKind::GroupDirectMessage => None,
            };
            let observer = Thread {
                server: self.clone(),
                container: container.into(),
                root: root.clone(),
                cursor: Arc::new(Mutex::new("fauxlack.cursor", state.completion)),
            };
            let message = Message {
                id,
                author: author.into(),
                container: container.into(),
                thread: root,
                text: text.into(),
                context: context.map(str::to_owned),
                files,
                answers: answers.map(str::to_owned),
            };
            let kind = match publication {
                Publication::Final => {
                    state.completion += 1;
                    MessageState::Final(state.completion)
                }
                Publication::Posted => MessageState::Posted,
                Publication::Progress => MessageState::Progress,
            };
            state.messages.insert(
                number,
                Row {
                    message: message.clone(),
                    state: kind,
                    steps,
                    asked,
                },
            );
            state.trim(number);
            let deliveries = state
                .attachments
                .iter()
                .filter(|(bot, _)| facts.members.contains(bot))
                .filter_map(|(bot, agent)| Some((arrivals.remove(bot), agent.sender()?.clone())))
                .collect::<Vec<_>>();
            (
                Posted {
                    message,
                    thread: observer,
                },
                deliveries,
            )
        };
        self.bump();
        for (arrival, sender) in deliveries {
            let delivery = Delivery::Posted {
                message: posted.message.clone(),
                arrival,
            };
            // A detached reader owns no delivery; bounded sends otherwise backpressure this post.
            if sender.send(delivery).await.is_err() {
                self.bump();
            }
        }
        Ok(posted)
    }
    pub(crate) fn files(&self, names: &[&str]) -> Result<Vec<Arc<File>>, PostError> {
        names
            .iter()
            .map(|name| {
                self.0
                    .facts
                    .files
                    .get(*name)
                    .cloned()
                    .ok_or(PostError::UnknownFile)
            })
            .collect()
    }
    pub(crate) fn read_file(&self, id: &str) -> Option<Arc<File>> {
        let state = self.0.state.lock();
        self.0
            .facts
            .files
            .values()
            .chain(state.messages.values().flat_map(|row| &row.message.files))
            .find(|file| file.id == id)
            .cloned()
    }
    // A file lives as long as a message that carries it.
    pub(crate) fn new_files(&self, files: Vec<(String, String, Vec<u8>)>) -> Vec<Arc<File>> {
        let mut state = self.0.state.lock();
        files
            .into_iter()
            .map(|(name, mime, bytes)| {
                state.next_file += 1;
                Arc::new(File {
                    id: format!("f{}", state.next_file),
                    name,
                    mime,
                    bytes,
                })
            })
            .collect()
    }
    pub(crate) fn progress(&self, id: &str, text: &str, operation: Progress) -> bool {
        let Some(number) = number(id) else {
            return false;
        };
        let mut state = self.0.state.lock();
        if !state.messages.contains_key(&number) {
            return false;
        }
        match operation {
            Progress::Delete => {
                state.messages.remove(&number);
            }
            Progress::Edit => {
                if let Some(row) = state.messages.get_mut(&number) {
                    row.message.text = text.into();
                    row.state = MessageState::Progress;
                }
            }
            Progress::Finalize { files, context } => {
                let already = state
                    .messages
                    .get(&number)
                    .is_some_and(|row| match row.state {
                        MessageState::Final(_) => true,
                        MessageState::Posted | MessageState::Progress => false,
                    });
                if already {
                    return false;
                }
                state.completion += 1;
                let completion = state.completion;
                if let Some(row) = state.messages.get_mut(&number) {
                    row.message.text = text.into();
                    row.message.files = files;
                    row.message.context = context;
                    row.state = MessageState::Final(completion);
                }
                state.trim(number);
            }
        }
        drop(state);
        self.bump();
        true
    }
}
pub(crate) struct Draft<'a> {
    pub author: &'a str,
    pub container: &'a str,
    pub thread: Option<&'a str>,
    pub text: &'a str,
    pub context: Option<&'a str>,
    pub files: Vec<Arc<File>>,
    pub answers: Option<&'a str>,
    pub publication: Publication,
}
pub(crate) enum Publication {
    Posted,
    Progress,
    Final,
}
pub(crate) enum Progress {
    Edit,
    Delete,
    Finalize {
        files: Vec<Arc<File>>,
        context: Option<String>,
    },
}
impl User {
    pub async fn post(&self, container: &str, text: &str) -> Result<Posted, PostError> {
        self.post_with(container, text, &[]).await
    }
    pub async fn post_with(
        &self,
        container: &str,
        text: &str,
        files: &[&str],
    ) -> Result<Posted, PostError> {
        self.server
            .publish(Draft {
                author: &self.id,
                container,
                thread: None,
                text,
                context: None,
                files: self.server.files(files)?,
                answers: None,
                publication: Publication::Posted,
            })
            .await
    }
    pub async fn reply(&self, posted: &Posted, text: &str) -> Result<Posted, PostError> {
        if !Arc::ptr_eq(&self.server.0, &posted.thread.server.0) {
            return Err(PostError::UnknownContainer);
        }
        self.server
            .publish(Draft {
                author: &self.id,
                container: &posted.message.container,
                thread: posted.message.thread.as_deref(),
                text,
                context: None,
                files: Vec::new(),
                answers: None,
                publication: Publication::Posted,
            })
            .await
    }
}
impl Posted {
    pub fn id(&self) -> &str {
        &self.message.id
    }
    pub(crate) fn message(&self) -> &Message {
        &self.message
    }
    pub fn thread(&self) -> Thread {
        self.thread.clone()
    }
}
impl Thread {
    pub fn transcript(&self) -> Transcript {
        self.server
            .snapshot(|message| message.container == self.container && message.thread == self.root)
    }
    pub async fn next_from(&self, bot: &str, timeout: Duration) -> Message {
        let mut changed = self.server.0.changed.subscribe();
        let waiting = async {
            loop {
                {
                    let mut cursor = self.cursor.lock();
                    let state = self.server.0.state.lock();
                    let next = state
                        .messages
                        .values()
                        .filter_map(|row| match row.state {
                            MessageState::Final(sequence)
                                if sequence > *cursor
                                    && row.message.author == bot
                                    && row.message.container == self.container
                                    && row.message.thread == self.root =>
                            {
                                Some((sequence, &row.message))
                            }
                            MessageState::Final(_)
                            | MessageState::Posted
                            | MessageState::Progress => None,
                        })
                        .min_by_key(|(sequence, _)| *sequence);
                    if let Some((sequence, message)) = next {
                        *cursor = sequence;
                        return message.clone();
                    }
                }
                #[expect(
                    clippy::expect_used,
                    reason = "self.server holds the watch sender throughout this wait"
                )]
                changed.changed().await.expect("world is owned by thread");
            }
        };
        tokio::time::timeout(timeout, waiting)
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "fauxlack answer timed out: {:#?}",
                    self.transcript().messages
                )
            })
    }
}
impl Person {
    fn identity(&self, id: &str) -> TransportIdentity {
        TransportIdentity {
            user_id: Some(id.into()),
            handle: Some(self.name.clone()),
        }
    }
}
pub(crate) fn number(id: &str) -> Option<u64> {
    id.strip_prefix('m')?.parse().ok()
}
