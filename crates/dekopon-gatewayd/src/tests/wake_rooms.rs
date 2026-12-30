use super::slack_room_journal::{RoomDriver, mapped, room_message, room_route};
use super::*;
use crate::{
    config::MemoryLevel,
    follow::{FollowHome, FollowTable},
    routes::BoundRoute,
    store::ConversationKey,
    transport::SlackRoomText,
    wake::{Anchor, Delivery, Probe, Resolved, Verdict, WakeStore, store::Schedule},
};
use dekopon_broker_protocol::RouteKind;
use std::time::SystemTime;

const ROOT: &str = "1700000000.000001";
const FIRED: &str = "[gateway: wake 1 fired. Your note from when it was scheduled:]\ncall mom";
const MINUTE: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Chat {
    PrivateThread,
    PublicThread,
    Group(MemoryLevel),
}

const SHARED: [Chat; 3] = [
    Chat::PrivateThread,
    Chat::Group(MemoryLevel::Thread),
    Chat::Group(MemoryLevel::Channel),
];

impl Chat {
    fn route(self) -> BoundRoute {
        let mut route = room_route();
        let level = match self {
            Self::PrivateThread | Self::PublicThread => {
                route.follow = true;
                route.conversation.kind = ConversationKindMatch::Kinds(vec![RouteKind::Channel]);
                MemoryLevel::Thread
            }
            Self::Group(level) => level,
        };
        if let MemoryPolicy::Persistent(window) = &mut route.memory {
            window.level = level;
        }
        route
    }

    fn post(self, user: &str, second: u32, text: &str) -> InboundMessage {
        let mut post = room_message(user, &format!("1700000000.{second:06}"), ROOT, text);
        post.assets.clear();
        // Slack posts a thread's first message to its channel.
        let kind = match second {
            1 => ConversationKind::Channel,
            _ => ConversationKind::Thread,
        };
        match self {
            Self::PrivateThread => post.conversation.kind = kind,
            Self::PublicThread => {
                post.conversation.kind = kind;
                post.slack_room_text = None;
            }
            Self::Group(_) => {}
        }
        post
    }
}

struct Room {
    chat: Chat,
    route: BoundRoute,
    directory: tempfile::TempDir,
    broker: ResolvedBroker,
    models: Arc<ModelScript>,
    gateway: Option<Gateway>,
    driver: Arc<RoomDriver>,
}

struct Gateway {
    runner: Arc<SessionRunner>,
    follow: Arc<FollowTable>,
    store: Arc<WakeStore>,
}

impl Gateway {
    fn boots(
        store: Arc<WakeStore>,
        broker: &ResolvedBroker,
        models: &Arc<ModelScript>,
        directory: &Path,
    ) -> Self {
        let now = SystemTime::now();
        let durable = store.durable_for_test().unwrap();
        let follows = durable.restore(now).unwrap().follows.into_iter();
        let follows = follows
            .map(|(key, row)| (FollowHome::Conversation(key.unwrap()), row))
            .collect();
        let follow = FollowTable::restored(Some(Arc::clone(durable)), follows, now);
        let follow = Arc::new(follow);
        let journal = directory.join("journal");
        let runner = journaled_runner(broker.clone(), Arc::new(Arc::clone(models)), &journal);
        let mut runner = Arc::into_inner(runner).unwrap();
        runner.follow = Some(Arc::clone(&follow));
        runner.wakes = Some(Arc::clone(&store));
        Self {
            runner: Arc::new(runner),
            follow,
            store,
        }
    }
}

impl Room {
    async fn new<const N: usize>(
        chat: Chat,
        who: [&str; N],
        turns: impl IntoIterator<Item = Result<AssistantTurn, InferenceError>>,
    ) -> Self {
        let who = who.map(|who| mapped(who, "cli-probe.upper"));
        Self::answered(chat, who.into(), turns).await
    }

    async fn answered(
        chat: Chat,
        broker: Vec<ResponseEnvelope>,
        turns: impl IntoIterator<Item = Result<AssistantTurn, InferenceError>>,
    ) -> Self {
        let directory = temporary();
        let (broker, _) =
            host_action_responses(directory.path(), broker, FIXTURE_WAKE_ACTIONS).await;
        let models = ModelScript::results(turns);
        let store = wakes::wake_store(directory.path());
        let gateway = Gateway::boots(store, &broker, &models, directory.path());
        Self {
            chat,
            route: chat.route(),
            directory,
            broker,
            models,
            gateway: Some(gateway),
            driver: Arc::default(),
        }
    }

    fn gateway(&self) -> &Gateway {
        self.gateway.as_ref().unwrap()
    }

    fn store(&self) -> &Arc<WakeStore> {
        &self.gateway().store
    }

    fn restart(&mut self) {
        let bounds = self.store().bounds();
        self.gateway = None;
        let directory = self.directory.path();
        let store = wakes::restored_wakes(directory, bounds);
        self.gateway = Some(Gateway::boots(store, &self.broker, &self.models, directory));
    }

    fn follows(&self) {
        let place = self.chat.post("u1", 2, "").conversation;
        let transport = self.route.transport.parse().unwrap();
        let home = FollowHome::Conversation(ConversationKey::of(&transport, &place));
        self.gateway()
            .follow
            .stay_and_write(&self.route.follow_key(&place), home, SystemTime::now())
            .unwrap();
    }

    fn leaves(&self) {
        let key = self
            .route
            .follow_key(&self.chat.post("u1", 1, "").conversation);
        self.gateway().follow.leave(&key).unwrap();
    }

    fn anchor(&self) -> Anchor {
        let mut post = self.chat.post("u1", 1, "set it");
        crate::session::join_followed_room(Some(&self.gateway().follow), &self.route, &mut post);
        Anchor::from_inbound(&post, &self.route).unwrap()
    }

    fn reminds(&self, anchor: Anchor, schedule: Schedule) {
        let set = SystemTime::now() - Duration::from_secs(3);
        self.store()
            .register(anchor, "call mom".to_owned(), set, schedule)
            .unwrap();
    }

    fn reminds_once(&self) {
        let after = Duration::from_secs(1);
        self.reminds(self.anchor(), Schedule::Once { after });
    }

    fn due(&self, at: SystemTime) -> Delivery {
        self.store().take_due(at).unwrap().fired.remove(0)
    }

    async fn run(&self, message: InboundMessage, ticket: Option<crate::wake::DeliveryTicket>) {
        crate::session::run_session_resolving(
            Arc::clone(&self.gateway().runner),
            self.route.clone(),
            message,
            Arc::clone(&self.driver) as Arc<dyn ChatDriver>,
            (String::new(), None, ticket),
            |_, _| None,
        )
        .await;
    }

    async fn says(&self, user: &str, second: u32, text: &str) {
        self.run(self.chat.post(user, second, text), None).await;
    }

    async fn fires(&self) {
        self.fires_at(SystemTime::now()).await;
    }

    async fn fires_at(&self, at: SystemTime) {
        let Delivery { fired, ticket } = self.due(at);
        self.run(fired.into_inbound(), Some(ticket)).await;
    }

    fn prompt(&self, index: usize) -> String {
        self.models
            .prompt(index)
            .into_iter()
            .map(|(_, text)| text)
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn stands(&self, index: usize, counts: &[(&str, usize)]) {
        let prompt = self.prompt(index);
        for (text, count) in counts {
            assert_eq!(
                prompt.matches(text).count(),
                *count,
                "{:?} {text}: {prompt}",
                self.chat
            );
        }
    }
}

fn says(text: &str) -> Result<AssistantTurn, InferenceError> {
    Ok(answer(text))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_knows_the_chat_and_the_chat_knows_what_it_said() {
    let rooms = SHARED.into_iter().chain([Chat::PublicThread]);
    for (chat, restarted, by_channel) in rooms.flat_map(|chat| {
        [(false, false), (true, false), (false, true), (true, true)]
            .map(|(restarted, by_channel)| (chat, restarted, by_channel))
    }) {
        if by_channel && matches!(chat, Chat::Group(_)) {
            continue;
        }
        let runs_as = if by_channel { "channel-space" } else { "alice" };
        let turns = [says("Noted."), says("Two are open."), says("Did it.")];
        let mut room = Room::new(chat, ["alice", runs_as, "bob"], turns).await;
        room.follows();
        room.says("u1", 1, "The release is r-7313.").await;
        let mut anchor = room.anchor();
        if by_channel {
            anchor = anchor.as_space().unwrap();
        }
        let after = Duration::from_secs(1);
        room.reminds(anchor, Schedule::Once { after });
        if restarted {
            room.restart();
        }
        room.fires().await;
        room.says("u2", 3, "Do the second one.").await;

        room.stands(1, &[("r-7313", 1), ("Noted.", 1), (FIRED, 1)]);
        room.stands(2, &[("r-7313", 1), (FIRED, 1), ("Two are open.", 1)]);
        if chat != Chat::PublicThread {
            let said = format!("authenticated participant: {runs_as}]\n{FIRED}");
            assert!(room.prompt(2).contains(&said), "{}", room.prompt(2));
        }
        assert!(wakes::stored_wakes(room.store()).is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeating_reminder_leaves_each_firing_in_the_shared_history() {
    for chat in SHARED {
        let turns = [says("First round."), says("Second round."), says("Fine.")];
        let room = Room::new(chat, ["alice", "alice", "bob"], turns).await;
        room.follows();
        room.reminds(
            room.anchor(),
            Schedule::Repeat {
                probe: None,
                every_seconds: 60.try_into().unwrap(),
                first: Some(Duration::from_secs(1)),
            },
        );
        room.fires().await;
        room.fires_at(SystemTime::now() + MINUTE).await;
        room.says("u2", 3, "Do the second one.").await;
        room.stands(2, &[(FIRED, 2), ("First round.", 1), ("Second round.", 1)]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_leaves_what_it_found_in_the_shared_history() {
    for (chat, restarted, repeats) in SHARED.into_iter().flat_map(|chat| {
        [(false, false), (true, false), (false, true)]
            .map(|(restarted, repeats)| (chat, restarted, repeats))
    }) {
        let probe = Probe::scripted_for_test("echo ready");
        let schedule = if repeats {
            Schedule::Repeat {
                probe: Some(probe),
                every_seconds: 60.try_into().unwrap(),
                first: None,
            }
        } else {
            Schedule::Watch {
                probe,
                every: MINUTE,
                until: 10 * MINUTE,
            }
        };
        let turns = [says("The build passed."), says("Fine.")];
        let mut room = Room::new(chat, ["alice", "bob"], turns).await;
        room.follows();
        let owner = room.anchor().claim(dekopon_broker_protocol::Trigger::Wake);
        room.reminds(room.anchor(), schedule);
        if restarted {
            room.restart();
        }
        let due = SystemTime::now() + MINUTE;
        let tick = room.store().take_due(due).unwrap().ticks.remove(0);
        let found = Verdict::Fire {
            output: "build b-42 is green".to_owned(),
        };
        let Resolved::Fired(found) = tick.resolve(room.store(), found, due).unwrap() else {
            panic!("a finding fires")
        };
        let Delivery { fired, ticket } = *found;
        room.run(fired.into_inbound(), Some(ticket)).await;
        room.says("u2", 3, "Which build?").await;
        {
            let callers = room.models.callers.lock();
            assert_eq!(callers.len(), 2);
            assert!(callers[0].subjects == owner.subjects);
            assert_eq!(callers[0].agent, owner.agent);
            assert!(callers[1].subjects != owner.subjects);
        }
        room.stands(1, &[(FIRED, 1), ("b-42", 1), ("The build passed.", 1)]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_wake_leaves_nothing_in_the_shared_history_and_a_refused_post_stays() {
    for (chat, news) in SHARED
        .into_iter()
        .flat_map(|chat| [(chat, false), (chat, true)])
    {
        let broker = vec![
            follow_dispatch::denied(),
            follow_dispatch::denied(),
            mapped("alice", "cli-probe.upper"),
        ];
        let room = Room::answered(chat, broker, [says("Fine.")]).await;
        room.follows();
        room.says("u2", 2, "The release is r-7313.").await;
        if news {
            let now = SystemTime::now();
            subscriptions::follow(room.store(), room.anchor(), now);
            let hear = |id| {
                let report = subscriptions::finished(id, 1);
                room.store().hear(&report, now).unwrap();
            };
            hear(1);
            let Delivery { fired, ticket } = room.due(now);
            let message = fired.into_inbound();
            hear(2);
            room.run(message, Some(ticket)).await;
        } else {
            room.reminds_once();
            room.fires().await;
        }
        assert!(wakes::stored_wakes(room.store()).is_empty());
        let removed = "I removed subscription";
        let told = room.driver.0.lock().last().unwrap().1.clone();
        assert_eq!(told.starts_with(removed), news, "{chat:?}: {told}");
        room.says("u1", 3, "What did I miss?").await;
        room.stands(
            0,
            &[
                ("r-7313", 1),
                ("gateway: wake", 0),
                ("call mom", 0),
                ("say how it went", 0),
                ("failure", 0),
            ],
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_job_notice_leaves_nothing_in_the_shared_history_and_a_refused_post_stays() {
    let no_grants = || {
        let who = Some("bob".parse().unwrap());
        ResponseEnvelope::chat_capabilities(Vec::new(), Vec::new(), BTreeMap::new(), who)
    };
    for (chat, denied, asks) in SHARED.into_iter().flat_map(|chat| {
        [(true, false), (true, true), (false, false), (false, true)]
            .map(|(denied, asks)| (chat, denied, asks))
    }) {
        let refusal = || match denied {
            true => follow_dispatch::denied(),
            false => no_grants(),
        };
        let broker = vec![refusal(), refusal(), mapped("alice", "cli-probe.upper")];
        let room = Room::answered(chat, broker, [says("Fine.")]).await;
        room.follows();
        room.says("u2", 2, "The release is r-7313.").await;
        let job = dekopon_process::JobId::new(1);
        let notice = if asks {
            room.anchor().question_inbound(
                dekopon_process::SubagentId::new(job, 1),
                "is b-42 the build?".to_owned(),
                None,
                None,
                CancelSignal::never(),
            )
        } else {
            let text = "[gateway: job 1 finished, exit 0, after 1s]\necho b-42\nb-42";
            room.anchor().job_inbound(job, text.to_owned(), None)
        };
        room.run(notice, None).await;
        room.says("u1", 3, "What did I miss?").await;
        room.stands(
            0,
            &[
                ("r-7313", 1),
                ("b-42", 0),
                ("gateway: job", 0),
                ("your subagent", 0),
            ],
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_renewed_subscription_learns_that_its_channel_is_private() {
    let turns = [says("It failed."), says("Did it.")];
    let mut room = Room::new(Chat::PrivateThread, ["alice", "bob"], turns).await;
    room.follows();
    let now = SystemTime::now();
    let mut unmarked = room.chat.post("u1", 1, "follow it");
    unmarked.slack_room_text = None;
    let unmarked = Anchor::from_inbound(&unmarked, &room.route).unwrap();
    subscriptions::follow(room.store(), unmarked, now);
    let target = subscriptions::subscription_target("acme/widget", 17);
    let note = "say how it went".to_owned();
    room.store()
        .subscribe(
            room.anchor(),
            subscriptions::request(target, note),
            now,
            10 * MINUTE,
        )
        .unwrap();
    room.restart();
    let report = subscriptions::finished(1, 1);
    room.store().hear(&report, now).unwrap();
    room.fires().await;
    room.says("u2", 3, "Fix it.").await;
    room.stands(1, &[("failure", 1), ("It failed.", 1)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_reads_the_history_its_thread_has_when_it_fires() {
    for (restarted, left) in [(false, false), (true, false), (false, true), (true, true)] {
        let turns = [
            says("Kept apart."),
            says("Noted."),
            says("Two are open."),
            says("Did it."),
        ];
        let who = ["alice", "alice", "alice", "bob"];
        let mut room = Room::new(Chat::PrivateThread, who, turns).await;
        room.says("u1", 1, "The draft is d-1111.").await;
        if !left {
            room.reminds_once();
        }
        room.follows();
        room.says("u1", 2, "The release is r-7313.").await;
        if left {
            room.reminds_once();
            room.leaves();
        }
        if restarted {
            room.restart();
        }
        room.fires().await;
        let (ordinary, shared) = if left { (1, 0) } else { (0, 1) };
        room.stands(2, &[("d-1111", ordinary), ("r-7313", shared), (FIRED, 1)]);
        if left {
            room.follows();
        }
        room.says("u2", 3, "Do the second one.").await;
        room.stands(
            3,
            &[("r-7313", 1), (FIRED, shared), ("Two are open.", shared)],
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_that_waited_for_the_budget_stands_in_the_shared_history_once() {
    use dekopon_model_token_governor::{MeterKind, Refusal, Retry, Tokens};
    for (chat, restarted) in SHARED
        .into_iter()
        .flat_map(|chat| [(chat, false), (chat, true)])
    {
        let spent = Err(InferenceError::OverBudget(Refusal {
            owner: dekopon_model_token_governor::BudgetOwner::Agent(chat.route().agent),
            meter: MeterKind::Credit,
            limit: Tokens(1_000),
            remaining: -10,
            requested: Tokens(100),
            retry: Retry::After(Duration::ZERO),
        }));
        let turns = [spent, says("Two are open."), says("Did it.")];
        let mut room = Room::new(chat, ["alice", "alice", "bob"], turns).await;
        room.follows();
        room.reminds_once();
        room.fires().await;
        assert_eq!(wakes::stored_wakes(room.store()).len(), 1);
        if restarted {
            room.restart();
        }
        room.fires_at(SystemTime::now() + MINUTE).await;
        assert!(wakes::stored_wakes(room.store()).is_empty());
        room.says("u2", 3, "Do the second one.").await;
        room.stands(2, &[(FIRED, 1), ("Two are open.", 1)]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_that_neither_its_model_nor_its_chat_took_is_saved_once_when_it_runs() {
    use dekopon_model::error::ProviderFailure;
    for chat in SHARED {
        let down = Err(InferenceError::Provider(ProviderFailure::new(503, "down")));
        let turns = [down, says("Two are open."), says("Did it.")];
        let room = Room::new(chat, ["alice", "alice", "bob"], turns).await;
        room.follows();
        room.reminds_once();
        let Delivery { fired, ticket } = room.due(SystemTime::now());
        crate::session::run_session_resolving(
            Arc::clone(&room.gateway().runner),
            room.route.clone(),
            fired.into_inbound(),
            Arc::new(Deaf) as Arc<dyn ChatDriver>,
            (String::new(), None, Some(ticket)),
            |_, _| None,
        )
        .await;
        assert_eq!(wakes::stored_wakes(room.store()).len(), 1);
        room.fires_at(SystemTime::now() + MINUTE).await;
        room.says("u2", 3, "Do the second one.").await;
        room.stands(2, &[(FIRED, 1), ("ran again", 0), ("Two are open.", 1)]);
    }
}

struct Deaf;

#[async_trait]
impl ChatDriver for Deaf {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        RecordingDriver::default().attachments_per_reply()
    }

    async fn reply(
        &self,
        _target: &ReplyTarget,
        _reply: OutboundReply,
    ) -> Result<(), TransportError> {
        Err(TransportError::Closed)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_reminder_the_restart_offers_again_runs_and_repeats_no_note() {
    for chat in SHARED {
        let turns = [says("One is open."), says("Two are open."), says("Did it.")];
        let mut room = Room::new(chat, ["alice", "alice", "bob"], turns).await;
        room.follows();
        room.reminds_once();
        let Delivery { fired, ticket } = room.due(SystemTime::now());
        let first = fired.into_inbound();
        let id = first.message_id.room_id();
        room.run(first, None).await;
        drop(ticket);
        room.restart();
        let Delivery { fired, ticket } = room.due(SystemTime::now() + MINUTE);
        let again = fired.into_inbound();
        assert_eq!(again.message_id.room_id(), id);
        room.run(again, Some(ticket)).await;
        room.stands(1, &[(FIRED, 2), ("One is open.", 1)]);
        room.says("u2", 3, "Do the second one.").await;
        room.stands(
            2,
            &[
                (FIRED, 1),
                ("One is open.", 1),
                ("[gateway: wake 1 ran again]", 1),
                ("Two are open.", 1),
            ],
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_requests_news_is_saved_in_the_words_its_turn_was_told() {
    for chat in SHARED {
        let turns = [says("Both failed."), says("Did it.")];
        let room = Room::new(chat, ["alice", "bob"], turns).await;
        room.follows();
        let now = SystemTime::now();
        subscriptions::follow(room.store(), room.anchor(), now);
        let hear = |id| {
            let report = subscriptions::finished(id, 1);
            room.store().hear(&report, now).unwrap();
        };
        hear(1);
        let Delivery { fired, ticket } = room.due(now);
        let message = fired.into_inbound();
        let first = message.text.clone();
        hear(2);
        room.run(message, Some(ticket)).await;
        let told = room.prompt(0);
        assert!(told.contains("A GitHub watch started this turn."));
        assert!(!told.contains(&first), "{chat:?}: {told}");
        let news = told
            .lines()
            .filter(|line| line.contains("failure"))
            .collect::<Vec<_>>();
        assert_eq!(news.len(), 2, "{chat:?}: {told}");
        room.says("u2", 3, "Fix the second one.").await;
        room.stands(1, &[(news[0], 1), (news[1], 1), ("Both failed.", 1)]);
    }
}

#[test]
fn only_a_private_channels_wake_stores_that_and_an_old_row_fires_as_before() {
    let public = Chat::PublicThread;
    let group = Chat::Group(MemoryLevel::Thread);
    for (chat, stored) in [
        (Chat::PrivateThread, Some(true)),
        (public, None),
        (group, None),
    ] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let set = SystemTime::now() - Duration::from_secs(3);
        let anchor = Anchor::from_inbound(&chat.post("u1", 1, "set it"), &chat.route()).unwrap();
        let once = Schedule::Once {
            after: Duration::from_secs(1),
        };
        store
            .register(anchor, "call mom".to_owned(), set, once)
            .unwrap();
        let mut row = wakes::stored_wakes(&store).remove(0);
        let private = |row: &Value| row["anchor"].get("privateChannel").cloned();
        assert_eq!(private(&row), stored.map(Value::from), "{chat:?}");
        let bounds = store.bounds();
        drop(store);
        let restored = wakes::restored_wakes(directory.path(), bounds);
        assert_eq!(private(&wakes::stored_wakes(&restored)[0]), private(&row));

        row["anchor"]
            .as_object_mut()
            .unwrap()
            .remove("privateChannel");
        let old = serde_json::from_value(row).unwrap();
        let (store, _) = WakeStore::restored(None, vec![old], None, Vec::new(), bounds);
        let fired = store.take_due(SystemTime::now()).unwrap().fired.remove(0);
        let message = fired.fired.into_inbound();
        assert_eq!(message.slack_room_text.is_some(), chat == group, "{chat:?}");
        fired
            .ticket
            .settle(crate::wake::DeliveryDisposition::Handled)
            .unwrap();
    }
}

#[test]
fn a_digest_and_an_interrupted_jobs_notice_carry_no_room_text() {
    for chat in SHARED {
        let anchor = Anchor::from_inbound(&chat.post("u1", 1, "set it"), &chat.route()).unwrap();
        let restored = Anchor::restored(anchor.row()).unwrap();
        let notice =
            restored.job_inbound(dekopon_process::JobId::new(1), "interrupted".into(), None);
        assert!(notice.slack_room_text.is_none() && !notice.slack_private_follow);
        let fired = |origin| {
            anchor.inbound(
                (dekopon_agent::wake::WakeId(1), SystemTime::now()),
                "daily".into(),
                ("daily".into(), crate::wake::Owed::Turn),
                origin,
                crate::wake::WakeTurn::default(),
            )
        };
        let digest = fired(crate::wake::WakeOrigin::Digest(
            crate::store::CheckState::Ready,
        ));
        assert!(digest.slack_room_text.is_none() && !digest.slack_private_follow);
        let reminder = fired(crate::wake::WakeOrigin::Scheduled);
        assert!(matches!(
            reminder.slack_room_text,
            Some(SlackRoomText::Authored(text)) if text == "daily"
        ));
    }
}

#[test]
fn each_firing_has_its_own_place_among_the_posts_and_an_offer_again_keeps_it() {
    let chat = Chat::Group(MemoryLevel::Thread);
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let anchor = Anchor::from_inbound(&chat.post("u1", 1, "set it"), &chat.route()).unwrap();
    let set = SystemTime::UNIX_EPOCH + Duration::from_millis(1_700_000_000_250);
    let repeat = Schedule::Repeat {
        probe: None,
        every_seconds: 60.try_into().unwrap(),
        first: None,
    };
    store
        .register(anchor, "call mom".to_owned(), set, repeat)
        .unwrap();
    let place = |delivery: Delivery, disposition: Option<crate::wake::DeliveryDisposition>| {
        let id = delivery.fired.into_inbound().message_id.room_id().unwrap();
        match disposition {
            Some(disposition) => drop(delivery.ticket.settle(disposition).unwrap()),
            None => drop(delivery.ticket),
        }
        id
    };
    let due = |at| store.take_due(at).unwrap().fired.remove(0);
    let first = place(due(set + MINUTE), None);
    assert_eq!(first, "1700000060.250000-wake-1");
    let handled = || Some(crate::wake::DeliveryDisposition::Handled);
    let later = SystemTime::now() + MINUTE;
    assert_eq!(place(due(later), handled()), first);
    let second = place(due(SystemTime::now() + MINUTE), handled());
    assert!(
        first < second && second.ends_with(".250000-wake-1"),
        "{second}"
    );
}

impl Room {
    fn visitor(&self) {
        let mut watch = subscriptions::request(
            subscriptions::subscription_target("acme/widget", 17),
            "watch".into(),
        );
        watch.comments = true;
        let now = SystemTime::now();
        self.store()
            .subscribe(self.anchor(), watch, now, subscriptions::FOLLOWED)
            .unwrap();
        self.store().quote(&subscriptions::visitor(7), now).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_quotes_follow_the_history_shared_with_a_second_member() {
    for chat in SHARED {
        let room = Room::new(
            chat,
            ["alice", "bob", "alice"],
            [says("watch"), says("nine")],
        )
        .await;
        room.says("u1", 1, "earlier question").await;
        room.visitor();
        let mut post = chat.post("u2", 3, "time?");
        if matches!(chat, Chat::Group(_)) {
            post.conversation.thread = Some("1700000000.000002".into());
        }
        room.run(post, None).await;
        let visible = usize::from(chat != Chat::Group(MemoryLevel::Thread));
        room.stands(1, &[("earlier question", visible), ("ferry-7", visible)]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_quotes_first_recalled_by_a_tool_get_one_reminder() {
    let mut room = Room::new(
        Chat::Group(MemoryLevel::Thread),
        ["alice"; 6],
        [
            says("one"),
            says("two"),
            says("three"),
            says("four"),
            Ok(read_record("read", 1)),
            Ok(read_record("again", 1)),
            says("nine"),
        ],
    )
    .await;
    if let MemoryPolicy::Persistent(window) = &mut room.route.memory {
        window.limits.max_turns = 1;
    }
    room.visitor();
    for second in 1..=5 {
        room.says("u1", second, "time?").await;
    }
    let reminder = "Use and attribute facts.";
    room.stands(4, &[("ferry-7", 0), (reminder, 0)]);
    room.stands(5, &[("ferry-7", 1), (reminder, 1)]);
    room.stands(6, &[("ferry-7", 2), (reminder, 1)]);
}
