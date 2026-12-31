use super::*;
use crate::store::Owed;
use dekopon_broker_protocol::ChatTransportKind;

const POSTED: &str = "It answers again.\n\nhttps://example.internal is up";
const PRINTS: &str = "echo https://example.internal is up";

fn posting(script: &str) -> Probe {
    Probe::scripted_for_test(script).posting(true)
}

pub(super) fn until_ready(script: &str) -> Schedule {
    Schedule::Watch {
        probe: posting(script),
        every: Duration::from_secs(60),
        until: Duration::from_secs(600),
    }
}

pub(super) fn every_minute(script: &str) -> Schedule {
    Schedule::Repeat {
        probe: Some(posting(script)),
        every_seconds: 60.try_into().unwrap(),
        first: None,
    }
}

fn set(store: &WakeStore, anchor: Anchor, schedule: Schedule, ago: Duration) {
    let note = "It answers again.".to_owned();
    store
        .register(anchor, note, SystemTime::now() - ago, schedule)
        .unwrap();
}

fn check(store: &WakeStore, now: SystemTime, output: &str) -> Resolved {
    let tick = store.take_due(now).unwrap().ticks.remove(0);
    let output = output.to_owned();
    tick.resolve(store, Verdict::Fire { output }, now).unwrap()
}

pub(super) fn found(store: &WakeStore, anchor: Anchor, schedule: Schedule, output: &str) {
    set(store, anchor, schedule, Duration::from_secs(61));
    drop(check(store, SystemTime::now(), output));
}

fn finding(resolved: Resolved) -> Option<(String, crate::wake::DeliveryTicket)> {
    match resolved {
        Resolved::Fired(delivery) => {
            let message = delivery.fired.into_inbound();
            match message.message_id.owed() {
                Some(Owed::Finding(text)) => Some((text.clone(), delivery.ticket)),
                other => panic!("a finding is posted, not {other:?}"),
            }
        }
        Resolved::Rearmed => None,
        Resolved::Gone => panic!("the reminder stays"),
    }
}

fn room(directory: tempfile::TempDir, models: &Arc<ModelScript>) -> Room {
    let mut broker = socket(directory.path());
    if !broker.socket_path.exists() {
        broker = broker_back(directory.path(), Vec::new());
    }
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(models)), (4, 16));
    room.document["routes"]["/slack/dev"]["memory"] =
        json!({"mode": "persistent", "summaries": "off"});
    room
}

// The chat has a post before its history does, and the wake is settled after both.
async fn settled(room: &Room) {
    room.until(|| {
        wakes::stored_wakes(&room.store)
            .iter()
            .all(|wake| wake["pending"].is_null())
    })
    .await;
}

#[derive(Clone, Copy, Debug)]
enum Home {
    Resident,
    Journal,
    Space,
    Room(ConversationKind),
}

fn alert_stem(room: &Room) -> String {
    let journal = room.directory.path().join("journal");
    let route = journal_route();
    let agent = route.agent.as_str();
    let [file] = &journal_files(&journal, &route)[..] else {
        panic!("expected one conversation journal");
    };
    let records = journal_records(&journal.join(agent).join(file));
    assert!(
        records
            .iter()
            .any(|(_, items)| items[1]["assistant"]["text"] == POSTED)
    );
    format!("{agent}/{}", file.strip_suffix(".jsonl").unwrap())
}

#[test]
fn a_finding_posts_without_a_model_call_and_shares_the_next_turns_conversation_id() {
    let homes = [
        Home::Journal,
        Home::Resident,
        Home::Space,
        Home::Room(ConversationKind::GroupDirectMessage),
        Home::Room(ConversationKind::Thread),
    ];
    for (home, repeats) in homes
        .into_iter()
        .flat_map(|home| [(home, false), (home, true)])
    {
        let mut stem = None;
        let spans = Messages::of(traced(async {
            let models = ModelScript::new([answer("hello"), answer("the site"), answer("extra")]);
            let mut room = room(temporary(), &models);
            let mut asked = match home {
                Home::Resident | Home::Journal => wakes::slack_message("hi"),
                Home::Space => owned_slack_message("hi", false),
                Home::Room(kind) => room.follows(kind, "hi"),
            };
            let journaled = match home {
                Home::Resident => false,
                Home::Journal | Home::Space | Home::Room(_) => true,
            };
            if journaled {
                room.remembers();
            }
            asked.transport = "dev".to_owned();
            asked.addressed = Some(true);
            if let Home::Room(ConversationKind::Thread) = home {
                asked.slack_private_follow = true;
            }
            let person = Anchor::from_inbound(&asked, &journal_route()).unwrap();
            let anchor = match home {
                Home::Space => person.as_space().unwrap(),
                Home::Resident | Home::Journal | Home::Room(_) => person,
            };
            let serving = room.serve().await;
            serving.send(asked.clone()).await;
            room.until(|| room.chat.posted() == ["hello"]).await;

            let schedule = if repeats {
                every_minute(PRINTS)
            } else {
                until_ready(PRINTS)
            };
            set(&room.store, anchor, schedule, Duration::from_secs(61));
            serving.notice_new_wakes().await;
            room.until(|| room.chat.posted().len() == 2).await;
            room.posted_once_and_settled(&["hello", POSTED]).await;
            assert_eq!(models.requests(), 1, "{home:?}");
            settled(&room).await;
            let kept = wakes::stored_wakes(&room.store);
            assert_eq!(kept.len(), usize::from(repeats), "{home:?} {kept:?}");

            asked.message_id = MessageId::Native("1700000000.000009".to_owned());
            asked.text = "what was that?".to_owned();
            if asked.slack_room_text.is_some() {
                let said = crate::transport::SlackRoomText::Authored(asked.text.clone());
                asked.slack_room_text = Some(said);
            }
            serving.send(asked).await;
            room.until(|| room.chat.posted().len() == 3).await;
            let prompt = models.prompt(1);
            let said: Vec<_> = prompt
                .iter()
                .filter(|(_, text)| text.contains(POSTED))
                .map(|(role, _)| role.as_str())
                .collect();
            assert_eq!(said, ["assistant"], "{home:?} {prompt:?}");
            assert!(
                prompt
                    .iter()
                    .any(|(role, text)| role == "user" && text.contains("wake 1 fired.")),
                "{home:?} {prompt:?}"
            );
            serving.stop().await;
            stem = journaled.then(|| alert_stem(&room));
        }));
        let turns = spans.named("gateway.turn");
        let [_, alert, reply] = turns.as_slice() else {
            panic!(
                "{home:?} repeats={repeats}: expected three turns, got {}",
                turns.len()
            );
        };
        assert_ne!(alert.span_context.span_id(), reply.span_context.span_id());
        let id = attribute(reply, "gen_ai.conversation.id").unwrap();
        assert!(!id.is_empty());
        if let Some(stem) = stem {
            assert_eq!(id, stem, "{home:?} repeats={repeats}");
        }
        assert_eq!(
            attribute(alert, "gen_ai.conversation.id"),
            Some(id),
            "{home:?} repeats={repeats}"
        );
    }
}

#[tokio::test]
async fn a_posted_finding_ends_as_answered_and_one_the_chat_refused_as_a_failed_reply() {
    let models = ModelScript::forbidden();
    let mut room = room(temporary(), &models);
    found(&room.store, anchor(), until_ready("exit 1"), "up");
    room.chat.refusals.store(1, Ordering::SeqCst);
    let (capture, _guard) = capture_spans();
    let serving = room.serve().await;
    room.posted_once_and_settled(&["It answers again.\n\nup"])
        .await;
    serving.stop().await;
    let outcomes: Vec<_> = capture
        .records()
        .iter()
        .filter(|record| {
            matches!(record, dekopon_test_support::Record::Span { name, .. } if *name == "gateway.message")
        })
        .filter_map(|record| record.field("outcome").map(ToOwned::to_owned))
        .collect();
    assert_eq!(outcomes, ["reply-failed", "answered"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_post_leaves_the_notice_of_an_undelivered_answer_for_the_next_turn() {
    let models = ModelScript::new([answer("lost"), answer("here again")]);
    let mut room = room(temporary(), &models);
    room.remembers();
    room.chat.refusals.store(2, Ordering::SeqCst);
    let serving = room.serve().await;
    serving.send(wakes::slack_message("hi")).await;
    room.until(|| models.requests() == 1 && room.chat.refusals.load(Ordering::SeqCst) == 0)
        .await;
    let ago = Duration::from_secs(61);
    set(&room.store, anchor(), until_ready(PRINTS), ago);
    serving.notice_new_wakes().await;
    room.posted_once_and_settled(&[POSTED]).await;
    serving.send(wakes::slack_message("and now?")).await;
    room.until(|| room.chat.posted().len() == 2).await;
    let (_, asked) = models.prompt(1).pop().unwrap();
    assert!(asked.contains("deliver"), "{asked}");
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_or_a_refused_post_between_the_finding_and_the_chat_gives_one_post() {
    for schedule in [until_ready, every_minute] {
        let directory = temporary();
        {
            let acquired = acquire(&directory.path().join("state.sqlite"));
            let (store, _) = restored(&acquired, SystemTime::now());
            let up = "https://example.internal is up";
            found(&store, anchor(), schedule("exit 1"), up);
            let saved = wakes::stored_wakes(&store);
            assert_eq!(saved[0]["pending"]["owed"]["finding"], POSTED);
        }
        let models = ModelScript::forbidden();
        let mut before = room(directory, &models);
        before.chat.refusals.store(2, Ordering::SeqCst);
        let serving = before.serve().await;
        before.posted_once_and_settled(&[POSTED]).await;
        assert_eq!(before.chat.refusals.load(Ordering::SeqCst), 0);
        serving.stop().await;

        let mut after = room(before.into_directory(), &models);
        let serving = after.serve().await;
        after.posted_once_and_settled(&[]).await;
        serving.stop().await;
        assert_eq!(models.requests(), 0);
    }
}

#[test]
fn a_repeat_posts_each_new_finding_and_is_silent_when_nothing_changed() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let mut now = SystemTime::now();
    set(&store, anchor(), every_minute("true"), Duration::ZERO);
    for (printed, expected) in [
        ("down", Some("down")),
        ("down", None),
        ("up", Some("up")),
        ("", None),
        ("up", Some("up")),
    ] {
        now += Duration::from_secs(61);
        let posted = finding(check(&store, now, printed)).map(|(text, ticket)| {
            ticket.settle(DeliveryDisposition::Handled).unwrap();
            text
        });
        let expected = expected.map(|finding| format!("It answers again.\n\n{finding}"));
        assert_eq!(posted, expected, "{printed}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_check_and_a_time_that_ran_out_start_a_turn() {
    let long_ago = Duration::from_secs(601);
    let minute = Duration::from_secs(61);
    for (schedule, ago, told) in [
        (
            until_ready("exit 3"),
            minute,
            "stopped because its probe exited 3",
        ),
        (every_minute("exit 3"), minute, "probe failed (exit 3)"),
        (until_ready("exit 1"), long_ago, "gave up waiting"),
    ] {
        let models = ModelScript::new([answer("I looked at it")]);
        let mut room = room(temporary(), &models);
        set(&room.store, anchor(), schedule, ago);
        let serving = room.serve().await;
        room.until(|| !room.chat.posted().is_empty()).await;
        room.posted_once_and_settled(&["I looked at it"]).await;
        assert_eq!(models.requests(), 1);
        let (_, asked) = models.prompt(0).pop().unwrap();
        assert!(asked.contains(told), "{asked}");
        serving.stop().await;
    }
}

#[test]
fn what_a_check_printed_pings_nobody_and_the_note_stays_as_written() {
    let printed = "<!channel> <@U0123ABC> @here @alice\n";
    let text = |kind| crate::wake::finding_text(kind, "For <@U1>:", printed);
    assert_eq!(
        text(ChatTransportKind::Slack),
        "For <@U1>:\n\n&lt;!channel&gt; &lt;@U0123ABC&gt; @here @alice"
    );
    assert_eq!(
        text(ChatTransportKind::Telegram),
        "For <@U1>:\n\n<!channel> <@\u{2060}U0123ABC> @\u{2060}here @\u{2060}alice"
    );
    for kind in [ChatTransportKind::Discord, ChatTransportKind::Whatsapp] {
        assert_eq!(text(kind), format!("For <@U1>:\n\n{}", printed.trim_end()));
    }
    let only = |note, output| crate::wake::finding_text(ChatTransportKind::Slack, note, output);
    assert_eq!(only("", "up"), "up");
    assert_eq!(only("It is up.", " \n"), "It is up.");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_finding_too_long_for_a_post_is_cut_and_says_so() {
    let directory = temporary();
    {
        let acquired = acquire(&directory.path().join("state.sqlite"));
        let (store, _) = restored(&acquired, SystemTime::now());
        found(&store, anchor(), until_ready("exit 1"), &"<".repeat(8000));
    }
    let models = ModelScript::forbidden();
    let mut room = room(directory, &models);
    let serving = room.serve().await;
    room.until(|| !room.chat.posted().is_empty()).await;
    let posted = room.chat.posted().remove(0);
    assert!(posted.starts_with("It answers again.\n\n&lt;"), "{posted}");
    assert!(posted.contains("truncated by the gateway"), "{posted}");
    assert!(posted.len() <= crate::transport::MAX_OUTBOUND_TEXT_BYTES);
    assert!(!posted.contains('<'));
    serving.stop().await;
}

fn chats() -> [ReplyTarget; 4] {
    [
        ReplyTarget::Telegram {
            chat_id: 42,
            reply_to: None,
            message_thread_id: None,
        },
        ReplyTarget::Discord {
            channel_id: "100".to_owned(),
            reply_to: None,
        },
        ReplyTarget::WhatsApp {
            recipient: "15550000001".to_owned(),
        },
        ReplyTarget::Slack {
            channel: "d0123abc".to_owned(),
            thread_ts: None,
        },
    ]
}

fn anchor_replying(reply: ReplyTarget) -> Anchor {
    let mut asked = wakes::slack_message("hi");
    asked.transport = "dev".to_owned();
    asked.reply = reply;
    Anchor::from_inbound(&asked, &journal_route()).unwrap()
}

async fn long_finding(reply: ReplyTarget, schedule: fn(&str) -> Schedule) {
    let directory = temporary();
    {
        let acquired = acquire(&directory.path().join("state.sqlite"));
        let (store, _) = restored(&acquired, SystemTime::now());
        let anchor = anchor_replying(reply.clone());
        found(&store, anchor, schedule("exit 1"), &"x".repeat(4096));
    }
    let models = ModelScript::new([answer("the site")]);
    let mut room = room(directory, &models);
    room.remembers();
    let serving = room.serve().await;
    room.until(|| !room.chat.posted().is_empty()).await;
    let posted = room.chat.posted().remove(0);
    room.posted_once_and_settled(&[&posted]).await;
    assert!(posted.starts_with("It answers again.\n\nx"), "{reply:?}");
    assert!(posted.contains("truncated by the gateway"), "{reply:?}");
    assert!(posted.len() <= 4096, "{reply:?} {}", posted.len());
    serving.send(wakes::slack_message("what was that?")).await;
    room.until(|| room.chat.posted().len() == 2).await;
    let kept = models.prompt(0);
    assert!(
        kept.iter()
            .any(|(role, text)| role == "assistant" && *text == posted),
        "{reply:?} {kept:?}"
    );
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_finding_over_one_message_is_cut_to_one_and_the_history_has_what_was_posted() {
    let runs = chats().into_iter().flat_map(|reply| {
        [until_ready, every_minute].map(|schedule| long_finding(reply.clone(), schedule))
    });
    futures_util::future::join_all(runs).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_set_before_a_restart_still_posts_what_it_finds_after_it() {
    for schedule in [until_ready, every_minute] {
        let directory = temporary();
        {
            let acquired = acquire(&directory.path().join("state.sqlite"));
            let (store, _) = restored(&acquired, SystemTime::now());
            let ago = Duration::from_secs(61);
            set(&store, anchor(), schedule(PRINTS), ago);
        }
        let models = ModelScript::forbidden();
        let mut room = room(directory, &models);
        let serving = room.serve().await;
        room.posted_once_and_settled(&[POSTED]).await;
        assert_eq!(models.requests(), 0);
        serving.stop().await;
    }
}

fn journal_bytes(directory: &Path) -> u64 {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            if path.is_dir() {
                journal_bytes(&path)
            } else {
                fs::metadata(&path).unwrap().len()
            }
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn findings_in_a_quiet_chat_keep_the_journal_within_its_agents_limit() {
    const CAP: u64 = 8 * 1024;
    const FINDINGS: usize = 5;
    for followed in [false, true] {
        let models = ModelScript::new([answer("the site")]);
        let mut room = room(temporary(), &models);
        let mut asked = if followed {
            room.follows(ConversationKind::GroupDirectMessage, "hi")
        } else {
            wakes::slack_message("hi")
        };
        asked.transport = "dev".to_owned();
        asked.addressed = Some(true);
        room.remembers();
        let runner = Arc::get_mut(&mut room.runner).unwrap();
        let journal = Arc::get_mut(runner.journal.as_mut().unwrap()).unwrap();
        journal.agent_bytes.insert("reviewer".to_owned(), CAP);
        let anchor = Anchor::from_inbound(&asked, &journal_route()).unwrap();
        let serving = room.serve().await;
        let mut posted = Vec::new();
        for finding in 0..FINDINGS {
            let printed = format!("{finding}").repeat(3000);
            let ago = Duration::from_secs(61);
            let schedule = until_ready(&format!("echo {printed}"));
            set(&room.store, anchor.clone(), schedule, ago);
            serving.notice_new_wakes().await;
            posted.push(format!("It answers again.\n\n{printed}"));
            let expected: Vec<_> = posted.iter().map(String::as_str).collect();
            room.posted_once_and_settled(&expected).await;
            settled(&room).await;
            let held = journal_bytes(&room.directory.path().join("journal"));
            assert!((3000..=CAP).contains(&held), "{followed} {finding}: {held}");
        }
        asked.message_id = MessageId::Native("1700000000.000009".to_owned());
        serving.send(asked).await;
        room.until(|| room.chat.posted().len() == FINDINGS + 1)
            .await;
        let prompt = models.prompt(0);
        let has = |finding: usize| prompt.iter().any(|(_, text)| *text == posted[finding]);
        assert!(has(FINDINGS - 1) && !has(0), "{followed} {prompt:?}");
        serving.stop().await;
    }
}

#[test]
fn a_finding_waiting_its_turn_is_listed_as_one_that_posts() {
    use dekopon_shell::wake::ListedWake;
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    found(&store, anchor(), until_ready("exit 1"), "up");
    let listed = store.list(anchor().subject(), SystemTime::now());
    assert!(
        matches!(listed[..], [ListedWake::WaitingItsTurn { post: true, .. }]),
        "{listed:?}"
    );
}

#[test]
fn a_reminder_saved_without_the_option_starts_turns_and_its_row_is_unchanged() {
    use crate::store::WakeRow;
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    for post in [false, true] {
        let probe = || Probe::scripted_for_test("exit 1").posting(post);
        for schedule in [
            Schedule::Watch {
                probe: probe(),
                every: Duration::from_secs(60),
                until: Duration::from_secs(600),
            },
            Schedule::Repeat {
                probe: Some(probe()),
                every_seconds: 60.try_into().unwrap(),
                first: None,
            },
        ] {
            set(&store, anchor(), schedule, Duration::ZERO);
        }
    }
    let rows = wakes::stored_wakes(&store);
    let flag = |row: &Value| {
        let kind = &row["kind"];
        [kind.get("post"), kind["check"].get("post")]
            .into_iter()
            .flatten()
            .next()
            .cloned()
    };
    let flags: Vec<_> = rows.iter().map(flag).collect();
    assert_eq!(flags, [None, None, Some(json!(true)), Some(json!(true))]);
    for row in rows {
        let read: WakeRow = serde_json::from_value(row.clone()).unwrap();
        assert_eq!(serde_json::to_value(read).unwrap(), row);
    }
}
