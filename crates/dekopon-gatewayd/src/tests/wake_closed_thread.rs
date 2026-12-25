use super::*;
use crate::{
    session::{SEALED_THREAD_REPLY, UNAUTHORIZED_REPLY, WALL_CLOCK_REPLY},
    wake::CLOSED_THREAD,
};

const JOB_CLOSED: &str = "This thread is closed and its output can't be read from another one, so ask for the work again in a new thread.";

fn in_thread(text: &str) -> InboundMessage {
    let mut inbound = owned_slack_message(text, false);
    inbound.transport = "dev".to_owned();
    inbound
}

fn person() -> Anchor {
    Anchor::from_inbound(&in_thread("remind me"), &journal_route()).unwrap()
}

fn room(directory: tempfile::TempDir, broker: ResolvedBroker, models: &Arc<ModelScript>) -> Room {
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(models)), (4, 16));
    room.document["routes"][0]["memory"] = json!({"mode": "persistent", "summaries": "off"});
    room.remembers();
    room
}

fn followed(room: &mut Room) -> InboundMessage {
    let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    let mut inbound = in_thread("build it");
    let key = journal_route().follow_key(&inbound.conversation);
    table
        .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    let invitation = table.ticket(&key, SystemTime::now()).invitation().unwrap();
    inbound.message_id = MessageId::Follow("1700000000.000002".into(), invitation);
    Arc::get_mut(&mut room.runner).unwrap().follow = Some(table);
    inbound
}

async fn close(room: &Room) {
    let mut route = journal_route();
    route.follow = true;
    let inbound = in_thread("too much");
    let key =
        crate::conversation::ConversationKey::of(&route.agent, "dev", &inbound.conversation, None);
    assert!(crate::session::seal_conversation(&room.runner, &route, &inbound, &key).await);
}

fn promise(store: &WakeStore, anchor: Anchor, note: &str, schedule: Schedule) {
    let long_ago = Room::past() - DAY;
    store
        .register(anchor, note.to_owned(), long_ago, schedule)
        .unwrap();
}

fn daily(check: Option<&str>) -> Schedule {
    Schedule::Repeat {
        probe: check.map(Probe::scripted_for_test),
        first: None,
        every_seconds: std::num::NonZeroU32::new(86_400).unwrap(),
    }
}

fn watch_for(probe: Probe) -> Schedule {
    Schedule::Watch {
        probe,
        every: DAY,
        until: DAY * 3,
    }
}

async fn posts(room: &Room, expected: &[String]) {
    room.until(|| room.chat.posted().len() >= expected.len())
        .await;
    room.until(|| {
        room.store
            .next_at()
            .is_none_or(|at| at > SystemTime::now() + GRACE)
    })
    .await;
    tokio::time::sleep(SOON * 3).await;
    let mut posted = room.chat.posted();
    posted.sort();
    let mut expected = expected.to_vec();
    expected.sort();
    assert_eq!(posted, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_thread_gets_each_reminder_due_there_once_and_keeps_the_repeating_ones() {
    for (restarted, refusals) in [(false, 0), (true, 0), (false, 7)] {
        let directory = temporary();
        let broker = broker_back(directory.path(), Vec::new());
        let models = ModelScript::forbidden();
        let mut room = room(directory, broker, &models);
        close(&room).await;
        let once = || Schedule::Once { after: SOON };
        promise(&room.store, person(), "call mom", once());
        promise(&room.store, channel_anchor(), "standup", once());
        let build = watch_for(Probe::scripted_for_test("echo green"));
        promise(&room.store, person(), "the build", build);
        promise(&room.store, person(), "drink water", daily(None));
        promise(&room.store, person(), "disk", daily(Some("echo 91% full")));
        promise(
            &room.store,
            person(),
            "certs",
            daily(Some("echo expired; exit 3")),
        );
        let digest = watch_for(Probe::scripted_for_test("echo changed").into_digest());
        promise(&room.store, channel_anchor(), "digest", digest);
        subscriptions::follow(&room.store, person(), SystemTime::now());
        room.store
            .hear(&subscriptions::finished(1, 1), SystemTime::now())
            .unwrap();
        if restarted {
            let directory = room.into_directory();
            let broker = socket(directory.path());
            room = self::room(directory, broker, &models);
        }
        room.chat.refusals.store(refusals, Ordering::SeqCst);
        let serving = room.serve().await;
        let closed = |note: &str| format!("Reminder: {note}\n\n{CLOSED_THREAD}");
        posts(
            &room,
            &[
                closed("call mom"),
                closed("standup"),
                closed("the build\n\ngreen"),
                closed("drink water"),
                format!("Reminder: disk\n\nIts check found something. {CLOSED_THREAD}"),
                closed("certs\n\nexpired"),
                closed("say how it went\n\nacme/widget#17:\n- ci.yml #1 finished: failure on commit aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa (run id 1)"),
            ],
        )
        .await;
        assert_eq!(room.chat.refusals.load(Ordering::SeqCst), 0);
        assert_eq!(models.requests(), 0);
        let mut kept: Vec<_> = wakes::stored_wakes(&room.store)
            .iter()
            .map(|wake| wake["note"].as_str().unwrap().to_owned())
            .collect();
        kept.sort();
        assert_eq!(
            kept,
            ["certs", "digest", "disk", "drink water", "say how it went"]
        );
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_thread_reads_which_job_ended_and_how_even_when_its_follow_ended_with_it() {
    for (follows, refusals) in [(false, 0), (true, 0), (false, 2)] {
        let directory = temporary();
        let broker = broker_back(directory.path(), Vec::new());
        let models = ModelScript::forbidden();
        let mut room = room(directory, broker, &models);
        let inbound = if follows {
            followed(&mut room)
        } else {
            in_thread("build it")
        };
        close(&room).await;
        room.chat.refusals.store(refusals, Ordering::SeqCst);
        let serving = room.serve().await;
        room.ends_for(&inbound, "make build");
        serving.notice_new_wakes().await;
        posts(
            &room,
            &[format!(
                "Job 1, started in this thread, has ended (exit 1). {JOB_CLOSED}"
            )],
        )
        .await;
        assert_eq!(room.chat.refusals.load(Ordering::SeqCst), 0);
        assert_eq!(room.owed_jobs(), 0);
        assert_eq!(models.requests(), 0);
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_thread_reads_after_a_restart_which_jobs_ended_and_which_it_cut() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::forbidden();
    let room = room(directory, broker, &models);
    close(&room).await;
    room.ends_for(&in_thread("build it"), "make build");
    let cut = job(&person(), 7, crate::store::millis(SystemTime::now()));
    room.durable
        .commit(vec![(person().key(), Change::JobStarted(cut))])
        .unwrap();
    let directory = room.into_directory();
    let broker = socket(directory.path());
    let mut room = self::room(directory, broker, &models);
    let serving = room.serve().await;
    posts(
        &room,
        &[
            format!("Job 1, started in this thread, has ended, but a restart lost how. {JOB_CLOSED}"),
            format!("Job 7, started in this thread, was cut by a restart. Some of it may have happened. {JOB_CLOSED}"),
        ],
    )
    .await;
    assert_eq!(room.owed_jobs(), 0);
    assert_eq!(models.requests(), 0);
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_follow_was_left_in_an_open_thread_stays_silent() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::forbidden();
    let mut room = room(directory, broker, &models);
    let inbound = followed(&mut room);
    let table = room.runner.follow.as_ref().unwrap();
    let key = journal_route().follow_key(&inbound.conversation);
    table.leave(&key).unwrap();
    let serving = room.serve().await;
    room.ends_for(&inbound, "make build");
    assert_eq!(room.owed_jobs(), 1);
    serving.notice_new_wakes().await;
    room.until(|| room.owed_jobs() == 0).await;
    assert!(room.chat.posted().is_empty());
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn what_waited_behind_the_turn_that_ran_out_of_time_is_posted_in_the_thread_it_closed() {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let model = InterruptibleModel::new([answer("too late")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&model)), (4, 16));
    room.document["routes"][0]["limits"] =
        json!({"maxDurationMs": 1_000, "scriptTimeoutMs": 1_000});
    let serving = room.serve().await;
    serving.send(in_thread("the long question")).await;
    model.wait_until_entered().await;
    room.ends_for(&in_thread("build it"), "make build");
    once(&room.store, person(), "call mom", Room::past());
    serving.notice_new_wakes().await;
    let told = [
        WALL_CLOCK_REPLY.to_owned(),
        format!("Job 1, started in this thread, has ended (exit 1). {JOB_CLOSED}"),
        format!("Reminder: call mom\n\n{CLOSED_THREAD}"),
    ];
    posts(&room, &told).await;
    assert_eq!(room.chat.posted()[0], WALL_CLOCK_REPLY);
    serving.send(in_thread("are you there?")).await;
    room.until(|| room.chat.posted().len() == 4).await;
    assert_eq!(room.chat.posted()[3], SEALED_THREAD_REPLY);
    assert_eq!(model.requests(), 1);
    assert!(wakes::stored_wakes(&room.store).is_empty());
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_thread_never_reads_the_note_of_a_person_who_lost_access() {
    let directory = temporary();
    let denied =
        ResponseEnvelope::session_refused(&dekopon_broker_protocol::SessionRefusal::AgentDenied {
            principal: "reader".parse().unwrap(),
        });
    let (broker, _observed) = stub_broker(directory.path(), vec![denied]).await;
    let models = ModelScript::forbidden();
    let mut room = room(directory, broker, &models);
    close(&room).await;
    once(&room.store, person(), "call mom", Room::past());
    let serving = room.serve().await;
    room.posted_once_and_settled(&[UNAUTHORIZED_REPLY]).await;
    assert!(wakes::stored_wakes(&room.store).is_empty());
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_shared_memory_what_a_person_set_as_the_channel_meets_only_their_own_closed_thread()
{
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let model = InterruptibleModel::new([answer("still open")]);
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(&model)), (4, 16));
    room.document["routes"][0]["memory"] = json!({"mode": "oneShot"});
    room.document["routes"][0]["limits"] =
        json!({"maxDurationMs": 1_000, "scriptTimeoutMs": 1_000});
    let serving = room.serve().await;
    serving.send(in_thread("the long question")).await;
    model.wait_until_entered().await;
    once(&room.store, channel_anchor(), "standup", Room::past());
    let digest = watch_for(Probe::scripted_for_test("echo changed").into_digest());
    promise(&room.store, channel_anchor(), "digest", digest);
    subscriptions::follow(&room.store, channel_anchor(), SystemTime::now());
    room.store
        .hear(&subscriptions::finished(1, 1), SystemTime::now())
        .unwrap();
    let as_channel = channel_anchor().inbound(
        dekopon_agent::wake::WakeId(9),
        String::new(),
        (String::new(), crate::wake::Owed::Turn),
        crate::wake::WakeOrigin::Scheduled,
        crate::wake::WakeTurn::default(),
    );
    room.ends_for(&as_channel, "make build");
    serving.notice_new_wakes().await;
    let mut told = vec![
        WALL_CLOCK_REPLY.to_owned(),
        format!("Reminder: standup\n\n{CLOSED_THREAD}"),
        format!(
            "Reminder: say how it went\n\nacme/widget#17:\n- ci.yml #1 finished: failure on commit aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa (run id 1)\n\n{CLOSED_THREAD}"
        ),
        format!("Job 1, started in this thread, has ended (exit 1). {JOB_CLOSED}"),
    ];
    posts(&room, &told).await;
    assert_eq!(model.requests(), 1);
    let mut colleague = in_thread("remind us");
    colleague.subject =
        dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u8other".parse().unwrap())
            .unwrap();
    let theirs = Anchor::from_inbound(&colleague, &journal_route())
        .unwrap()
        .as_space()
        .unwrap();
    once(&room.store, theirs, "retro", Room::past());
    serving.notice_new_wakes().await;
    told.push("still open".to_owned());
    posts(&room, &told).await;
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_thread_is_offered_its_line_again_only_when_the_service_refused_it() {
    const TOPIC: i64 = 21;
    let ok = |body: &Value| format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{body}");
    let discord_took = json!({"id": DISCORD_MESSAGE, "channel_id": DISCORD_CHANNEL});
    let telegram_took = json!({"ok": true, "result": {
        "message_id": 7, "chat": {"id": -1001}, "is_topic_message": true, "message_thread_id": TOPIC,
    }});
    let services = [
        (
            "/messages",
            ReplyTarget::Discord {
                channel_id: DISCORD_CHANNEL.into(),
                reply_to: None,
            },
            ok(&discord_took),
            json!({"code": 50013}),
        ),
        (
            "/sendMessage",
            ReplyTarget::Telegram {
                chat_id: -1001,
                reply_to: None,
                message_thread_id: Some(TOPIC),
            },
            ok(&telegram_took),
            json!({"ok": false, "error_code": 403}),
        ),
    ];
    let driver = |target: &ReplyTarget, endpoint: &str| -> Arc<dyn ChatDriver> {
        if matches!(target, ReplyTarget::Discord { .. }) {
            discord(endpoint).driver()
        } else {
            telegram(endpoint).driver()
        }
    };
    for (method, target, took, refusal) in services {
        let unopened = driver(&target, "http://127.0.0.1:1")
            .reply(&target, OutboundReply::text("hello"))
            .await;
        assert!(!crate::progress::Delivery::of(unopened).may_have_landed());
        for (first, calls) in [
            (String::new(), 1),
            (
                "HTTP/1.1 200 OK\r\nContent-Length: 500\r\n\r\n{\"id\"".to_owned(),
                1,
            ),
            (ok(&json!("not json")).replace('"', ""), 1),
            (ok(&json!({"ok": true, "result": {}})), 1),
            (
                format!("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n{refusal}"),
                2,
            ),
        ] {
            let directory = temporary();
            let broker = broker_back(directory.path(), Vec::new());
            let models = ModelScript::forbidden();
            let mut room = room(directory, broker, &models);
            close(&room).await;
            let mut inbound = in_thread("remind me");
            inbound.reply = target.clone();
            let anchor = Anchor::from_inbound(&inbound, &journal_route()).unwrap();
            once(&room.store, anchor, "call mom", Room::past());
            let posted = Arc::new(AtomicUsize::new(0));
            let endpoint = serve_http({
                let (posted, first, took) = (Arc::clone(&posted), first.clone(), took.clone());
                move |path, _, body| {
                    assert!(
                        path.ends_with(method) && body.contains("call mom"),
                        "{path}"
                    );
                    match posted.fetch_add(1, Ordering::SeqCst) {
                        0 => first.clone().into_bytes(),
                        _ => took.clone().into_bytes(),
                    }
                }
            });
            let serving = room.serve_with(driver(&target, &endpoint)).await;
            room.until(|| wakes::stored_wakes(&room.store).is_empty())
                .await;
            tokio::time::sleep(SOON * 3).await;
            assert_eq!(posted.load(Ordering::SeqCst), calls, "{method}: {first:?}");
            serving.stop().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_drops_a_closed_threads_job_line_until_it_is_posted_and_nothing_after() {
    for stopped_first in [true, false] {
        let answers = temporary();
        let answering = broker_back(answers.path(), Vec::new()).socket_path;
        let directory = temporary();
        let broker = socket(directory.path());
        let listener = UnixListener::bind(&broker.socket_path).unwrap();
        fs::set_permissions(&broker.socket_path, fs::Permissions::from_mode(0o600)).unwrap();
        let asked = Arc::new(tokio::sync::Notify::new());
        let asking = Arc::clone(&asked);
        let (release, released) = tokio::sync::watch::channel(!stopped_first);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                asked.notify_one();
                released.clone().wait_for(|open| *open).await.unwrap();
                let mut onward = tokio::net::UnixStream::connect(&answering).await.unwrap();
                tokio::spawn(async move {
                    drop(tokio::io::copy_bidirectional(&mut stream, &mut onward).await);
                });
            }
        });
        let models = ModelScript::forbidden();
        let mut room = room(directory, broker, &models);
        close(&room).await;
        let inbound = in_thread("build it");
        let key = crate::conversation::ConversationKey::of(
            &"reviewer".parse().unwrap(),
            "dev",
            &inbound.conversation,
            None,
        );
        let serving = room.serve().await;
        let admitted = room
            .runner
            .jobs
            .admit_from(
                crate::jobs::Starter {
                    trace: None,
                    tree: &dekopon_process::TreeContext::new(
                        dekopon_process::Limits::default(),
                        dekopon_process::CallBudget::new(1),
                        room.runner.shell_threads.clone(),
                    ),
                    job: None,
                    invitation: None,
                    history: Some(crate::jobs::History {
                        key: key.clone(),
                        access: crate::asset::AssetAccess::one_shot(key.clone(), String::new()),
                    }),
                },
                (
                    crate::jobs::JobOwner::of(&inbound),
                    inbound.received_at.into_std(),
                ),
                Anchor::for_job(&inbound, &journal_route()).unwrap(),
                (Arc::from("make build"), Default::default()),
            )
            .unwrap();
        drop(admitted);
        let told = format!("Job 1, started in this thread, has ended (exit 1). {JOB_CLOSED}");
        asking.notified().await;
        if !stopped_first {
            posts(&room, std::slice::from_ref(&told)).await;
        }
        let (_, untold) = room.runner.jobs.cancel_owner_work(
            &crate::transport::CancelRequest::of(&inbound),
            crate::transport::OwnerStop::All,
        );
        room.runner.jobs.keep_untold_stops(untold);
        release.send_replace(true);
        posts(
            &room,
            if stopped_first {
                &[]
            } else {
                std::slice::from_ref(&told)
            },
        )
        .await;
        let dropped = room.runner.jobs.take_untold_stops(&key, "");
        assert_eq!(dropped.is_some(), stopped_first);
        assert_eq!(room.owed_jobs(), 0);
        serving.stop().await;
    }
}
