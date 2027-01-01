use super::*;
use crate::wake::{DeliveryDisposition, WaitLine};
use dekopon_model_token_governor::{
    Budget, MeterKind, MeterSpec, Metering, Refusal, Retry, Tokens, UnixMillis,
};

const WAIT: Duration = Duration::from_millis(400);
const LATE: &str = "[gateway: this was due at ";

fn refusal(retry: Retry) -> Refusal {
    Refusal {
        owner: dekopon_model_token_governor::BudgetOwner::Agent("reviewer".parse().unwrap()),
        meter: MeterKind::Rolling {
            period: Duration::from_secs(5 * 3_600),
        },
        limit: Tokens(1_000),
        remaining: -10,
        requested: Tokens(100),
        retry,
    }
}

pub(super) fn refused(retry: Retry) -> Result<AssistantTurn, InferenceError> {
    Err(InferenceError::OverBudget(refusal(retry)))
}

pub(super) fn spent() -> Result<AssistantTurn, InferenceError> {
    refused(Retry::After(WAIT))
}

fn waits(what: &str, then: &str) -> String {
    format!("{what}\n\n{} {then}", refusal(Retry::After(WAIT)))
}

pub(super) fn waiting_reminder(note: &str) -> String {
    waits(&format!("Reminder: {note}"), "I'll work on it then.")
}

fn room(broker: ResolvedBroker, directory: tempfile::TempDir, models: &Arc<ModelScript>) -> Room {
    let mut room = Room::new(directory, broker, Arc::new(Arc::clone(models)), (4, 16));
    room.remembers();
    room
}

fn room_with(
    turns: impl IntoIterator<Item = Result<AssistantTurn, InferenceError>>,
) -> (Room, Arc<ModelScript>) {
    let directory = temporary();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::results(turns);
    (room(broker, directory, &models), models)
}

fn rfc3339(at: SystemTime) -> String {
    humantime::format_rfc3339_seconds(at).to_string()
}

fn request(models: &ModelScript, index: usize) -> String {
    models.prompt(index).pop().unwrap().1
}

fn found(store: &WakeStore, anchor: Anchor, schedule: Schedule) {
    store
        .register(anchor, "call mom".to_owned(), Room::past() - DAY, schedule)
        .unwrap();
    let tick = store.take_due(SystemTime::now()).unwrap().ticks.remove(0);
    let output = "the check printed this".to_owned();
    let verdict = crate::wake::Verdict::Fire { output };
    drop(tick.resolve(store, verdict, SystemTime::now()).unwrap());
}

fn watched(store: &WakeStore, anchor: Anchor) {
    let watch = Schedule::Watch {
        probe: Probe::scripted_for_test("echo ready"),
        every: DAY,
        until: DAY * 3,
    };
    found(store, anchor, watch);
}

fn checked_daily(store: &WakeStore, anchor: Anchor) {
    let repeat = Schedule::Repeat {
        probe: Some(Probe::scripted_for_test("echo ready")),
        every_seconds: 86_400.try_into().unwrap(),
        first: None,
    };
    found(store, anchor, repeat);
}

fn followed(store: &WakeStore, anchor: Anchor) {
    let target = crate::tests::subscriptions::subscription_target("acme/widget", 17);
    let now = SystemTime::now();
    store
        .subscribe(
            anchor,
            subscriptions::request(target, "call mom".to_owned()),
            now,
            DAY,
        )
        .unwrap();
    store
        .hear(&crate::tests::subscriptions::finished(1, 1), now)
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn what_comes_due_over_budget_says_so_once_and_runs_late_once_the_budget_has_room() {
    type Schedules = fn(&WakeStore, Anchor);
    let one_time: Schedules = |store, anchor| {
        once(store, anchor, "call mom", Room::past());
    };
    let cases: [(Schedules, usize, &str); 3] = [
        (one_time, 0, "wake 1 fired"),
        (watched, 0, "wake 1 fired"),
        (checked_daily, 1, "wake 1 fired"),
    ];
    for (schedule, kept, opening) in cases {
        for anchor in [anchor(), channel_anchor()] {
            let (mut room, models) = room_with([spent(), spent(), Ok(answer("done"))]);
            let before = SystemTime::now() - Duration::from_secs(3);
            schedule(&room.store, anchor);
            let serving = room.serve().await;
            room.until(|| !room.chat.posted().is_empty()).await;
            assert_eq!(room.chat.posted(), [waiting_reminder("call mom")]);
            assert_eq!(wakes::stored_wakes(&room.store).len(), 1);
            assert_eq!(models.requests(), 1);
            room.posted_once_and_settled(&[&waiting_reminder("call mom"), "done"])
                .await;
            assert_eq!(models.requests(), 3);
            assert!(!request(&models, 0).contains(LATE));
            let late = request(&models, 2);
            let due = late.split_once(LATE).expect("a note about the wait").1;
            let (due, rest) = due.split_once(" and starts ").unwrap();
            let due = humantime::parse_rfc3339(due).unwrap();
            assert!(due >= before - Duration::from_secs(1) && due <= SystemTime::now());
            let reason = "late. It waited because a token budget was spent.]";
            assert!(
                rest.contains(&format!("{reason}\n[gateway: {opening}")),
                "{late}"
            );
            assert_eq!(wakes::stored_wakes(&room.store).len(), kept);
            serving.stop().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_ends_over_budget_says_so_once_and_its_result_is_read_late() {
    for by_channel in [false, true] {
        let (mut room, models) = room_with([spent(), spent(), Ok(answer("built"))]);
        let mut inbound = wakes::slack_message("start it");
        if by_channel {
            inbound = owned_slack_message("start it", false);
            inbound.transport = "dev".to_owned();
            let space = channel_anchor().subject().clone();
            inbound.subject = dekopon_core::AttestedSubject::one(space).unwrap();
        }
        // Finish admission before startup recovery can see the file without its live row.
        room.ends_for(&inbound, "make build");
        let serving = room.serve().await;
        room.until(|| !room.chat.posted().is_empty()).await;
        let line = waits("Job 1 ended.", "I'll look at it then.");
        assert_eq!(room.chat.posted(), [line.as_str()]);
        assert_eq!(room.owed_jobs(), 1);
        room.posted_once_and_settled(&[&line, "built"]).await;
        assert_eq!(models.requests(), 3);
        let (first, late) = (request(&models, 0), request(&models, 2));
        assert!(!first.contains(LATE), "{first}");
        assert!(late.contains(LATE), "{late}");
        let notice = first.split_once("[gateway: job 1 finished").unwrap().1;
        assert!(notice.contains("make build"), "{notice}");
        assert!(
            late.ends_with(&format!(
                "It waited because a token budget was spent.]\n[gateway: job 1 finished{notice}"
            )),
            "{late}"
        );
        room.until(|| room.owed_jobs() == 0).await;
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_in_the_wait_posts_no_second_line_and_keeps_the_due_time() {
    let hours = || refused(Retry::After(Duration::from_secs(3_600)));
    for is_job in [false, true] {
        let (mut room, _models) = room_with([hours()]);
        let set = SystemTime::now() - Duration::from_secs(5 * 3_600);
        if is_job {
            room.ends("make build");
        } else {
            once(&room.store, anchor(), "call mom", set);
        }
        let serving = room.serve().await;
        room.until(|| {
            room.store
                .next_at()
                .is_some_and(|at| at > SystemTime::now() + GRACE)
        })
        .await;
        assert_eq!(room.chat.posted().len(), 1);
        let task = serving.drain().await;
        assert!(matches!(task.await.unwrap(), ServeOutcome::Shutdown));
        let ended = SystemTime::now();
        let directory = room.into_directory();

        let broker = socket(directory.path());
        let models = ModelScript::results([spent(), Ok(answer("done"))]);
        let mut room = self::room(broker, directory, &models);
        let restarted = SystemTime::now();
        let serving = room.serve().await;
        room.posted_once_and_settled(&["done"]).await;
        assert_eq!(models.requests(), 2);
        let late = request(&models, 1);
        assert!(late.contains("a token budget was spent"), "{late}");
        if is_job {
            assert!(
                late.contains("job 1, ended before that: `jobs --result 1`"),
                "{late}"
            );
            let due = late.split_once(LATE).unwrap().1.split_once(' ').unwrap().0;
            assert!(humantime::parse_rfc3339(due).unwrap() <= ended, "{late}");
        } else {
            let due = set + Duration::from_secs(1);
            let elapsed = |at: SystemTime| at.duration_since(due).unwrap().as_secs();
            let mut seconds = elapsed(restarted)..=elapsed(SystemTime::now());
            let due = rfc3339(due);
            assert!(
                seconds.any(|s| {
                    let delay = humantime::format_duration(Duration::from_secs(s));
                    late.contains(&format!("{LATE}{due} and starts {delay} late."))
                }),
                "{late}"
            );
            assert!(wakes::stored_wakes(&room.store).is_empty());
        }
        room.until(|| room.owed_jobs() == 0).await;
        serving.stop().await;
    }
}

#[test]
fn a_repeat_that_comes_due_again_in_the_wait_runs_one_late_turn() {
    let directory = temporary();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, _replay) = restored(&acquired, SystemTime::now());
    let now = SystemTime::now();
    let minutes = |count: u64| Duration::from_secs(60 * count);
    let set = now - minutes(4) - Duration::from_secs(30);
    let every_minute = Schedule::Repeat {
        probe: None,
        every_seconds: 60.try_into().unwrap(),
        first: None,
    };
    store
        .register(anchor(), "water".to_owned(), set, every_minute)
        .unwrap();
    let mut first = due(&store, set + minutes(1));
    let wait = minutes(5);
    first
        .remove(0)
        .ticket
        .settle(DeliveryDisposition::OverBudget {
            until: SystemTime::now() + wait,
            line: WaitLine::Said,
        })
        .unwrap();
    assert!(due(&store, now + minutes(4)).is_empty());
    let mut late = due(&store, SystemTime::now() + wait);
    assert_eq!(late.len(), 1);
    let late = late.remove(0);
    late.ticket.settle(DeliveryDisposition::Handled).unwrap();
    assert!(due(&store, SystemTime::now()).is_empty());
    let next = store.next_at().unwrap();
    assert!(next > SystemTime::now() && next <= SystemTime::now() + minutes(1));
    let mut on_time = due(&store, next);
    let on_time = on_time.remove(0);
    assert!(!on_time.fired.into_inbound().text.contains(LATE));
    on_time.ticket.settle(DeliveryDisposition::Handled).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_cancelled_or_a_job_stopped_in_the_wait_runs_no_turn() {
    for (is_job, line) in [
        (false, waiting_reminder("call mom")),
        (true, waits("Job 1 ended.", "I'll look at it then.")),
    ] {
        let (room, models) = room_with([spent(), Ok(answer("too late"))]);
        let (id, offered) = if is_job {
            (None, end_jobs(&room, &["make build"]).await)
        } else {
            let id = once(&room.store, anchor(), "call mom", Room::past());
            let reminder = due(&room.store, SystemTime::now()).remove(0);
            let offered = (reminder.fired.into_inbound(), Some(reminder.ticket));
            (Some(id), vec![offered])
        };
        let before = SystemTime::now();
        run_together(&room, offered).await;
        let retry = room.store.next_at().expect("waiting for budget");
        assert!((before + WAIT..=SystemTime::now() + WAIT).contains(&retry));
        assert_eq!(room.chat.posted(), [line.as_str()]);
        let mut said = vec![line.as_str()];
        match id {
            Some(id) => {
                let cancelled = room.store.cancel_for(&anchor(), None, id).unwrap();
                assert_eq!(cancelled, dekopon_agent::wake::CancelledWake::BeforeItsTurn);
            }
            None => {
                assert_eq!(room.owed_jobs(), 1);
                let config = resolved(room.directory.path(), &room.document).await;
                let routes =
                    Arc::new(RoutingTable::bind(&config, &reviewer_and_planner()).unwrap());
                let stop = crate::transport::CancelRequest::of(&wakes::slack_message("stop"));
                let mut dispatcher =
                    Dispatcher::new(&room.runner, &routes).with_drivers(BTreeMap::from([(
                        stop.transport.clone(),
                        Arc::clone(&room.chat) as Arc<dyn ChatDriver>,
                    )]));
                dispatcher.press_stop(&stop);
                tokio::time::timeout(GRACE, dispatcher.finish_sessions())
                    .await
                    .unwrap();
                said.push(HALTED);
            }
        }
        let due = room.store.take_due(retry).unwrap();
        assert!(due.fired.is_empty() && due.jobs.is_empty() && due.ticks.is_empty());
        assert!(room.store.next_at().is_none());
        assert_eq!(room.chat.posted(), said);
        assert_eq!(models.requests(), 1);
        assert!(wakes::stored_wakes(&room.store).is_empty());
        assert_eq!(room.owed_jobs(), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_line_the_chat_did_not_take_is_posted_at_the_next_offer() {
    let hour = || refused(Retry::After(Duration::from_secs(3_600)));
    let (mut room, models) = room_with([hour(), spent(), Ok(answer("done"))]);
    room.chat.refusals.store(1, Ordering::SeqCst);
    once(&room.store, anchor(), "call mom", Room::past());
    let serving = room.serve().await;
    room.posted_once_and_settled(&[&waiting_reminder("call mom"), "done"])
        .await;
    assert_eq!(models.requests(), 3);
    serving.stop().await;

    let (mut room, models) = room_with([hour(), Ok(answer("done"))]);
    room.chat.refusals.store(1, Ordering::SeqCst);
    once(&room.store, anchor(), "call mom", Room::past());
    let serving = room.serve().await;
    room.posted_once_and_settled(&["done"]).await;
    let late = request(&models, 1);
    assert!(late.contains(LATE), "{late}");
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn work_too_big_for_the_whole_budget_says_so_and_ends() {
    let (mut room, models) = room_with([refused(Retry::Never), refused(Retry::Never)]);
    room.ends("make build");
    let serving = room.serve().await;
    room.until(|| !room.chat.posted().is_empty()).await;
    once(&room.store, anchor(), "call mom", Room::past());
    serving.notice_new_wakes().await;
    let too_big = refusal(Retry::Never).for_waiting_work().to_string();
    room.posted_once_and_settled(&[
        &format!("Job 1 ended.\n\n{too_big}"),
        &format!("Reminder: call mom\n\n{too_big}"),
    ])
    .await;
    assert_eq!(models.requests(), 2);
    assert!(wakes::stored_wakes(&room.store).is_empty());
    assert_eq!(room.owed_jobs(), 0);
    serving.stop().await;
}

#[tokio::test]
async fn a_resumed_reminder_keeps_its_deadline_on_both_budget_notices() {
    for retry in [Retry::Never, Retry::After(WAIT)] {
        let directory = temporary();
        let due = {
            let acquired = acquire(&directory.path().join("state/state.sqlite"));
            let (store, _) = restored(&acquired, SystemTime::now());
            once(&store, anchor(), "call mom", Room::past());
            let at = store.next_at().unwrap();
            assert_eq!(due(&store, at).len(), 1);
            at
        };
        let broker = broker_back(directory.path(), Vec::new());
        let models = ModelScript::results([refused(retry), Ok(answer("done"))]);
        let (room, mut gateway) =
            agent_change::with_settings(directory, broker, &models, false).await;
        assert!(room.store.next_at().is_none());
        agent_change::set_enabled(&room, true);
        gateway.reconcile().await;
        assert!(
            gateway
                .route_for_test(&wakes::slack_message("here"))
                .is_some()
        );
        let serving = Serving::serve(gateway, std::future::pending());
        let label = format!(
            "Late reminder (due at {}, agent was disabled)\n",
            humantime::format_rfc3339_millis(due)
        );
        let note = format!("{label}call mom");
        match retry {
            Retry::Never => {
                let reason = refusal(retry).for_waiting_work().to_string();
                room.posted_once_and_settled(&[&format!("Reminder: {note}\n\n{reason}")])
                    .await;
                assert_eq!(models.requests(), 1);
            }
            Retry::After(_) => {
                room.posted_once_and_settled(&[&waiting_reminder(&note), &format!("{label}done")])
                    .await;
                assert_eq!(models.requests(), 2);
                let prompt = request(&models, 1);
                assert!(prompt.contains("It waited because a token budget was spent."));
                assert!(prompt.contains(&label));
            }
        }
        assert!(wakes::stored_wakes(&room.store).is_empty());
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_whose_turn_did_work_before_the_budget_ran_out_is_not_run_again() {
    let work = tool_call("call-1", "bash", json!({"script": "echo worked"}));
    let (mut room, models) = room_with([Ok(work), spent(), spent()]);
    once(&room.store, anchor(), "call mom", Room::past());
    let serving = room.serve().await;
    room.until(|| wakes::stored_wakes(&room.store).is_empty())
        .await;
    let asked = models.requests();
    tokio::time::sleep(WAIT * 2).await;
    assert_eq!(models.requests(), asked);
    assert_eq!(room.chat.posted().len(), 1);
    assert!(!room.chat.posted()[0].contains("I'll work on it then"));
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_digest_over_budget_waits_without_a_line() {
    let (mut room, models) = room_with([spent(), Ok(answer("today's list"))]);
    let digest = Schedule::Watch {
        probe: Probe::scripted_for_test("echo changed").into_digest(),
        every: DAY,
        until: DAY * 3,
    };
    found(&room.store, channel_anchor(), digest);
    let serving = room.serve().await;
    room.posted_once_and_settled(&["today's list"]).await;
    let late = request(&models, 1);
    assert!(late.contains(LATE), "{late}");
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_persons_own_message_over_budget_is_answered_with_the_refusal_alone() {
    let (mut room, models) = room_with([spent(), Ok(answer("unexpected"))]);
    let serving = room.serve().await;
    serving.send(wakes::slack_message("hello")).await;
    let answered = refusal(Retry::After(WAIT)).to_string();
    room.posted_once_and_settled(&[&answered]).await;
    tokio::time::sleep(WAIT * 2).await;
    assert_eq!(models.requests(), 1);
    serving.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remembered_chat_holds_the_reminder_once_when_its_late_turn_runs() {
    let (mut room, models) = room_with([spent(), spent(), Ok(answer("done"))]);
    room.document["routes"]["/slack/dev"]["memory"] =
        json!({"mode": "persistent", "summaries": "off"});
    once(&room.store, anchor(), "call mom", Room::past());
    let serving = room.serve().await;
    room.posted_once_and_settled(&[&waiting_reminder("call mom"), "done"])
        .await;
    let late = models.prompt(2);
    let copies = |text: &str| late.iter().filter(|(_, said)| said.contains(text)).count();
    assert_eq!(
        copies("Your note from when it was scheduled"),
        1,
        "{late:?}"
    );
    serving.stop().await;
}

fn empty_budget(room: &mut Room) -> impl FnOnce() + use<> {
    use std::sync::atomic::AtomicI64;
    let start = UnixMillis::now();
    let now = Arc::new(AtomicI64::new(start.0));
    let clock = Arc::clone(&now);
    let refill = 200_000_000;
    let budget = Budget::new(
        "reviewer".parse().unwrap(),
        None,
        &[MeterSpec::Credit {
            capacity: Tokens(refill),
            refill: Tokens(refill),
            per: Duration::from_secs(3_600),
            initial: Tokens(0),
        }],
        start,
    );
    Arc::get_mut(&mut room.runner).unwrap().metering = Arc::new(Metering::new(
        vec![budget],
        Arc::new(move || UnixMillis(clock.load(Ordering::Relaxed))),
    ));
    move || now.store(start.0 + 3_600_000, Ordering::Relaxed)
}

fn due_watch(room: &Room) -> Offered {
    let mut due = room.store.take_due(SystemTime::now() + DAY / 2).unwrap();
    assert_eq!(due.fired.len(), 1);
    offer_watch(due.fired.remove(0))
}

fn offer_watch(watch: Delivery) -> Offered {
    (watch.fired.into_inbound(), Some(watch.ticket))
}

#[tokio::test]
async fn a_post_queued_before_watch_budget_refusal_gets_its_own_turn_even_after_the_wait_line() {
    for waited in [false, true] {
        let (mut room, models) = room_with([Ok(answer("checked"))]);
        let refill = empty_budget(&mut room);
        followed(&room.store, anchor());
        let mut route = journal_route();
        route.steering = crate::config::Steering::Boundary;
        if waited {
            run_on(&room, vec![due_watch(&room)], route.clone()).await;
            assert_eq!(room.chat.posted().len(), 1);
        }
        let post = "check lint too";
        run_on(
            &room,
            vec![due_watch(&room), (wakes::slack_message(post), None)],
            route.clone(),
        )
        .await;
        assert_eq!(models.requests(), 0);
        let said = room.chat.posted();
        assert_eq!(said.len(), 2, "{said:?}");
        assert!(said[0].starts_with("Reminder: call mom"), "{said:?}");
        assert!(said[1].contains("Try again in"), "{said:?}");
        refill();
        run_on(&room, vec![due_watch(&room)], route).await;
        assert_eq!(models.requests(), 1);
        let prompt = models.prompt(0);
        assert!(prompt.last().unwrap().1.contains("#1 finished"));
        assert_eq!(
            prompt
                .iter()
                .map(|(_, line)| line.matches(post).count())
                .sum::<usize>(),
            1,
            "{prompt:?}"
        );
    }
}

enum OpeningFailure {
    Timeout,
    Task,
}

impl ModelFactory for OpeningFailure {
    fn build_bound(
        &self,
        _: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        mut cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        match self {
            Self::Timeout => {
                drop(
                    runtime
                        .block_on(cancel.wait_for(|stopped| *stopped))
                        .unwrap(),
                );
                Err(SessionError::Model(InferenceError::Cancelled))
            }
            Self::Task => panic!("opening task failed"),
        }
    }
}

#[tokio::test]
async fn a_watch_survives_an_opening_timeout_or_task_failure_even_if_the_chat_refuses_the_notice() {
    for (failure, refuse) in [
        (OpeningFailure::Timeout, false),
        (OpeningFailure::Timeout, true),
        (OpeningFailure::Task, false),
    ] {
        let directory = temporary();
        let broker = broker_back(directory.path(), Vec::new());
        let timeout = matches!(failure, OpeningFailure::Timeout);
        let room = Room::new(directory, broker, Arc::new(failure), (4, 16));
        followed(&room.store, anchor());
        room.chat
            .refusals
            .store(usize::from(refuse), Ordering::SeqCst);
        let mut route = journal_route();
        route.max_duration = Some(Duration::from_millis(100));
        run_on(&room, vec![due_watch(&room)], route).await;
        assert_eq!(room.chat.refusals.load(Ordering::SeqCst), 0);
        if timeout && !refuse {
            assert_eq!(
                room.chat.posted(),
                [crate::wake::reminder_text(
                    "call mom",
                    crate::session::WALL_CLOCK_REPLY
                )]
            );
        }
        let row = &wakes::stored_wakes(&room.store)[0];
        assert_eq!(row["kind"]["news"][0]["run"]["id"], 1, "{row}");
        let (retry, ticket) = due_watch(&room);
        assert!(retry.message_id.subscription_turn().is_some(), "{row}");
        assert!(retry.text.contains("#1 finished"));
        drop(ticket);
    }
}

#[tokio::test]
async fn an_unsaved_watch_admission_never_sends_or_charges_the_request() {
    use dekopon_model_token_governor::{Ledger, RowId};
    let (mut room, models) = room_with([]);
    followed(&room.store, anchor());
    let watch = due_watch(&room);
    let budget = Budget::new(
        "reviewer".parse().unwrap(),
        None,
        &[MeterSpec::Rolling {
            limit: Tokens(200_000_000),
            period: DAY,
        }],
        UnixMillis::now(),
    );
    let charges = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&charges);
    let durable = Arc::clone(&room.durable);
    let metering = Metering::new(vec![budget], Metering::system_clock()).with_ledger(Ledger {
        admitted: Box::new(move |_| {
            durable.deny_writes_for_test(true);
            Ok(RowId(1))
        }),
        reload: Box::new(|_| panic!("unexpected reload")),
        settled: Box::new(move |settlement| recorded.lock().push(settlement.finish().2)),
    });
    Arc::get_mut(&mut room.runner).unwrap().metering = Arc::new(metering);
    run_together(&room, vec![watch]).await;
    assert_eq!(models.requests(), 0);
    assert_eq!(*charges.lock(), [Tokens(0)]);
    let row = &wakes::stored_wakes(&room.store)[0];
    assert_eq!(row["kind"]["news"][0]["run"]["id"], 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn reminders_and_watch_news_wait_out_a_real_budget_that_refills() {
    for (watch, target) in [
        (false, anchor()),
        (true, anchor()),
        (true, channel_anchor()),
    ] {
        let (mut room, models) = room_with([Ok(answer("done"))]);
        let refill = empty_budget(&mut room);
        if watch {
            followed(&room.store, target);
        } else {
            once(&room.store, target, "call mom", Room::past());
        }
        let serving = room.serve().await;
        room.until(|| !room.chat.posted().is_empty()).await;
        if watch {
            assert_eq!(models.requests(), 0);
            assert_eq!(
                wakes::stored_wakes(&room.store)[0]["kind"]["news"][0]["run"]["id"],
                1
            );
        }
        refill();
        room.until(|| models.requests() == 1).await;
        room.posted_once_and_settled(&[&room.chat.posted()[0], "done"])
            .await;
        let line = room.chat.posted().remove(0);
        assert!(line.starts_with("Reminder: call mom\n\nI'm at "), "{line}");
        assert!(line.contains("It has room again in "), "{line}");
        assert!(request(&models, 0).contains(LATE));
        if watch {
            assert!(request(&models, 0).contains("#1 finished"));
            let row = &wakes::stored_wakes(&room.store)[0];
            assert!(row.get("pending").is_none());
            assert!(row["kind"].get("news").is_none());
        }
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn news_too_large_for_the_whole_budget_waits_with_one_notice() {
    let (mut limited, models) = room_with([Ok(answer("done"))]);
    let budget = Budget::new(
        "reviewer".parse().unwrap(),
        None,
        &[MeterSpec::Rolling {
            limit: Tokens(1),
            period: DAY,
        }],
        UnixMillis::now(),
    );
    Arc::get_mut(&mut limited.runner).unwrap().metering =
        Arc::new(Metering::new(vec![budget], Metering::system_clock()));
    followed(&limited.store, anchor());
    let serving = limited.serve().await;
    limited.offered(4).await;
    serving.stop().await;
    assert_eq!(models.requests(), 0);
    let posted = limited.chat.posted();
    assert_eq!(posted.len(), 1);
    assert!(posted[0].contains("whole 1-token budget"), "{posted:?}");

    // A blocking take_due can outlive shutdown, so drop the last store reference here.
    let mut durable = Arc::clone(&limited.durable);
    let directory = limited.into_directory();
    wait_until(|| Arc::get_mut(&mut durable).is_some()).await;
    drop(durable);

    let mut next = room(socket(directory.path()), directory, &models);
    let serving = next.serve().await;
    next.posted_once_and_settled(&["done"]).await;
    serving.stop().await;
    assert_eq!(models.requests(), 1);
    assert_eq!(request(&models, 0).matches("#1 finished").count(), 1);
}

type Offered = (InboundMessage, Option<crate::wake::DeliveryTicket>);

async fn run_together(room: &Room, offered: Vec<Offered>) {
    run_on(room, offered, journal_route()).await;
}

async fn run_on(room: &Room, offered: Vec<Offered>, route: crate::routes::BoundRoute) {
    let turns = offered.into_iter().map(|(message, ticket)| {
        crate::session::run_session_resolving(
            Arc::clone(&room.runner),
            route.clone(),
            message,
            Arc::clone(&room.chat) as Arc<dyn ChatDriver>,
            (String::new(), None, ticket),
            |_, route| Some((route.clone(), String::new())),
        )
    });
    tokio::time::timeout(
        Duration::from_secs(10),
        futures_util::future::join_all(turns),
    )
    .await
    .expect("the turns ended");
}

async fn end_jobs(room: &Room, scripts: &[&str]) -> Vec<Offered> {
    let mut arrivals = room.runner.jobs.take_arrivals();
    let mut ended = Vec::new();
    for script in scripts {
        room.ends(script);
        let arrived = tokio::time::timeout(Duration::from_secs(10), arrivals.recv()).await;
        let Ok(Some(crate::jobs::Arrived::Finished(message, ticket))) = arrived else {
            panic!("a job ended");
        };
        ended.push((message, ticket));
    }
    ended
}

fn due_jobs(store: &WakeStore) -> Vec<Offered> {
    store
        .take_due(SystemTime::now())
        .unwrap()
        .jobs
        .into_iter()
        .map(offer_job)
        .collect()
}

fn offer_job(notice: crate::wake::JobNotice) -> Offered {
    let crate::wake::JobReport::Finished(job) = notice.report else {
        panic!("expected a file-backed report");
    };
    let late = crate::wake::late_note(Some(notice.due), SystemTime::now());
    (job.message(&late), Some(notice.ticket))
}

fn reopen(previous: Room, models: &Arc<ModelScript>) -> Room {
    let directory = previous.into_directory();
    room(socket(directory.path()), directory, models)
}

async fn recovered_pair(models: &Arc<ModelScript>, interrupt_second: bool) -> (Room, Offered) {
    let (previous, _) = room_with([]);
    let inbound = previous.ends("make one");
    let second = previous.starts_for(&inbound, "make two");
    if interrupt_second {
        previous.runner.jobs.seal();
    }
    drop(second);
    let room = reopen(previous, models);
    let mut reports = room.recover_jobs().await;
    assert_eq!(reports.len(), 1);
    (room, offer_job(reports.remove(0)))
}

#[tokio::test(flavor = "multi_thread")]
async fn recovered_jobs_get_one_terminal_refusal_even_when_the_post_needs_a_restart() {
    let too_big = refusal(Retry::Never).for_waiting_work().to_string();
    for (interrupted, rejected, second) in [
        (false, false, "Job 2 ended."),
        (true, false, "The restart interrupted job 2."),
        (true, true, "The restart interrupted job 2."),
    ] {
        let models = ModelScript::results([refused(Retry::Never)]);
        let (mut room, report) = recovered_pair(&models, interrupted).await;
        let line = format!("Job 1 ended. {second}\n\n{too_big}");
        if rejected {
            room.chat.refusals.store(1, Ordering::SeqCst);
        }
        run_together(&room, vec![report]).await;
        assert_eq!(models.requests(), 1);
        if rejected {
            assert!(room.chat.posted().is_empty());
            assert_eq!(room.owed_jobs(), 2);
            room = reopen(room, &models);
            let serving = room.serve().await;
            room.posted_once_and_settled(&[&line]).await;
            serving.stop().await;
        }
        assert_eq!(room.chat.posted(), [line]);
        assert_eq!(models.requests(), 1);
        assert_eq!(room.owed_jobs(), 0);
        assert!(reopen(room, &models).recover_jobs().await.is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_line_before_restart_only_covers_the_jobs_it_named() {
    let now = Retry::After(Duration::ZERO);
    let (previous, models) = room_with([refused(now), refused(now), refused(now)]);
    let first = end_jobs(&previous, &["make one"]).await;
    let second = previous.starts_for(&wakes::slack_message("start it"), "make two");
    run_together(&previous, first).await;
    let reason = format!("{} I'll look at it then.", refusal(now));
    assert_eq!(
        previous.chat.posted(),
        [format!("Job 1 ended.\n\n{reason}")]
    );
    let due = previous.store.take_due(SystemTime::now()).unwrap().jobs[0].due;
    previous.runner.jobs.seal();
    drop(second);

    let room = reopen(previous, &models);
    let mut reports = room.recover_jobs().await;
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].due.time(), due.time());
    run_together(&room, vec![offer_job(reports.remove(0))]).await;
    let line = format!("Job 1 ended. The restart interrupted job 2.\n\n{reason}");
    assert_eq!(room.chat.posted(), [line]);

    let room = reopen(room, &models);
    let reports = room.recover_jobs().await;
    run_together(&room, reports.into_iter().map(offer_job).collect()).await;
    assert_eq!(models.requests(), 3);
    assert!(room.chat.posted().is_empty());
    assert_eq!(room.owed_jobs(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn recovered_jobs_wait_together_and_only_name_outstanding_jobs() {
    let now = Retry::After(Duration::ZERO);
    for collect in [false, true] {
        let models = ModelScript::results([refused(now), Ok(answer("read"))]);
        let (room, report) = recovered_pair(&models, true).await;
        let first = if collect {
            let owner = crate::jobs::JobOwner::of(&report.0);
            let waited = room.runner.jobs.wait(&owner, &[JobId::new(1)], &|| true);
            assert!(waited[0].is_ok());
            ""
        } else {
            "Job 1 ended. "
        };
        run_together(&room, vec![report]).await;
        let line = format!(
            "{first}The restart interrupted job 2.\n\n{} I'll look at it then.",
            refusal(now)
        );
        assert_eq!(room.chat.posted(), [line.as_str()]);
        assert_eq!(room.owed_jobs(), if collect { 1 } else { 2 });
        run_together(&room, due_jobs(&room.store)).await;
        assert_eq!(room.chat.posted(), [line.as_str(), "read"]);
        assert_eq!(models.requests(), 2);
        let late = request(&models, 1);
        assert!(late.contains(LATE), "{late}");
        assert_eq!(
            late.contains("job 1, ended before that"),
            !collect,
            "{late}"
        );
        assert!(late.contains("job 2, cut after"), "{late}");
        assert_eq!(room.owed_jobs(), 0);
    }
}

#[tokio::test]
async fn a_job_joining_a_failed_request_is_offered_again_without_reposting_the_failure() {
    let (room, models) = room_with([
        Err(InferenceError::DeadlineExceeded),
        Err(InferenceError::DeadlineExceeded),
        Ok(answer("built")),
    ]);
    let mut offered = end_jobs(&room, &["make build"]).await;
    offered.insert(0, (wakes::slack_message("hello"), None));
    run_together(&room, offered).await;
    assert!(request(&models, 0).contains("make build"));
    for next in 1..=2 {
        assert_eq!(room.owed_jobs(), 1);
        tokio::time::sleep(SOON * 2).await;
        run_together(&room, due_jobs(&room.store)).await;
        assert!(request(&models, next).contains("make build"));
    }
    assert_eq!(
        room.chat.posted(),
        [crate::session::MODEL_DEADLINE_REPLY, "built"]
    );
    assert_eq!(room.owed_jobs(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_jobs_refused_in_one_turn_both_keep_waiting_through_a_second_refusal() {
    let now = || refused(Retry::After(Duration::ZERO));
    let (room, models) = room_with([now(), now(), Ok(answer("both read"))]);
    let ended = end_jobs(&room, &["make one", "make two"]).await;
    run_together(&room, ended).await;
    let line = |id: u32| {
        let refusal = refusal(Retry::After(Duration::ZERO));
        format!("Job {id} ended.\n\n{refusal} I'll look at it then.")
    };
    assert_eq!(room.chat.posted(), [line(1), line(2)]);
    for left in [2, 0] {
        assert_eq!(room.owed_jobs(), 2);
        let waiting = due_jobs(&room.store);
        assert_eq!(waiting.len(), 2);
        run_together(&room, waiting).await;
        assert_eq!(room.owed_jobs(), left);
    }
    assert_eq!(room.chat.posted(), [line(1), line(2), "both read".into()]);
    assert_eq!(models.requests(), 3);
    let read: Vec<_> = models.prompt(2).into_iter().map(|(_, text)| text).collect();
    let read = read.join("\n");
    for script in ["make one", "make two"] {
        assert_eq!(read.matches(script).count(), 1, "{read}");
    }
    assert_eq!(read.matches(LATE).count(), 2, "{read}");
    assert!(room.store.next_at().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_job_that_joins_a_persons_refused_turn_keeps_waiting() {
    let now = || refused(Retry::After(Duration::ZERO));
    for waited in [false, true] {
        let scripted = [now(), now(), Ok(answer("built"))];
        let (room, models) = room_with(scripted.into_iter().skip(usize::from(!waited)));
        let mut job = end_jobs(&room, &["make build"]).await;
        let refusal = refusal(Retry::After(Duration::ZERO)).to_string();
        let line = format!("Job 1 ended.\n\n{refusal} I'll look at it then.");
        let mut said = vec![refusal, line];
        if waited {
            run_together(&room, job).await;
            job = due_jobs(&room.store);
            said.swap(0, 1);
        }
        job.insert(0, (wakes::slack_message("hello"), None));
        run_together(&room, job).await;
        assert_eq!(room.chat.posted(), said);
        assert_eq!(room.owed_jobs(), 1);
        run_together(&room, due_jobs(&room.store)).await;
        assert_eq!(room.chat.posted().last().unwrap(), "built");
        assert_eq!(models.requests(), 2 + usize::from(waited));
        assert_eq!(room.owed_jobs(), 0);
        assert!(room.store.next_at().is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_too_big_for_the_budget_is_not_run_again_when_the_chat_refuses_its_line() {
    let too_big = refusal(Retry::Never).for_waiting_work().to_string();
    let line = format!("Job 1 ended.\n\n{too_big}");
    for restarted in [false, true] {
        let (mut room, models) = room_with([refused(Retry::Never), refused(Retry::Never)]);
        let refusals = if restarted { usize::MAX } else { 1 };
        room.chat.refusals.store(refusals, Ordering::SeqCst);
        let ended = end_jobs(&room, &["make build"]).await;
        run_together(&room, ended).await;
        assert_eq!(models.requests(), 1);
        assert!(room.chat.posted().is_empty());
        assert_eq!(room.owed_jobs(), 1);
        if restarted {
            let directory = room.into_directory();
            let broker = socket(directory.path());
            room = self::room(broker, directory, &models);
        } else {
            let runner = Arc::get_mut(&mut room.runner).unwrap();
            runner.jobs = Arc::new(
                crate::jobs::Jobs::new(4, Arc::clone(&runner.thread_owner))
                    .with_ended_jobs(Arc::clone(&room.store)),
            );
        }
        let serving = room.serve().await;
        room.posted_once_and_settled(&[&line]).await;
        assert_eq!(models.requests(), 1);
        room.until(|| room.owed_jobs() == 0).await;
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_in_a_turn_too_big_for_the_budget_is_read_in_a_turn_of_its_own() {
    let (room, models) = room_with([refused(Retry::Never), Ok(answer("built"))]);
    let mut offered = end_jobs(&room, &["make build"]).await;
    offered.insert(0, (wakes::slack_message("a very long message"), None));
    run_together(&room, offered).await;
    let too_big = refusal(Retry::Never).to_string();
    assert_eq!(room.chat.posted(), [too_big.as_str()]);
    tokio::time::sleep(SOON * 2).await;
    run_together(&room, due_jobs(&room.store)).await;
    assert_eq!(room.chat.posted(), [too_big.as_str(), "built"]);
    assert_eq!(models.requests(), 2);
    assert_eq!(room.owed_jobs(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_shorter_than_the_delay_after_a_failed_offer_ends_when_the_budget_resets() {
    let wait = Duration::from_secs(5);
    let short = || refused(Retry::After(wait));
    for is_job in [false, true] {
        let (mut room, _models) = room_with([short(), short()]);
        let store = WakeStore::in_memory(crate::config::WakeBounds::default());
        assert!(store.reoffer_after() > wait);
        let runner = Arc::get_mut(&mut room.runner).unwrap();
        runner.wakes = Some(Arc::clone(&store));
        runner.jobs = Arc::new(
            crate::jobs::Jobs::new(4, Arc::clone(&runner.thread_owner))
                .with_ended_jobs(Arc::clone(&store)),
        );
        let offered = if is_job {
            end_jobs(&room, &["make one", "make two"]).await
        } else {
            once(&store, anchor(), "call mom", Room::past());
            let delivery = store.take_due(SystemTime::now()).unwrap().fired.remove(0);
            vec![(delivery.fired.into_inbound(), Some(delivery.ticket))]
        };
        let (before, count) = (SystemTime::now(), offered.len());
        run_together(&room, offered).await;
        assert_eq!(room.chat.posted().len(), count);
        let next = store.next_at().unwrap();
        assert!(next >= before + wait && next <= SystemTime::now() + wait);
        let due = store.take_due(SystemTime::now() + wait).unwrap();
        assert_eq!(due.fired.len() + due.jobs.len(), count);
    }
}

#[tokio::test]
async fn withdrawing_the_last_news_releases_the_paired_job_to_the_subscriber() {
    use dekopon_core::github::{GithubLink, GithubWord};

    enum Change {
        Cancel(Option<u64>),
        Renew,
    }
    use Change::{Cancel, Renew};

    for (change, queued) in [
        (Cancel(None), false),
        (Cancel(Some(18)), false),
        (Cancel(Some(17)), false),
        (Cancel(Some(17)), true),
        (Renew, false),
        (Renew, true),
    ] {
        let (mut room, models) = room_with([Ok(answer("Built.")), Ok(answer("Checked."))]);
        let refill = empty_budget(&mut room);
        let pull = |number| subscriptions::subscription_target("acme/widget", number);
        let watch = || {
            let mut watch = subscriptions::request(pull(17), "watch".into());
            watch.links.push(GithubLink::Pull(pull(18)));
            watch
        };
        let now = SystemTime::now();
        room.store.subscribe(anchor(), watch(), now, DAY).unwrap();
        room.store
            .hear(&subscriptions::finished(1, 1), now)
            .unwrap();
        let later = now + Duration::from_secs(2 * 3_600);
        let waiting = room.store.take_due(now).unwrap().fired.remove(0);
        let id = waiting.fired.id();
        let (subscriber, ticket) = end_jobs(&room, &["subscriber-build"]).await.remove(0);
        room.store.pair_cut_wake(id, ticket).unwrap();
        run_together(&room, vec![offer_watch(waiting)]).await;
        assert_eq!(models.requests(), 0);
        assert_eq!(room.store.paired_jobs().len(), 1);

        let queued = queued.then(|| room.store.take_due(later).unwrap().fired.remove(0));
        match change {
            Cancel(remove) => {
                let link = remove.map(|number| GithubLink::Pull(pull(number)));
                room.store
                    .cancel_subscription(&anchor(), None, id, link.as_ref())
                    .unwrap();
            }
            Renew => {
                let mut renewed = watch();
                renewed
                    .conclusions
                    .push(GithubWord::new("success").unwrap());
                room.store.subscribe(anchor(), renewed, now, DAY).unwrap();
            }
        }
        refill();
        if let Some(waiting) = queued {
            run_together(&room, vec![offer_watch(waiting)]).await;
            assert_eq!(models.requests(), 0);
        }
        assert!(room.store.next_at().unwrap() <= later);
        let mut due = room.store.take_due(later).unwrap();
        let paired = matches!(change, Cancel(Some(18)));
        assert_eq!(room.store.paired_jobs().len(), usize::from(paired));
        assert_eq!(due.fired.len(), usize::from(paired));
        assert_eq!(due.jobs.len(), usize::from(!paired));
        let offered = if paired {
            offer_watch(due.fired.remove(0))
        } else {
            offer_job(due.jobs.remove(0))
        };
        assert_eq!(offered.0.subject, subscriber.subject);
        assert_eq!(offered.0.conversation, subscriber.conversation);
        assert_eq!(offered.0.reply, subscriber.reply);
        run_together(&room, vec![offered]).await;
        assert_eq!(models.requests(), 1);
        let prompt = request(&models, 0);
        assert_eq!(prompt.matches("subscriber-build").count(), 1, "{prompt}");
        assert_eq!(prompt.contains("#1 finished"), paired, "{prompt}");
        assert_eq!(
            room.chat.posted().iter().filter(|s| *s == "Built.").count(),
            1
        );
        assert_eq!(room.owed_jobs(), 0);
        let again = room.store.take_due(later).unwrap();
        assert!(again.jobs.is_empty() && again.fired.is_empty());

        if matches!(change, Cancel(Some(17))) {
            let mut fresh = subscriptions::finished(2, 1);
            fresh.numbers = vec![pull(18).number];
            room.store.hear(&fresh, later).unwrap();
            run_together(&room, vec![due_watch(&room)]).await;
            assert_eq!(models.requests(), 2);
            let prompt = request(&models, 1);
            assert!(prompt.contains("#2 finished"), "{prompt}");
            assert!(
                !prompt.contains("#1 finished") && !prompt.contains("subscriber-build"),
                "{prompt}"
            );
        }
    }
}

#[tokio::test]
async fn removing_a_run_ahead_of_a_comment_returns_the_paired_job_to_its_owner() {
    let (room, models) = room_with([Ok(answer("Writer.")), Ok(answer("Subscriber."))]);
    let now = SystemTime::now();
    let mut watch = subscriptions::request(
        subscriptions::subscription_target("acme/widget", 17),
        "watch".into(),
    );
    watch.comments = true;
    let run = "https://github.com/acme/widget/actions/runs/1"
        .parse::<dekopon_core::github::GithubLink>()
        .unwrap();
    watch.links.push(run.clone());
    room.store.subscribe(anchor(), watch, now, DAY).unwrap();
    let mut report = subscriptions::finished(1, 1);
    report.numbers.clear();
    room.store.hear(&report, now).unwrap();
    let waiting = due_watch(&room);
    let id = waiting.0.message_id.wake_id().unwrap();
    let (_, ticket) = end_jobs(&room, &["subscriber-build"]).await.remove(0);
    room.store.pair_cut_wake(id, ticket).unwrap();
    room.store
        .hear(&subscriptions::comment(42, "alice"), now)
        .unwrap();
    room.store
        .cancel_subscription(&anchor(), None, id, Some(&run))
        .unwrap();

    run_together(&room, vec![waiting]).await;
    let writer = request(&models, 0);
    assert!(
        writer.contains("question-42") && !writer.contains("subscriber-build"),
        "{writer}"
    );
    run_together(&room, due_jobs(&room.store)).await;
    assert!(request(&models, 1).contains("subscriber-build"));
}

#[tokio::test]
async fn a_route_timeout_covers_the_job_that_joined_the_request() {
    for watch in [false, true] {
        let (mut room, models) =
            room_with([Err(InferenceError::DeadlineExceeded), Ok(answer("checked"))]);
        let model = InterruptibleModel::new([]);
        let previous = std::mem::replace(
            &mut Arc::get_mut(&mut room.runner).unwrap().models,
            Arc::new(ModelCache::new(Arc::new(Arc::clone(&model)))),
        );
        let mut offered = end_jobs(&room, &["make build"]).await;
        if watch {
            followed(&room.store, anchor());
            let (_, ticket) = offered.remove(0);
            room.store.pair_cut_wake(WakeId(1), ticket).unwrap();
            offered.push(due_watch(&room));
        } else {
            offered.insert(0, (wakes::slack_message("hello"), None));
        }
        let mut route = journal_route();
        route.max_duration = Some(Duration::from_secs(2));
        tokio::join!(run_on(&room, offered, route), async {
            model.wait_until_entered().await;
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(3)).await;
            tokio::time::resume();
        });
        if watch {
            assert!(model.prompt(0).last().unwrap().1.contains("#1 finished"));
            assert!(
                wakes::stored_wakes(&room.store)[0]["kind"]
                    .get("news")
                    .is_none()
            );
        }
        assert!(model.prompt(0).last().unwrap().1.contains("make build"));
        let timeout = if watch {
            crate::wake::reminder_text("call mom", crate::session::WALL_CLOCK_REPLY)
        } else {
            crate::session::WALL_CLOCK_REPLY.to_owned()
        };
        assert_eq!(room.chat.posted(), [timeout.as_str()]);
        Arc::get_mut(&mut room.runner).unwrap().models = previous;
        for _ in 0..2 {
            tokio::time::sleep(SOON * 2).await;
            run_together(&room, due_jobs(&room.store)).await;
        }
        assert_eq!(models.requests(), 2);
        assert_eq!(room.chat.posted(), [timeout.as_str(), "checked"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_quotes_wait_for_a_members_first_budget_admission() {
    let (mut room, models) = room_with([Ok(answer("nine")), Ok(answer("no memory"))]);
    let refill = empty_budget(&mut room);
    let mut watch = subscriptions::request(
        subscriptions::subscription_target("acme/widget", 17),
        "watch".into(),
    );
    watch.comments = true;
    let now = SystemTime::now();
    room.store.subscribe(anchor(), watch, now, DAY).unwrap();
    room.store.quote(&subscriptions::visitor(7), now).unwrap();
    let pending = || {
        serde_json::json!(wakes::stored_wakes(&room.store))
            .to_string()
            .contains("ferry-7")
    };
    let one_shot = || route(model_config());
    run_on(
        &room,
        vec![(wakes::slack_message("time?"), None)],
        one_shot(),
    )
    .await;
    assert_eq!(models.requests(), 0);
    assert!(pending());
    refill();
    run_on(
        &room,
        vec![(wakes::slack_message("time now?"), None)],
        one_shot(),
    )
    .await;
    assert_eq!(models.requests(), 1);
    let input = models.prompt(0);
    assert_eq!(
        input
            .iter()
            .filter(|(_, s)| s.contains("not registered here]\n\"ferry-7\""))
            .count(),
        1,
        "{input:?}"
    );
    assert!(!pending());
    run_on(
        &room,
        vec![(wakes::slack_message("repeat?"), None)],
        one_shot(),
    )
    .await;
    assert!(
        !models
            .prompt(1)
            .iter()
            .any(|(_, s)| s.contains("ferry-7") || s.contains("Use and attribute facts."))
    );
}

fn watch_visitors(room: &Room, number: u64) {
    let mut watch = subscriptions::request(
        subscriptions::subscription_target("acme/widget", number),
        "watch".into(),
    );
    watch.comments = true;
    room.store
        .subscribe(anchor(), watch, SystemTime::now(), DAY)
        .unwrap();
}

fn quote_budget(room: &mut Room, limit: u64, admitted: impl Fn(Tokens) + Send + Sync + 'static) {
    use dekopon_model_token_governor::{Ledger, RowId};
    let budget = Budget::new(
        "reviewer".parse().unwrap(),
        None,
        &[MeterSpec::Rolling {
            limit: Tokens(limit),
            period: DAY,
        }],
        UnixMillis::now(),
    );
    let metering = Metering::new(vec![budget], Metering::system_clock()).with_ledger(Ledger {
        admitted: Box::new(move |call| {
            admitted(call.estimate);
            Ok(RowId(1))
        }),
        reload: Box::new(|_| panic!("unexpected reload")),
        settled: Box::new(|settlement| {
            let _settled = settlement.finish();
        }),
    });
    Arc::get_mut(&mut room.runner).unwrap().metering = Arc::new(metering);
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_quotes_evicted_during_admission_leave_the_question_and_live_quotes_intact() {
    let (mut room, models) = room_with([Ok(script_call("echo ferry")), Ok(answer("nine"))]);
    watch_visitors(&room, 17);
    let store = Arc::clone(&room.store);
    let receive = move |id| {
        store
            .quote(&subscriptions::visitor(id), SystemTime::now())
            .unwrap()
    };
    receive(1);
    receive(2);
    quote_budget(&mut room, 200_000, move |_| {
        for id in 3..=33 {
            receive(id);
        }
    });
    run_on(
        &room,
        vec![(wakes::slack_message("time?"), None)],
        route(model_config()),
    )
    .await;
    assert_eq!(models.requests(), 2);
    for i in 0..2 {
        let prompt = models
            .prompt(i)
            .into_iter()
            .map(|(_, s)| s)
            .collect::<String>();
        assert!(
            prompt.contains("time?") && prompt.contains("ferry-2"),
            "{prompt}"
        );
        assert!(!prompt.contains("ferry-1") && !prompt.contains("ferry-3"));
        assert_eq!(prompt.matches("Use and attribute facts.").count(), 1);
    }
    let pending = wakes::stored_wakes(&room.store);
    assert_eq!(pending[0]["kind"]["quotes"][0]["body"], "ferry-3");
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_quotes_across_full_watches_fit_one_question_and_leave_unshown_bodies_pending() {
    let (mut room, models) = room_with([Ok(answer("nine"))]);
    quote_budget(&mut room, 200_000, |_| {});
    for number in [17, 18] {
        watch_visitors(&room, number);
        for id in 1..=32 {
            let mut quote = subscriptions::visitor(number * 100 + id);
            quote.target.number = number.try_into().unwrap();
            quote.body = format!("report-{}", "x".repeat(16_000));
            room.store.quote(&quote, SystemTime::now()).unwrap();
        }
    }
    run_on(
        &room,
        vec![(wakes::slack_message("time?"), None)],
        route(model_config()),
    )
    .await;
    assert_eq!(models.requests(), 1);
    let input = models
        .prompt(0)
        .into_iter()
        .map(|(_, s)| s)
        .collect::<String>();
    let shown = input.matches("report-").count();
    assert!(shown > 0 && shown < 64);
    assert!(input.contains("time?"));
    let pending: usize = wakes::stored_wakes(&room.store)
        .iter()
        .map(|row| row["kind"]["quotes"].as_array().unwrap().len())
        .sum();
    assert_eq!(shown + pending, 64);
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_quotes_that_cannot_fit_a_full_meter_wait_without_blocking_the_question() {
    let (mut room, models) = room_with([
        Ok(answer("first")),
        Ok(answer("second")),
        Ok(answer("third")),
    ]);
    let estimate = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&estimate);
    quote_budget(&mut room, 200_000, move |tokens| {
        observed.store(tokens.0 as usize, Ordering::Relaxed)
    });
    let ask = || vec![(wakes::slack_message("time?"), None)];
    run_on(&room, ask(), route(model_config())).await;
    let base = estimate.load(Ordering::Relaxed);
    assert!(base > 0);
    watch_visitors(&room, 17);
    room.store
        .quote(&subscriptions::visitor(7), SystemTime::now())
        .unwrap();
    quote_budget(&mut room, base as u64 + 10, |_| {});
    run_on(&room, ask(), route(model_config())).await;
    assert_eq!(models.requests(), 2);
    assert!(
        !models
            .prompt(1)
            .iter()
            .any(|(_, line)| line.contains("ferry-7") || line.contains("Use and attribute facts."))
    );
    quote_budget(&mut room, 200_000, |_| {});
    run_on(&room, ask(), route(model_config())).await;
    assert!(
        models
            .prompt(2)
            .iter()
            .any(|(_, line)| line.contains("ferry-7"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_quotes_with_an_unanswered_delivery_check_report_failure_and_wait() {
    let directory = temporary();
    let full = ResponseEnvelope::error(dekopon_broker_protocol::ERROR_CAPACITY_EXHAUSTED, "busy");
    let broker = broker_back(
        directory.path(),
        vec![("gateway-actions.deliver-wake", full)],
    );
    let models = ModelScript::new([answer("nine")]);
    let room = room(broker, directory, &models);
    watch_visitors(&room, 17);
    room.store
        .quote(&subscriptions::visitor(7), SystemTime::now())
        .unwrap();
    let ask = || vec![(wakes::slack_message("time?"), None)];
    run_on(&room, ask(), route(model_config())).await;
    assert_eq!(models.requests(), 0);
    assert_eq!(room.chat.posted(), [crate::session::FAILURE_REPLY]);
    run_on(&room, ask(), route(model_config())).await;
    assert!(
        models
            .prompt(0)
            .iter()
            .any(|(_, line)| line.contains("ferry-7"))
    );
}
