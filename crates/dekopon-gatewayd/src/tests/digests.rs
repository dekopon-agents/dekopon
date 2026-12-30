async fn host_stub_broker(
    directory: &Path,
    responses: Vec<ResponseEnvelope>,
) -> (ResolvedBroker, mpsc::UnboundedReceiver<RequestEnvelope>) {
    stub_with_host_actions(
        directory,
        responses
            .into_iter()
            .map(|response| (response, vec![]))
            .collect(),
        FIXTURE_WAKE_ACTIONS,
    )
    .await
}

use super::*;
use crate::wake::{Anchor, Probe, Resolved, Verdict, WakeStore, store::Schedule};
use dekopon_agent::wake::{ListedWake, WakeId, WakeRefusal};
use std::time::SystemTime;

const DAY: Duration = Duration::from_secs(86_400);

fn space_anchor() -> Anchor {
    Anchor::from_inbound(&owned_slack_message("digest", false), &journal_route())
        .unwrap()
        .as_space()
        .unwrap()
}

fn store(directory: &Path) -> Arc<WakeStore> {
    wakes::wake_store_with_horizon(directory, DAY * 3)
}

fn digest(
    store: &WakeStore,
    anchor: Anchor,
    now: SystemTime,
    every: Duration,
) -> Result<dekopon_agent::wake::WakeSummary, WakeRefusal> {
    store.register(
        anchor,
        "daily waiting items".into(),
        now,
        Schedule::Watch {
            probe: Probe::scripted_for_test("echo changed").into_digest(),
            every,
            until: DAY * 3,
        },
    )
}

#[test]
fn a_second_digest_is_typed_and_refused_across_threads_agents_and_transport_aliases() {
    let directory = temporary();
    let store = store(directory.path());
    let now = SystemTime::now();
    let anchor = space_anchor();
    let first = digest(&store, anchor.clone(), now, DAY).unwrap();
    let mut message = owned_slack_message("another digest", false);
    message.transport = "another-slack".into();
    message.conversation.thread = Some("1700000000.999999".into());
    let other = Anchor::from_inbound(
        &message,
        &journal_route_for(&"another-agent".parse().unwrap()),
    )
    .unwrap()
    .as_space()
    .unwrap();
    assert_eq!(
        digest(&store, other, now, DAY),
        Err(WakeRefusal::DigestExists)
    );
    let rows = wakes::stored_wakes(&store);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], first.id.0);
    assert_eq!(rows[0]["kind"]["type"], "digest");
}

#[test]
fn a_jobs_end_and_a_subagents_question_are_a_channels_own_turns_but_not_a_persons() {
    let job = dekopon_process::JobId::new(1);
    let person =
        Anchor::from_inbound(&owned_slack_message("start", false), &journal_route()).unwrap();
    for (anchor, own) in [(space_anchor(), true), (person, false)] {
        for message in [
            anchor.job_inbound(job, "finished".into(), None),
            anchor.question_inbound(
                dekopon_process::SubagentId::new(job, 1),
                "which release?".into(),
                None,
                None,
                dekopon_process::CancelSignal::never(),
            ),
        ] {
            assert_eq!(
                crate::wake::space_wake(&message),
                own,
                "{}",
                message.message_id
            );
        }
    }
}

#[test]
fn only_digests_have_the_daily_interval_and_quiet_recurring_lifecycle() {
    let directory = temporary();
    let store = store(directory.path());
    let now = SystemTime::now();
    let anchor = space_anchor();
    assert_eq!(
        digest(&store, anchor.clone(), now, Duration::from_secs(600)),
        Err(WakeRefusal::Interval { minimum: DAY })
    );
    let id = digest(&store, anchor.clone(), now, DAY).unwrap().id;
    let ordinary = store
        .register(
            anchor.clone(),
            "ordinary watch".into(),
            now,
            Schedule::Watch {
                probe: Probe::scripted_for_test("echo changed"),
                every: Duration::from_secs(600),
                until: DAY,
            },
        )
        .unwrap()
        .id;
    let tick = store
        .take_due(now + Duration::from_secs(600))
        .unwrap()
        .ticks
        .pop()
        .unwrap();
    assert_eq!(tick.id(), ordinary);
    let Resolved::Fired(delivery) = tick
        .resolve(
            &store,
            Verdict::Fire {
                output: "ordinary".into(),
            },
            now + Duration::from_secs(600),
        )
        .unwrap()
    else {
        panic!("a terminal check fires");
    };
    delivery
        .ticket
        .settle(crate::wake::DeliveryDisposition::Handled)
        .unwrap();
    let tick = store.take_due(now + DAY).unwrap().ticks.pop().unwrap();
    assert_eq!(tick.id(), id);
    let Resolved::Fired(delivery) = tick
        .resolve(
            &store,
            Verdict::Fire {
                output: "changed".into(),
            },
            now + DAY,
        )
        .unwrap()
    else {
        panic!("a changed digest fires");
    };
    delivery
        .ticket
        .settle(crate::wake::DeliveryDisposition::Handled)
        .unwrap();
    assert!(
        store
            .take_due(now + DAY + DAY / 2)
            .unwrap()
            .ticks
            .is_empty()
    );
    let tick = store.take_due(now + DAY * 2).unwrap().ticks.pop().unwrap();
    assert!(matches!(
        tick.resolve(
            &store,
            Verdict::Fire {
                output: "changed".into()
            },
            now + DAY * 2
        )
        .unwrap(),
        Resolved::Rearmed
    ));
    let due = store.take_due(now + DAY * 3).unwrap();
    assert!(due.ticks.is_empty() && due.fired.is_empty());
    assert!(
        store
            .list_for(&anchor, Some(&anchor), now + DAY * 3)
            .is_empty()
    );
    assert!(
        digest(&store, anchor, now + DAY * 3, DAY).is_ok(),
        "only an explicit request renews the horizon"
    );
}

#[test]
fn cancelling_a_leased_digest_prevents_a_late_probe_from_resurrecting_it() {
    let directory = temporary();
    let store = store(directory.path());
    let now = SystemTime::now();
    let anchor = space_anchor();
    let id = digest(&store, anchor.clone(), now, DAY).unwrap().id;
    let tick = store.take_due(now + DAY).unwrap().ticks.pop().unwrap();
    store.cancel_for(&anchor, Some(&anchor), id).unwrap();
    assert!(matches!(
        tick.resolve(
            &store,
            Verdict::Fire {
                output: "changed".into()
            },
            now + DAY
        )
        .unwrap(),
        Resolved::Gone
    ));
    assert!(store.take_due(now + DAY * 2).unwrap().ticks.is_empty());
}

#[test]
fn personal_subscription_space_watch_and_digest_rows_restore_distinctly() {
    let directory = temporary();
    let store = store(directory.path());
    let now = SystemTime::now();
    let person = Anchor::from_inbound(&wakes::slack_message("legacy"), &journal_route()).unwrap();
    let personal = store
        .register(
            person.clone(),
            "legacy".into(),
            now,
            Schedule::Once { after: DAY },
        )
        .unwrap()
        .id;
    store
        .register(
            person.clone(),
            "legacy watch".into(),
            now,
            Schedule::Watch {
                probe: Probe::scripted_for_test("echo ordinary"),
                every: Duration::from_secs(600),
                until: DAY,
            },
        )
        .unwrap();
    let space = space_anchor();
    subscriptions::follow(&store, space.clone(), now);
    store
        .register(
            space.clone(),
            "new ordinary space watch".into(),
            now,
            Schedule::Watch {
                probe: Probe::scripted_for_test("echo ordinary"),
                every: Duration::from_secs(600),
                until: DAY,
            },
        )
        .unwrap();
    digest(&store, space.clone(), now, DAY).unwrap();
    let bounds = store.bounds();
    drop(store);
    let restored = wakes::restored_wakes(directory.path(), bounds);
    assert_eq!(restored.list(person.subject(), now).len(), 2);
    assert_eq!(
        restored.list_subscriptions(&space, Some(&space), now).len(),
        1
    );
    assert_eq!(restored.list_for(&space, Some(&space), now).len(), 2);
    assert_eq!(
        restored.cancel_for(&space, Some(&space), personal),
        Err(WakeRefusal::NotFound)
    );
    restored.cancel_for(&person, None, personal).unwrap();
    let ticks = restored
        .take_due(now + Duration::from_secs(600))
        .unwrap()
        .ticks;
    assert_eq!(ticks.len(), 2);
    for tick in ticks {
        assert!(matches!(
            tick.resolve(
                &restored,
                Verdict::Fire {
                    output: "ordinary".into()
                },
                now + Duration::from_secs(600)
            )
            .unwrap(),
            Resolved::Fired(_)
        ));
    }
    assert!(matches!(
        restored.list_for(&space, Some(&space), now)[..],
        [ListedWake::WaitingItsTurn { .. }, ListedWake::Ahead(_)]
            | [ListedWake::Ahead(_), ListedWake::WaitingItsTurn { .. }]
    ));
}

#[tokio::test]
async fn a_digest_decline_sends_no_slack_http_requests() {
    let directory = temporary();
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        vec![ResponseEnvelope::chat_capabilities(
            vec![capability("cli-probe.upper")],
            Vec::new(),
            BTreeMap::new(),
            Some("channel-space".parse().unwrap()),
        )],
    )
    .await;
    let models = ModelScript::new([decline_reply()]);
    let running = runner(broker, Arc::clone(&models), 4);
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let transport = slack(&http.base);
    let mut message = subscriptions::subscription_wake();
    message.message_id = MessageId::Wake {
        due: std::time::SystemTime::now(),
        id: WakeId(1),
        notice: "digest".into(),
        origin: crate::wake::WakeOrigin::Digest(crate::store::CheckState::Ready),
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
    };
    let mut bound = route(model_config());
    bound.transport = message.transport.clone();
    run_session(running, bound, message, transport.driver()).await;
    assert_eq!(models.requests(), 1);
    let BrokerRequest::Capabilities {
        attestation: Some(caller),
        ..
    } = observed.try_recv().unwrap().request
    else {
        panic!("expected caller")
    };
    assert_eq!(*models.callers.lock(), [caller]);
    assert!(http.calls().is_empty());
}

#[tokio::test]
async fn a_digest_is_one_bounded_threaded_slack_post_without_native_mentions() {
    let directory = temporary();
    let (broker, _observed) = host_stub_broker(
        directory.path(),
        vec![ResponseEnvelope::chat_capabilities(
            vec![capability("cli-probe.upper")],
            Vec::new(),
            BTreeMap::new(),
            Some("channel-space".parse().unwrap()),
        )],
    )
    .await;
    let text = format!(
        "<@U0123> <!channel> <!subteam^S0123> {}",
        "waiting on octocat 🐙 ".repeat(400)
    );
    let models = ModelScript::new([script_call("true"), answer(&text)]);
    let running = runner(broker, models, 4);
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let transport = slack(&http.base);
    let mut message = subscriptions::subscription_wake();
    let thread = message.conversation.thread.clone().unwrap();
    message.message_id = MessageId::Wake {
        due: std::time::SystemTime::now(),
        id: WakeId(1),
        notice: "digest".into(),
        origin: crate::wake::WakeOrigin::Digest(crate::store::CheckState::Ready),
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
    };
    let mut bound = route(model_config());
    bound.transport = message.transport.clone();
    bound.limits.max_steps = 1;
    run_session(running, bound, message, transport.driver()).await;
    let calls = http.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "/api/chat.postMessage");
    let body: Value = serde_json::from_str(&calls[0].1).unwrap();
    assert_eq!(body["thread_ts"], thread);
    let text = body["text"].as_str().unwrap();
    assert!(!text.contains("<@") && !text.contains("<!"));
    assert!(text.len() <= 1900);
    assert!(text.contains("octocat"));
    assert!(text.ends_with(&format!(
        "[truncated]\n\n{}",
        crate::session::MAX_STEPS_REPLY
    )));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_digest_turn_refuses_asset_sends_and_records_no_dispatch() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _observed) = stub_with_host_actions(
        directory.path(),
        vec![
            plain_response(probe_listing()),
            plain_response(upper_proposal("kitty")),
            asset_response(b"\x89PNG\r\n\x1a\nkitty pixels", "image/png"),
            plain_response(upper_proposal("send")),
            queued_response(1),
        ],
        FIXTURE_WAKE_ACTIONS,
    )
    .await;
    let models = ModelScript::new([
        script_call("probe upper --text kitty"),
        script_call("probe upper --text send"),
        answer("Nothing changed today."),
    ]);
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let transport = slack(&http.base);
    let mut message = subscriptions::subscription_wake();
    message.message_id = MessageId::Wake {
        due: std::time::SystemTime::now(),
        id: WakeId(1),
        notice: "digest".into(),
        origin: crate::wake::WakeOrigin::Digest(crate::store::CheckState::Ready),
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
    };
    let mut bound = route(model_config());
    bound.transport = message.transport.clone();
    run_session(
        runner(broker, Arc::clone(&models), 4),
        bound,
        message,
        transport.driver(),
    )
    .await;

    let tool = tool_message(&models, 2);
    assert!(
        tool.lines().any(|line| line
            == "[gateway: chat-asset:1 was not added to the reply: this reply already carries its limit of 0 attachments]"),
        "{tool}"
    );
    assert!(
        http.calls()
            .iter()
            .all(|(path, _)| path == "/api/chat.postMessage"),
        "a digest posts text only"
    );
    assert!(
        capture
            .events_where(
                "dekopon_agent::audit",
                &[("audit.event", "agent.asset.send"), ("dispatched", "true")]
            )
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_digest_skips_a_broker_that_is_down_and_a_failed_check_reports_once_it_is_back() {
    use crate::wake::{DeliveryDisposition, TickResult, WakeOrigin};
    let serving = temporary();
    let (broker, mut observed) = host_stub_broker(
        serving.path(),
        vec![ResponseEnvelope::chat_capabilities(
            vec![capability("cli-probe.upper")],
            Vec::new(),
            BTreeMap::new(),
            Some("channel-space".parse().unwrap()),
        )],
    )
    .await;
    let directory = temporary();
    let mut down = broker.clone();
    // A missing socket is redialed for 30 seconds; a plain file is refused at once.
    down.socket_path = directory.path().join("down.sock");
    std::fs::write(&down.socket_path, "").unwrap();
    let digests = store(directory.path());
    let now = SystemTime::now();
    let anchor = space_anchor();
    let id = digest(&digests, anchor.clone(), now, DAY).unwrap().id;
    let until = wakes::stored_wakes(&digests)[0]["kind"]["untilMs"].clone();
    let day = now + DAY;
    let tick = digests.take_due(day).unwrap().ticks.pop().unwrap();
    let (ticking, unreachable) = (Arc::clone(&digests), down.clone());
    let runtime = tokio::runtime::Handle::current();
    let ended = tokio::task::spawn_blocking(move || {
        crate::wake::run_tick(
            tick,
            &ticking,
            &unreachable,
            &runtime,
            Some(dekopon_shell::Interpreter::new(
                dekopon_process::Limits::default(),
                dekopon_test_support::shell_threads(),
            )),
            None,
        )
    })
    .await
    .unwrap();
    assert!(matches!(ended.result, TickResult::Skipped));
    let again = digests.next_at().expect("the skipped check runs again");
    assert!(again < SystemTime::now() + Duration::from_secs(60));
    let tick = digests.take_due(day).unwrap().ticks.pop().unwrap();
    let failed = Verdict::Failed {
        exit: dekopon_process::ExitCode::FAILURE,
        output: "the issue tracker is down".into(),
    };
    let Resolved::Fired(failure) = tick.resolve(&digests, failed, day).unwrap() else {
        panic!("a failed check is reported");
    };
    let driver = Arc::new(RecordingDriver::default());
    let models = ModelScript::new([decline_reply(), answer("Today's check failed.")]);
    let deliver = |broker: &ResolvedBroker, delivery: crate::wake::Delivery| {
        let inbound = delivery.fired.into_inbound();
        assert_eq!(
            inbound.message_id.wake_origin(),
            Some(&WakeOrigin::Digest(crate::store::CheckState::Failed))
        );
        assert_eq!(inbound.subject.name(), anchor.subject());
        assert!(inbound.text.contains("the issue tracker is down"));
        let mut bound = journal_route();
        bound.transport = inbound.transport.clone();
        bound.follow = true;
        crate::session::run_session_resolving(
            runner(broker.clone(), Arc::clone(&models), 4),
            bound,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            (String::new(), None, Some(delivery.ticket)),
            |_, queued| Some((queued.clone(), String::new())),
        )
    };
    deliver(&down, *failure).await;
    assert!(driver.replies().is_empty());
    assert_eq!(models.requests(), 0);
    let retry = digests.next_at().expect("the note is offered again");
    assert!(retry < now + DAY, "the note waits seconds, not a day");
    let bounds = digests.bounds();
    drop(digests);

    let digests = wakes::restored_wakes(directory.path(), bounds);
    assert!(
        digests.next_at().unwrap() <= SystemTime::now(),
        "a restored note is due at once, and not past its digest's end date"
    );
    let mut due = digests.take_due(day).unwrap();
    assert!(due.ticks.is_empty(), "the failed check does not run again");
    deliver(&broker, due.fired.pop().expect("the note survived")).await;
    assert_eq!(driver.replies(), ["Today's check failed."]);
    assert_eq!(
        wakes::triggers(&mut observed),
        [dekopon_broker_protocol::Trigger::Probe],
        "the note has the digest's probe authority"
    );
    let rows = wakes::stored_wakes(&digests);
    assert_eq!(rows[0]["kind"]["untilMs"], until);
    assert!(rows[0].get("pending").is_none());

    let tomorrow = now + DAY * 2;
    let due = digests.take_due(tomorrow - Duration::from_secs(1)).unwrap();
    assert!(due.ticks.is_empty() && due.fired.is_empty());
    let tick = digests.take_due(tomorrow).unwrap().ticks.pop().unwrap();
    assert_eq!(tick.id(), id);
    let verdict = Verdict::Fire {
        output: "changed".into(),
    };
    let Resolved::Fired(delivery) = tick.resolve(&digests, verdict, tomorrow).unwrap() else {
        panic!("the next day's finding is a digest");
    };
    let inbound = delivery.fired.into_inbound();
    assert_eq!(
        inbound.message_id.wake_origin(),
        Some(&WakeOrigin::Digest(crate::store::CheckState::Ready))
    );
    assert!(inbound.text.contains("[gateway: daily space digest]"));
    delivery
        .ticket
        .settle(DeliveryDisposition::Handled)
        .unwrap();
}

#[test]
fn a_digest_that_fails_daily_reports_daily_and_ends_or_cancels_with_a_note_still_waiting() {
    use crate::wake::DeliveryDisposition;
    let failed = || Verdict::Failed {
        exit: dekopon_process::ExitCode::DENIED,
        output: "broken".into(),
    };
    let now = SystemTime::now();
    let anchor = space_anchor();
    for cancelled in [false, true] {
        let directory = temporary();
        let store = store(directory.path());
        let id = digest(&store, anchor.clone(), now, DAY).unwrap().id;
        let baseline = wakes::stored_wakes(&store)[0]["kind"]["prev"].clone();
        for (day, disposition) in [
            (1, DeliveryDisposition::Handled),
            (2, DeliveryDisposition::Rejected),
        ] {
            let at = now + DAY * day;
            let tick = store.take_due(at).unwrap().ticks.pop().unwrap();
            let Resolved::Fired(delivery) = tick.resolve(&store, failed(), at).unwrap() else {
                panic!("each failed day is reported");
            };
            delivery.ticket.settle(disposition).unwrap();
            assert_eq!(store.list_for(&anchor, Some(&anchor), at).len(), 1);
            assert_eq!(wakes::stored_wakes(&store)[0]["kind"]["prev"], baseline);
        }
        if cancelled {
            store.cancel_for(&anchor, Some(&anchor), id).unwrap();
            assert!(wakes::stored_wakes(&store).is_empty());
        }
        let due = store.take_due(now + DAY * 3).unwrap();
        assert!(due.ticks.is_empty() && due.fired.is_empty());
        assert!(wakes::stored_wakes(&store).is_empty());
    }
}

struct QuietGateway {
    serving: tokio::task::JoinHandle<crate::ServeOutcome>,
    stop: tokio::sync::oneshot::Sender<()>,
    _traffic: dekopon_concurrency::Sender<TransportEvent, dekopon_concurrency::Backpressure>,
}

impl QuietGateway {
    async fn serve(
        directory: &Path,
        broker: ResolvedBroker,
        models: Arc<ModelScript>,
        digests: &Arc<WakeStore>,
        driver: &Arc<RecordingDriver>,
    ) -> Self {
        let transport = space_anchor().transport().to_string();
        let mut input = document(directory);
        input["transports"][0] = json!({"name": transport, "kind": "slackSocketMode",
            "appTokenEnv": "APP", "botTokenEnv": "BOT"});
        input["routes"] =
            json!({(format!("/slack/{transport}/channel")): input["routes"]["/fauxlack/dev/dm"]});
        input["routes"][format!("/slack/{transport}/channel")]["memory"] =
            json!({"mode": "persistent", "summaries": "off"});
        input["sessions"] = json!({"memory": {"path": directory.join("journal")},
            "assets": {"path": directory.join("assets")},
            "durable": {"path": directory.join("state").join("state.sqlite")}});
        let config = resolved(directory, &input).await;
        let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
        let mut runner = Arc::into_inner(runner(broker, models, 4)).unwrap();
        runner.wakes = Some(Arc::clone(digests));
        let (traffic, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 1);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let serving = tokio::spawn(crate::serve(
            Arc::new(runner),
            Arc::new(routes),
            Arc::default(),
            Arc::new(BTreeMap::from([(
                transport,
                Arc::clone(driver) as Arc<dyn ChatDriver>,
            )])),
            Arc::default(),
            receiver,
            async move { drop(stopped.await) },
            Duration::from_secs(1),
        ));
        Self {
            serving,
            stop,
            _traffic: traffic,
        }
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        assert!(matches!(
            self.serving.await.unwrap(),
            crate::ServeOutcome::Shutdown
        ));
    }
}

async fn until(what: &str, reached: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !reached() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_gateway_acts_on_a_digests_next_deadline_after_a_delivery() {
    let directory = temporary();
    let listing = || {
        ResponseEnvelope::chat_capabilities(
            vec![capability("cli-probe.upper")],
            Vec::new(),
            BTreeMap::new(),
            Some("channel-space".parse().unwrap()),
        )
    };
    let (broker, _observed) = host_stub_broker(directory.path(), vec![listing(), listing()]).await;
    let digests = store(directory.path());
    // The check is overdue, and the next deadline is the end date, five seconds away.
    let created = SystemTime::now() - DAY * 3 + Duration::from_secs(5);
    digest(&digests, space_anchor(), created, DAY).unwrap();
    let driver = Arc::new(RecordingDriver::default());
    let gateway = QuietGateway::serve(
        directory.path(),
        broker,
        ModelScript::new([answer("One issue waits.")]),
        &digests,
        &driver,
    )
    .await;
    until("the digest arrives", || !driver.replies().is_empty()).await;
    until("the digest ends with no other traffic", || {
        wakes::stored_wakes(&digests).is_empty()
    })
    .await;
    gateway.stop().await;
    assert_eq!(driver.replies(), ["One issue waits."]);
}
