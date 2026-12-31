use super::*;
use crate::session::{Folder, PickUp, SESSION_TASK_REPLY};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(10);

fn fresh_slot(runner: &SessionRunner) -> bool {
    begin_owned(
        &runner.conversations,
        &private_conversation_key("dev", "dev", SUBJECT),
        &granted(&["cli-probe.upper"]),
        Instant::now(),
    )
    .created
}

#[tokio::test]
async fn a_lost_task_releases_the_empty_conversation_and_explains_itself_once() {
    let dir = temporary();
    let (broker, _) = stub_broker(dir.path(), listings(4, &["cli-probe.upper"])).await;
    use dekopon_model_token_governor::{BudgetOwner, MeterKind, Refusal, Retry, Tokens};
    let refused = Refusal {
        owner: BudgetOwner::Agent("reviewer".parse().unwrap()),
        meter: MeterKind::Credit,
        limit: Tokens(10),
        remaining: 0,
        requested: Tokens(11),
        retry: Retry::Never,
    };
    let models = ModelScript::results([
        Err(InferenceError::OverBudget(refused.clone())),
        Ok(answer("ready")),
        Ok(answer("done")),
    ]);
    let runner = thread_budget::with_thread_cap(runner(broker, Arc::clone(&models), 1), 1);
    let held = runner.shell_threads.reserve::<1>().unwrap();
    let driver = Arc::new(RecordingDriver::default());
    let ask = |text| {
        run_session(
            Arc::clone(&runner),
            journal_route(),
            message(text),
            Arc::<RecordingDriver>::clone(&driver),
        )
    };

    ask("first").await;
    assert_eq!(driver.replies(), [SESSION_TASK_REPLY]);
    assert_eq!(models.builds(), 0);
    assert!(fresh_slot(&runner));
    drop(held);

    ask("over budget").await;
    assert_eq!(models.requests(), 1);
    assert_eq!(runner.pending_notices.lock().len(), 1);
    ask("second").await;
    ask("third").await;
    assert_eq!(
        driver.replies(),
        [SESSION_TASK_REPLY, &refused.to_string(), "ready", "done"]
    );
    let notice = "[gateway: the previous turn stopped before answering: the gateway lost its task. Capability calls already made were not undone.]";
    assert_eq!(
        models.prompt(1).last().unwrap().1,
        format!("[gateway: unmapped participant]\n{notice}\nsecond")
    );
    assert!(!models.prompt(2).last().unwrap().1.contains(notice));
    assert!(!fresh_slot(&runner));
}

async fn failed_follow(group: bool) -> Vec<String> {
    let dir = temporary();
    let (broker, mut observed) = stub_broker(dir.path(), vec![probe_listing()]).await;
    let models = ModelScript::forbidden();
    let mut runner = thread_budget::with_thread_cap(runner(broker, Arc::clone(&models), 1), 1);
    let mut route = route(model_config());
    route.follow = true;
    let mut inbound = message("a side conversation");
    if group {
        inbound.transport_kind = dekopon_broker_protocol::ChatTransportKind::Slack;
        inbound.conversation.kind = ConversationKind::GroupDirectMessage;
    }
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    let key = route.follow_key(&inbound.conversation);
    table
        .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
        .unwrap();
    let id = table.ticket(&key, SystemTime::now()).invitation().unwrap();
    inbound.message_id = MessageId::Follow("side".into(), id);
    Arc::get_mut(&mut runner).unwrap().follow = Some(table);
    let _held = runner.shell_threads.reserve::<1>().unwrap();
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&runner),
        route,
        inbound,
        Arc::<RecordingDriver>::clone(&driver),
    )
    .await;
    assert_eq!(capability_listings(&mut observed), 1);
    assert!(runner.gate.activity().last_ended.is_some());
    assert_eq!(models.builds(), 0);
    assert!(runner.pending_notices.lock().is_empty());
    driver.replies()
}

#[tokio::test]
async fn losing_a_followed_turn_only_asks_for_a_mention_in_a_group_dm() {
    assert!(failed_follow(false).await.is_empty());
    assert_eq!(
        failed_follow(true).await,
        [format!(
            "{SESSION_TASK_REPLY}\nMention me if you still need a reply."
        )]
    );
}

fn durable_turn(
    dir: &Path,
    broker: ResolvedBroker,
    models: Arc<dyn ModelFactory>,
) -> Arc<SessionRunner> {
    let mut runner = journaled_runner(broker, models, dir);
    let store = durable_store(dir);
    let fresh = Arc::get_mut(&mut runner).unwrap();
    fresh.running = Folder::new(Some(Arc::clone(&store)));
    fresh.durable = Some(store);
    runner
}

fn unfinished(dir: &Path) -> Vec<Value> {
    let rows = running_rows(&dir.join("state"));
    assert_eq!(rows.len(), 1);
    rows.values()
        .next()
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[tokio::test]
async fn restart_in_the_model_keeps_the_request_out_of_completed_history() {
    let dir = temporary();
    let (broker, _) = stub_broker(dir.path(), vec![probe_listing()]).await;
    let model = InterruptibleModel::new([answer("never shown")]);
    let runner = durable_turn(dir.path(), broker, Arc::new(Arc::clone(&model)));
    let driver = Arc::new(RecordingDriver::default());
    let task = tokio::spawn(run_session(
        Arc::clone(&runner),
        journal_route(),
        message("first"),
        Arc::<RecordingDriver>::clone(&driver),
    ));
    model.wait_until_entered().await;
    assert!(!fresh_slot(&runner));
    runner.running.leave_files();
    assert!(runner.gate.stop_for_shutdown().is_empty());
    timeout(WAIT, task).await.unwrap().unwrap();

    assert_eq!(driver.replies(), [PickUp::ByItself.line()]);
    assert!(runner.pending_notices.lock().is_empty());
    assert!(fresh_slot(&runner));
    let lines = unfinished(dir.path());
    assert_eq!(lines.last(), Some(&json!({"cut":"nothing"})));
    assert!(
        lines
            .iter()
            .all(|line| line.get("answer").is_none() && line.get("over").is_none())
    );
}

async fn posting(
    runner: &Arc<SessionRunner>,
) -> (tokio::task::JoinHandle<()>, tokio::net::TcpStream) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let driver = slack(&format!("http://{}", listener.local_addr().unwrap())).driver();
    let mut inbound = message("first");
    inbound.reply = ReplyTarget::Slack {
        channel: "D123".into(),
        thread_ts: None,
    };
    let task = tokio::spawn(run_session(
        Arc::clone(runner),
        journal_route(),
        inbound,
        driver,
    ));
    let mut socket = timeout(WAIT, listener.accept()).await.unwrap().unwrap().0;
    let (path, _, body) = timeout(WAIT, read_http_request_parts(&mut socket))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(path, "/api/chat.postMessage");
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["text"],
        "final reply"
    );
    (task, socket)
}

#[tokio::test]
async fn restart_during_an_unconfirmed_post_keeps_the_answer_and_its_uncertainty() {
    let dir = temporary();
    let (broker, _) = stub_broker(dir.path(), vec![probe_listing()]).await;
    let runner = durable_turn(
        dir.path(),
        broker,
        Arc::new(ModelScript::new([answer("final reply")])),
    );
    let (task, socket) = posting(&runner).await;
    let lines = unfinished(dir.path());
    assert_eq!(lines.last(), Some(&json!({"answer":"final reply"})));
    assert!(!fresh_slot(&runner));
    assert_eq!(runner.conversations.tracked(), 0);
    runner.running.leave_files();
    assert!(runner.gate.stop_for_shutdown().is_empty());
    drop(socket);
    timeout(WAIT, task).await.unwrap().unwrap();

    let mut after = unfinished(dir.path());
    assert_eq!(after.pop(), Some(json!({"cut":"unknown"})));
    assert_eq!(after, lines);
    assert!(fresh_slot(&runner));
    assert!(runner.pending_notices.lock().is_empty());
}

#[tokio::test]
async fn an_answer_that_cannot_be_saved_is_never_sent() {
    let dir = temporary();
    let (broker, _) = stub_broker(dir.path(), vec![probe_listing()]).await;
    let models = ModelScript::new([answer("final reply")]);
    let runner = durable_turn(dir.path(), broker, Arc::new(Arc::clone(&models)));
    let store = runner.durable.as_ref().unwrap();
    store
        .hold_for_test()
        .execute_batch(
            r#"CREATE TRIGGER refuse_answer BEFORE INSERT ON running
           WHEN instr(CAST(NEW.line AS TEXT), '"answer":"final reply"') > 0
           BEGIN SELECT RAISE(ABORT, 'answer refused'); END;"#,
        )
        .unwrap();
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&runner),
        journal_route(),
        message("first"),
        Arc::<RecordingDriver>::clone(&driver),
    )
    .await;
    assert_eq!(models.requests(), 1);
    assert!(store.has_failed());
    assert!(driver.replies().is_empty());
    assert!(runner.pending_notices.lock().is_empty());
    assert!(fresh_slot(&runner));
}

#[tokio::test]
async fn the_confirmed_answer_enters_history_only_after_the_chat_accepts_it() {
    use tokio::io::AsyncWriteExt as _;
    let dir = temporary();
    let (broker, _) = stub_broker(dir.path(), vec![probe_listing()]).await;
    let runner = durable_turn(
        dir.path(),
        broker,
        Arc::new(ModelScript::new([answer("final reply")])),
    );
    let (task, mut socket) = posting(&runner).await;
    assert_eq!(runner.conversations.tracked(), 0);
    assert!(runner.gate.activity().last_ended.is_none());
    assert_eq!(
        unfinished(dir.path()).last(),
        Some(&json!({"answer":"final reply"}))
    );
    let body = r#"{"ok":true,"channel":"D123","ts":"1700000000.000001"}"#;
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
    timeout(WAIT, task).await.unwrap().unwrap();
    assert!(runner.gate.activity().last_ended.is_some());
    assert!(running_rows(&dir.path().join("state")).is_empty());
    assert_eq!(runner.conversations.tracked(), 1);
    assert!(only_saved_turn(dir.path(), &journal_route()).contains("final reply"));
    assert!(runner.pending_notices.lock().is_empty());
}

#[derive(Default)]
struct ModelStop {
    signal: std::sync::OnceLock<tokio::sync::watch::Receiver<bool>>,
    at_handoff: std::sync::OnceLock<bool>,
}

impl ModelFactory for ModelStop {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        self.signal.set(cancel.clone()).unwrap();
        ModelScript::new([answer("final reply")]).build_bound(model, runtime, cancel)
    }
}

struct Handoff(Arc<ModelStop>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Handoff {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        // Read synchronously. An async observer can run after both drops in either order.
        if event.metadata().name() == "gateway.progress.terminal.unobserved" {
            self.0
                .at_handoff
                .set(*self.0.signal.get().unwrap().borrow())
                .unwrap();
        }
    }
}

#[tokio::test]
async fn dropping_the_caller_hands_off_the_final_reply_before_waking_stop() {
    use tracing_subscriber::prelude::*;
    let dir = temporary();
    let (broker, _) = stub_broker(dir.path(), vec![probe_listing()]).await;
    let stop = Arc::new(ModelStop::default());
    let _guard = tracing_subscriber::registry()
        .with(Handoff(Arc::clone(&stop)))
        .set_default();
    let runner = runner_with(broker, Arc::<ModelStop>::clone(&stop), 1);
    let (task, _socket) = posting(&runner).await;
    assert!(!*stop.signal.get().unwrap().borrow());
    task.abort();
    assert!(
        timeout(WAIT, task)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
    assert_eq!(stop.at_handoff.get(), Some(&false));
    assert!(*stop.signal.get().unwrap().borrow());
    assert!(fresh_slot(&runner));
}

#[tokio::test]
async fn a_denied_comment_stays_silent_even_when_the_reader_would_get_a_refusal() {
    use dekopon_broker_protocol::{ERROR_UNAUTHENTICATED, SessionRefusal};
    let dir = temporary();
    let (broker, mut observed) = stub_broker(
        dir.path(),
        vec![
            ResponseEnvelope::session_refused(&SessionRefusal::UnmappedSubject),
            ResponseEnvelope::error(ERROR_UNAUTHENTICATED, "refused"),
            ResponseEnvelope::chat_capabilities(
                Vec::new(),
                Vec::new(),
                BTreeMap::new(),
                Some("writer".parse().unwrap()),
            ),
            probe_listing(),
        ],
    )
    .await;
    let models = ModelScript::new([answer("ready")]);
    let runner = runner(broker, Arc::clone(&models), 1);
    let driver = Arc::new(RecordingDriver::default());
    for _ in 0..3 {
        let mut inbound = message("a comment");
        inbound.comment = Some(Box::new(dekopon_broker_protocol::CommentOrigin {
            destination: inbound.subject,
            principal: "writer".parse().unwrap(),
            target: subscriptions::subscription_target("acme/widget", 17),
        }));
        inbound.subject = dekopon_core::AttestedSubject::github_user("orchard", 42).unwrap();
        let (inbound, end) = follow_dispatch::watched(inbound);
        run_session(
            Arc::clone(&runner),
            journal_route(),
            inbound,
            Arc::<RecordingDriver>::clone(&driver),
        )
        .await;
        assert_eq!(
            end.await.unwrap(),
            crate::session::MessageOutcome::Unauthorized.into()
        );
        assert_eq!(capability_listings(&mut observed), 1);
        assert!(driver.replies().is_empty());
        assert!(runner.gate.activity().last_ended.is_none());
        assert_eq!(models.builds(), 0);
    }
    run_session(
        runner,
        journal_route(),
        message("hello"),
        Arc::<RecordingDriver>::clone(&driver),
    )
    .await;
    assert_eq!(driver.replies(), ["ready"]);
}

#[tokio::test]
async fn a_repeated_room_message_checks_its_grant_but_never_answers_twice() {
    let dir = temporary();
    let listing = slack_room_journal::mapped("reader", "cli-probe.upper");
    let (broker, mut observed) = stub_broker(dir.path(), vec![listing; 2]).await;
    let models = ModelScript::new([answer("first"), answer("duplicate")]);
    let driver = Arc::new(RecordingDriver::default());
    for outcome in [
        crate::session::MessageOutcome::Answered,
        crate::session::MessageOutcome::Declined,
    ] {
        let runner = journaled_runner(broker.clone(), Arc::new(Arc::clone(&models)), dir.path());
        let id = "1700000000.000001";
        let (inbound, end) =
            follow_dispatch::watched(slack_room_journal::said("u1", id, id, "what changed?"));
        run_session(
            runner,
            slack_room_journal::room_route(),
            inbound,
            Arc::<RecordingDriver>::clone(&driver),
        )
        .await;
        assert_eq!(end.await.unwrap(), outcome.into());
        assert_eq!(capability_listings(&mut observed), 1);
        assert_eq!(driver.replies(), ["first"]);
        assert_eq!(models.builds(), 1);
    }
}

struct FailingBuild {
    entered: tokio::sync::Notify,
    crash: bool,
}

impl ModelFactory for FailingBuild {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        mut cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        self.entered.notify_one();
        runtime.block_on(async {
            drop(
                timeout(WAIT, cancel.wait_for(|stopped| *stopped))
                    .await
                    .unwrap()
                    .unwrap(),
            );
        });
        if self.crash {
            panic!("lost the model worker during stop");
        }
        UnbuildableModel.build_bound(model, runtime, cancel)
    }
}

#[tokio::test]
async fn a_stop_that_won_before_the_worker_died_keeps_its_own_reply_and_cause() {
    use dekopon_agent::CancelSource;
    for by in [
        CancelSource::Restart,
        CancelSource::User {
            via: CancelVia::Button,
        },
    ] {
        let dir = temporary();
        let (broker, _) = stub_broker(dir.path(), vec![probe_listing()]).await;
        let build = Arc::new(FailingBuild {
            entered: Default::default(),
            crash: true,
        });
        let runner = runner_with(broker, Arc::<FailingBuild>::clone(&build), 1);
        let driver = Arc::new(RecordingDriver::default());
        let (inbound, end) = follow_dispatch::watched(message("check"));
        let task = tokio::spawn(run_session(
            Arc::clone(&runner),
            journal_route(),
            inbound,
            Arc::<RecordingDriver>::clone(&driver),
        ));
        timeout(WAIT, build.entered.notified()).await.unwrap();
        let restart = by == CancelSource::Restart;
        if restart {
            assert!(runner.gate.stop_for_shutdown().is_empty());
        } else {
            assert_eq!(
                runner
                    .gate
                    .cancel(&cancel(SUBJECT, CancelVia::Button))
                    .running,
                CancelOutcome::Cancelled
            );
        }
        timeout(WAIT, task).await.unwrap().unwrap();
        assert_eq!(
            end.await.unwrap(),
            crate::message_status::TurnEnd {
                outcome: crate::session::MessageOutcome::Cancelled,
                stopped_by: Some(by),
                failure: None
            }
        );
        let line = if restart {
            PickUp::NothingKept.line()
        } else {
            crate::session::STOPPED_REPLY
        };
        assert_eq!(driver.replies(), [line]);
        assert_eq!(runner.pending_notices.lock().is_empty(), restart);
        assert!(fresh_slot(&runner));
    }
}

#[tokio::test]
async fn a_stop_during_failed_model_binding_keeps_the_request_and_the_visible_stop() {
    let dir = temporary();
    let (broker, _) = stub_broker(dir.path(), vec![probe_listing()]).await;
    let build = Arc::new(FailingBuild {
        entered: Default::default(),
        crash: false,
    });
    let runner = journaled_runner(broker, Arc::<FailingBuild>::clone(&build), dir.path());
    let driver = Arc::new(RecordingDriver::default());
    let task = tokio::spawn(run_session(
        Arc::clone(&runner),
        journal_route(),
        message("record this request"),
        Arc::<RecordingDriver>::clone(&driver),
    ));
    timeout(WAIT, build.entered.notified()).await.unwrap();
    assert_eq!(
        runner
            .gate
            .cancel(&cancel(SUBJECT, CancelVia::Button))
            .running,
        CancelOutcome::Cancelled
    );
    timeout(WAIT, task).await.unwrap().unwrap();
    assert_eq!(driver.replies(), [crate::session::STOPPED_REPLY]);
    let record = only_saved_turn(dir.path(), &journal_route());
    assert!(record.contains("record this request"));
    assert!(record.contains(crate::session::STOPPED_REPLY));
}

#[tokio::test]
async fn an_unrepresentable_time_fails_before_the_broker_without_spending_the_next_turn() {
    let dir = temporary();
    let (broker, mut observed) = stub_broker(dir.path(), vec![probe_listing()]).await;
    let models = ModelScript::new([answer("ready")]);
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(i64::MAX));
    let runner = task_time::clocked(runner(broker, Arc::clone(&models), 1), &clock);
    let driver = Arc::new(RecordingDriver::default());
    let (inbound, end) = follow_dispatch::watched(message("first"));
    run_session(
        Arc::clone(&runner),
        journal_route(),
        inbound,
        Arc::<RecordingDriver>::clone(&driver),
    )
    .await;
    assert_eq!(
        end.await.unwrap(),
        crate::message_status::TurnEnd {
            outcome: crate::session::MessageOutcome::Failed,
            failure: Some("time-reference"),
            stopped_by: None,
        }
    );
    assert_eq!(capability_listings(&mut observed), 0);
    assert!(driver.replies().is_empty());
    assert_eq!(models.builds(), 0);
    assert!(runner.gate.activity().last_ended.is_none());
    clock.store(1_700_000_000_000, Ordering::SeqCst);
    run_session(
        runner,
        journal_route(),
        message("again"),
        Arc::<RecordingDriver>::clone(&driver),
    )
    .await;
    assert_eq!(driver.replies(), ["ready"]);
    assert_eq!(capability_listings(&mut observed), 1);
}
