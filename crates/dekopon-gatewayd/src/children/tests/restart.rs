use super::*;
use crate::{
    control::tests::Subagents,
    store::{DurableSettings, DurableStore, SyncMode},
    tests::{GatewayChild, ModelScript, answer, script_call, temporary},
};
use std::time::SystemTime;

pub(super) fn settings(directory: &Path) -> DurableSettings {
    DurableSettings {
        path: directory.join("state.sqlite"),
        sync: SyncMode::Normal,
    }
}

impl Fixture {
    pub(super) fn install(&mut self, store: Arc<DurableStore>, model: &Arc<ModelScript>) {
        self.memory = crate::config::MemoryPolicy::Persistent(crate::tests::window());
        self.broker.messaging.store(true, Ordering::Release);
        self.live = Arc::new(LiveCalls::new(
            Histories::restore(store, SystemTime::now()).unwrap(),
        ));
        let children = Arc::get_mut(&mut self.children).unwrap();
        children.calls = Arc::clone(&self.live);
        children.models = Arc::new(ModelCache::new(Arc::new(Arc::clone(model))));
    }

    fn writer_call(&self) -> Parent {
        self.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &self.tree(Duration::from_secs(60)),
        )
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "killed by GatewayChild while a broker call is in flight"]
async fn writing_helper() {
    let directory = PathBuf::from(std::env::var_os("DEKOPON_GATEWAY_TEST_CONFIG").unwrap());
    let mut fixture = Fixture::new(false, Vec::new(), 1).await;
    let mut earlier = script_call("echo earlier");
    earlier.tool_calls[0].id = "prior".into();
    let mut batch = script_call("probe create unique-write");
    let mut wait = script_call("probe hold");
    wait.tool_calls[0].id = "wait".into();
    batch.tool_calls.extend(wait.tool_calls);
    let model = ModelScript::new([earlier, batch]);
    fixture.install(
        DurableStore::acquire(&settings(&directory)).unwrap().store,
        &model,
    );
    Arc::get_mut(&mut fixture.children)
        .unwrap()
        .broker
        .socket_path = directory.join("broker.sock");
    let turn = fixture.writer_call();
    let parent = fixture.call(&turn);
    drop(fixture._directory);
    fixture
        .children
        .run(parent, "local-qwen", task("write once"))
        .await
        .unwrap();
    panic!("the broker should still be waiting");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_helper_keeps_each_exchange_once_and_waits_for_a_message() {
    for before_result in [true, false] {
        let directory = temporary();
        let broker = Broker::serve(directory.path(), before_result);
        broker.messaging.store(true, Ordering::Release);
        let child = GatewayChild::fixture(
            "children::tests::restart::writing_helper",
            directory.path().to_owned(),
        );
        broker.held().await;
        assert!(!child.terminate().unwrap().success());
        let settings = settings(directory.path());
        let db = rusqlite::Connection::open(&settings.path).unwrap();
        let key: String = db
            .query_row("SELECT id FROM helper_histories", [], |row| row.get(0))
            .unwrap();
        drop(db);
        let id = HelperId(key[1..].parse().unwrap());
        let model = ModelScript::new([answer("continued")]);
        for restart in 1..=2 {
            let mut fixture = Fixture::new(false, Vec::new(), 1).await;
            fixture.install(DurableStore::acquire(&settings).unwrap().store, &model);
            Arc::get_mut(&mut fixture.children)
                .unwrap()
                .broker
                .socket_path = broker.socket.clone();
            assert_eq!(
                fixture.live.histories.restart_note(id),
                format!(
                    "{id} stopped when the gateway restarted. Continue with dekopon agent message {id} \"...\"."
                )
            );
            assert_eq!(model.requests(), 0);
            if restart == 2 {
                let turn = fixture.writer_call();
                let listener = Subagents::serve(&fixture).await;
                let send = || {
                    listener.message(
                        &turn.scope,
                        &key,
                        json!({"text":"continue", "model":"second-model"}),
                    )
                };
                broker.deny_spawn.store(true, Ordering::Release);
                assert_eq!(send().await.0, 403);
                assert_eq!(model.requests(), 0);
                broker.deny_spawn.store(false, Ordering::Release);
                assert_eq!(send().await, (200, "continued".into()));
            }
        }
        assert_eq!(broker.comments.lock().as_slice(), ["unique-write"]);
        assert_eq!(broker.runs().len(), if before_result { 1 } else { 2 });
        assert_eq!(model.requests(), 1);
        let prompts = model.prompts.lock();
        let messages = &prompts[0];
        let [
            ModelMessage::User { .. },
            ModelMessage::Assistant { turn: first },
            ModelMessage::ToolResults {
                tool_call_id: prior,
                content: earlier,
            },
            ModelMessage::Assistant { turn: second },
            ModelMessage::ToolResults {
                tool_call_id: write,
                content: result,
            },
            ModelMessage::ToolResults {
                tool_call_id: wait,
                content: missing,
            },
            ModelMessage::User { .. },
        ] = &messages[messages
            .iter()
            .take_while(|m| matches!(m, ModelMessage::System { .. }))
            .count()..]
        else {
            panic!("{messages:?}")
        };
        assert_eq!(prior.as_str(), "prior");
        assert_eq!(first.tool_calls[0].id, *prior);
        assert_eq!(earlier, "earlier\n[exit code: 0]");
        assert_eq!(second.tool_calls.len(), 2);
        assert_eq!(second.tool_calls[0].id, *write);
        assert_eq!(second.tool_calls[1].id, *wait);
        assert!(
            second.tool_calls[0]
                .function
                .arguments
                .contains("unique-write")
        );
        assert_eq!(
            missing,
            "[gateway: a command was cut before its result and may have taken effect]"
        );
        assert_eq!(
            result,
            if before_result {
                missing
            } else {
                "comment 81\n[exit code: 0]"
            }
        );
        drop(prompts);
        assert!(model.prompt(0).last().unwrap().1.contains("continue"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ended_helper_reopens_on_the_previous_schema_until_forgotten_or_expired() {
    use crate::store::testing::{STEPS, acquire_with};
    let directory = temporary();
    let settings = settings(directory.path());
    drop(acquire_with(&settings, &STEPS[..7]).unwrap());
    let model = ModelScript::new([
        script_call("probe read"),
        answer("finished"),
        answer("value-9572"),
    ]);
    let id = {
        let mut fixture = Fixture::new(false, Vec::new(), 1).await;
        let acquired = DurableStore::acquire(&settings).unwrap();
        assert_eq!(acquired.report.migration.unwrap().from.to_string(), "7");
        fixture.install(acquired.store, &model);
        let turn = fixture.writer_call();
        let parent = fixture.call(&turn);
        fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("read"))
            .await
            .unwrap();
        assert_eq!(fixture.broker.runs().len(), 1);
        first_id(&parent)
    };
    let store = DurableStore::acquire(&settings).unwrap().store;
    let mut fixture = Fixture::new(false, Vec::new(), 1).await;
    fixture.install(Arc::clone(&store), &model);
    let turn = fixture.writer_call();
    let parent = fixture.call(&turn);
    assert_eq!(model.requests(), 2);
    assert!(
        fixture
            .live
            .histories
            .restart_note(id)
            .starts_with(&format!("{id} ended."))
    );
    let next = follow_up(&fixture, &parent, id);
    assert_eq!(
        fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", next)
            .await
            .unwrap(),
        "value-9572"
    );
    fixture.drain().await;
    assert_eq!(model.requests(), 3);
    assert_eq!(model.cache_key(1), model.cache_key(2));
    assert!(fixture.broker.runs().is_empty());
    assert_eq!(model.prompt(2)[..model.prompt(1).len()], model.prompt(1));
    assert_eq!(model.prompt(2)[model.prompt(1).len()].1, "finished");
    fixture.live.histories.forget(&parent.origin.turn.memory);
    let restored = Histories::restore(Arc::clone(&store), SystemTime::now()).unwrap();
    assert!(restored.lookup(id, &parent, None).is_none());
    let model = ModelScript::new([answer("another")]);
    fixture.install(Arc::clone(&store), &model);
    let turn = fixture.writer_call();
    let parent = fixture.call(&turn);
    fixture
        .children
        .run(Arc::clone(&parent), "local-qwen", task("second"))
        .await
        .unwrap();
    let other = first_id(&parent);
    let expired = Histories::restore(
        Arc::clone(&store),
        SystemTime::now() + Duration::from_secs(86400),
    )
    .unwrap();
    assert!(expired.lookup(other, &parent, None).is_none());
    assert!(
        Histories::restore(store, SystemTime::now())
            .unwrap()
            .lookup(other, &parent, None)
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn unread_mail_survives_a_cut_but_forgetting_wins_over_the_finishing_worker() {
    let directory = temporary();
    let original = settings(directory.path());
    let copy = settings(&directory.path().join("cut"));
    std::fs::create_dir(copy.path.parent().unwrap()).unwrap();
    let mut fixture = Fixture::new(true, Vec::new(), 2).await;
    let model = ModelScript::new([
        script_call("probe create unique-write"),
        answer("nested"),
        answer("done"),
    ]);
    let store = DurableStore::acquire(&original).unwrap().store;
    fixture.install(Arc::clone(&store), &model);
    let listener = Subagents::serve(&fixture).await;
    let (cancel, signal) = CancelSignal::pair();
    let tree = fixture
        .tree(Duration::from_secs(60))
        .with_cancel(vec![signal]);
    let turn = fixture.register(&group_claim(SUBJECT), &tree);
    let parent = fixture.call(&turn);
    let (outcome, (id, nested)) = tokio::join!(
        fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("write")),
        async {
            fixture.broker.held().await;
            let id = first_id(&parent);
            let caller = fixture.subagent_with_id(&turn.scope, id);
            let helper = fixture.call(&caller);
            fixture
                .children
                .run(Arc::clone(&helper), "local-qwen", task("nested"))
                .await
                .unwrap();
            let nested = first_id(&helper);
            let accepted = listener
                .message(
                    &turn.scope,
                    &id.to_string(),
                    json!({"text":"urgent direction"}),
                )
                .await;
            assert_eq!(accepted.0, 200, "{accepted:?}");
            store
                .hold_for_test()
                .execute("VACUUM INTO ?1", [copy.path.to_str().unwrap()])
                .unwrap();
            fixture.live.histories.forget(&parent.origin.turn.memory);
            cancel.cancel();
            (id, nested)
        }
    );
    assert!(matches!(outcome, Err(ChildRefusal::Cancelled)));
    fixture.drain().await;
    assert!(
        Histories::restore(store, SystemTime::now())
            .unwrap()
            .lookup(id, &parent, None)
            .is_none()
    );
    let mut restarted = Fixture::new(false, Vec::new(), 1).await;
    restarted.install(DurableStore::acquire(&copy).unwrap().store, &model);
    let tree = restarted.tree(Duration::from_secs(60));
    let turn = restarted.register(&group_claim("drn:slack:user:t0123abc:u8xyz"), &tree);
    let parent = restarted.call(&turn);
    assert!(
        restarted
            .live
            .histories
            .lookup(nested, &parent, None)
            .is_none()
    );
    let owner = restarted.subagent_with_id(&turn.scope, id);
    assert!(matches!(
        restarted
            .live
            .histories
            .lookup(nested, &restarted.call(&owner), None),
        Some(Destination::Ended(_))
    ));
    let next = follow_up(&restarted, &parent, id);
    restarted
        .children
        .run(Arc::clone(&parent), "local-qwen", next)
        .await
        .unwrap();
    let messages = model.prompt(2);
    let mut urgent = messages
        .iter()
        .enumerate()
        .filter(|(_, (_, text))| text.contains("urgent direction"));
    let (index, _) = urgent.next().unwrap();
    assert!(urgent.next().is_none());
    assert!(messages[index - 1].1.contains("may have taken effect"));
    assert!(
        messages[index - 1]
            .1
            .contains(&format!("dekopon agent message {nested}"))
    );
    assert!(messages[index + 1].1.contains("continue"));
    assert!(restarted.broker.runs().is_empty());
    let first = restarted.register(&group_claim(SUBJECT), &tree);
    for reader in [&restarted.call(&first), &parent] {
        let leg = BrokerLeg::connect(restarted.children.client().unwrap(), reader.claim.clone())
            .await
            .unwrap();
        let log = restarted
            .live
            .histories
            .logs(reader, &leg, id, None)
            .unwrap();
        assert_eq!(
            log.contains("urgent direction"),
            !Arc::ptr_eq(reader, &parent),
            "{log}"
        );
        assert_eq!(log.contains("done"), Arc::ptr_eq(reader, &parent), "{log}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn one_shot_helpers_never_enter_a_configured_store() {
    let directory = temporary();
    let store = DurableStore::acquire(&settings(directory.path()))
        .unwrap()
        .store;
    let mut fixture = Fixture::new(false, Vec::new(), 1).await;
    let model = ModelScript::new([answer("done")]);
    fixture.install(Arc::clone(&store), &model);
    fixture.memory = crate::config::MemoryPolicy::OneShot;
    let turn = fixture.writer_call();
    let parent = fixture.call(&turn);
    fixture
        .children
        .run(Arc::clone(&parent), "local-qwen", task("read"))
        .await
        .unwrap();
    let id = first_id(&parent);
    assert!(fixture.live.histories.lookup(id, &parent, None).is_some());
    let restored = Histories::restore(store, SystemTime::now()).unwrap();
    assert_eq!(restored.retained.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_checkpoint_is_fatal_and_only_a_saved_call_can_run() {
    for (needle, runs) in [("unique-write", 0), ("comment 81", 1)] {
        let directory = temporary();
        let settings = settings(directory.path());
        let mut acquired = DurableStore::acquire(&settings).unwrap();
        let mut fixture = Fixture::new(false, Vec::new(), 1).await;
        let model = ModelScript::new([script_call("probe create unique-write")]);
        fixture.install(Arc::clone(&acquired.store), &model);
        acquired
            .store
            .hold_for_test()
            .execute_batch(&format!(
                "CREATE TRIGGER refuse BEFORE INSERT ON helper_histories
         WHEN instr(NEW.request, '{needle}') > 0
         BEGIN SELECT RAISE(ABORT, 'write refused'); END;"
            ))
            .unwrap();
        let turn = fixture.writer_call();
        let parent = fixture.call(&turn);
        let result = fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("write"))
            .await;
        assert!(matches!(result, Err(ChildRefusal::Cancelled)), "{result:?}");
        assert_eq!(fixture.broker.runs().len(), runs);
        assert!(matches!(
            tokio::time::timeout(WAIT, acquired.fatal.failed())
                .await
                .unwrap(),
            crate::store::StoreError::Sqlite { .. }
        ));
        let id = first_id(&parent);
        drop((fixture, turn, parent, acquired));
        let mut restarted = Fixture::new(false, Vec::new(), 1).await;
        let model = ModelScript::new([answer("continued")]);
        restarted.install(DurableStore::acquire(&settings).unwrap().store, &model);
        let turn = restarted.writer_call();
        let parent = restarted.call(&turn);
        let next = follow_up(&restarted, &parent, id);
        restarted
            .children
            .run(parent, "local-qwen", next)
            .await
            .unwrap();
        assert_eq!(
            model
                .prompt(0)
                .iter()
                .filter(|(_, text)| text.contains("may have taken effect"))
                .count(),
            runs
        );
        assert!(restarted.broker.runs().is_empty());
    }
}
