use crate::tests::*;

pub(crate) fn durable_store(directory: &Path) -> Arc<crate::store::DurableStore> {
    crate::store::DurableStore::acquire(
        &crate::store::DurableSettings {
            path: directory.join("state").join("state.sqlite"),
            sync: crate::store::SyncMode::Normal,
        },
        &crate::store::LegacyInputs::default(),
    )
    .expect("the durable store opens")
    .store
}

pub(crate) fn captured(user: &str, answer: Option<&str>) -> dekopon_agent::prompt::CapturedTurn {
    use dekopon_agent::memory::{Item, Kept};
    let mut original = vec![Item::User(Kept::new(user, usize::MAX))];
    if let Some(answer) = answer {
        original.push(Item::Assistant(Kept::new(answer, usize::MAX)));
    }
    dekopon_agent::prompt::CapturedTurn {
        original,
        model: dekopon_model::model::ModelKey::new(
            dekopon_model::model::Backend::OpenAiCompatible,
            "model",
        ),
    }
}

pub(crate) fn append_captured(
    journal: &crate::journal::Journal,
    stem: &str,
    grants: &[&str],
    captured: &dekopon_agent::prompt::CapturedTurn,
) -> crate::memory::record::RecordId {
    append_captured_at(journal, stem, grants, captured, SystemTime::now(), None)
}

pub(crate) fn append_captured_at(
    journal: &crate::journal::Journal,
    stem: &str,
    grants: &[&str],
    captured: &dekopon_agent::prompt::CapturedTurn,
    at: SystemTime,
    room_message: Option<crate::memory::record::RoomMessage>,
) -> crate::memory::record::RecordId {
    journal
        .append(
            stem,
            &crate::journal::Entry {
                at,
                grant: &crate::memory::record::GrantDigest::of(&granted(grants)),
                captured,
                room_message,
                plan: None,
                attachments: Default::default(),
                arrivals: &[],
                inventory: &[],
                next_asset_id: 1,
            },
        )
        .expect("append")
        .expect("within the agent cap")
        .id
}

pub(crate) fn journal_lines(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .expect("journal file")
        .lines()
        .map(|line| serde_json::from_str(line).expect("journal line"))
        .collect()
}

pub(crate) fn journal_records(path: &Path) -> Vec<(Value, Value)> {
    let lines = journal_lines(path);
    lines
        .windows(2)
        .filter(|pair| pair[0].get("b").is_some() && pair[1].get("h").is_some())
        .map(|pair| (pair[1]["h"].clone(), pair[0]["b"].clone()))
        .collect()
}

pub(crate) fn read_record(id: &str, record: u64) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: id.into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: "read_memory_record".to_owned(),
                arguments: json!({"recordId": record, "representationId": "native"}).to_string(),
            },
        }],
        None,
    )
}

pub(crate) fn journaled_runner(
    broker: ResolvedBroker,
    models: Arc<dyn ModelFactory>,
    journal: &Path,
) -> Arc<SessionRunner> {
    let thread_owner = crate::threads::Owner::new(16);
    Arc::new(SessionRunner {
        pending_notices: Default::default(),
        sealed_conversations: Default::default(),
        broker,
        models: Arc::new(ModelCache::new(models)),
        gate: SessionGate::new(4),
        reply_on_busy: true,
        conversations: ConversationStore::new(1024),
        journal: Some(Arc::new(
            crate::journal::Journal::open(
                journal,
                Duration::from_secs(3600),
                Duration::from_secs(3600),
            )
            .expect("journal"),
        )),
        summaries: None,
        follow: None,
        assets: Arc::new(AssetStore::new(1024, Duration::from_secs(60 * 60))),
        asset_fetchers: HashMap::new(),
        thread_ownership: HashMap::new(),
        wakes: None,
        durable: None,
        jobs: Arc::new(crate::jobs::Jobs::new(
            crate::config::DEFAULT_MAX_JOBS,
            Arc::clone(&thread_owner),
        )),
        metering: unmetered(),
        shell_threads: serving_threads(),
        thread_owner,
    })
}

pub(crate) async fn begin_parked_turn(
    runner: &mut Arc<SessionRunner>,
    route: crate::routes::BoundRoute,
    inbound: InboundMessage,
    driver: Arc<dyn ChatDriver>,
) -> (
    Arc<dekopon_test_support::ScriptedStreamModel>,
    tokio::task::JoinHandle<()>,
) {
    begin_parked_turn_with_answer(runner, route, inbound, driver, answer("too late")).await
}

pub(crate) async fn begin_parked_turn_with_answer(
    runner: &mut Arc<SessionRunner>,
    route: crate::routes::BoundRoute,
    inbound: InboundMessage,
    driver: Arc<dyn ChatDriver>,
    turn: AssistantTurn,
) -> (
    Arc<dekopon_test_support::ScriptedStreamModel>,
    tokio::task::JoinHandle<()>,
) {
    let model = Arc::new(dekopon_test_support::ScriptedStreamModel::parked(
        turn,
        Duration::from_secs(30),
    ));
    Arc::get_mut(runner).expect("no active session").models =
        Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));
    let session = tokio::spawn(run_session(Arc::clone(runner), route, inbound, driver));
    model.wait_until_asked().await;
    (model, session)
}

pub(crate) async fn finish_wall_clock_turn(
    model: &dekopon_test_support::ScriptedStreamModel,
    session: tokio::task::JoinHandle<()>,
) {
    tokio::time::advance(Duration::from_secs(31)).await;
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    model.release_next();
    session.await.expect("the stopped turn unwinds");
}

pub(crate) fn journal_files(journal: &Path, route: &crate::routes::BoundRoute) -> Vec<String> {
    let mut files = fs::read_dir(journal.join(route.agent.as_str()))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".jsonl"))
        .collect::<Vec<_>>();
    files.sort();
    files
}
