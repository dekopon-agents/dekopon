use crate::tests::*;

pub(crate) fn durable_store(directory: &Path) -> Arc<crate::store::DurableStore> {
    crate::store::DurableStore::acquire(&crate::store::DurableSettings {
        path: directory.join("state").join("state.sqlite"),
        sync: crate::store::SyncMode::Normal,
    })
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

// Beside an externally tagged variant's name, a second key is a second variant, not a field.
const VARIANTS: &[&str] = &["Error", "Io", "User", "slack", "stopped", "waiting"];

pub(crate) fn add_unknown_fields(value: &mut Value) {
    if let Some(items) = value.as_array_mut() {
        items.iter_mut().for_each(add_unknown_fields);
    }
    if let Some(fields) = value.as_object_mut() {
        fields.values_mut().for_each(add_unknown_fields);
        if !VARIANTS.iter().any(|variant| fields.contains_key(*variant)) {
            fields.insert("unknown".to_owned(), json!([{"newer": true}]));
        }
    }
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
    tool_call(
        id,
        "bash",
        json!({"command":format!("record read {record} native")}),
    )
}

pub(crate) fn journaled_runner(
    broker: ResolvedBroker,
    models: Arc<dyn ModelFactory>,
    journal: &Path,
) -> Arc<SessionRunner> {
    let thread_owner = crate::threads::Owner::new(16);
    Arc::new(SessionRunner {
        pending_notices: dekopon_concurrency::Mutex::new(
            "session.pending_notices",
            Default::default(),
        ),
        broker,
        models: Arc::new(ModelCache::new(models)),
        gate: SessionGate::new(4),
        reply_on_busy: true,
        conversations: ConversationStore::new(1024),
        journal: Some(Arc::new(
            crate::journal::Journal::open(journal, Duration::from_secs(3600)).expect("journal"),
        )),
        summaries: None,
        follow: None,
        assets: Arc::new(AssetStore::new(1024, Duration::from_secs(60 * 60))),
        asset_fetchers: HashMap::new(),
        thread_ownership: HashMap::new(),
        wakes: None,
        durable: None,
        footer_templates: Arc::new(crate::progress::FooterTemplates::new(1024)),
        mail: Arc::new(crate::store::MailStore::at_boot(None).expect("mail in memory")),
        jobs: Arc::new(crate::jobs::Jobs::new(
            crate::config::DEFAULT_MAX_JOBS,
            Arc::clone(&thread_owner),
        )),
        metering: unmetered(),
        shell_threads: serving_threads(),
        thread_owner,
        running: crate::session::Folder::new(None),
    })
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

pub(crate) fn only_saved_turn(journal: &Path, route: &crate::routes::BoundRoute) -> String {
    let [file] = &journal_files(journal, route)[..] else {
        panic!("expected one journal");
    };
    let records = journal_records(&journal.join(route.agent.as_str()).join(file));
    let [(_, turn)] = &records[..] else {
        panic!("expected one saved turn, found {}", records.len());
    };
    turn.to_string()
}

pub(crate) fn store_copy(dir: &Path) -> (tempfile::TempDir, rusqlite::Connection) {
    // The gateway owns an exclusive connection, sometimes in a child process.
    let copy = temporary();
    for file in ["state.sqlite", "state.sqlite-wal"] {
        match fs::copy(dir.join(file), copy.path().join(file)) {
            Err(error)
                if file.ends_with("-wal") && error.kind() == std::io::ErrorKind::NotFound => {}
            result => {
                result.unwrap();
            }
        }
    }
    let db = rusqlite::Connection::open(copy.path().join("state.sqlite")).unwrap();
    (copy, db)
}

pub(crate) fn running_rows(dir: &Path) -> BTreeMap<String, String> {
    let (_copy, db) = store_copy(dir);
    let mut query = db
        .prepare("SELECT name, CAST(line AS TEXT) FROM running ORDER BY name, seq")
        .unwrap();
    let mut rows = query.query([]).unwrap();
    let mut found = BTreeMap::<String, String>::new();
    while let Some(row) = rows.next().unwrap() {
        let lines = found.entry(row.get(0).unwrap()).or_default();
        lines.push_str(&row.get::<_, String>(1).unwrap());
        lines.push('\n');
    }
    found
}

pub(crate) fn put_running(store: &crate::store::DurableStore, name: &str, lines: &str) {
    let db = store.hold_for_test();
    db.execute("DELETE FROM running WHERE name=?1", [name])
        .unwrap();
    for (seq, line) in (0_i64..).zip(lines.lines()) {
        db.execute(
            "INSERT INTO running VALUES (?1,?2,?3,?4)",
            rusqlite::params![
                name,
                seq,
                i64::try_from(crate::store::millis(SystemTime::now())).unwrap(),
                line.as_bytes()
            ],
        )
        .unwrap();
    }
}

pub(crate) async fn while_locked<T: Send + Sync + 'static, U: 'static, R>(
    owner: &Arc<T>,
    lock: fn(&T) -> dekopon_concurrency::MutexGuard<'_, U>,
    check: impl Future<Output = R>,
) -> R {
    let (locked, ready) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::sync_channel(1);
    let owner = Arc::clone(owner);
    let blocker = tokio::task::spawn_blocking(move || {
        let _guard = lock(&owner);
        locked.send(()).unwrap();
        held.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    ready.await.unwrap();
    let result = check.await;
    release.send(()).unwrap();
    blocker.await.unwrap();
    result
}
