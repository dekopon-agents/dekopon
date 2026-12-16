use super::*;

#[test]
fn a_different_secret_conversation_agent_transport_or_audience_names_a_different_cache_key() {
    let agent: AgentId = "reviewer".parse().expect("valid agent fixture");
    let other_agent: AgentId = "helper".parse().expect("valid agent fixture");
    let subject: Subject = SUBJECT.parse().expect("canonical subject fixture");
    let base = ConversationKey::private(&agent, "dev", "c0123abc", &subject);
    let mut keys = [
        ConversationKey::private(&agent, "dev", "c0123abd", &subject),
        ConversationKey::private(&other_agent, "dev", "c0123abc", &subject),
        ConversationKey::private(&agent, "dev-other", "c0123abc", &subject),
        ConversationKey::private(
            &agent,
            "dev",
            "c0123abc",
            &"drn:tel:number::16035550100"
                .parse()
                .expect("canonical subject fixture"),
        ),
        ConversationKey::shared(&agent, "dev", "c0123abc"),
    ]
    .iter()
    .map(|key| secret(7).for_conversation(key))
    .collect::<BTreeSet<_>>();
    keys.insert(secret(7).for_conversation(&base));
    keys.insert(secret(8).for_conversation(&base));
    assert_eq!(keys.len(), 7);

    let routes = [
        secret(7).for_route(&agent, "dev", 0),
        secret(8).for_route(&agent, "dev", 0),
        secret(7).for_route(&agent, "dev", 1),
        secret(7).for_route(&other_agent, "dev", 0),
        secret(7).for_route(&agent, "dev-other", 0),
    ]
    .into_iter()
    .collect::<BTreeSet<_>>();
    assert_eq!(routes.len(), 5);
    assert!(routes.is_disjoint(&keys));
}

#[test]
fn a_cache_key_never_contains_the_raw_subject_or_conversation_id() {
    const DISTINCTIVE: &str = "drn:tel:number::15558675309";
    let store = ConversationStore::new(8);
    let key = private_conversation_key("dev", "c0123abc", DISTINCTIVE);
    let seed = begin_owned(&store, &key, &granted(&["cli-probe.upper"]), Instant::now());

    for fragment in [DISTINCTIVE, "15558675309", "tel", "c0123abc", "reviewer"] {
        assert!(
            !seed.cache_key.contains(fragment),
            "{fragment:?} reached the cache key: {}",
            seed.cache_key
        );
    }
    let route = secret(7).for_route(&"reviewer".parse().expect("valid agent fixture"), "dev", 0);
    assert!(!route.contains("reviewer"));
}

#[test]
fn the_cache_key_secret_is_created_owner_only_and_reused_by_the_next_boot() {
    let directory = temporary();
    let key = private_conversation_key("dev", "c0123abc", SUBJECT);
    let first = CacheKeySecret::load_or_create(directory.path()).expect("first boot creates");
    let path = directory.path().join("prompt-cache-key.secret");
    let metadata = fs::metadata(&path).expect("secret file");
    assert_eq!(metadata.permissions().mode() & 0o7777, 0o600);
    assert_eq!(metadata.len(), 32);
    let written = fs::read(&path).expect("secret bytes");

    let second = CacheKeySecret::load_or_create(directory.path()).expect("second boot reads");
    assert_eq!(fs::read(&path).expect("secret bytes"), written);
    assert_eq!(second.for_conversation(&key), first.for_conversation(&key));
    assert_ne!(
        CacheKeySecret::generate()
            .expect("entropy")
            .for_conversation(&key),
        first.for_conversation(&key)
    );
}

#[test]
fn a_short_or_loose_cache_key_secret_is_rewritten_and_a_good_one_is_reused() {
    let directory = temporary();
    let key = private_conversation_key("dev", "c0123abc", SUBJECT);
    let path = directory.path().join("prompt-cache-key.secret");
    for (written, mode) in [(vec![1_u8; 31], 0o600), (vec![1_u8; 32], 0o644)] {
        fs::write(&path, &written).expect("planted secret");
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).expect("mode");
        let loaded = CacheKeySecret::load_or_create(directory.path()).expect("rewritten");
        let metadata = fs::metadata(&path).expect("secret file");
        assert_eq!(metadata.permissions().mode() & 0o7777, 0o600);
        assert_eq!(metadata.len(), 32);
        assert_ne!(fs::read(&path).expect("secret bytes"), written);
        assert_ne!(
            loaded.for_conversation(&key),
            secret(1).for_conversation(&key),
            "a rejected file's bytes never key a lane"
        );
    }

    fs::write(&path, [2_u8; 32]).expect("good secret");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("mode");
    assert_eq!(
        CacheKeySecret::load_or_create(directory.path())
            .expect("reused")
            .for_conversation(&key),
        secret(2).for_conversation(&key)
    );
    assert!(
        !directory
            .path()
            .join("prompt-cache-key.secret.tmp")
            .exists()
    );
}

#[test]
fn grant_empty_and_capacity_invalidation_each_keep_the_cache_lane() {
    let allowed = granted(&["cli-probe.upper"]);
    let wider = granted(&["cli-probe.upper", "gh.pr_view"]);
    let now = Instant::now();

    let grant_store = ConversationStore::new(8);
    let grant_key = private_conversation_key("dev", "grant", SUBJECT);
    commit(
        &grant_store,
        &grant_key,
        &wider,
        window(),
        ConversationTurn::completed("old", "old answer"),
        now,
    );
    let before_grant_change = begin_owned(&grant_store, &grant_key, &wider, now)
        .cache_key
        .clone();
    let after_grant_change = begin_owned(&grant_store, &grant_key, &allowed, now)
        .cache_key
        .clone();
    assert_eq!(after_grant_change, before_grant_change);

    let removed_store = ConversationStore::new(8);
    let removed_key = private_conversation_key("dev", "removed", SUBJECT);
    commit(
        &removed_store,
        &removed_key,
        &allowed,
        window(),
        ConversationTurn::completed("old", "old answer"),
        now,
    );
    let before_removal = begin_owned(&removed_store, &removed_key, &allowed, now)
        .cache_key
        .clone();
    assert!(removed_store.remove(&removed_key, EvictionReason::GrantChanged));
    let after_removal = begin_owned(&removed_store, &removed_key, &allowed, now)
        .cache_key
        .clone();
    assert_eq!(after_removal, before_removal);

    let capacity_store = ConversationStore::new(1);
    let displaced = private_conversation_key("dev", "displaced", SUBJECT);
    let replacement = private_conversation_key("dev", "replacement", SUBJECT);
    commit(
        &capacity_store,
        &displaced,
        &allowed,
        window(),
        ConversationTurn::completed("old", "old answer"),
        now,
    );
    let before_capacity = begin_owned(&capacity_store, &displaced, &allowed, now)
        .cache_key
        .clone();
    commit(
        &capacity_store,
        &replacement,
        &allowed,
        window(),
        ConversationTurn::completed("new", "new answer"),
        now + Duration::from_secs(1),
    );
    let after_capacity = begin_owned(
        &capacity_store,
        &displaced,
        &allowed,
        now + Duration::from_secs(2),
    )
    .cache_key
    .clone();
    assert_eq!(after_capacity, before_capacity);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_conversation_keeps_one_cache_key_and_two_conversations_never_share_one() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        answer("Two things broke."),
        answer("The second one was the database."),
        answer("Nothing is wrong over here."),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = persistent_route(model_config(), window());

    for message in [
        message_in("dev", "what broke?"),
        message_in("dev", "and the second one?"),
        message_in("dev-other", "anything wrong here?"),
    ] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    assert_eq!(
        models.cache_key(0),
        models.cache_key(1),
        "a follow-up must declare the lane its own earlier turn warmed"
    );
    assert_ne!(
        models.cache_key(0),
        models.cache_key(2),
        "two conversations share no prefix, so pointing them at one lane only wastes lookups"
    );
    assert!(
        models
            .cache_key(0)
            .strip_prefix("gatewayd-conversation-")
            .is_some_and(|hex| hex.len() == 32
                && hex
                    .bytes()
                    .all(|digit| matches!(digit, b'0'..=b'9' | b'a'..=b'f')))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_one_shot_route_sends_every_sender_to_the_route_s_own_lane() {
    const OTHER_SUBJECT: &str = "drn:tel:number::16035550100";
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("one"), answer("two"), answer("three")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = route(model_config());

    for message in [
        message_from(SUBJECT, "what broke?"),
        message_from(OTHER_SUBJECT, "and for me?"),
        message_from(SUBJECT, "still?"),
    ] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    let lane = runner.conversations.route_cache_key(&route);
    assert_eq!(models.cache_key(0), lane);
    assert!(
        lane.strip_prefix("gatewayd-route-")
            .is_some_and(|hex| hex.len() == 32)
    );
    assert_eq!(
        models.cache_key(1),
        lane,
        "a second sender on one route uses the same lane, because the prefix is the route's"
    );
    assert_eq!(models.cache_key(2), lane);
    assert_eq!(
        runner.conversations.tracked(),
        0,
        "a lane is not a memory: a oneShot route still stores nothing"
    );
}

struct KeylessModel;

impl ModelFactory for KeylessModel {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::new(Self))
    }
}

impl ChatModel for KeylessModel {
    fn complete(
        &self,
        messages: &[ModelMessage],
        _tools: &[ModelTool],
        _options: &CompletionOptions,
        _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        Ok(answer(
            messages
                .last()
                .and_then(ModelMessage::content)
                .unwrap_or_default(),
        ))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_model_that_never_heard_of_a_cache_key_still_answers() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner_with(broker, Arc::new(KeylessModel) as Arc<dyn ModelFactory>, 4);

    run_session(
        Arc::clone(&runner),
        persistent_route(model_config(), window()),
        message("what broke?"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(
        driver
            .replies()
            .iter()
            .map(|reply| task_time::payload_message(&ModelMessage::user(reply)).1)
            .collect::<Vec<_>>(),
        vec!["[gateway: unmapped participant]\nwhat broke?".to_owned()]
    );
    assert_eq!(
        runner.conversations.tracked(),
        1,
        "and the conversation it answered is remembered like any other"
    );
}
