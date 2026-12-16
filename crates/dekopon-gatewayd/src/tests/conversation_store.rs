use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_session_that_never_reached_a_model_remembers_nothing() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner_with(
        broker,
        Arc::new(UnbuildableModel) as Arc<dyn ModelFactory>,
        4,
    );

    run_session(
        Arc::clone(&runner),
        persistent_route(model_config(), window()),
        message("what broke?"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), vec![FAILURE_REPLY.to_owned()]);
    assert_eq!(
        runner.conversations.tracked(),
        0,
        "a message nothing was ever asked about leaves no exchange behind"
    );
}

#[test]
fn an_idle_conversation_is_dropped_and_the_next_message_starts_fresh() {
    // The clock is injected because pausing tokio's timer does not affect a blocking task's
    // real-time clock, the only way to stay deterministic without a real sleep.
    let store = ConversationStore::new(8);
    let key = private_conversation_key("dev", "dev", SUBJECT);
    let allowed = granted(&["cli-probe.upper"]);
    let start = Instant::now();
    commit(
        &store,
        &key,
        &allowed,
        window(),
        ConversationTurn::completed("what broke?", "two things"),
        start,
    );

    let warm = begin_owned(&store, &key, &allowed, start + Duration::from_secs(899));
    assert_eq!(
        warm.history().len(),
        1,
        "inside the timeout the exchange is replayed"
    );

    let cold = begin_owned(&store, &key, &allowed, start + Duration::from_secs(900));
    assert!(
        cold.history().is_empty(),
        "past the timeout the next message starts fresh"
    );
    assert_eq!(
        store.tracked(),
        0,
        "an idle conversation is dropped rather than merely skipped"
    );
}

#[test]
fn the_conversation_ceiling_evicts_the_least_recently_used_rather_than_refusing() {
    let store = ConversationStore::new(2);
    let allowed = granted(&["cli-probe.upper"]);
    let start = Instant::now();
    let keys = ["first", "second", "third"]
        .map(|conversation| private_conversation_key("dev", conversation, SUBJECT));
    let turn = |text: &str| ConversationTurn::completed(text, "noted");

    commit(&store, &keys[0], &allowed, window(), turn("one"), start);
    commit(
        &store,
        &keys[1],
        &allowed,
        window(),
        turn("two"),
        start + Duration::from_secs(1),
    );
    commit(
        &store,
        &keys[0],
        &allowed,
        window(),
        turn("one again"),
        start + Duration::from_secs(2),
    );
    commit(
        &store,
        &keys[2],
        &allowed,
        window(),
        turn("three"),
        start + Duration::from_secs(3),
    );

    let now = start + Duration::from_secs(4);
    assert_eq!(store.tracked(), 2, "the ceiling holds");
    assert!(
        begin_owned(&store, &keys[1], &allowed, now)
            .history()
            .is_empty(),
        "the least recently used conversation is the one that goes"
    );
    assert_eq!(
        begin_owned(&store, &keys[0], &allowed, now).history().len(),
        2,
        "the conversation somebody is still having survives"
    );
    assert_eq!(
        begin_owned(&store, &keys[2], &allowed, now).history().len(),
        1
    );
}

#[test]
fn two_sessions_sharing_one_conversation_both_land_their_exchange() {
    let store = ConversationStore::new(8);
    let key = private_conversation_key("slack", "c0123abc:1700000000.000001", SUBJECT);
    let allowed = granted(&["cli-probe.upper"]);
    let now = Instant::now();

    let first = begin_owned(&store, &key, &allowed, now);
    let second = begin_owned(&store, &key, &allowed, now);
    assert!(first.history().is_empty() && second.history().is_empty());
    let ConversationSeed {
        cache_key: first_cache_key,
        lease: first_lease,
        ..
    } = first;
    let ConversationSeed {
        cache_key: second_cache_key,
        lease: second_lease,
        ..
    } = second;

    commit_owned(
        first_lease,
        ConversationTurn::completed("what broke?", "two things"),
        &first_cache_key,
        now,
    );
    commit_owned(
        second_lease,
        ConversationTurn::completed("still there?", "yes"),
        &second_cache_key,
        now,
    );

    let resumed = begin_owned(&store, &key, &allowed, now);
    assert_eq!(resumed.history().len(), 2);
    assert_eq!(resumed.history().turns()[0].user(), "what broke?");
    assert_eq!(resumed.history().turns()[1].user(), "still there?");
    assert_eq!(first_cache_key, second_cache_key);
    assert_eq!(resumed.cache_key, first_cache_key);
}

#[test]
fn state_keys_cover_agent_transport_conversation_and_private_subject_boundaries() {
    let reviewer = "reviewer".parse().expect("valid agent fixture");
    let auditor = "auditor".parse().expect("valid agent fixture");
    let first_subject: Subject = SUBJECT.parse().expect("canonical subject fixture");
    let second_subject: Subject = "drn:tel:number::16035550100"
        .parse()
        .expect("canonical subject fixture");
    let private = ConversationKey::private(&reviewer, "slack", "channel:thread", &first_subject);

    assert!(
        private != ConversationKey::private(&auditor, "slack", "channel:thread", &first_subject),
        "agents must never share transcript or attachment state"
    );
    assert!(
        private != ConversationKey::private(&reviewer, "discord", "channel:thread", &first_subject),
        "the configured transport is part of the boundary"
    );
    assert!(
        private != ConversationKey::private(&reviewer, "slack", "other", &first_subject),
        "transport-derived conversations stay distinct"
    );
    assert!(
        private != ConversationKey::private(&reviewer, "slack", "channel:thread", &second_subject),
        "private scope includes the canonical authenticated subject"
    );
    assert!(
        private != ConversationKey::shared(&reviewer, "slack", "channel:thread"),
        "private and explicitly shared audiences cannot alias"
    );
    let shared = ConversationKey::shared(&reviewer, "slack", "channel:thread");
    assert!(
        shared == ConversationKey::shared(&reviewer, "slack", "channel:thread"),
        "shared scope omits only the participant subject"
    );
    assert!(
        shared != ConversationKey::shared(&auditor, "slack", "channel:thread"),
        "shared scope still isolates agents"
    );
    assert!(
        shared != ConversationKey::shared(&reviewer, "discord", "channel:thread"),
        "shared scope still isolates configured transports"
    );
    assert!(
        shared != ConversationKey::shared(&reviewer, "slack", "other"),
        "shared scope still isolates transport-derived conversations"
    );
}

#[test]
fn shared_history_cannot_cross_agent_transport_or_conversation_boundaries() {
    let store = ConversationStore::new(8);
    let reviewer = "reviewer".parse().expect("valid agent fixture");
    let auditor = "auditor".parse().expect("valid agent fixture");
    let origin = ConversationKey::shared(&reviewer, "slack", "channel:thread");
    let allowed = granted(&["cli-probe.upper"]);
    let now = Instant::now();
    commit(
        &store,
        &origin,
        &allowed,
        window(),
        ConversationTurn::completed("shared question", "shared answer"),
        now,
    );

    for isolated in [
        ConversationKey::shared(&auditor, "slack", "channel:thread"),
        ConversationKey::shared(&reviewer, "discord", "channel:thread"),
        ConversationKey::shared(&reviewer, "slack", "other"),
    ] {
        assert!(
            begin_owned(&store, &isolated, &allowed, now)
                .history()
                .is_empty(),
            "one changed boundary component must start a clean shared conversation"
        );
    }
    assert_eq!(
        begin_owned(&store, &origin, &allowed, now).history().len(),
        1,
        "the exact shared key still reaches its own turn"
    );
}

#[test]
fn a_stale_wider_grant_commit_cannot_overwrite_its_replacement_generation() {
    let store = ConversationStore::new(8);
    let key = private_conversation_key("dev", "dev", SUBJECT);
    let wide = granted(&["cli-probe.upper", "gh.pr_view"]);
    let narrow = granted(&["cli-probe.upper"]);
    let now = Instant::now();
    commit(
        &store,
        &key,
        &wide,
        window(),
        ConversationTurn::completed("old question", "old privileged answer"),
        now,
    );

    let stale = begin_owned(&store, &key, &wide, now + Duration::from_secs(1));
    let fresh = begin_owned(&store, &key, &narrow, now + Duration::from_secs(2));
    assert!(fresh.history().is_empty(), "the changed grant starts clean");
    let fresh_cache_key = fresh.cache_key.clone();
    commit_owned(
        fresh.lease,
        ConversationTurn::completed("fresh question", "fresh answer"),
        &fresh_cache_key,
        now + Duration::from_secs(3),
    );
    commit_owned(
        stale.lease,
        ConversationTurn::completed("stale question", "stale privileged answer"),
        &stale.cache_key,
        now + Duration::from_secs(4),
    );

    let resumed = begin_owned(&store, &key, &narrow, now + Duration::from_secs(5));
    assert_eq!(resumed.history().len(), 1);
    assert_eq!(resumed.history().turns()[0].user(), "fresh question");
    assert_eq!(resumed.cache_key, fresh_cache_key);
}

#[test]
fn a_stale_commit_cannot_recreate_history_after_an_empty_grant_removes_it() {
    let store = ConversationStore::new(8);
    let key = private_conversation_key("dev", "dev", SUBJECT);
    let allowed = granted(&["cli-probe.upper"]);
    let now = Instant::now();
    commit(
        &store,
        &key,
        &allowed,
        window(),
        ConversationTurn::completed("old question", "old answer"),
        now,
    );
    let stale = begin_owned(&store, &key, &allowed, now + Duration::from_secs(1));
    let stale_cache_key = stale.cache_key.clone();

    assert!(store.remove(&key, EvictionReason::GrantChanged));
    commit_owned(
        stale.lease,
        ConversationTurn::completed("late question", "late answer"),
        &stale_cache_key,
        now + Duration::from_secs(2),
    );

    assert_eq!(store.tracked(), 0);
    let cold = begin_owned(&store, &key, &allowed, now + Duration::from_secs(3));
    assert!(cold.history().is_empty());
    assert_eq!(cold.cache_key, stale_cache_key);
}

#[test]
fn a_capacity_evicted_generation_cannot_be_resurrected_by_late_work() {
    let store = ConversationStore::new(1);
    let first_key = private_conversation_key("dev", "first", SUBJECT);
    let second_key = private_conversation_key("dev", "second", SUBJECT);
    let allowed = granted(&["cli-probe.upper"]);
    let now = Instant::now();
    commit(
        &store,
        &first_key,
        &allowed,
        window(),
        ConversationTurn::completed("first", "answer one"),
        now,
    );
    let stale = begin_owned(&store, &first_key, &allowed, now + Duration::from_secs(1));
    let stale_cache_key = stale.cache_key.clone();
    commit(
        &store,
        &second_key,
        &allowed,
        window(),
        ConversationTurn::completed("second", "answer two"),
        now + Duration::from_secs(2),
    );

    commit_owned(
        stale.lease,
        ConversationTurn::completed("late first", "late answer"),
        &stale_cache_key,
        now + Duration::from_secs(3),
    );

    assert_eq!(store.tracked(), 1);
    assert!(
        begin_owned(&store, &first_key, &allowed, now + Duration::from_secs(4))
            .history()
            .is_empty(),
        "the evicted generation stays forgotten"
    );
    assert_eq!(
        begin_owned(&store, &second_key, &allowed, now + Duration::from_secs(4))
            .history()
            .turns()[0]
            .user(),
        "second"
    );
}

#[test]
fn an_idle_replacement_is_not_overwritten_by_an_older_lease() {
    let store = ConversationStore::new(8);
    let key = private_conversation_key("dev", "dev", SUBJECT);
    let allowed = granted(&["cli-probe.upper"]);
    let now = Instant::now();
    commit(
        &store,
        &key,
        &allowed,
        window(),
        ConversationTurn::completed("old", "old answer"),
        now,
    );
    let stale = begin_owned(&store, &key, &allowed, now + Duration::from_secs(899));
    let fresh = begin_owned(&store, &key, &allowed, now + Duration::from_secs(900));
    let fresh_cache_key = fresh.cache_key.clone();
    commit_owned(
        fresh.lease,
        ConversationTurn::completed("new", "new answer"),
        &fresh_cache_key,
        now + Duration::from_secs(900),
    );
    commit_owned(
        stale.lease,
        ConversationTurn::completed("late old", "late old answer"),
        &stale.cache_key,
        now + Duration::from_secs(901),
    );

    let resumed = begin_owned(&store, &key, &allowed, now + Duration::from_secs(901));
    assert_eq!(resumed.history().len(), 1);
    assert_eq!(resumed.history().turns()[0].user(), "new");
    assert_eq!(resumed.cache_key, fresh_cache_key);
    assert_eq!(resumed.cache_key, stale.cache_key);
}

#[test]
fn the_store_prints_counts_rather_than_conversations() {
    // History and ConversationTurn both derive Debug, so a derived Debug on the store would put
    // whole conversations into a log line.
    let store = ConversationStore::new(8);
    commit(
        &store,
        &private_conversation_key("dev", "secret-conversation", SUBJECT),
        &granted(&["cli-probe.upper"]),
        window(),
        ConversationTurn::completed("the secret question", "the secret answer"),
        Instant::now(),
    );

    let rendered = format!("{store:?}");
    assert!(rendered.contains("conversations: 1"), "{rendered}");
    assert!(rendered.contains("turns: 1"), "{rendered}");
    assert!(!rendered.contains("secret"), "{rendered}");
    assert!(!rendered.contains(SUBJECT), "{rendered}");
}
