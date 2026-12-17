use super::*;

#[test]
fn one_shot_asset_ids_are_monotonic_and_still_resolve_only_in_their_scope() {
    let store = asset_store();
    let now = Instant::now();
    let first = store.assets_for(
        &private_conversation_key("dev", "c1", SUBJECT),
        vec![pending("a.png", "image/png", 10)],
        now,
    );
    let second = store.assets_for(
        &private_conversation_key("dev", "c1", SUBJECT),
        vec![pending("b.png", "image/png", 20)],
        now,
    );
    assert_eq!(first.inventory[0].id, 1);
    assert_eq!(second.arrived, vec![2]);

    let other = store.assets_for(
        &private_conversation_key("dev", "c2", SUBJECT),
        vec![pending("c.png", "image/png", 30)],
        now,
    );
    assert_eq!(other.inventory[0].id, 3);
    assert_eq!(
        store
            .get(&private_conversation_key("dev", "c2", SUBJECT), 2, now)
            .map(|asset| asset.name),
        None,
        "a number must not resolve across conversations"
    );
    assert_eq!(
        store
            .get(&private_conversation_key("dev", "c1", SUBJECT), 1, now)
            .map(|asset| asset.name),
        Some("a.png".to_owned())
    );
}

#[test]
fn attachment_inventory_obeys_the_same_private_and_shared_audience_keys_as_history() {
    const OTHER_SUBJECT: &str = "drn:tel:number::16035550100";
    let store = asset_store();
    let now = Instant::now();
    let first_private = private_conversation_key("dev", "c1", SUBJECT);
    let second_private = private_conversation_key("dev", "c1", OTHER_SUBJECT);
    store.assets_for(
        &first_private,
        vec![pending("private.png", "image/png", 10)],
        now,
    );
    let isolated = store.assets_for(&second_private, Vec::new(), now);
    assert!(
        isolated.inventory.is_empty(),
        "private participants cannot enumerate each other's attachments"
    );
    assert!(store.get(&second_private, 1, now).is_none());

    let agent = "reviewer".parse().expect("valid agent fixture");
    let shared = ConversationKey::shared(&agent, "dev", "c2");
    store.assets_for(&shared, vec![pending("shared.png", "image/png", 10)], now);
    assert_eq!(
        store.assets_for(&shared, Vec::new(), now).inventory[0].name,
        "shared.png",
        "participants on an explicitly shared route address one attachment inventory"
    );
}

#[test]
fn a_stale_shared_session_cannot_publish_or_fetch_across_a_grant_generation_race() {
    let conversations = ConversationStore::new(8);
    let store = Arc::new(asset_store());
    let agent = "reviewer".parse().expect("valid agent fixture");
    let key = ConversationKey::shared(&agent, "slack", "channel:thread");
    let wide = granted(&["cli-probe.upper", "gh.pr_view"]);
    let narrow = granted(&["cli-probe.upper"]);
    let now = Instant::now();

    let first = begin_owned(&conversations, &key, &wide, now);
    let old_access = first.assets.clone();
    let registered = store.assets_for_access(
        &old_access,
        vec![pending("old-secret.png", "image/png", 10)],
        now,
    );
    assert_eq!(registered.arrived, vec![1]);
    let first_cache_key = first.cache_key.clone();
    commit_owned(
        first.lease,
        ConversationTurn::completed("old", "old answer"),
        &first_cache_key,
        now,
    );

    let stale = begin_owned(&conversations, &key, &wide, now + Duration::from_secs(1));
    assert_eq!(
        stale.cache_key, first_cache_key,
        "another participant with the same grant stays on the shared cache lane"
    );
    assert_eq!(
        store
            .assets_for_access(&stale.assets, Vec::new(), now + Duration::from_secs(1),)
            .inventory[0]
            .name,
        "old-secret.png",
        "same-generation participants reuse the shared attachment inventory"
    );
    let stale_access = stale.assets.clone();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let racing_store = Arc::clone(&store);
    let racing_access = stale_access.clone();
    let racing_barrier = Arc::clone(&barrier);
    let racing_publication = std::thread::spawn(move || {
        racing_barrier.wait();
        racing_store.assets_for_access(
            &racing_access,
            vec![pending("racing-old.png", "image/png", 20)],
            now + Duration::from_secs(2),
        )
    });
    barrier.wait();
    let fresh = begin_owned(&conversations, &key, &narrow, now + Duration::from_secs(2));
    let _racing_result = racing_publication.join().expect("asset race completes");

    assert!(
        store
            .get_access(&old_access, 1, now + Duration::from_secs(3))
            .is_none(),
        "old metadata is unavailable after the shared grant changes"
    );
    assert!(
        store
            .assets_for_access(
                &stale_access,
                vec![pending("definitely-late.png", "image/png", 30)],
                now + Duration::from_secs(3),
            )
            .inventory
            .is_empty(),
        "a stale session cannot publish after generation retirement"
    );

    let replacement = store.assets_for_access(
        &fresh.assets,
        vec![pending("fresh.png", "image/png", 40)],
        now + Duration::from_secs(3),
    );
    assert_eq!(replacement.arrived, vec![1]);
    assert_eq!(replacement.inventory.len(), 1);
    assert_eq!(replacement.inventory[0].name, "fresh.png");
    assert_eq!(
        store
            .get_access(&fresh.assets, 1, now + Duration::from_secs(3))
            .map(|asset| asset.name),
        Some("fresh.png".to_owned()),
        "a reused number resolves only inside the replacement generation"
    );
    assert!(
        store
            .get_access(&stale_access, 1, now + Duration::from_secs(3))
            .is_none(),
        "stale access cannot resolve the replacement generation's reused number"
    );
}

#[test]
fn capacity_eviction_retires_attachment_access_for_in_flight_sessions() {
    let conversations = ConversationStore::new(1);
    let store = asset_store();
    let allowed = granted(&["cli-probe.upper"]);
    let first_key = private_conversation_key("dev", "first-assets", SUBJECT);
    let second_key = private_conversation_key("dev", "second-assets", SUBJECT);
    let now = Instant::now();

    let first = begin_owned(&conversations, &first_key, &allowed, now);
    let old_access = first.assets.clone();
    store.assets_for_access(
        &old_access,
        vec![pending("displaced.png", "image/png", 10)],
        now,
    );
    let first_cache_key = first.cache_key.clone();
    commit_owned(
        first.lease,
        ConversationTurn::completed("first", "first answer"),
        &first_cache_key,
        now,
    );
    let in_flight = begin_owned(
        &conversations,
        &first_key,
        &allowed,
        now + Duration::from_secs(1),
    );
    let in_flight_access = in_flight.assets.clone();

    commit(
        &conversations,
        &second_key,
        &allowed,
        window(),
        ConversationTurn::completed("second", "second answer"),
        now + Duration::from_secs(2),
    );
    assert!(
        store
            .get_access(&old_access, 1, now + Duration::from_secs(3))
            .is_none(),
        "capacity eviction makes old attachment metadata inaccessible"
    );
    assert!(
        store
            .assets_for_access(
                &in_flight_access,
                vec![pending("late.png", "image/png", 20)],
                now + Duration::from_secs(3),
            )
            .inventory
            .is_empty(),
        "an in-flight session cannot republish after its generation was displaced"
    );

    let replacement = begin_owned(
        &conversations,
        &first_key,
        &allowed,
        now + Duration::from_secs(4),
    );
    let registered = store.assets_for_access(
        &replacement.assets,
        vec![pending("returned.png", "image/png", 30)],
        now + Duration::from_secs(4),
    );
    assert_eq!(registered.arrived, vec![1]);
    assert_eq!(registered.inventory[0].name, "returned.png");
}

#[test]
fn another_conversation_never_removes_or_aliases_a_live_asset_number() {
    let conversations = ConversationStore::new(2);
    let store = AssetStore::new(1, Duration::from_secs(3_600));
    let allowed = granted(&["cli-probe.upper"]);
    let first_key = private_conversation_key("dev", "first-live-assets", SUBJECT);
    let second_key = private_conversation_key("dev", "second-live-assets", SUBJECT);
    let now = Instant::now();

    let first = begin_owned(&conversations, &first_key, &allowed, now);
    assert_eq!(
        store
            .assets_for_access(
                &first.assets,
                vec![pending("original.png", "image/png", 10)],
                now,
            )
            .arrived,
        vec![1]
    );
    let first_cache_key = first.cache_key.clone();
    commit_owned(
        first.lease,
        ConversationTurn::completed("first", "first answer"),
        &first_cache_key,
        now,
    );

    let second = begin_owned(
        &conversations,
        &second_key,
        &allowed,
        now + Duration::from_secs(1),
    );
    store.assets_for_access(
        &second.assets,
        vec![pending("displacing.png", "image/png", 20)],
        now + Duration::from_secs(1),
    );
    let resumed = begin_owned(
        &conversations,
        &first_key,
        &allowed,
        now + Duration::from_secs(2),
    );
    let replacement = store.assets_for_access(
        &resumed.assets,
        vec![pending("later.png", "image/png", 30)],
        now + Duration::from_secs(2),
    );
    assert_eq!(
        replacement.arrived,
        vec![2],
        "the live generation's sequence survives independent asset LRU removal"
    );
    assert!(
        store
            .get_access(&resumed.assets, 1, now + Duration::from_secs(2))
            .is_some(),
        "admitting another conversation preserves the original reference"
    );
    assert_eq!(replacement.inventory[0].name, "original.png");
    assert_eq!(replacement.inventory[1].name, "later.png");
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_grant_removal_blocks_stale_metadata_and_byte_fetches() {
    struct CountingFetcher(Arc<AtomicUsize>);

    impl AssetFetcher for CountingFetcher {
        fn fetch(
            &self,
            _source: &AssetSourceRef,
            _max_bytes: u64,
        ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(vec![1, 2, 3]) })
        }
    }

    let conversations = ConversationStore::new(8);
    let store = Arc::new(asset_store());
    let key = private_conversation_key("dev", "removed-assets", SUBJECT);
    let allowed = granted(&["cli-probe.upper"]);
    let now = Instant::now();
    let first = begin_owned(&conversations, &key, &allowed, now);
    let old_access = first.assets.clone();
    let registered = store.assets_for_access(
        &old_access,
        vec![pending("secret.png", "image/png", 10)],
        now,
    );
    assert!(fetchable(&registered, asset::NativeInputs::ALL));
    let first_cache_key = first.cache_key.clone();
    commit_owned(
        first.lease,
        ConversationTurn::completed("old", "old answer"),
        &first_cache_key,
        now,
    );

    let fetch_calls = Arc::new(AtomicUsize::new(0));
    let stale_session_assets = SessionAssets::new(
        Arc::clone(&store),
        old_access.clone(),
        Some(Arc::new(CountingFetcher(Arc::clone(&fetch_calls))) as Arc<dyn AssetFetcher>),
        tokio::runtime::Handle::current(),
        asset::NativeInputs::ALL,
    );
    assert!(conversations.remove(&key, EvictionReason::GrantChanged));
    assert!(
        !stale_session_assets.offers_fetch(),
        "a session that starts after its generation retired offers no asset tool"
    );
    let refusal = tokio::task::spawn_blocking(move || {
        stale_session_assets
            .fetch(1)
            .expect_err("the retired generation cannot fetch bytes")
    })
    .await
    .expect("the stale fetch completes");
    assert!(
        refusal.contains("unavailable in this conversation generation"),
        "{refusal}"
    );
    assert_eq!(
        fetch_calls.load(Ordering::SeqCst),
        0,
        "retired metadata is rejected before a transport byte fetch"
    );
    assert!(
        store
            .get_access(&old_access, 1, now + Duration::from_secs(1))
            .is_none()
    );

    let fresh = begin_owned(&conversations, &key, &allowed, now + Duration::from_secs(1));
    let replacement = store.assets_for_access(
        &fresh.assets,
        vec![pending("new.png", "image/png", 10)],
        now + Duration::from_secs(1),
    );
    assert_eq!(replacement.arrived, vec![1]);
    assert_eq!(replacement.inventory[0].name, "new.png");
    assert!(
        store
            .get_access(&old_access, 1, now + Duration::from_secs(1))
            .is_none(),
        "the replacement's reused number cannot alias through the old access token"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn bytes_finishing_after_generation_retirement_are_discarded() {
    struct BlockingFetcher {
        entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: Arc<tokio::sync::Notify>,
    }

    impl AssetFetcher for BlockingFetcher {
        fn fetch(
            &self,
            _source: &AssetSourceRef,
            _max_bytes: u64,
        ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
            let entered = self.entered.lock().take();
            let release = Arc::clone(&self.release);
            Box::pin(async move {
                if let Some(entered) = entered {
                    entered
                        .send(())
                        .expect("the test waits for the transport read");
                }
                release.notified().await;
                Ok(vec![1, 2, 3])
            })
        }
    }

    let conversations = ConversationStore::new(8);
    let store = Arc::new(asset_store());
    let key = private_conversation_key("dev", "racing-byte-fetch", SUBJECT);
    let allowed = granted(&["cli-probe.upper"]);
    let now = Instant::now();
    let seed = begin_owned(&conversations, &key, &allowed, now);
    let access = seed.assets.clone();
    store.assets_for_access(&access, vec![pending("retired.png", "image/png", 10)], now);
    let cache_key = seed.cache_key.clone();
    commit_owned(
        seed.lease,
        ConversationTurn::completed("old", "old answer"),
        &cache_key,
        now,
    );

    let (entered_send, entered_receive) = tokio::sync::oneshot::channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let session_assets = SessionAssets::new(
        Arc::clone(&store),
        access,
        Some(Arc::new(BlockingFetcher {
            entered: Mutex::new(Some(entered_send)),
            release: Arc::clone(&release),
        }) as Arc<dyn AssetFetcher>),
        tokio::runtime::Handle::current(),
        asset::NativeInputs::ALL,
    );
    let fetch = tokio::task::spawn_blocking(move || session_assets.fetch(1));
    entered_receive.await.expect("transport fetch starts");
    assert!(conversations.remove(&key, EvictionReason::GrantChanged));
    release.notify_one();

    let refusal = fetch
        .await
        .expect("blocking fetch completes")
        .expect_err("retired bytes never reach the model");
    assert!(refusal.contains("revoked:"), "{refusal}");
}

#[test]
fn the_asset_store_debug_view_exposes_only_counts() {
    const DISTINCTIVE: &str = "drn:tel:number::15558675309";
    let store = asset_store();
    store.assets_for(
        &private_conversation_key("dev", "private-channel-8675309", DISTINCTIVE),
        vec![pending("secret-plan.png", "image/png", 10)],
        Instant::now(),
    );

    let rendered = format!("{store:?}");
    assert!(rendered.contains("conversations: 1"), "{rendered}");
    assert!(rendered.contains("assets: 1"), "{rendered}");
    for private in [DISTINCTIVE, "private-channel-8675309", "secret-plan.png"] {
        assert!(
            !rendered.contains(private),
            "{private:?} leaked: {rendered}"
        );
    }
}

#[test]
fn asset_retention_config_default_custom_zero_and_invalid_values() {
    let defaults: config::SessionsConfig = serde_json::from_value(json!({})).unwrap();
    assert_eq!(defaults.asset_retention_bytes, 1_073_741_824);
    assert_eq!(
        config::SessionsConfig::default().asset_retention_bytes,
        1_073_741_824
    );
    for bytes in [0, 1024, 536_870_912] {
        let custom: config::SessionsConfig =
            serde_json::from_value(json!({"assetRetentionBytes": bytes})).unwrap();
        assert_eq!(custom.asset_retention_bytes, bytes);
    }
    for invalid in [json!(-1), json!("256MiB"), json!(null), json!(1.5)] {
        assert!(
            serde_json::from_value::<config::SessionsConfig>(
                json!({"assetRetentionBytes":invalid})
            )
            .is_err()
        );
    }
    assert!(
        serde_json::from_value::<config::SessionsConfig>(json!({"assetRetentionByte":12})).is_err()
    );
}

#[test]
fn an_asset_note_numbers_what_the_model_cannot_fetch() {
    let pdf = PendingAsset {
        name: "spec.pdf".to_owned(),
        mime: "application/pdf".to_owned(),
        size: Some(5000),
        source: Some(AssetSourceRef::Telegram {
            file_id: "doc-1".to_owned(),
        }),
    };
    for (case, assets, inputs, any_fetchable, present, absent) in [
        (
            "a document without the image modality",
            vec![pdf, pending("shot.png", "image/png", 2048)],
            asset::NativeInputs {
                images: false,
                documents: true,
                audio: crate::asset::AudioFormats::NONE,
                listener: crate::asset::AudioFormats::NONE,
            },
            true,
            &[
                "chat-asset:1 — spec.pdf",
                "chat-asset:2",
                "cannot be shown images",
            ][..],
            &[][..],
        ),
        (
            "an unsupported media type",
            vec![pending("clip.mp4", "video/mp4", 1024)],
            asset::NativeInputs::ALL,
            false,
            &["video (video/mp4, 1 KB)", "chat-asset:"][..],
            &["fetch_chat_asset"][..],
        ),
    ] {
        let store = asset_store();
        let registered = store.assets_for(
            &private_conversation_key("dev", "c1", SUBJECT),
            assets,
            Instant::now(),
        );
        let note = asset::reference_note(
            &registered,
            inputs,
            crate::asset::TextReader::AssetCat,
            crate::transport::MAX_INBOUND_TEXT_BYTES,
        )
        .text;

        assert_eq!(fetchable(&registered, inputs), any_fetchable, "{case}");
        assert!(
            !registered
                .inventory
                .last()
                .expect("a registered asset")
                .is_fetchable(inputs),
            "{case}"
        );
        for text in present {
            assert!(note.contains(text), "{case}: {note}");
        }
        for text in absent {
            assert!(!note.contains(text), "{case}: {note}");
        }
    }
}
