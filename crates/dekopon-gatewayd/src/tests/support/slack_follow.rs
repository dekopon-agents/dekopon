use crate::tests::*;

pub(crate) fn follow_home(message: &InboundMessage) -> crate::follow::FollowHome {
    crate::follow::FollowHome::Conversation(crate::store::ConversationKey::of(
        &message.transport.parse().unwrap(),
        &message.conversation,
    ))
}

pub(crate) struct SlackFollowFixture {
    pub(crate) directory: tempfile::TempDir,
    pub(crate) routes: Arc<RoutingTable>,
    pub(crate) generation: crate::gateway::CurrentGeneration,
    pub(crate) table: Arc<crate::follow::FollowTable>,
    pub(crate) store: Arc<crate::store::DurableStore>,
    pub(crate) key: String,
}

impl SlackFollowFixture {
    pub(crate) async fn new() -> Self {
        Self::with_pull_request_links(false).await
    }

    pub(crate) async fn with_pull_request_links(enabled: bool) -> Self {
        let directory = temporary();
        let mut doc = document(directory.path());
        doc["routes"] =
            json!({"/slack/workspace-slack/channel": doc["routes"]["/fauxlack/dev/dm"]});
        if enabled {
            doc["routes"]["/slack/workspace-slack/channel"]["trigger"] = json!({"match": r"https://github\.com/[^/]+/[^/]+/pull/[0-9]+", "instructions": "Review the linked PR."});
        }
        doc["routes"]["/slack/workspace-slack/channel"]["memory"] = json!({"mode": "oneShot"});
        doc["transports"][0] = json!({"name": "workspace-slack", "kind": "slackSocketMode", "appTokenEnv": "APP", "botTokenEnv": "BOT"});
        doc["sessions"] = json!({"memory": {"path": directory.path().join("journal")}, "assets": {"path": directory.path().join("assets")}});
        let config = resolved(directory.path(), &doc).await;
        let routes =
            Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
        let store = durable_store(directory.path());
        let table = Arc::new(crate::follow::FollowTable::restored(
            Some(Arc::clone(&store)),
            Vec::new(),
            SystemTime::now(),
        ));
        let route = &config.routes[0];
        let key = crate::follow::follow_key(
            &route.transport,
            route.agent.as_str(),
            Some(TEAM),
            "c0123abc:1700000000.000001",
        );
        let generation =
            crate::gateway::CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
        generation.set_follow(Some(Arc::clone(&table)));
        Self {
            directory,
            store,
            routes,
            generation,
            table,
            key,
        }
    }
}

pub(crate) const FOLLOW_ROOT: &str = "1700000000.000001";
