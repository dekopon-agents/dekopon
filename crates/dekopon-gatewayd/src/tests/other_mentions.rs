use super::*;

const TODAY: &str = "This message was not addressed to you. Default to silence. Only if you can help with a specific, useful contribution, reply. For thanks, side talk, or when you cannot help, call `decline_chat_reply` before doing any capability work. After capability work, report what happened instead of declining, even if you requested to leave the conversation.";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Started {
    AtOnce,
    AfterTheQuiet,
}

async fn turn(
    directory: &Path,
    routes: &Arc<RoutingTable>,
    table: &Arc<crate::follow::FollowTable>,
    message: InboundMessage,
) -> (Started, Vec<String>) {
    let (broker, _observed) = stub_broker(directory, listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Noted.")]);
    let mut runner = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
    runner.follow = Some(Arc::clone(table));
    let runner = Arc::new(runner);
    let driver = Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>;
    let mut dispatcher = Dispatcher::new(&runner, routes).with_drivers(BTreeMap::from([(
        message.transport.clone(),
        Arc::clone(&driver),
    )]));
    dispatcher.dispatch(NO_STOP_WORDS, message);
    let waited = dispatcher
        .pending
        .due(tokio::time::Instant::now() + Duration::from_secs(31));
    let started = if waited.is_empty() {
        Started::AtOnce
    } else {
        Started::AfterTheQuiet
    };
    for message in waited {
        let route = routes.route(&message).unwrap().clone();
        run_session(Arc::clone(&runner), route, message, Arc::clone(&driver)).await;
    }
    while let Some(result) = dispatcher.sessions.join_next().await {
        result.expect("session completes");
    }
    assert_eq!(models.requests(), 1);
    let notices = models
        .prompt(0)
        .into_iter()
        .filter(|(role, text)| role == "system" && text.contains("not addressed to you"))
        .map(|(_, text)| text)
        .collect();
    (started, notices)
}

fn rows<'a>(
    memory: &'a str,
    nobody: &'a [&'a str],
    another: &'a str,
    both: &'a str,
) -> impl Iterator<Item = (&'a str, Started, Vec<String>)> {
    nobody
        .iter()
        .map(move |text| {
            (
                *text,
                Started::AfterTheQuiet,
                vec![format!("{memory}{TODAY}")],
            )
        })
        .chain([
            (
                another,
                Started::AfterTheQuiet,
                vec![format!(
                    "{memory}This message mentions somebody else, not you. {TODAY}"
                )],
            ),
            (both, Started::AtOnce, Vec::new()),
        ])
}

#[tokio::test(flavor = "multi_thread")]
async fn a_followed_slack_message_that_mentions_only_somebody_else_says_so_in_its_notice() {
    for (text, started, notices) in rows(
        "[gateway: memory]\nThis message replies in a thread with earlier messages; none are in your memory.\n",
        &[
            "what broke?",
            "it is fixed\n\n*Sent using* <@u5app|connector>",
        ],
        "<@u8other> what broke?",
        "<@u8other> <@u0botbot> what broke?",
    ) {
        let fixture = SlackFollowFixture::new().await;
        fixture
            .table
            .stay_and_write(
                &fixture.key,
                crate::follow::FollowHome::Memory,
                SystemTime::now(),
            )
            .unwrap();
        let socket = spawn_socket_mock(vec![events_envelope(
            "post",
            channel_message("u9xyz", "1700000000.000002", Some(FOLLOW_ROOT), text),
        )]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack(&http.base).with_generation(fixture.generation.clone());
        transport.connect().await.unwrap();
        let message = next_message(&mut transport).await;
        assert_eq!(message.text, text);
        assert_eq!(
            turn(
                fixture.directory.path(),
                &fixture.routes,
                &fixture.table,
                message
            )
            .await,
            (started, notices),
            "{text}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_followed_discord_message_that_mentions_only_somebody_else_says_so_in_its_notice() {
    const OTHER: &str = "888888888888888888";
    let another = format!("<@{OTHER}> what broke?");
    let both = format!("<@{OTHER}> <@{DISCORD_BOT}> what broke?");
    for (text, started, notices) in rows("", &["what broke?", "@everyone look"], &another, &both) {
        let directory = temporary();
        let mut document = document(directory.path());
        document["transports"][0] = json!({"name": "community-discord", "kind": "discordGateway", "botTokenEnv": "DEKOPON_GATEWAYD_DISCORD_BOT_TOKEN", "messageContent": true});
        document["routes"][0]["transport"] = json!("community-discord");
        document["routes"][0]["conversation"] = json!({"kind": ["channel"]});
        document["routes"][0]["memory"] = json!({"mode": "oneShot"});
        document["sessions"] = json!({"memory": {"path": directory.path().join("journal")}, "assets": {"path": directory.path().join("assets")}});
        let config = resolved(directory.path(), &document).await;
        let routes =
            Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
        let table = Arc::new(crate::follow::FollowTable::restored(
            None,
            Vec::new(),
            SystemTime::now(),
        ));
        let mut event = discord_message(
            DISCORD_MESSAGE,
            DISCORD_CHANNEL,
            Some(DISCORD_GUILD),
            DISCORD_USER,
            false,
            text,
        );
        event["mentions"] = [OTHER, DISCORD_BOT]
            .into_iter()
            .filter(|id| text.contains(id))
            .map(|id| json!({"id": id}))
            .collect();
        let socket =
            spawn_discord_socket_mock(vec![discord_dispatch(2, "MESSAGE_CREATE", event)], None);
        let http = spawn_http_mock(discord_handler(socket.url.clone()));
        let mut transport = discord_with(
            &http.base,
            MessageContent::Requested,
            LivenessSettings::default(),
        );
        transport.connect().await.unwrap();
        let message = next_message(&mut transport).await;
        assert_eq!(message.text, text);
        let key = routes
            .route(&message)
            .unwrap()
            .follow_key(&message.conversation);
        table
            .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
            .unwrap();
        assert_eq!(
            turn(directory.path(), &routes, &table, message).await,
            (started, notices),
            "{text}"
        );
    }
}
