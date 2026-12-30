use super::*;

fn only_route_problem(error: &RouteError) -> &RouteProblem {
    assert_eq!(
        error.problems.len(),
        1,
        "one unsatisfiable route, one problem: {:?}",
        error.problems
    );
    &error.problems[0]
}

#[tokio::test]
async fn gateway_instructions_precede_agent_instructions() {
    let directory = temporary();
    let mut doc = document(directory.path());
    for (shared, expected) in [
        (Value::Null, "Answer briefly and never claim authority."),
        (
            json!("Batch commands."),
            "Batch commands.\n\nAnswer briefly and never claim authority.",
        ),
    ] {
        doc["systemInstructions"] = shared;
        let config = resolved(directory.path(), &doc).await;
        let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
        assert_eq!(routes.first_route().instructions.as_deref(), Some(expected));
    }
}

#[tokio::test]
async fn routes_bind_to_a_catalog_agent_and_a_class_matched_model() {
    let directory = temporary();
    let config = resolved(directory.path(), &document(directory.path())).await;
    let table = RoutingTable::bind(&config, &catalog(true, Some("reasoning")))
        .expect("a reachable route binds");

    assert_eq!(table.len(), 1);
    let route = table
        .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
        .expect("the direct-message route matches");
    assert_eq!(route.agent.as_str(), "reviewer");
    assert_eq!(route.description, "Reviews things");
    assert_eq!(route.model_class.as_deref(), Some("reasoning"));
    assert_eq!(route.model.name(), "local-qwen");
    assert_eq!(
        route.instructions.as_deref(),
        Some("Answer briefly and never claim authority.")
    );
}

#[tokio::test]
async fn ambiguous_classes_list_all_choices_in_either_order_until_the_route_selects_one() {
    let root = temporary();
    let mut doc = document(root.path());
    let model = doc.as_object_mut().unwrap().remove("models").unwrap();
    let settings = &model["local-qwen"];
    let path = root.path().join("gateway.yaml");
    let catalog = catalog(true, Some("reasoning"));
    for (first, second) in [("alpha", "beta"), ("beta", "alpha")] {
        write_source(
            &path,
            format!(
                "{}models:\n  {first}: {settings}\n  {second}: {settings}\n",
                serde_yaml::to_string(&doc).unwrap()
            ),
        );
        let config = config::load(&path, crate::current_uid()).await.unwrap();
        let error = RoutingTable::bind(&config, &catalog).unwrap_err();
        assert!(matches!(only_route_problem(&error),
            RouteProblem::AmbiguousModelClass { route: 0, agent, class, models }
                if agent == "reviewer" && class == "reasoning" && models == &["alpha", "beta"]
        ));
        let message = error.to_string();
        for detail in ["alpha", "beta", "Set model on the route"] {
            assert!(message.contains(detail), "{message}");
        }
    }

    doc["models"] = json!({"alpha": settings, "beta": settings});
    doc["routes"][0]["failover"] = json!([{"model":"beta"}, {"model":"alpha"}]);
    doc["routes"][0]["failoverSticky"] = json!("conversation");
    let table = RoutingTable::bind(&resolved(root.path(), &doc).await, &catalog).unwrap();
    assert_eq!(table.first_route().model.name(), "beta");
}

#[tokio::test]
async fn only_slack_dm_routes_bind_private_thread_models() {
    let root = temporary();
    let mut config = document(root.path());
    config["models"]["alternate"] = config["models"]["local-qwen"].clone();
    config["routes"][0]["model"] = json!("local-qwen");
    config["privateThreadModels"] = json!({"reviewer":["alternate"]});
    let table = |kind| {
        let mut config = config.clone();
        let root = root.path();
        async move {
            config["transports"][0] = json!({
                "name":"dev", "kind":"slackSocketMode", "appTokenEnv":"APP",
                "botTokenEnv":"BOT"
            });
            config["routes"][0]["conversation"]["kind"] = json!([kind]);
            RoutingTable::bind(
                &resolved(root, &config).await,
                &catalog(true, Some("reasoning")),
            )
            .unwrap()
        }
    };
    let shared = table("channel").await;
    let private = table("directMessage").await;
    assert_eq!(private.first_route().model.name(), "local-qwen");
    assert_eq!(private.bound_models().len(), 2);
    assert!(private.new_binding("alternate", &shared));
    assert_eq!(private.serving("alternate"), ["dev:reviewer"]);
    assert!(shared.serving("alternate").is_empty());
}

#[tokio::test]
async fn a_listening_model_is_bound_to_every_route_of_its_agent() {
    let root = temporary();
    let mut config = document(root.path());
    let mut ears = config["models"]["local-qwen"].clone();
    ears["classes"] = json!([]);
    ears["modalities"] = json!([{"audio": ["ogg"]}]);
    config["models"]["ears"] = ears;
    config["listenModels"] = json!({"reviewer": "ears"});
    let table = RoutingTable::bind(
        &resolved(root.path(), &config).await,
        &catalog(true, Some("reasoning")),
    )
    .unwrap();
    assert_eq!(table.first_route().model.name(), "local-qwen");
    assert_eq!(table.serving("ears"), ["dev:reviewer"]);
}

#[tokio::test]
async fn every_bound_route_gets_its_own_prompt_cache_lane() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["routes"]
        .as_array_mut()
        .expect("routes array")
        .push(json!({
            "transport": "dev",
            "conversation": {"kind": ["channel"], "ids": ["ops"]},
            "agent": "reviewer"
        }));
    let config = resolved(directory.path(), &document).await;
    let catalog = catalog(true, Some("reasoning"));

    let table = RoutingTable::bind(&config, &catalog).expect("both routes bind");
    let direct = table
        .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
        .expect("the direct-message route matches");
    let channel = table
        .route(&routed("dev", ConversationKind::Channel, "ops"))
        .expect("the channel route matches");

    let store = ConversationStore::new(1);
    assert!(!store.route_cache_key(direct).trim().is_empty());
    assert_ne!(
        store.route_cache_key(direct),
        store.route_cache_key(channel)
    );
    let rebound = RoutingTable::bind(&config, &catalog).expect("both routes bind again");
    assert_eq!(
        store.route_cache_key(
            rebound
                .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
                .expect("the direct-message route matches")
        ),
        store.route_cache_key(direct)
    );
}

#[tokio::test]
async fn a_route_no_catalog_can_satisfy_fails_at_startup() {
    let directory = temporary();
    let config = resolved(directory.path(), &document(directory.path())).await;

    let empty = LocalCatalog::from_str(
        Path::new("dekopon.yaml"),
        "apiVersion: dekopon.dev/v1alpha1\nkind: Agent\nmetadata:\n  name: someone-else\nspec:\n  description: x\n",
    )
    .expect("catalog fixture parses");
    assert!(matches!(
        RoutingTable::bind(&config, &empty).expect_err("an unknown agent is a startup failure"),
        ref error if matches!(only_route_problem(error), RouteProblem::UnknownAgent { .. })
    ));

    assert!(matches!(
        RoutingTable::bind(&config, &catalog(true, Some("vision")))
            .expect_err("an unmatched model class is a startup failure"),
        ref error if matches!(only_route_problem(error), RouteProblem::NoModelForClass { .. })
    ));
}

#[tokio::test]
async fn every_unsatisfiable_route_is_reported_in_one_refusal() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["routes"]
        .as_array_mut()
        .expect("routes array")
        .push(json!({
            "transport": "dev",
            "conversation": {"kind": ["channel"], "ids": ["ops"]},
            "agent": "nobody"
        }));
    let config = resolved(directory.path(), &document).await;

    let error = RoutingTable::bind(&config, &catalog(true, Some("missing"))).unwrap_err();
    assert_eq!(error.problems.len(), 2);
    assert!(matches!(
        error.problems[0],
        RouteProblem::NoModelForClass { .. }
    ));
    assert!(matches!(
        error.problems[1],
        RouteProblem::UnknownAgent { .. }
    ));
    let rendered = error.to_string();
    assert!(
        rendered.contains("2 validation problems found"),
        "{rendered}"
    );
    assert!(
        rendered.contains("which no configured model offers"),
        "{rendered}"
    );
    assert!(
        rendered.contains("which is not in the catalog"),
        "{rendered}"
    );
}

#[tokio::test]
async fn an_explicit_route_model_outranks_class_matching() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["models"]["big-model"] = json!({
        "kind": "openaiCompatible",
        "endpoint": "http://127.0.0.1:11434/v1",
        "model": "qwen3-max",
        "timeoutMs": 120_000,
        "classes": []
    });
    document["routes"][0]["model"] = json!("big-model");
    let config = resolved(directory.path(), &document).await;

    let table = RoutingTable::bind(&config, &catalog(true, Some("reasoning")))
        .expect("an explicit model binds");
    assert_eq!(
        table
            .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
            .expect("route matches")
            .model
            .name(),
        "big-model"
    );
}

#[tokio::test]
async fn channel_routes_match_their_transport_kind_and_optional_channel() {
    let directory = temporary();
    for (conversation, matches_other_channel) in [
        (json!({"kind": ["channel"], "ids": ["c0123abc"]}), false),
        (json!({"kind": ["channel"]}), true),
    ] {
        let mut document = document(directory.path());
        document["routes"][0]["conversation"] = conversation;
        let config = resolved(directory.path(), &document).await;
        let table =
            RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("route binds");
        assert!(
            table
                .route(&routed("dev", ConversationKind::Channel, "c0123abc"))
                .is_some()
        );
        assert_eq!(
            table
                .route(&routed("dev", ConversationKind::Channel, "c9999zzz"))
                .is_some(),
            matches_other_channel
        );
        assert!(
            table
                .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
                .is_none()
        );
        assert!(
            table
                .route(&routed("other", ConversationKind::Channel, "c0123abc"))
                .is_none()
        );
    }
}

#[tokio::test]
async fn a_named_channel_route_declared_before_a_catch_all_keeps_its_own_channel() {
    let directory = temporary();
    let mut document = document(directory.path());
    let routes = document["routes"].as_array_mut().expect("routes array");
    routes[0]["conversation"] = json!({"kind": ["channel"], "ids": ["c0123abc"]});
    routes.push(json!({
        "transport": "dev",
        "conversation": {"kind": ["channel"]},
        "agent": "reviewer"
    }));
    routes.push(json!({
        "transport": "dev",
        "conversation": {"kind": ["directMessage"]},
        "agent": "reviewer"
    }));
    let config = resolved(directory.path(), &document).await;
    let table =
        RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("every route binds");

    assert_eq!(
        table
            .route(&routed("dev", ConversationKind::Channel, "c0123abc"))
            .expect("the named channel is routed")
            .conversation
            .ids
            .as_deref(),
        Some(["c0123abc".to_owned()].as_slice())
    );
    assert_eq!(
        table
            .route(&routed("dev", ConversationKind::Channel, "c9999zzz"))
            .expect("every other channel is routed")
            .conversation
            .ids,
        None
    );
    assert_eq!(
        table
            .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
            .expect("direct messages are routed")
            .conversation
            .kind,
        ConversationKindMatch::Kinds(vec![dekopon_broker_protocol::RouteKind::DirectMessage])
    );
}

#[test]
fn a_shared_channel_message_counts_as_addressed_only_when_it_names_the_bot() {
    let slack = TransportIdentity {
        user_id: Some("U0BOTBOT".to_owned()),
        handle: None,
    };
    assert!(slack.is_addressed("hey <@U0BOTBOT> please look at this"));
    assert!(!slack.is_addressed("hey everyone, U0BOTBOT is the bot"));

    let discord = TransportIdentity {
        user_id: Some("123456789012345678".to_owned()),
        handle: None,
    };
    assert!(discord.is_addressed("hey <@123456789012345678>"));
    assert!(discord.is_addressed("hey <@!123456789012345678>"));
    assert!(!discord.is_addressed("123456789012345678 is the bot"));

    let telegram = TransportIdentity {
        user_id: None,
        handle: Some("dekopon_bot".to_owned()),
    };
    assert!(telegram.is_addressed("@dekopon_bot status?"));
    assert!(!telegram.is_addressed("status?"));
}

#[tokio::test]
async fn the_route_table_matches_on_kind_container_id_and_subjects_in_declaration_order() {
    let directory = temporary();
    let mut document = document(directory.path());
    let routes = document["routes"].as_array_mut().expect("routes array");
    routes[0]["conversation"] = json!({"kind": ["channel"], "ids": ["ops"]});
    routes.push(json!({
        "transport": "dev",
        "conversation": {"kind": ["channel"]},
        "agent": "reviewer"
    }));
    routes.push(json!({
        "transport": "dev",
        "conversation": {"kind": ["directMessage"]},
        "subjects": [SUBJECT],
        "agent": "reviewer"
    }));
    let config = resolved(directory.path(), &document).await;
    let table =
        RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("every route binds");

    let named = routed("dev", ConversationKind::Channel, "ops");
    assert_eq!(
        table
            .route(&named)
            .expect("the named channel is routed")
            .conversation
            .ids
            .as_deref(),
        Some(["ops".to_owned()].as_slice())
    );
    let thread_under_it = InboundMessage {
        conversation: Conversation {
            kind: ConversationKind::Thread,
            container: None,
            id: "ops".to_owned(),
            thread: Some("7".to_owned()),
        },
        ..routed("dev", ConversationKind::Thread, "ops")
    };
    assert_eq!(
        table
            .route(&thread_under_it)
            .expect("the named channel takes its thread")
            .conversation
            .ids
            .as_deref(),
        Some(["ops".to_owned()].as_slice()),
        "the channel a route names carries its threads"
    );

    assert!(
        table
            .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
            .is_some()
    );
    let stranger = InboundMessage {
        subject: dekopon_core::AttestedSubject::one(
            "drn:tel:number::15558675309".parse().expect("subject"),
        )
        .expect("subject"),
        ..routed("dev", ConversationKind::DirectMessage, "dev")
    };
    assert!(
        table.route(&stranger).is_none(),
        "a subject the route does not list is unrouted, not answered"
    );
}

#[tokio::test]
async fn a_silent_match_shadows_later_answers_without_renumbering_routes() {
    let root = temporary();
    let catalog = root.path().join("catalog");
    create_source_dir(&catalog);
    write_source(
        catalog.join("other.yaml"),
        catalog_text(true, Some("reasoning")).replace("name: reviewer", "name: other"),
    );
    let mut doc = document(root.path());
    doc["catalogPath"] = json!(catalog);
    let mut other = doc["routes"][0].clone();
    other["agent"] = json!("other");
    doc["routes"].as_array_mut().unwrap().push(other);
    doc["routes"][0]["conversation"]["ids"] = json!(["dev"]);
    let config = resolved(root.path(), &doc).await;
    for (enabled, class) in [(false, Some("reasoning")), (true, None)] {
        write_source(catalog.join("reviewer.yaml"), catalog_text(enabled, class));
        let table = active_routes(&config);
        assert!(
            table
                .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
                .is_none()
        );
        let (index, route) = table
            .route_index(&routed("dev", ConversationKind::DirectMessage, "other"))
            .unwrap();
        assert_eq!(index, 1);
        assert_eq!(route.agent.as_str(), "other");
    }
}
