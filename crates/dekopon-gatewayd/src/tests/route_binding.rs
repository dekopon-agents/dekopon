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
            RouteProblem::AmbiguousModelClass { route: _, agent, class, models }
                if agent == "reviewer" && class == "reasoning" && models == &["alpha", "beta"]
        ));
        let message = error.to_string();
        for detail in ["alpha", "beta", "Set model on the folder"] {
            assert!(message.contains(detail), "{message}");
        }
    }

    doc["models"] = json!({"alpha": settings, "beta": settings});
    doc["routes"]["/fauxlack/dev/dm"]["failover"] = json!([{"model":"beta"}, {"model":"alpha"}]);
    doc["routes"]["/fauxlack/dev/dm"]["failoverSticky"] = json!("conversation");
    let table = RoutingTable::bind(&resolved(root.path(), &doc).await, &catalog).unwrap();
    assert_eq!(table.first_route().model.name(), "beta");
}

#[tokio::test]
async fn only_slack_dm_routes_bind_private_thread_models() {
    let root = temporary();
    let mut config = document(root.path());
    config["models"]["alternate"] = config["models"]["local-qwen"].clone();
    config["routes"]["/fauxlack/dev/dm"]["model"] = json!("local-qwen");
    config["routes"]["/fauxlack/dev/dm"]["menu"] = json!(["alternate"]);
    let other = RoutingTable::bind(
        &resolved(root.path(), &config).await,
        &catalog(true, Some("reasoning")),
    )
    .unwrap();
    assert!(other.first_route().thread_models.is_empty());
    assert!(other.first_route().binds("alternate"));
    let table = |kind| {
        let mut config = config.clone();
        let root = root.path();
        async move {
            config["transports"][0] = json!({
                "name":"dev", "kind":"slackSocketMode", "appTokenEnv":"APP",
                "botTokenEnv":"BOT"
            });
            let folder = format!("/slack/dev/{kind}");
            config["models"]["alternate"]["mount"] = json!(false);
            config["routes"] = json!({(&folder): {"agent":"reviewer", "model":"local-qwen"}});
            if kind == "channel" {
                config["routes"]["/slack"] = json!({"menu":["local-qwen"]});
            } else {
                config["routes"][&folder]["models"] = json!(["alternate"]);
                config["routes"][&folder]["menu"] = json!(["alternate"]);
            }
            let config = resolved(root, &config).await;
            let table = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
            assert_eq!(
                config.route_warnings(&table).count(),
                usize::from(kind == "group")
            );
            table
        }
    };
    let shared = table("channel").await;
    assert!(shared.first_route().thread_models.is_empty());
    assert!(table("group").await.first_route().thread_models.is_empty());
    let private = table("dm").await;
    assert_eq!(private.first_route().model.name(), "local-qwen");
    assert_eq!(private.bound_models().len(), 2);
    assert_eq!(private.first_route().thread_models.len(), 1);
    assert!(private.new_binding("alternate", &shared));
    assert_eq!(private.serving("alternate"), ["dev:reviewer"]);
    assert!(shared.serving("alternate").is_empty());
}

#[tokio::test]
async fn unused_menus_warn_only_where_written_and_empty_menus_clear_inherited_choices() {
    let root = temporary();
    let mut doc = document(root.path());
    doc["transports"].as_array_mut().unwrap().push(json!({
        "name":"chat", "kind":"slackSocketMode", "appTokenEnv":"APP", "botTokenEnv":"BOT"
    }));
    let menu = json!({"menu":["local-qwen"]});
    doc["routes"] = json!({
        "/": {"agent":"reviewer", "menu":["local-qwen"]},
        "/slack": menu,
        "/slack/chat": menu,
        "/slack/chat/dm": menu,
        "/slack/chat/dm/inherited": {"id":"uone"},
        "/slack/chat/dm/cleared": {"id":"utwo", "menu":[]},
        "/slack/chat/channel": menu,
        "/slack/chat/group": menu,
        "/fauxlack/dev": menu,
        "/fauxlack/dev/dm": {},
        "/fauxlack/dev/channel": {},
        "/fauxlack/dev/group": {"menu":[]}
    });
    let config = resolved(root.path(), &doc).await;
    let table = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    let expected = ["/fauxlack/dev", "/slack/chat/group", "/slack/chat/channel"].map(|path| {
        crate::FolderWarning::Unused {
            folder: path.parse().unwrap(),
            key: "menu",
            because: "only threads in one-to-one Slack DMs offer the model picker",
        }
    });
    assert_eq!(
        config.route_warnings(&table).cloned().collect::<Vec<_>>(),
        expected
    );
    assert_eq!(table.routes().count(), 10);
    for route in table.routes() {
        let path = route.path.to_string();
        if ["/slack/chat", "/slack/chat/dm", "/slack/chat/dm/inherited"].contains(&path.as_str()) {
            assert!(route.thread_models.contains_key("local-qwen"), "{path}");
        } else {
            assert!(route.thread_models.is_empty(), "{path}");
        }
    }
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
    document["routes"]["/fauxlack/dev/channel/ops"] = json!({"agent":"reviewer","id":"ops"});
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
    document["routes"]["/fauxlack/dev/channel/ops"] = json!({"agent":"nobody","id":"ops"});
    let config = resolved(directory.path(), &document).await;

    let error = RoutingTable::bind(&config, &catalog(true, Some("missing"))).unwrap_err();
    assert_eq!(error.problems.len(), 2);
    assert!(matches!(
        error.problems[1],
        RouteProblem::NoModelForClass { .. }
    ));
    assert!(matches!(
        error.problems[0],
        RouteProblem::UnknownAgent { .. }
    ));
    let rendered = error.to_string();
    assert!(
        rendered.contains("2 validation problems found"),
        "{rendered}"
    );
    assert!(
        rendered.contains("which no mounted model offers"),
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
    document["routes"]["/fauxlack/dev/dm"]["model"] = json!("big-model");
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
}

#[test]
fn telegram_mentions_end_at_the_username_boundary() {
    let telegram = TransportIdentity {
        user_id: None,
        handle: Some("orchard_bot".to_owned()),
    };
    assert!(telegram.is_addressed("@orchard_bot status?"));
    assert!(telegram.is_addressed("/help@orchard_bot"));
    assert!(!telegram.is_addressed("status?"));
    for text in [
        "@orchard_bot_testbot count these",
        "@orchard_botstop",
        "@Orchard_Bot2",
    ] {
        assert!(!telegram.is_addressed(text), "{text}");
        assert_eq!(telegram.strip_mentions(text), text);
    }
    let mixed = "@orchard_bot2, (@Orchard_Bot)! @orchard_bot?";
    assert!(telegram.is_addressed(mixed));
    assert_eq!(telegram.strip_mentions(mixed), "@orchard_bot2, ( )!  ?");
}

fn catalog_with_other_agent(root: &Path) -> PathBuf {
    let catalog = root.join("catalog");
    create_source_dir(&catalog);
    write_source(
        catalog.join("other.yaml"),
        catalog_text(true, Some("reasoning")).replace("name: reviewer", "name: other"),
    );
    catalog
}

#[tokio::test]
async fn a_silent_chat_does_not_fall_back_to_the_connection_agent() {
    let root = temporary();
    let catalog = catalog_with_other_agent(root.path());
    let mut doc = document(root.path());
    doc["catalogPath"] = json!(catalog);
    doc["routes"] = json!({"/fauxlack/dev":{"agent":"other"},"/fauxlack/dev/channel/team":{"id":"cteam","agent":"reviewer"}});
    let config = resolved(root.path(), &doc).await;
    for (enabled, class) in [(false, Some("reasoning")), (true, None)] {
        write_source(catalog.join("reviewer.yaml"), catalog_text(enabled, class));
        let table = active_routes(&config);
        assert!(
            table
                .route(&routed("dev", ConversationKind::Channel, "cteam"))
                .is_none()
        );
        let route = table
            .route(&routed("dev", ConversationKind::Channel, "other"))
            .unwrap();
        assert_eq!(route.path.to_string(), "/fauxlack/dev");
        assert_eq!(route.agent.as_str(), "other");
    }
}

#[tokio::test]
async fn a_new_chat_compares_bindings_with_the_nearest_destination() {
    let root = temporary();
    let catalog = catalog_with_other_agent(root.path());
    let mut doc = document(root.path());
    doc["catalogPath"] = json!(catalog);
    doc["sessions"] = json!({"memory":{"path":"journal"}, "assets":{"path":"assets"}});
    doc["routes"] = json!({"/fauxlack/dev":{"agent":"other"}});
    let connection = active_routes(&resolved(root.path(), &doc).await);
    doc["routes"]["/fauxlack/dev/group/team"] = json!({"id":"gteam"});
    let inherited = active_routes(&resolved(root.path(), &doc).await);
    assert!(!inherited.new_binding("local-qwen", &connection));
    assert!(connection.new_binding("local-qwen", &RoutingTable::default()));

    doc["routes"]["/fauxlack/dev/channel"] = json!({"agent":"reviewer"});
    let before = resolved(root.path(), &doc).await;
    doc["routes"]["/fauxlack/dev/channel/team"] = json!({"id":"cteam", "agent":"other"});
    let after = resolved(root.path(), &doc).await;
    for (enabled, class) in [
        (true, Some("reasoning")),
        (true, None),
        (false, Some("reasoning")),
    ] {
        write_source(catalog.join("reviewer.yaml"), catalog_text(enabled, class));
        assert!(active_routes(&after).new_binding("local-qwen", &active_routes(&before)));
    }
}

#[tokio::test]
async fn each_service_lands_on_the_nearest_written_folder_down_to_the_connection() {
    use dekopon_broker_protocol::{ChatTransportKind as Service, RouteKind};
    let root = temporary();
    let catalog = catalog(true, Some("reasoning"));
    for service in Service::ALL {
        let mut doc = document(root.path());
        let mut transport = match service {
            Service::Fauxlack => doc["transports"][0].clone(),
            Service::Slack => {
                json!({"kind":"slackSocketMode","appTokenEnv":"APP","botTokenEnv":"BOT"})
            }
            Service::Discord => json!({"kind":"discordGateway","botTokenEnv":"BOT"}),
            Service::Telegram => json!({"kind":"telegramLongPoll","botTokenEnv":"BOT"}),
            Service::Whatsapp => {
                json!({"kind":"whatsappCloudApi","appSecretEnv":"APP","verifyTokenEnv":"VERIFY","accessTokenEnv":"TOKEN","bind":"127.0.0.1:9080","callbackPath":"/wa","wabaId":"1","phoneNumberId":"2","graphApiVersion":"v23.0"})
            }
            Service::Github => {
                json!({"kind":"githubWebhook","bind":"127.0.0.1:9080","secretEnv":"SECRET"})
            }
            Service::Local => {
                json!({"kind":"checkWebhook","bind":"127.0.0.1:9080","secretEnv":"SECRET","subject":SUBJECT})
            }
        };
        transport["name"] = json!("dev");
        doc["transports"][0] = transport;
        let connection = format!("/{service}/dev");
        for kind in ConversationKind::ALL {
            let category = kind.route_kind();
            if !service.routes(category) || !service.produces(kind) {
                continue;
            }
            let id = match (service, category) {
                (Service::Telegram, RouteKind::Channel) => "-42",
                (Service::Github, _) => "acme.widget",
                _ => "42",
            };
            let parent = format!("{connection}/{category}");
            let own = format!("{parent}/chosen");
            let mut chat = routed(
                "dev",
                kind,
                if category == RouteKind::DirectMessage {
                    "dm42"
                } else {
                    id
                },
            );
            chat.transport_kind = service;
            if kind == ConversationKind::Thread {
                chat.conversation.thread = Some("reply".into());
            }
            let person = Subject::slack_user("team", "42").unwrap();
            let stranger = Subject::slack_user("team", "43").unwrap();
            let mut other = chat.clone();
            other.conversation.id = "43".into();
            let bind = |doc: &Value| {
                let config = config::resolve(
                    serde_json::from_value(doc.clone()).unwrap(),
                    root.path().join("gateway.yaml"),
                    &BrokerSocketDiscovery::new(None, None, None, None),
                    501,
                    config::LoadMode::Boot,
                )
                .unwrap();
                RoutingTable::bind(&config, &catalog).unwrap()
            };
            doc["routes"] = json!({"/":{"agent":"reviewer"},(format!("/{service}")):{}});
            assert!(
                bind(&doc)
                    .find("dev", &chat.conversation, &person)
                    .is_none()
            );
            doc["routes"][&connection] = json!({});
            assert_eq!(
                bind(&doc)
                    .find("dev", &chat.conversation, &person)
                    .unwrap()
                    .path
                    .to_string(),
                connection
            );
            doc["routes"][&parent] = json!({});
            doc["routes"][&own] = json!({"id":id,"agent":"reviewer"});
            let table = bind(&doc);
            assert_eq!(
                table
                    .find("dev", &chat.conversation, &person)
                    .unwrap()
                    .path
                    .to_string(),
                own
            );
            assert_eq!(
                table
                    .find("dev", &other.conversation, &stranger)
                    .unwrap()
                    .path
                    .to_string(),
                parent
            );
            doc["routes"].as_object_mut().unwrap().remove("/");
            let table = bind(&doc);
            assert!(table.find("dev", &other.conversation, &stranger).is_none());
            assert!(table.find("dev", &chat.conversation, &person).is_some());
        }
    }
}

#[tokio::test]
async fn mounts_add_to_the_first_source_and_limit_class_selection_in_each_chat() {
    let root = temporary();
    let mut doc = document(root.path());
    for name in ["connection", "private", "nowhere"] {
        doc["models"][name] = doc["models"]["local-qwen"].clone();
        doc["models"][name]["mount"] = json!(false);
    }
    doc["models"]["local-qwen"]["classes"] = json!([]);
    doc["models"]["private"]["classes"] = json!([]);
    doc["routes"] = json!({
        "/fauxlack/dev":{"agent":"reviewer","models":["connection"]},
        "/fauxlack/dev/dm/chosen":{"id":"42","models":["private","connection","private"]},
        "/fauxlack/dev/dm/sibling":{"id":"43"}
    });
    let catalog = catalog(true, Some("reasoning"));
    let table = RoutingTable::bind(&resolved(root.path(), &doc).await, &catalog).unwrap();
    let mut dm = crate::children::tests::direct("dm");
    dm.thread = Some("thread".into());
    for id in ["42", "43", "44"] {
        let subject = dekopon_core::Subject::slack_user("team", id).unwrap();
        let route = table.find("dev", &dm, &subject).unwrap();
        assert_eq!(route.model.name(), "connection");
        assert!(route.binds("local-qwen"));
        assert_eq!(route.binds("private"), id == "42");
        assert_eq!(route.mounted.len(), if id == "42" { 3 } else { 2 });
        assert!(!route.binds("nowhere"));
        assert!(table.find("other", &dm, &subject).is_none());
    }
    doc["routes"]["/fauxlack/dev"]["models"] = json!([]);
    let error = RoutingTable::bind(&resolved(root.path(), &doc).await, &catalog).unwrap_err();
    assert!(error.problems.iter().any(|problem| matches!(problem,
        RouteProblem::NoModelForClass {route,class,..} if route.to_string()=="/fauxlack/dev" && class=="reasoning")));
}

#[tokio::test]
async fn required_references_never_mount_models_and_unknown_mounts_are_reported_together() {
    let root = temporary();
    let mut doc = document(root.path());
    let path = "/fauxlack/dev/dm";
    let required = ["primary", "backup", "menu", "ears", "summary"];
    for name in required {
        doc["models"][name] = doc["models"]["local-qwen"].clone();
        doc["models"][name]["mount"] = json!(false);
    }
    doc["models"]["ears"]["modalities"] = json!([{"audio":["ogg"]}]);
    doc["listenModels"] = json!({"reviewer":"ears"});
    doc["routes"][path] = json!({"agent":"reviewer","model":"primary",
        "failover":[{"model":"backup"}],"menu":["menu"],"models":["unknown","missing"],
        "memory":{"summaries":{"model":"summary"}}});
    let Err(ConfigError::Invalid { problems, .. }) = load(root.path(), &doc).await else {
        panic!("expected invalid mounts")
    };
    for name in required {
        assert!(problems.iter().any(|problem| matches!(problem,
            ConfigProblem::Folder(crate::FolderProblem::UnmountedModel {folder,model}) if folder.to_string()==path && model==name)), "{problems:?}");
    }
    for name in ["unknown", "missing"] {
        assert!(problems.iter().any(|problem| matches!(problem,
            ConfigProblem::Folder(crate::FolderProblem::UnknownModel {folder,model}) if folder.to_string()==path && model==name)), "{problems:?}");
    }
}

#[tokio::test]
async fn bedrock_login_checks_include_agents_with_only_a_helper_mount() {
    let root = catalog_root();
    let mut doc = document(root.path());
    doc["models"]["helper"] = json!({"kind":"bedrock","region":"us-west-2","model":"small",
        "login":"drn:secret:example/inference","timeoutMs":30000,"mount":false});
    for (models, expected) in [(json!([]), None), (json!(["helper"]), Some("reviewer"))] {
        doc["routes"]["/fauxlack/dev/dm"]["models"] = models;
        let path = write_config(root.path(), &doc);
        let checked = crate::CheckedRoutes::load(&path, None).await.unwrap();
        let logins = checked.aws_logins();
        let [(name, agent, _)] = logins.as_slice() else {
            panic!("expected one login")
        };
        assert_eq!(*name, "helper");
        assert_eq!(agent.map(AgentId::as_str), expected);
    }
}
