use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn each_session_obtains_its_own_model_binding() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Two things broke."), answer("Which one?")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);

    for text in ["what broke?", "and the second one?"] {
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    assert_eq!(models.requests(), 2, "both messages reached the model");
    assert_eq!(
        models.builds(),
        2,
        "each message received a session binding"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn two_configured_models_never_share_one_client() {
    // The client cache key is the model's own configured name; sharing one client between two
    // endpoints would send one route's messages to the other's host.
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("from one"), answer("from the other")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let mut second = model_config();
    if let ModelConfig::OpenaiCompatible { name, .. } = &mut second {
        *name = "another-endpoint".to_owned();
    }

    for model in [model_config(), second] {
        run_session(
            Arc::clone(&runner),
            route(model),
            message("who answers?"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    assert_eq!(
        models.builds(),
        2,
        "each configured model built its own client"
    );
}

#[tokio::test]
async fn binding_keeps_unused_models_and_reuses_the_route_model_arc() {
    let directory = temporary();
    let mut config = resolved(directory.path(), &document(directory.path())).await;
    config.models.push(serde_json::from_value(json!({"kind":"openaiCompatible","name":"summary-only","endpoint":"http://127.0.0.1:9","model":"fixture","timeoutMs":1000})).unwrap());
    let table = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    assert_eq!(table.models.len(), config.models.len());
    assert!(table.models.contains_key("summary-only"));
    let route = table
        .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
        .unwrap();
    assert!(Arc::ptr_eq(&table.models[route.model.name()], &route.model));
    assert_ne!(route.model.name(), "summary-only");
}
