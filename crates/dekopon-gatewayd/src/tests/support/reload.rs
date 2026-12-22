use crate::tests::*;

pub(crate) fn broker_generation(
    outcome: dekopon_broker_protocol::GenerationOutcome,
) -> dekopon_broker_protocol::Generation {
    dekopon_broker_protocol::Generation {
        digest: "b".repeat(64),
        outcome,
        files: Vec::new(),
    }
}

pub(crate) fn catalog_root() -> tempfile::TempDir {
    let root = temporary();
    fs::write(
        root.path().join("dekopon.yaml"),
        catalog_text(true, Some("reasoning")),
    )
    .unwrap();
    root
}

pub(crate) async fn reconcile_to_prepare(
    gateway: &mut crate::gateway::Gateway,
    broker: &mut dekopon_test_support::BrokerFixture,
) {
    gateway.reconcile().await;
    assert!(matches!(
        broker.request().await.request,
        BrokerRequest::PrepareGeneration { .. }
    ));
}

pub(crate) fn reloading_gateway(
    runner: Arc<SessionRunner>,
    path: PathBuf,
    candidate: crate::Candidate,
    drivers: BTreeMap<String, Arc<dyn ChatDriver>>,
) -> crate::gateway::Gateway {
    crate::gateway::Gateway::new(
        runner,
        Arc::new(candidate.routes.clone()),
        Arc::new(BTreeMap::new()),
        Arc::new(drivers),
        Arc::new(Vec::new()),
    )
    .with_reload(path, candidate, "b".repeat(64))
    .unwrap()
}

pub(crate) fn active_routes(config: &crate::ResolvedConfig) -> RoutingTable {
    RoutingTable::bind(config, &LocalCatalog::load(&config.catalog_path).unwrap()).unwrap()
}

pub(crate) async fn gateway_sources(config: &crate::ResolvedConfig) -> config::GatewaySources {
    let catalog = LocalCatalog::load(&config.catalog_path).unwrap();
    config::GatewaySources {
        ca_bundles: config.ca_sources.clone(),
        config: config::source_snapshot(&config.source, None, crate::current_uid())
            .await
            .unwrap(),
        catalog: config::source_snapshot(
            &config.catalog_path,
            Some(&catalog),
            crate::current_uid(),
        )
        .await
        .unwrap(),
    }
}
