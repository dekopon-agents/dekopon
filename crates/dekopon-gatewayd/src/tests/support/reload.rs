use crate::tests::*;

pub(crate) fn broker_generation(
    outcome: dekopon_broker_protocol::GenerationOutcome,
) -> dekopon_broker_protocol::Generation {
    dekopon_broker_protocol::Generation {
        digest: "b".repeat(64),
        outcome,
        files: Vec::new(),
        people: Default::default(),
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

pub(crate) async fn reconcile_to_observe(
    gateway: &mut crate::gateway::Gateway,
    broker: &mut dekopon_test_support::BrokerFixture,
) {
    gateway.reconcile().await;
    assert!(matches!(
        broker.request().await.request,
        BrokerRequest::ObserveGeneration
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

pub(crate) fn settings_sources(path: &Path) -> Result<config::SourceSnapshot, ConfigError> {
    config::InProcess::default()
        .reader(crate::current_uid())
        .settings(path)
}

pub(crate) async fn gateway_sources(config: &crate::ResolvedConfig) -> config::GatewaySources {
    let mut reader = config::InProcess::default().reader(crate::current_uid());
    LocalCatalog::load_with(&config.catalog_path, &mut reader).unwrap();
    config::GatewaySources {
        ca_bundles: config.ca_sources.clone(),
        catalog: reader.take(),
        config: settings_sources(&config.source).unwrap(),
    }
}

pub(crate) async fn broker_polled(
    client: &dekopon_broker_protocol::BrokerClient,
    reached: impl Fn(&dekopon_broker_protocol::Generation) -> bool,
) -> dekopon_broker_protocol::Generation {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let observed = client.observe_generation().await.unwrap();
            if reached(&observed) {
                return observed;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the broker applies its own edit")
}

// A serving broker polls while a test edits, so a file appears whole or not at all.
pub(crate) fn publish_file(path: &Path, bytes: &[u8]) {
    let name = path.file_name().unwrap().to_string_lossy();
    let staged = path.with_file_name(format!(".{name}.staged"));
    fs::write(&staged, bytes).unwrap();
    fs::set_permissions(&staged, fs::Permissions::from_mode(0o600)).unwrap();
    fs::rename(staged, path).unwrap();
}
