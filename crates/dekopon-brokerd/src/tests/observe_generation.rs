use super::*;

#[tokio::test]
async fn observe_names_the_people_and_no_other_principal_and_follows_a_reload() {
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["principals"] = json!({
        "cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz", "drn:github:user::octocat"]},
        "team": {"subjects": ["drn:slack:channel:t0123abc:c0123abc"]},
        "project": {"subjects": ["drn:github:repo-id::42"]},
        "nobody": {"subjects": []}
    });
    write_config(&broker.config(), &document);
    let (active, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let owner = crate::Coordination::new(broker.config(), active.unwrap());
    let people = || {
        let people = owner.observed().people;
        people.iter().map(ToString::to_string).collect::<Vec<_>>()
    };
    assert_eq!(people(), ["cpetersen"]);

    document["principals"]["bob"] = json!({"subjects": ["drn:slack:user:t0123abc:u0bob"]});
    write_config(&broker.config(), &document);
    assert_eq!(reloaded(&owner).await.1, Reload::Applied);
    assert_eq!(people(), ["bob", "cpetersen"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn observe_names_the_served_files_and_follows_the_brokers_own_reload() {
    use dekopon_broker_protocol::{BrokerClient, FrameLimits, GenerationOutcome};
    let broker = ManagedBroker::new();
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["identities"] = json!([{
        "uid": current_uid(),
        "principal": "dekopon-gatewayd",
        "actor": {"type": "service", "principal": "dekopon-gatewayd"},
        "attestor": {}
    }]);
    write_config(&broker.config(), &document);
    broker.publish_lock('1');
    let (active, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let observed = client.observe_generation().await.unwrap();
    assert_eq!(observed.outcome, GenerationOutcome::Active);
    assert_eq!(
        observed
            .files
            .iter()
            .map(|file| file.path.as_str())
            .collect::<Vec<_>>(),
        ["broker.yaml", "policies.cedar"]
    );
    let old = observed.digest;
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (next, report) =
        candidate_or_refusal(&broker.config(), crate::Mode::Reload(&active.unwrap())).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let digest = next.unwrap().digest;
    assert_ne!(old, digest);
    assert_eq!(polled_past(&client, &old).await, digest);
    task.abort();
    task.await.unwrap_err();
}
