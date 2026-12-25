use super::*;
use crate::store::{MailAddress, MailStore, MailText};
use dekopon_broker_protocol::{BrokerResponse, Generation, GenerationOutcome, ProtocolVersion};
use dekopon_test_support::BrokerFixture;

/// The routes and the people come from the running settings, and the mail from the store. Nothing
/// makes or removes a mailbox when either changes.
#[tokio::test]
async fn a_reload_gives_a_new_agent_its_mailbox_and_a_removed_one_keeps_its_mail() {
    let root = catalog_root();
    let mut document = document(root.path());
    document["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &document);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let response = |digest: &str, people: &[&str]| ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::Generation(Generation {
            digest: digest.repeat(64),
            outcome: GenerationOutcome::Active,
            files: Vec::new(),
            people: people.iter().map(|name| name.parse().unwrap()).collect(),
        }),
    };
    let mut broker = BrokerFixture::answering(
        root.path(),
        [
            response("c", &["alice"]),
            response("c", &["alice"]),
            response("d", &["alice", "bob"]),
            response("d", &["alice", "bob"]),
        ],
    );
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 1);
    let mut gateway = reloading_gateway(runner, path, candidate, BTreeMap::new());
    let address = |agent: &str, person: &str| MailAddress {
        agent: agent.parse().unwrap(),
        principal: person.parse().unwrap(),
    };
    let store = MailStore::at_boot(None).unwrap();
    let hello = || MailText::try_from("hello".to_owned()).unwrap();
    let (reviewer, newcomer) = (address("reviewer", "alice"), address("newcomer", "alice"));

    reconcile_to_observe(&mut gateway, &mut broker).await;
    let before = gateway.generation_for_test();
    assert!(before.has_mailbox(&reviewer));
    assert!(!before.has_mailbox(&newcomer));

    let first = catalog_text(true, Some("reasoning"));
    let second = first.replace("name: reviewer", "name: newcomer");
    fs::write(
        root.path().join("dekopon.yaml"),
        format!("{first}\n---\n{second}"),
    )
    .unwrap();
    let alone = document["routes"].clone();
    let mut route = alone[0].clone();
    route["agent"] = json!("newcomer");
    route["conversation"] = json!({"kind": ["directMessage"], "ids": ["new"]});
    document["routes"].as_array_mut().unwrap().push(route);
    write_config(root.path(), &document);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    let with = gateway.generation_for_test();
    assert!(with.has_mailbox(&newcomer));
    assert_eq!(
        with.other_mailboxes(&reviewer),
        std::slice::from_ref(&newcomer)
    );
    let sent = store.put(&reviewer, &newcomer, &hello()).unwrap();
    assert!(matches!(sent, crate::store::Delivery::Stored(_)));

    // Only the broker's settings change: a person appears.
    assert!(!with.has_mailbox(&address("newcomer", "bob")));
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert!(
        gateway
            .generation_for_test()
            .has_mailbox(&address("newcomer", "bob"))
    );

    document["routes"] = alone;
    write_config(root.path(), &document);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert!(!gateway.generation_for_test().has_mailbox(&newcomer));
    assert_eq!(store.list(&newcomer).unwrap().len(), 1, "its mail waits");
}
