use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_second_serve_activates_the_edited_configuration() {
    use dekopon_broker_protocol::{BrokerClient, FrameLimits, GenerationOutcome};
    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let first = broker.serve(std::future::pending());
    broker.ready(&first).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let (old, GenerationOutcome::Active) =
        digest_outcome(client.observe_generation().await.unwrap())
    else {
        panic!("first serve has an active generation");
    };
    first.abort();
    first.await.unwrap_err();
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (expected, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let expected = expected.unwrap().digest;
    let second = broker.serve(std::future::pending());
    broker.ready(&second).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let (active, outcome) = digest_outcome(client.observe_generation().await.unwrap());
    assert_eq!(outcome, GenerationOutcome::Active);
    assert_ne!(active, old);
    assert_eq!(
        active, expected,
        "second serve activates the edited candidate"
    );
    second.abort();
    second.await.unwrap_err();
}
