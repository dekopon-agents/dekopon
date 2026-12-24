use super::*;

#[test]
fn a_lowered_gate_admits_again_once_held_permits_repay_the_debt() {
    let gate = SessionGate::new(2);
    let route = route(model_config());
    let admit = |conversation: &str| {
        gate.admit(
            &route,
            message_in(conversation, "hello"),
            crate::collection::Dispositions::new(Vec::new()),
        )
    };
    let crate::session::Admit::Admitted(a, _, _) = admit("a") else {
        panic!("a is admitted under the starting limit");
    };
    let crate::session::Admit::Admitted(b, _, _) = admit("b") else {
        panic!("b is admitted under the starting limit");
    };
    gate.resize(1);
    drop(a);
    assert!(matches!(admit("c"), crate::session::Admit::Saturated(..)));
    drop(b);
    let crate::session::Admit::Admitted(..) = admit("c") else {
        panic!("the lowered limit admits once the debt is repaid, without a raise");
    };
}

#[tokio::test]
async fn max_concurrent_reloads_gate_new_admissions_and_keep_held_sessions() {
    use dekopon_broker_protocol::{
        BrokerResponse, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    };
    use dekopon_test_support::BrokerFixture;
    let root = catalog_root();
    let mut document = document(root.path());
    document["broker"]["serverUid"] = json!(crate::current_uid());
    document["sessions"] = json!({"maxConcurrent": 3});
    let path = write_config(root.path(), &document);
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let response = || ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::Generation(broker_generation(GenerationOutcome::Active)),
    };
    let mut broker = BrokerFixture::answering(root.path(), [response(), response()]);
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 3);
    let mut gateway = reloading_gateway(
        Arc::clone(&runner),
        path.clone(),
        candidate,
        BTreeMap::new(),
    );
    let route = gateway.route_for_test(&message("first")).unwrap();
    let admit = |conversation: &str| {
        runner.gate.admit(
            &route,
            message_in(conversation, "hello"),
            crate::collection::Dispositions::new(Vec::new()),
        )
    };
    let crate::session::Admit::Admitted(first, _, _) = admit("first") else {
        panic!("the first session is admitted under the boot limit");
    };
    let probe = runner
        .gate
        .admit_probe(("probe".to_owned(), "probe".to_owned()))
        .expect("the probe is admitted under the boot limit");
    let (capture, _guard) = capture_spans();

    document["sessions"] = json!({"maxConcurrent": 1});
    write_config(root.path(), &document);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert!(matches!(
        admit("second"),
        crate::session::Admit::Saturated(..)
    ));
    let refusal = runner.gate.refusal();
    assert!(refusal.is_some());
    assert!(
        runner.gate.refusal().is_none(),
        "the refusal budget follows the lowered limit"
    );
    drop(refusal);

    let digest = gateway.digest_for_test();
    document["sessions"] = json!({"maxConcurrent": tokio::sync::Semaphore::MAX_PERMITS + 1});
    write_config(root.path(), &document);
    gateway.reconcile().await;
    assert_eq!(gateway.digest_for_test(), digest);
    assert_eq!(runner.gate.max_concurrent(), 1);

    document["sessions"] = json!({"maxConcurrent": 2});
    write_config(root.path(), &document);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert!(
        matches!(admit("second"), crate::session::Admit::Saturated(..)),
        "the first session and the probe still hold both permits of the raised limit"
    );
    drop(probe);
    let crate::session::Admit::Admitted(second, _, _) = admit("second") else {
        panic!("the raised limit admits a distinct conversation while the first is held");
    };
    assert!(matches!(
        admit("third"),
        crate::session::Admit::Saturated(..)
    ));
    let applied = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_applied")]);
    assert_eq!(applied.len(), 2);
    assert!(
        applied
            .iter()
            .all(|event| event.field("categories") == Some("maxConcurrent"))
    );
    drop((first, second));
    let crate::session::Admit::Admitted(..) = admit("third") else {
        panic!("released sessions return their permits under the reloaded limit");
    };
}
