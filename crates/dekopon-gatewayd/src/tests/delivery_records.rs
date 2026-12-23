use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn one_hidden_record_request_follows_transport_acceptance_and_is_never_retried() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            memory_surface_response(),
            ResponseEnvelope::error("broker-unavailable", "do not retry"),
            ResponseEnvelope::error("broker-unavailable", "still do not retry"),
        ],
    )
    .await;
    let models = ModelScript::new([answer("The exact accepted answer.")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);

    run_session(
        runner,
        route(model_config()),
        message("the exact sender text"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), ["The exact accepted answer."]);
    assert!(matches!(
        observed.recv().await.expect("surface request").request,
        BrokerRequest::Capabilities {
            attestation: Some(Attestation { scope: Some(_), .. }),
            ..
        }
    ));
    let record = observed.recv().await.expect("one record request");
    let BrokerRequest::RecordDeliveredTurn { attestation, turn } = record.request else {
        panic!("expected hidden record operation: {record:?}");
    };
    assert_eq!(turn.user(), "the exact sender text");
    assert_eq!(turn.assistant().as_str(), "The exact accepted answer.");
    assert_eq!(
        turn.delivery,
        dekopon_broker_protocol::DeliveryIdentity::Local {
            transport: "dev".parse().expect("transport"),
            conversation: "dev".to_owned(),
            boot_nonce: "0123456789abcdef0123456789abcdef".to_owned(),
            connection: 1,
            sequence: 1,
        }
    );
    assert_eq!(Some(turn.id), attestation.invocation);
    assert!(
        observed.try_recv().is_err(),
        "outcome-unknown must never trigger a retry"
    );
}

#[test]
fn record_outcomes_have_a_stable_content_free_failure_vocabulary() {
    for (outcome, error, expected) in [
        (InvocationOutcome::Succeeded, None, None),
        (
            InvocationOutcome::Denied,
            Some("policy detail sentinel"),
            Some("denied"),
        ),
        (
            InvocationOutcome::Failed,
            Some("memory-corrupt"),
            Some("memory-corrupt"),
        ),
        (
            InvocationOutcome::Failed,
            Some("result-too-large"),
            Some("result-too-large"),
        ),
        (
            InvocationOutcome::Failed,
            Some("storage-quota"),
            Some("storage-quota"),
        ),
        (
            InvocationOutcome::Failed,
            Some("storage-busy"),
            Some("storage-busy"),
        ),
        (
            InvocationOutcome::Failed,
            Some("storage-timeout"),
            Some("storage-timeout"),
        ),
        (
            InvocationOutcome::Failed,
            Some("storage-corrupt"),
            Some("storage-corrupt"),
        ),
        (
            InvocationOutcome::Failed,
            Some("storage-io"),
            Some("storage-io"),
        ),
        (
            InvocationOutcome::Failed,
            Some("untrusted future detail sentinel"),
            Some("failed"),
        ),
    ] {
        assert_eq!(
            memory_record_outcome_category(&record_result(outcome, error)),
            expected
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn denied_failed_and_storage_record_results_are_terminal_without_retry() {
    for (outcome, error) in [
        (InvocationOutcome::Denied, Some("policy-denied")),
        (InvocationOutcome::Failed, Some("provider-failure")),
        (InvocationOutcome::Failed, Some("storage-quota")),
        (InvocationOutcome::Failed, Some("storage-busy")),
        (InvocationOutcome::Failed, Some("storage-timeout")),
        (InvocationOutcome::Failed, Some("storage-corrupt")),
        (InvocationOutcome::Failed, Some("storage-io")),
    ] {
        let directory = temporary();
        let result = record_result(outcome, error);
        let (broker, mut observed) = stub_broker(
            directory.path(),
            vec![
                memory_surface_response(),
                ResponseEnvelope::invocation(result.clone(), Vec::new(), Vec::new(), Vec::new()),
                ResponseEnvelope::invocation(result, Vec::new(), Vec::new(), Vec::new()),
            ],
        )
        .await;
        let models = ModelScript::new([answer("The delivered answer remains delivered.")]);
        let driver = Arc::new(RecordingDriver::default());

        run_session(
            runner(broker, Arc::clone(&models), 4),
            route(model_config()),
            message("record this once"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;

        assert_eq!(
            driver.replies(),
            ["The delivered answer remains delivered."]
        );
        assert!(matches!(
            observed.recv().await.expect("surface request").request,
            BrokerRequest::Capabilities {
                attestation: Some(Attestation { scope: Some(_), .. }),
                ..
            }
        ));
        assert!(matches!(
            observed.recv().await.expect("record request").request,
            BrokerRequest::RecordDeliveredTurn { .. }
        ));
        assert!(
            observed.try_recv().is_err(),
            "{outcome:?}/{error:?} unexpectedly retried"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn model_failure_and_partial_delivery_never_record_the_gateways_failure_text() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            memory_surface_response(),
            ResponseEnvelope::invocation(
                record_result(InvocationOutcome::Succeeded, None),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
        ],
    )
    .await;
    let models = ModelScript::scripted([None]);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("the model will fail"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), [FAILURE_REPLY]);
    assert!(matches!(
        observed.recv().await.expect("surface request").request,
        BrokerRequest::Capabilities {
            attestation: Some(Attestation { scope: Some(_), .. }),
            ..
        }
    ));
    assert!(
        observed.try_recv().is_err(),
        "the fixed gateway failure reply must not be recorded"
    );

    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            memory_surface_response(),
            ResponseEnvelope::invocation(
                record_result(InvocationOutcome::Succeeded, None),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
        ],
    )
    .await;
    let models = ModelScript::new([answer("one chunk lands and another fails")]);
    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("partial delivery"),
        Arc::new(PartialDeliveryDriver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert!(matches!(
        observed.recv().await.expect("surface request").request,
        BrokerRequest::Capabilities {
            attestation: Some(Attestation { scope: Some(_), .. }),
            ..
        }
    ));
    assert!(
        observed.try_recv().is_err(),
        "partial transport delivery must not be recorded"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delivery_notice_survives_full_multibyte_input_and_shared_attribution_once() {
    const NOTICE: &str = "[gateway: a previous asset send did not complete: asset-1.txt (chat-asset:1). Sent flags remain set; no automatic retry was made.]";
    const OTHER_SUBJECT: &str = "drn:tel:number::16035550100";
    for (kind, stored) in [ConversationKind::DirectMessage, ConversationKind::Channel]
        .into_iter()
        .flat_map(|kind| [(kind, false), (kind, true)])
    {
        let shared = kind == ConversationKind::Channel;
        let at = |mut inbound: InboundMessage| {
            inbound.conversation.kind = kind;
            inbound
        };
        let directory = temporary();
        let (broker, _observed) = stub_broker_assets(
            directory.path(),
            vec![
                plain_response(probe_listing()),
                plain_response(upper_proposal("create")),
                asset_response(b"payload", "text/plain"),
                plain_response(upper_proposal("send")),
                queued_response(1),
                plain_response(probe_listing()),
                plain_response(probe_listing()),
                plain_response(probe_listing()),
            ],
        )
        .await;
        let models = ModelScript::new([
            script_call("probe upper --text create"),
            script_call("probe upper --text send"),
            answer("Here it is."),
            answer("unrelated"),
            answer("noted"),
            answer("next"),
        ]);
        let journal = temporary();
        let runner = if stored {
            journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path())
        } else {
            runner(broker, Arc::clone(&models), 4)
        };
        let route = persistent_route(model_config(), window());
        let failed =
            Arc::new(RecordingDriver::default().failing_replies_from(0, FailureKind::Response));
        run_session(
            Arc::clone(&runner),
            route.clone(),
            at(message("make a file")),
            failed,
        )
        .await;
        let driver = Arc::new(RecordingDriver::default());
        let mut unrelated = at(message_from(OTHER_SUBJECT, "different audience"));
        if shared {
            unrelated.conversation.id = "other-conversation".to_owned();
        }
        run_session(
            Arc::clone(&runner),
            route.clone(),
            unrelated,
            Arc::<RecordingDriver>::clone(&driver),
        )
        .await;
        assert!(
            models
                .prompt(3)
                .iter()
                .all(|(_, content)| !content.contains(NOTICE)),
            "notice cannot cross audience"
        );
        let subject = if shared { OTHER_SUBJECT } else { SUBJECT };
        let inbound = "🟣".repeat(MAX_INBOUND_TEXT_BYTES / "🟣".len());
        assert_eq!(inbound.len(), MAX_INBOUND_TEXT_BYTES);
        run_session(
            Arc::clone(&runner),
            route.clone(),
            at(message_from(subject, &inbound)),
            Arc::<RecordingDriver>::clone(&driver),
        )
        .await;
        let prompt = models.prompt(4);
        let (_, current) = prompt.last().unwrap();
        assert_eq!(
            prompt
                .iter()
                .map(|(_, text)| text.matches(NOTICE).count())
                .sum::<usize>(),
            1
        );
        let expected_head = format!("[gateway: unmapped participant]\n{NOTICE}\n");
        assert!(
            current.starts_with(&expected_head),
            "authoritative attribution, complete notice, then untrusted text"
        );
        let (bounded, marker) = current.rsplit_once('\n').unwrap();
        assert_eq!(marker, "[message truncated by the gateway]");
        assert!(bounded.len() <= MAX_INBOUND_TEXT_BYTES);
        assert!(bounded.len() > MAX_INBOUND_TEXT_BYTES - "🟣".len());
        assert!(bounded[expected_head.len()..].chars().all(|c| c == '🟣'));
        run_session(
            runner,
            route,
            at(message_from(subject, "follow up")),
            driver,
        )
        .await;
        let following = models.prompt(5);
        assert!(following.iter().any(|(_, text)| text == current));
        assert!(
            !following.last().unwrap().1.contains(NOTICE),
            "no fresh notice after consumption"
        );
        assert_eq!(
            following
                .iter()
                .map(|(_, text)| text.matches(NOTICE).count())
                .sum::<usize>(),
            1,
            "only its historical transcript occurrence remains"
        );
    }
}

#[test]
fn whatsapp_delivery_identity_is_typed_and_bound_to_its_attested_scope() {
    let mut inbound = message("hello");
    inbound.transport = "support-whatsapp".to_owned();
    inbound.transport_kind = dekopon_broker_protocol::ChatTransportKind::Whatsapp;
    inbound.subject = dekopon_core::AttestedSubject::one(
        Subject::whatsapp_number("16034700182").expect("subject"),
    )
    .expect("one-form subject");
    inbound.conversation = Conversation {
        kind: ConversationKind::DirectMessage,
        container: Some("123:456".to_owned()),
        id: "16034700182".to_owned(),
        thread: None,
    };
    inbound.message_id = MessageId::Native("wamid.delivery".to_owned());
    inbound.reply = ReplyTarget::WhatsApp {
        recipient: "16034700182".to_owned(),
    };
    let claim = dekopon_broker_protocol::Attestation::for_chat(
        inbound.subject.clone(),
        "reviewer".parse().expect("agent"),
        dekopon_broker_protocol::ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "support-whatsapp".parse().expect("transport"),
            kind: dekopon_broker_protocol::ChatTransportKind::Whatsapp,
            conversation: inbound.conversation.clone(),
            delivery: None,
            trigger: dekopon_broker_protocol::Trigger::Message,
        },
    );
    let delivery = crate::session::delivery_identity(&inbound, "wamid.delivery", &claim)
        .expect("WhatsApp replies can be recorded after transport acceptance");
    assert_eq!(
        delivery,
        dekopon_broker_protocol::DeliveryIdentity::Whatsapp {
            waba: "123".to_owned(),
            phone_number: "456".to_owned(),
            message: "wamid.delivery".to_owned(),
        }
    );
    assert!(delivery.is_canonical_for(&claim.scope.expect("chat scope")));
}
