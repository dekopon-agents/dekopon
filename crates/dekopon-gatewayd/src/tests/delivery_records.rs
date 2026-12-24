use super::*;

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
        .expect("WhatsApp replies have a delivery identity");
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
