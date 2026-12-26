use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_delivery_notice_survives_full_multibyte_input_and_shared_attribution_once() {
    const NOTICE: &str = "[gateway: a previous asset send may not have arrived: asset-1.txt (chat-asset:1). The person may already have it; ask before making or sending it again.]";
    const ANSWER: &str = "[gateway: Your previous answer may not have been delivered (response). The person may have seen it.]";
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
        let expected_head = format!("[gateway: unmapped participant]\n{NOTICE}\n{ANSWER}\n");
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
        let replayed = format!("[gateway: unmapped participant]\n{NOTICE}\n");
        assert!(
            following
                .iter()
                .any(|(_, text)| text.starts_with(&replayed) && text.contains('🟣'))
        );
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
