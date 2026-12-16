use super::*;

#[tokio::test(start_paused = true)]
async fn every_unmapped_refusal_is_logged_even_when_replies_are_limited() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::session_refused(
                &dekopon_broker_protocol::SessionRefusal::UnmappedSubject,
            ),
            ResponseEnvelope::session_refused(
                &dekopon_broker_protocol::SessionRefusal::UnmappedSubject,
            ),
            ResponseEnvelope::session_refused(
                &dekopon_broker_protocol::SessionRefusal::UnmappedSubject,
            ),
        ],
    )
    .await;
    let models = ModelScript::forbidden();
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let other_subject: Subject = "drn:tel:number::16034700183"
        .parse()
        .expect("valid other subject");
    for attempt in 0..3 {
        let mut inbound = message("private stranger message");
        if attempt == 2 {
            tokio::time::advance(Duration::from_millis(500)).await;
            inbound.subject = dekopon_core::AttestedSubject::one(other_subject.clone())
                .expect("one-form subject");
        }
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        let request = observed
            .try_recv()
            .expect("each attempt freshly asks the broker");
        assert!(matches!(
            request.request,
            dekopon_broker_protocol::BrokerRequest::Capabilities { .. }
        ));
    }
    assert!(observed.try_recv().is_err());
    assert_eq!(
        driver.replies(),
        ["I only answer people my operator has let in. You're not on the list, so I'll pass."]
    );
    assert_eq!(models.requests(), 0);
    let notices = capture.events_where(
        "dekopon_gatewayd",
        &[("audit.event", "gateway.session.rejected")],
    );
    assert_eq!(notices.len(), 3, "{}", capture.events_text());
    for (index, notice) in notices.iter().enumerate() {
        for (key, expected) in [
            ("transport", "dev"),
            ("route", "0"),
            ("conversation.kind", "directMessage"),
            ("conversation.container", ""),
            ("conversation.id", "dev"),
            ("conversation.thread", ""),
            ("reason", "unmapped-subject"),
        ] {
            assert_eq!(notice.field(key), Some(expected));
        }
        let expected = if index == 2 {
            other_subject.canonical()
        } else {
            subject().canonical()
        };
        assert_eq!(notice.field("subject"), Some(expected.as_str()));
        assert!(!format!("{notice:?}").contains("private stranger message"));
    }
}

fn stranger_route(
    transport: serde_json::Value,
    conversation: serde_json::Value,
) -> crate::routes::BoundRoute {
    let mut document = document(Path::new("/tmp"));
    document["transports"][0]["indicators"] = serde_json::json!({
        "strangers": transport,
        "conversations": { "directMessage": { "strangers": conversation } },
    });
    let config =
        serde_json::from_value::<crate::GatewaydConfig>(document).expect("fixture decodes");
    let resolved = config::resolve(
        config,
        PathBuf::from("/tmp/dekopon-gatewayd.json"),
        &BrokerSocketDiscovery::new(None, None, Some(PathBuf::from("/run/user/1000")), None),
        501,
        crate::config::LoadMode::Boot,
    )
    .expect("stranger settings resolve");
    let mut bound = route(model_config());
    bound.indicators.clone_from(&resolved.routes[0].indicators);
    bound
}

async fn stranger_replies(routes: Vec<crate::routes::BoundRoute>) -> (Vec<String>, usize) {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let refusals = routes
        .iter()
        .map(|_| {
            ResponseEnvelope::session_refused(
                &dekopon_broker_protocol::SessionRefusal::UnmappedSubject,
            )
        })
        .collect();
    let (broker, _observed) = stub_broker(directory.path(), refusals).await;
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, ModelScript::forbidden(), 4);
    for route in routes {
        run_session(
            Arc::clone(&runner),
            route,
            message("hello"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        tokio::time::advance(Duration::from_millis(600)).await;
    }
    let rejections = capture
        .events_where(
            "dekopon_gatewayd",
            &[("audit.event", "gateway.session.rejected")],
        )
        .len();
    (driver.replies(), rejections)
}

#[tokio::test(start_paused = true)]
async fn a_silent_stranger_setting_sends_nothing_but_still_logs_the_rejection() {
    let silent = stranger_route(serde_json::json!("silent"), serde_json::Value::Null);

    let (replies, rejections) = stranger_replies(vec![silent]).await;

    assert!(replies.is_empty(), "{replies:?}");
    assert_eq!(rejections, 1);
}

#[tokio::test(start_paused = true)]
async fn a_stranger_reply_override_is_sent_instead_of_the_default() {
    let members = stranger_route(
        serde_json::json!({ "reply": "Members only." }),
        serde_json::Value::Null,
    );

    let (replies, _) = stranger_replies(vec![members]).await;

    assert_eq!(replies, ["Members only."]);
}

#[tokio::test(start_paused = true)]
async fn an_omitted_stranger_setting_sends_the_default_refusal() {
    let omitted = stranger_route(serde_json::Value::Null, serde_json::Value::Null);

    let (replies, _) = stranger_replies(vec![omitted]).await;

    assert_eq!(replies, [crate::session::DEFAULT_STRANGER_REPLY]);
}

#[tokio::test(start_paused = true)]
async fn a_per_conversation_stranger_setting_wins_over_the_transport_setting() {
    let silenced = stranger_route(
        serde_json::json!({ "reply": "Members only." }),
        serde_json::json!("silent"),
    );
    let answered = stranger_route(
        serde_json::json!("silent"),
        serde_json::json!({ "reply": "Direct messages get this." }),
    );

    let (replies, _) = stranger_replies(vec![silenced]).await;
    assert!(replies.is_empty(), "{replies:?}");
    let (replies, _) = stranger_replies(vec![answered]).await;
    assert_eq!(replies, ["Direct messages get this."]);
}

#[tokio::test(start_paused = true)]
async fn a_silent_rejection_spends_the_stranger_reply_slot_like_a_replying_one() {
    let silent = stranger_route(serde_json::json!("silent"), serde_json::Value::Null);
    let replying = |text: &str| {
        stranger_route(
            serde_json::json!({ "reply": text }),
            serde_json::Value::Null,
        )
    };

    let (replies, rejections) =
        stranger_replies(vec![silent, replying("Held."), replying("Sent.")]).await;

    assert_eq!(rejections, 3);
    assert_eq!(
        replies,
        ["Sent."],
        "the reply 0.6 s after the silent rejection is held; the one 1.2 s after it is sent"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stranger_notice_never_caches_the_subjects_mapping() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::session_refused(
                &dekopon_broker_protocol::SessionRefusal::UnmappedSubject,
            ),
            ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper")],
                Vec::new(),
                BTreeMap::new(),
            ),
        ],
    )
    .await;
    let models = ModelScript::new([answer("Welcome.")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    for _ in 0..2 {
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            message("hello"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert!(matches!(
            observed.try_recv().unwrap().request,
            dekopon_broker_protocol::BrokerRequest::Capabilities { .. }
        ));
    }
    assert_eq!(
        driver.replies(),
        [crate::session::DEFAULT_STRANGER_REPLY, "Welcome."]
    );
    assert_eq!(models.requests(), 1);
    assert!(observed.try_recv().is_err());
}

#[tokio::test]
async fn a_mapped_agent_denial_gets_the_anonymous_refusal_and_names_the_principal_only_in_the_log()
{
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![ResponseEnvelope::session_refused(
            &dekopon_broker_protocol::SessionRefusal::AgentDenied {
                principal: "simon".parse().unwrap(),
            },
        )],
    )
    .await;
    let models = ModelScript::forbidden();
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("private mapped message"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        driver.replies(),
        ["You don't have access to this agent. Rules are rules, and I don't write them."]
    );
    assert_eq!(models.requests(), 0);
    assert!(matches!(
        observed.try_recv().unwrap().request,
        dekopon_broker_protocol::BrokerRequest::Capabilities { .. }
    ));
    assert!(observed.try_recv().is_err());
    assert!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("audit.event", "gateway.session.rejected")]
            )
            .is_empty()
    );
    let rejections =
        capture.events_where("dekopon_gatewayd", &[("event", "gateway_session_rejected")]);
    assert_eq!(rejections.len(), 1, "{}", capture.events_text());
    let rejection = &rejections[0];
    for (key, expected) in [
        ("transport", "dev"),
        ("route", "0"),
        ("conversation.kind", "directMessage"),
        ("conversation.container", ""),
        ("conversation.id", "dev"),
        ("conversation.thread", ""),
        ("reason", "agent-denied"),
    ] {
        assert_eq!(rejection.field(key), Some(expected));
    }
    let expected = subject().canonical();
    assert_eq!(rejection.field("subject"), Some(expected.as_str()));
    assert!(!format!("{rejection:?}").contains("private mapped message"));
}

#[tokio::test]
async fn a_mapped_empty_grant_gets_the_anonymous_refusal() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![ResponseEnvelope::chat_capabilities(
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
            None,
            Some("simon".parse().unwrap()),
        )],
    )
    .await;
    let models = ModelScript::forbidden();
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("private empty grant message"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        driver.replies(),
        ["You don't have access to this agent. Rules are rules, and I don't write them."]
    );
    assert_eq!(models.requests(), 0);
    assert!(matches!(
        observed.try_recv().unwrap().request,
        dekopon_broker_protocol::BrokerRequest::Capabilities { .. }
    ));
    assert!(observed.try_recv().is_err());
    assert!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("audit.event", "gateway.session.rejected")]
            )
            .is_empty()
    );
    let rejections =
        capture.events_where("dekopon_gatewayd", &[("event", "gateway_session_rejected")]);
    assert_eq!(rejections.len(), 1, "{}", capture.events_text());
    let rejection = &rejections[0];
    for (key, expected) in [
        ("transport", "dev"),
        ("route", "0"),
        ("conversation.kind", "directMessage"),
        ("conversation.container", ""),
        ("conversation.id", "dev"),
        ("conversation.thread", ""),
        ("reason", "unauthorized"),
    ] {
        assert_eq!(rejection.field(key), Some(expected));
    }
    let expected = subject().canonical();
    assert_eq!(rejection.field("subject"), Some(expected.as_str()));
    assert!(!format!("{rejection:?}").contains("private empty grant message"));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unauthorized_subject_is_refused_before_any_model_call() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![ResponseEnvelope::capabilities(
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
        )],
    )
    .await;
    let models = ModelScript::forbidden();
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("do something privileged"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), vec![UNAUTHORIZED_REPLY.to_owned()]);
    assert_eq!(models.requests(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_attestation_reads_as_a_refusal_rather_than_a_breakage() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![ResponseEnvelope::error(
            dekopon_broker_protocol::ERROR_UNAUTHENTICATED,
            "attestation refused: no attestor authority for this subject",
        )],
    )
    .await;
    let models = ModelScript::forbidden();
    let driver = Arc::new(RecordingDriver::default());
    let ownership = Arc::new(RecordingThreadOwnership::default());
    let mut runner = runner(broker, Arc::clone(&models), 4);
    Arc::get_mut(&mut runner)
        .expect("fixture owns its runner")
        .thread_ownership
        .insert(
            "scientist-slack".to_owned(),
            Arc::clone(&ownership) as Arc<dyn ThreadOwnership>,
        );
    let message = owned_slack_message("hello", true);
    let expected = message
        .thread_continuation
        .as_ref()
        .expect("owned continuation")
        .claim
        .clone();

    run_session(
        runner,
        route(model_config()),
        message,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), vec![UNAUTHORIZED_REPLY.to_owned()]);
    assert_eq!(*ownership.revoked.lock(), [expected]);
    assert_eq!(models.requests(), 0);
}
