use super::*;

#[tokio::test]
async fn a_journal_only_policy_reaches_the_session_without_granting_durable_memory() {
    use dekopon_broker_protocol::{BrokerClient, ContinuityPolicy, FrameLimits};
    let fixture = ManagedBroker::gateway();
    fixture.publish_lock('1');
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(fixture.config()).unwrap()).unwrap();
    for invalid in [
        json!({"continuityPolicy": "unknown"}),
        json!({"continuityPolicy": "relaxed", "enabledAgents": ["chat-agent"]}),
    ] {
        document["chatMemory"] = invalid;
        assert!(serde_json::from_value::<config::BrokerdConfig>(document.clone()).is_err());
    }
    document["chatMemory"] = json!({"continuityPolicy": "relaxed"});
    write_config(&fixture.config(), &document);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = fixture.serve(async { stopped.await.unwrap() });
    fixture.ready(&task).await;
    let client =
        BrokerClient::new(fixture.socket(), current_uid(), FrameLimits::default()).unwrap();
    let session = client
        .session_surface(Some(mapped_slack_channel_claim()))
        .await
        .unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(session.continuity_policy, ContinuityPolicy::Relaxed);
}

#[tokio::test]
async fn each_retired_chat_memory_setting_is_refused_at_boot_by_name() {
    let uid = current_uid();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("broker.yaml");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    write_owner_only(
        &directory.path().join("cli-probe.wasm"),
        b"component fixture",
    );
    let document = attested_document(uid);
    write_config(&path, &document);
    config::load(&path, uid).await.unwrap();

    let capability = "capabilities.cli-probe.capabilities.cli-probe.upper";
    let storage = |interface: &str, scope: &str| {
        json!({"constraints": {"storage": {
            "interface": interface, "access": "read-write", "scope": scope
        }}})
    };
    let retired = [
        (
            "/chatMemory",
            json!({"enabledAgents": ["chat-agent"]}),
            "chatMemory.enabledAgents".to_owned(),
        ),
        (
            "/chatMemory",
            json!({"continuityMigration": {"undeterminedPointer": "refuse"}}),
            "chatMemory.continuityMigration".to_owned(),
        ),
        (
            "/capabilities/cli-probe/capabilities/cli-probe.upper",
            json!({"route": "chatMemoryRecent"}),
            format!("{capability}.route"),
        ),
        (
            "/capabilities/cli-probe/capabilities/cli-probe.upper",
            storage("durable-files", "private-conversation"),
            format!("{capability}.constraints.storage.scope: private-conversation"),
        ),
        (
            "/capabilities/cli-probe/capabilities/cli-probe.upper",
            storage("jsonl", "agent"),
            format!("{capability}.constraints.storage.interface: jsonl"),
        ),
    ];
    for (pointer, value, expected) in retired {
        let mut document = document.clone();
        document["chatMemory"] = json!({});
        *document.pointer_mut(pointer).unwrap() = value;
        assert!(
            serde_json::from_value::<config::BrokerdConfig>(document.clone()).is_err(),
            "{expected}"
        );
        write_config(&path, &document);
        let refused = config::load(&path, uid).await.unwrap_err();
        let config::ConfigError::RetiredKeys { keys } = &refused else {
            panic!("{expected}: {refused:?}");
        };
        assert_eq!(
            keys.iter().map(|key| key.key.as_str()).collect::<Vec<_>>(),
            [expected.as_str()]
        );
        let message = dekopon_core::error_chain(&refused);
        assert!(message.contains(&expected), "{message}");
    }
}

fn mapped_slack_channel_claim() -> dekopon_broker_protocol::Attestation {
    dekopon_broker_protocol::Attestation::for_chat(
        dekopon_core::AttestedSubject::one(
            "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
        )
        .expect("subject"),
        "chat-agent"
            .parse::<dekopon_core::AgentId>()
            .expect("agent"),
        dekopon_broker_protocol::ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "scientist-slack".parse().expect("transport"),
            kind: dekopon_broker_protocol::ChatTransportKind::Slack,
            conversation: dekopon_broker_protocol::Conversation {
                kind: dekopon_broker_protocol::ConversationKind::Channel,
                container: Some("t0123abc".to_owned()),
                id: "cspace".to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            trigger: dekopon_broker_protocol::Trigger::Message,
            delivery: None,
        },
    )
}
