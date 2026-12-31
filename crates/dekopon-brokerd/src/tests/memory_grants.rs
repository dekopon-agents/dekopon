use super::*;

fn note_claim() -> dekopon_broker_protocol::Attestation {
    use dekopon_broker_protocol::{
        Attestation, ChatScopeClaim, ChatTransportKind, Conversation, ConversationKind, Trigger,
    };
    Attestation::for_chat(
        dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u9xyz".parse().unwrap())
            .unwrap(),
        "chat-agent".parse().unwrap(),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "example-slack".parse().unwrap(),
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind: ConversationKind::DirectMessage,
                container: Some("t0123abc".to_owned()),
                id: "d0123abc".to_owned(),
                thread: None,
            },
            trigger: Trigger::Message,
            delivery: None,
        },
    )
}

async fn run_note(
    client: &dekopon_broker_protocol::BrokerClient,
    claim: &dekopon_broker_protocol::Attestation,
    argv: &[&str],
) -> (dekopon_broker_protocol::RunOutcome, String) {
    use dekopon_broker_protocol::{Arg, InvokeAssets, RunRequest, Streams};
    use std::io::Read as _;

    let (mut reader, stdout) = std::os::unix::net::UnixStream::pair().unwrap();
    let ran = client
        .run(
            Some(claim.clone()),
            RunRequest {
                invocation: argv.join("-").replace("--", "").parse().unwrap(),
                trace_parent: "00-0000000000000000000000000000f1c7-00000000000000f1-00"
                    .parse()
                    .unwrap(),
                word: "storageprobe".to_owned(),
                argv: argv
                    .iter()
                    .map(|arg| Arg::Text((*arg).to_owned()))
                    .collect(),
            },
            InvokeAssets {
                streams: Some(Streams {
                    stdin: None,
                    stdout: stdout.into(),
                }),
                ..Default::default()
            },
            async |_| unreachable!(),
        )
        .await
        .unwrap();
    let mut text = String::new();
    reader.read_to_string(&mut text).unwrap();
    (ran.outcome, text)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_memory_and_its_permit_added_to_a_running_broker_open_without_a_restart() {
    use dekopon_broker_protocol::{
        BrokerClient, FrameLimits, OpenMemory, RunOutcome, StorageAccess,
    };

    let prompt =
        r#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);"#;
    let ResidentFixture {
        root,
        path,
        cedar,
        mut document,
        active,
        ..
    } = ResidentFixture::boot_with(|root, document| {
        write_owner_only(&root.join("policies.cedar"), prompt.as_bytes());
        serve_notes(root, document);
    })
    .await;
    drop(active);
    let broker = ManagedBroker {
        provider: "storage-probe",
        directory: root,
        component_digest: String::new(),
        component_bytes: 0,
    };
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let claim = note_claim();
    let before = client.session_surface(Some(claim.clone())).await.unwrap();
    assert!(before.memories.is_empty() && before.capabilities.is_empty());

    let (old, _) = digest_outcome(client.observe_generation().await.unwrap());
    document["memories"] = json!({"house": {"about": "how the house runs"}});
    write_config(&path, &document);
    let declared = polled_past(&client, &old).await;
    write_owner_only(
        &cedar,
        format!(
            r#"{prompt} @id("house") permit(principal == Dekopon::Principal::"cpetersen", action, resource == Dekopon::Memory::"house");"#
        )
        .as_bytes(),
    );
    polled_past(&client, &declared).await;

    let session = client.session_surface(Some(claim.clone())).await.unwrap();
    assert_eq!(
        session.memories,
        [OpenMemory {
            name: "house".parse().unwrap(),
            about: "how the house runs".to_owned(),
            access: StorageAccess::ReadWrite,
        }]
    );
    for (argv, printed) in [
        (&["note", "--memory", "house", "milk"][..], "written\n"),
        (&["note", "--memory", "house"], "milk"),
    ] {
        let (outcome, text) = run_note(&client, &claim, argv).await;
        assert!(
            matches!(&outcome, RunOutcome::Invoked { result, .. }
                if result.outcome == dekopon_capability::InvocationOutcome::Succeeded),
            "{outcome:?}"
        );
        assert_eq!(text, printed);
    }
    task.abort();
    task.await.unwrap_err();
}

#[tokio::test]
async fn a_command_refused_a_memory_is_told_which_are_open_and_the_audit_keeps_the_name() {
    use dekopon_broker_protocol::{BrokerClient, FrameLimits, RunOutcome};
    use tracing_subscriber::prelude::*;

    let ResidentFixture { root, active, .. } = ResidentFixture::boot_with(|root, document| {
        write_owner_only(
            &root.join("policies.cedar"),
            br#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
                @id("house") permit(principal, action == Dekopon::Action::"storage-probe.read-note", resource == Dekopon::Memory::"house");"#,
        );
        serve_notes(root, document);
        document["memories"] =
            json!({"house": {"about": "how the house runs"}, "team": {"about": "closed"}});
    })
    .await;
    drop(active);
    let capture = dekopon_test_support::CaptureLayer::new();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let broker = ManagedBroker {
        provider: "storage-probe",
        directory: root,
        component_digest: String::new(),
        component_bytes: 0,
    };
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    for (argv, told, asked) in [
        (
            &["note", "--memory", "house", "changed"][..],
            "can't open a memory named house here.",
            Some("house"),
        ),
        (
            &["note", "--memory", "team", "changed"],
            "can't open a memory named team here.",
            Some("team"),
        ),
        (
            &["note", "--memory", "tame", "changed"],
            "can't open a memory named tame here.",
            Some("tame"),
        ),
        (&["note", "changed"], "needs the name of a memory.", None),
    ] {
        capture.clear();
        let (outcome, text) = run_note(&client, &note_claim(), argv).await;
        let RunOutcome::Invoked { result, .. } = &outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(
            result.outcome,
            dekopon_capability::InvocationOutcome::Denied
        );
        assert_eq!(
            result.detail.as_ref().unwrap().message,
            format!(
                "storage-probe.write-note {told} Open here:\n- house (read-only): how the house runs"
            )
        );
        assert!(text.is_empty());
        let decided = capture.events_where(
            "dekopon_broker::audit",
            &[("audit.event", "broker.decision")],
        );
        assert_eq!(decided.len(), 1);
        assert_eq!(decided[0].field("decision.allowed"), Some("false"));
        assert_eq!(decided[0].field("memory"), asked);
    }
    task.abort();
    task.await.unwrap_err();
}

#[tokio::test]
async fn check_reports_a_bad_memory_beside_a_policy_that_names_an_undeclared_one() {
    use crate::BrokerdError;

    let fixture = WorkflowFixture::new();
    let root = fixture._root.path();
    let mut document = attested_document(current_uid());
    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default()).unwrap();
    storage["rootPath"] = json!("provider-storage");
    document["storage"] = storage;
    document["memories"] = json!({"mine": {"about": "your own", "per": "person"}});
    serve_notes(root, &mut document);
    write_config(&fixture.config, &document);
    write_owner_only(
        &root.join("policies.cedar"),
        br#"@id("hose") permit(principal, action, resource == Dekopon::Memory::"hose");"#,
    );
    let report = crate::check(&fixture.config, None, None).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [
                BrokerdError::Policy { .. },
                BrokerdError::Broker(dekopon_broker::BrokerBuildError::InvalidMemories { problems }),
            ] if problems.len() == 1
        ),
        "{report:?}"
    );
}
