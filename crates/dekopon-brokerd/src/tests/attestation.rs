use super::*;

#[tokio::test]
async fn mixed_subject_kinds_report_every_offending_principal() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    let document = attested_document(uid);

    let mut mixed = document;
    mixed["principals"] = json!({
        "cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz", "drn:slack:channel:t0123abc:c0123abc"]},
        "someone-else": {"subjects": ["drn:discord:user::123", "drn:discord:channel:456:789"]}
    });
    write_config(&path, &mixed);
    let error = config::load(&path, uid)
        .await
        .expect_err("mixed kinds refused");
    let config::ConfigError::MixedSubjectKinds { principals } = error else {
        panic!("expected mixed subject kinds, got {error:?}");
    };
    assert_eq!(
        principals.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
        ["cpetersen", "someone-else"]
    );
}

#[tokio::test]
async fn attestor_grants_and_subject_mappings_are_strictly_validated() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    let document = attested_document(uid);

    let mut duplicated = document.clone();
    duplicated["principals"] = json!({
        "cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz", "drn:discord:user::1"]},
        "someone-else": {"subjects": ["DRN:Slack:User:T0123ABC:U9XYZ", "drn:discord:user::1"]}
    });
    write_config(&path, &duplicated);
    let error = config::load(&path, uid)
        .await
        .expect_err("one subject must not name two principals");
    assert!(matches!(
        error,
        config::ConfigError::DuplicateSubjects { subjects }
            if subjects == ["drn:discord:user::1", "drn:slack:user:t0123abc:u9xyz"]
    ));

    for namespaces in [
        json!(["sms"]),
        json!(["slack.t0123abc"]),
        json!(["drn:slack:*:t0123*:*"]),
        json!(["drn:*:user:t0123abc:*"]),
        json!([]),
    ] {
        let mut invalid = document.clone();
        invalid["identities"][1]["attestor"]["namespaces"] = namespaces.clone();
        write_config(&path, &invalid);
        assert!(
            config::load(&path, uid).await.is_err(),
            "accepted attestor namespaces {namespaces}"
        );
    }
}

#[tokio::test]
async fn github_login_edits_leave_tools_and_broker_decisions_unchanged() {
    use dekopon_broker_protocol::{
        Attestation, BrokerClient, ClientError, FrameLimits, InvocationOutcome, InvokeAssets,
        SessionRefusal, Streams,
    };
    let fixture = ManagedBroker::gateway();
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(fixture.config()).unwrap()).unwrap();
    document["principals"]["bob"] = json!({
        "subjects": ["drn:slack:user:t0123abc:ubob"], "githubLogin": "bob-dev"
    });
    write_config(&fixture.config(), &document);
    fixture.publish_lock('1');
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = fixture.serve(async { stopped.await.unwrap() });
    fixture.ready(&task).await;
    let client =
        BrokerClient::new(fixture.socket(), current_uid(), FrameLimits::default()).unwrap();
    let claim = Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap());
    let baseline = client.session_surface(Some(claim.clone())).await.unwrap();
    let speaker = baseline.participant.as_ref().unwrap();
    assert_eq!(speaker.github_login, None);
    assert_eq!(baseline.capabilities.len(), 1);
    assert_eq!(
        baseline.capabilities[0].capability.id.as_str(),
        "cli-probe.upper"
    );
    for (index, login) in [None, Some("alice-dev"), Some("Alice-New"), None]
        .into_iter()
        .enumerate()
    {
        if index != 0 {
            let entry = &mut document["principals"][speaker.principal.as_str()];
            if let Some(login) = login {
                entry["githubLogin"] = json!(login);
            } else {
                entry.as_object_mut().unwrap().remove("githubLogin");
            }
            let old = client.observe_generation().await.unwrap().digest;
            write_config(&fixture.config(), &document);
            polled_past(&client, &old).await;
        }
        let mut surface = client.session_surface(Some(claim.clone())).await.unwrap();
        let actual = surface.participant.as_mut().unwrap().github_login.take();
        assert_eq!(actual.as_ref().map(|name| name.as_str()), login);
        assert_eq!(surface, baseline);
        let github = dekopon_core::AttestedSubject::github_user("alice-dev", 42).unwrap();
        assert!(matches!(
            client
                .session_surface(Some(Attestation::for_subject(github, claim.agent.clone())))
                .await,
            Err(ClientError::SessionRefused(SessionRefusal::UnmappedSubject))
        ));
        for (agent, outcome) in [
            ("chat-agent", InvocationOutcome::Succeeded),
            ("other-agent", InvocationOutcome::Denied),
        ] {
            let (stdout, _reader) = std::os::unix::net::UnixStream::pair().unwrap();
            let result = client
                .invoke(
                    Some(Attestation::for_subject(
                        slack_subjects(),
                        agent.parse().unwrap(),
                    )),
                    generation_invocation(&format!("login-{agent}-{index}"), false),
                    InvokeAssets {
                        streams: Some(Streams {
                            stdin: None,
                            stdout: stdout.into(),
                        }),
                        ..Default::default()
                    },
                    async |_upcall| unreachable!(),
                )
                .await
                .unwrap();
            assert_eq!(result.result.outcome, outcome);
        }
    }
    stop.send(()).unwrap();
    stopped_within(task).await.unwrap();
}
