use super::*;
use dekopon_agent::wake::WakeId;
use dekopon_broker_protocol::ChatTransportKind;
use dekopon_process::JobId;

pub(super) fn call() -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: "reason-call".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: "wake_reason".to_owned(),
                arguments: "{}".to_owned(),
            },
        }],
        None,
    )
}

fn result(prompt: Vec<(String, String)>) -> Value {
    let (_, text) = prompt
        .into_iter()
        .rev()
        .find(|(role, _)| role == "tool")
        .expect("the model receives the tool result");
    serde_json::from_str(&text).expect("wake_reason returns JSON")
}

#[tokio::test(flavor = "multi_thread")]
async fn wake_reason_never_names_a_subject_or_conversation() {
    let directory = temporary();
    let (broker, _observed) = host_action_responses(
        directory.path(),
        principal_listings(&["first", "ana", "ana"]),
        &[crate::wake::DELIVER_WAKE_CAPABILITY],
    )
    .await;
    let models = InterruptibleModel::new([
        answer("first"),
        call(),
        answer("follow-up"),
        call(),
        answer("wake"),
    ]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let route = route(model_config());
    let driver = Arc::new(RecordingDriver::default());
    let mut first = wakes::slack_message("first");
    first.subject =
        dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u1".parse().expect("subject"))
            .unwrap();
    first.conversation.container = Some("t0123abc".into());
    first.conversation.id = "d0123abc".into();
    first.conversation.thread = Some("1750000000.000001".into());
    let mut follow = first.clone();
    follow.subject =
        dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u2".parse().expect("subject"))
            .unwrap();
    follow.message_id = MessageId::Native("1750000000.000002".into());
    follow.text = "follow-up".into();
    let held = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        first,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    models.wait_until_entered().await;
    run_session(
        Arc::clone(&runner),
        route.clone(),
        follow.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    models.release();
    held.await.unwrap();
    assert_eq!(
        result(models.prompt(2)),
        json!({
            "trigger":"chat", "transportKind":"slack", "principal":"ana",
            "admission":"followUp", "steers":0,
        })
    );
    follow.message_id = MessageId::Wake {
        id: WakeId(42),
        notice: "scheduled".into(),
        origin: crate::wake::WakeOrigin::Scheduled,
    };
    run_session(runner, route, follow, driver).await;
    assert_eq!(
        result(models.prompt(4)),
        json!({
            "trigger":"wake", "wake":"w-42", "scheduledBy":"ana",
        })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn wake_reason_is_offered_on_every_gateway_session() {
    let github: dekopon_core::github::GithubEvent = serde_json::from_value(json!({
        "delivery":"delivery-1", "event":"push",
        "repository":{"id":10,"fullName":"owner/repo"},
        "actor":{"id":1}, "kind":"none", "authorSet":{"actorLogin":"octocat"},
    }))
    .unwrap();
    let mut builtins = None;
    for inspect in [false, true] {
        for id in [
            message("native").message_id,
            MessageId::QuestionAnswer("1700000000.000103".to_owned()),
            MessageId::Wake {
                id: WakeId(42),
                notice: "scheduled".into(),
                origin: crate::wake::WakeOrigin::Scheduled,
            },
            MessageId::Job {
                receipt: None,
                id: JobId::new(9),
                agent: "reviewer".parse().unwrap(),
            },
            MessageId::Github(Box::new(dekopon_core::github::GithubBatch::new(
                github.clone(),
            ))),
        ] {
            let directory = temporary();
            let mut capabilities = vec!["cli-probe.upper"];
            if inspect {
                capabilities.push(dekopon_agent::prompt::INSPECT_AGENT_CONFIG_CAPABILITY);
            }
            let (broker, _observed) = host_action_responses(
                directory.path(),
                listings(1, &capabilities),
                &[crate::wake::DELIVER_WAKE_CAPABILITY],
            )
            .await;
            let models = ModelScript::new([call(), answer("done")]);
            let route = route(model_config());
            let mut inbound = message("why?");
            match &id {
                MessageId::Github(_) => {
                    inbound.subject =
                        dekopon_core::AttestedSubject::github_repository("owner", "repo", 1)
                            .unwrap();
                    inbound.transport_kind = ChatTransportKind::Github;
                    inbound.conversation.kind = ConversationKind::Thread;
                    inbound.conversation.container = Some("owner".into());
                    inbound.conversation.id = "owner.repo:repository".into();
                    inbound.conversation.thread = Some("repository".into());
                }
                MessageId::Native(_)
                | MessageId::QuestionAnswer(_)
                | MessageId::Follow(..)
                | MessageId::Wake { .. }
                | MessageId::Job { .. } => {}
            }
            inbound.message_id = id;
            run_session(
                runner(broker, Arc::clone(&models), 1),
                route,
                inbound,
                Arc::new(RecordingDriver::default()),
            )
            .await;
            assert!(
                models
                    .tool_names(0)
                    .iter()
                    .any(|name| name == "wake_reason")
            );
            assert_eq!(
                models
                    .tool_names(0)
                    .iter()
                    .any(|name| name == AGENT_CONFIG_TOOL_NAME),
                inspect
            );
            {
                let tools = models.tools.lock();
                for batch in tools.iter() {
                    assert!(
                        batch
                            .iter()
                            .all(|tool| tool.name != "wake" && tool.name != "ask_question")
                    );
                    let bash = batch.iter().find(|tool| tool.name == "bash").unwrap();
                    let line = bash
                        .description
                        .lines()
                        .find(|line| line.starts_with("- Builtins:"))
                        .unwrap();
                    assert!(line.contains("`wake`, `ask`"));
                    assert_eq!(
                        line,
                        builtins.get_or_insert_with(|| line.to_owned()).as_str()
                    );
                }
            }
            let value = result(models.prompt(1));
            assert!(value.get("trigger").is_some());
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wake_reason_counts_consumed_person_steers() {
    for (steering, turns) in [
        (config::Steering::Abort, vec![call(), answer("done")]),
        (
            config::Steering::Boundary,
            vec![answer("draft"), call(), answer("done")],
        ),
    ] {
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), principal_listings(&["ana"])).await;

        let models = InterruptibleModel::new(turns);
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        let mut route = route(model_config());
        route.steering = steering;
        let driver = Arc::new(RecordingDriver::default());
        let held = tokio::spawn(run_session(
            Arc::clone(&runner),
            route.clone(),
            message("first"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        models.wait_until_entered().await;
        run_session(
            Arc::clone(&runner),
            route.clone(),
            jobs_e2e::notice_for(&message("first"), 1),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        run_session(runner, route, message("also this"), driver).await;
        if steering == config::Steering::Boundary {
            models.release();
        }
        held.await.unwrap();
        assert_eq!(
            result(models.prompt(2)),
            json!({
                "trigger":"chat", "transportKind":"local", "principal":"ana",
                "admission":"new", "steers":1,
            })
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wake_reason_distinguishes_fresh_follow_messages_from_dequeued_admission() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), principal_listings(&["ana"])).await;
    let models = ModelScript::new([call(), answer("done")]);
    let mut runner =
        Arc::into_inner(runner(broker, Arc::clone(&models), 1)).expect("runner is uniquely owned");
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    let mut route = route(model_config());
    route.follow = true;
    let inbound = InboundMessage {
        message_id: MessageId::Follow("follow-id".into(), 0),
        ..message("follow")
    };
    let key = crate::follow::follow_key(
        &route.transport,
        route.agent.as_str(),
        inbound.conversation.container.as_deref(),
        &inbound.conversation.key(),
    );
    table
        .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
        .unwrap();
    runner.follow = Some(table);
    run_session(
        Arc::new(runner),
        route,
        inbound,
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert_eq!(
        result(models.prompt(1)),
        json!({
            "trigger":"chat", "transportKind":"local", "principal":"ana", "admission":"new", "steers":0,
        })
    );
}
