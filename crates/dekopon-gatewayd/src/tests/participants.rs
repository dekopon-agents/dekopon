use super::jobs_e2e::{StopBy, job_routes, until};
use super::*;
use crate::session::{Admit, CancelOutcome};
use crate::{collection::Dispositions, routes::BoundRoute, transport::CancelRequest};
use dekopon_agent::prompt::CancellationProbe as _;
use dekopon_broker_protocol::{DeliveryIdentity, EffectKind, SessionRefusal};
use tracing::instrument::WithSubscriber as _;

fn listing(principal: &str, mapped: bool) -> ResponseEnvelope {
    listing_with(principal, mapped, EffectKind::ReadOnly)
}

fn listing_with(principal: &str, mapped: bool, effect: EffectKind) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        vec![capability_with("cli-probe.upper", effect)],
        vec!["probe".to_owned()],
        BTreeMap::new(),
        Some(principal.parse().expect("principal")),
    )
    .with_space(mapped.then(|| vec!["cli-probe.upper".parse().expect("capability")]))
}

pub(super) fn speaker(index: usize, text: &str) -> InboundMessage {
    let mut inbound = owned_slack_message(text, false);
    inbound.subject = dekopon_core::AttestedSubject::one(
        format!("drn:slack:user:t0123abc:u{index}xyz")
            .parse()
            .expect("subject"),
    )
    .expect("one-form subject");
    inbound.message_id = MessageId::Native(format!("1700000000.{index:06}"));
    inbound.thread_continuation = None;
    inbound
}

pub(super) fn shared_route() -> BoundRoute {
    let mut route = persistent_route(model_config(), window());
    route.transport = "scientist-slack".to_owned();
    route
}

async fn finish(task: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("session completes")
        .expect("session joins");
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_previews_follow_intervening_people_and_identify_their_posts() {
    let directory = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![listing("alice", true), listing("bob", true)],
    )
    .await;
    let models = InterruptibleModel::new([answer("draft"), answer("final")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let mut route = shared_route();
    route.steering = crate::config::Steering::Boundary;
    let run = |message| {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    };
    let first = speaker(1, "first link");
    let second = speaker(2, "second link");
    let task = tokio::spawn(run(first.clone()));
    models.wait_until_entered().await;
    run(second.clone()).await;
    let mut question = speaker(1, "one more question");
    question.message_id = MessageId::Native("1700000000.000003".into());
    run(question).await;
    for (mut post, title) in [(first, "first title"), (second, "second title")] {
        post.text = format!("[quoted Slack forward]\n{title}\n[/quoted Slack forward]");
        post.received_at = tokio::time::Instant::now();
        runner.gate.enrich(Box::new(post)).unwrap();
    }
    models.release();
    finish(task).await;

    let users = models
        .prompt(1)
        .into_iter()
        .filter_map(|(role, text)| (role == "user").then_some(text))
        .collect::<Vec<_>>();
    let [
        first_join,
        opening,
        second_join,
        link,
        second_preview,
        question,
        first_preview,
    ] = users.as_slice()
    else {
        panic!("unexpected contributions {users:?}");
    };
    for fact in [first_join, second_join] {
        assert!(fact.starts_with("[gateway: participant joined"));
    }
    assert!(opening.contains("first link"));
    assert!(link.contains("bob, handle p2") && link.contains("second link"));
    assert!(link.contains("Slack post 1700000000.000002"));
    assert!(
        question.contains("one more question") && question.contains("sent while you were working")
    );
    assert!(!link.contains("second title"));
    assert!(second_preview.contains("[preview of a message from u2xyz]\n[quoted Slack forward]"));
    assert!(second_preview.contains("second title"));
    assert!(second_preview.contains("Slack post 1700000000.000002"));
    assert!(first_preview.starts_with(
        "[gateway: Slack added a link preview to the opening post (1700000000.000001),"
    ));
    assert!(first_preview.contains("first title"));
    assert!(!first_preview.contains("sent while you were working"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_joined_participants_question_waits_for_their_own_turn() {
    let directory = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            listing("alice", true),
            listing("bob", true),
            listing("bob", true),
        ],
    )
    .await;
    let models = InterruptibleModel::new([answer("draft"), answer("final"), answer("told it")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let route = shared_route();
    let run = |message| {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    };
    let asked = |by: &InboundMessage, job, text: &str| {
        crate::wake::Anchor::for_job(by, &route)
            .unwrap()
            .question_inbound(
                dekopon_process::SubagentId::new(dekopon_process::JobId::new(job), 1),
                text.to_owned(),
                None,
                None,
                CancelSignal::never(),
            )
    };
    let (first, second) = (speaker(1, "alice's request"), speaker(2, "bob's request"));
    let task = tokio::spawn(run(first.clone()));
    models.wait_until_entered().await;
    run(second.clone()).await;
    run(asked(&second, 2, "for bob?")).await;
    run(asked(&first, 1, "for alice?")).await;
    models.release();
    finish(task).await;

    assert_eq!(models.requests(), 3);
    let users = |request| {
        models
            .prompt(request)
            .into_iter()
            .filter_map(|(role, text)| (role == "user").then_some(text))
            .collect::<Vec<_>>()
    };
    let leading = users(1);
    assert!(leading.iter().any(|text| text.contains("bob's request")));
    assert!(leading.iter().any(|text| text.contains("for alice?")));
    assert!(!leading.iter().any(|text| text.contains("for bob?")));
    let own = users(2).pop().unwrap();
    assert!(
        own.starts_with("[gateway: authenticated participant: bob, handle p1]\n"),
        "{own}"
    );
    assert!(
        own.contains("`dekopon agent message 2.1 \"...\"`]\nfor bob?"),
        "{own}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn mapped_participants_are_consumed_once_with_their_own_attribution_and_join_lines() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            listing("asker", true),
            listing("ana", true).with_github_login(Some(
                dekopon_core::github::GithubLogin::new("ana-dev").unwrap(),
            )),
        ],
    )
    .await;
    let models = InterruptibleModel::new([answer("draft"), answer("final")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let route = shared_route();
    let first = speaker(9, "asker request");
    let task = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            route.clone(),
            first.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    );
    models.wait_until_entered().await;
    for text in ["Ana's request", "Ana's followup"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            speaker(8, text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(models.interrupted.load(Ordering::SeqCst), 0);
    assert_eq!(
        runner
            .gate
            .cancel(&CancelRequest {
                transport: first.transport.clone(),
                place: crate::transport::StopPlace::Conversation(first.conversation.clone()),
                subject: speaker(8, "").subject.name().canonical().to_owned(),
                via: CancelVia::StopReply,
            })
            .running,
        CancelOutcome::OtherSubject
    );
    for text in ["Ana's request", "Ana's followup"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            speaker(8, text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    models.release();
    finish(task).await;
    assert_eq!(driver.replies(), ["draft\n\nfinal"]);
    assert_eq!(models.requests(), 2);
    assert_eq!(models.interrupted.load(Ordering::SeqCst), 0);
    let prompt = models.prompt(1);
    let ana = prompt
        .iter()
        .filter(|(role, text)| {
            role == "user"
                && text.starts_with(
                    "[gateway: authenticated participant: ana, GitHub login: ana-dev, handle p2]\n",
                )
        })
        .map(|(_, text)| text)
        .collect::<Vec<_>>();
    assert_eq!(ana.len(), 2);
    let users = prompt
        .iter()
        .filter(|(role, _)| role == "user")
        .map(|(_, text)| text)
        .collect::<Vec<_>>();
    assert_eq!(users.len(), 5);
    assert!(users[0].starts_with("[gateway: participant joined"));
    assert!(users[1].contains("asker request"));
    assert!(users[2].starts_with("[gateway: participant joined"));
    assert!(users[2].contains("channel-downscoped capabilities: cli-probe: read"));
    assert_eq!(&users[3..], ana.as_slice());
    assert!(ana.iter().all(|text| !text.contains("participant joined")));
    assert!(ana[0].contains("Ana's request"));
    assert!(ana[1].contains("Ana's followup"));
    assert!(prompt.iter().any(|(role, text)| role == "user"
        && text.starts_with("[gateway: authenticated participant: asker, handle p1]\n")
        && text.contains("asker request")));
    let requests = std::iter::from_fn(|| observed.try_recv().ok()).collect::<Vec<_>>();
    assert_eq!(requests.len(), 2);
    for (request, index) in requests.iter().zip([9, 8]) {
        let BrokerRequest::Capabilities {
            attestation: Some(claim),
            ..
        } = &request.request
        else {
            panic!("lookup expected")
        };
        assert_eq!(claim.subjects, speaker(index, "").subject);
        assert_eq!(
            claim.scope.as_ref().unwrap().delivery,
            Some(DeliveryIdentity::new(format!("1700000000.{index:06}")))
        );
    }
    let lookups = capture
        .records()
        .into_iter()
        .filter(|record| {
            matches!(
                record,
                dekopon_test_support::Record::Span {
                    name: "gateway.participant.lookup",
                    ..
                }
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(lookups.len(), 1);
    assert_eq!(lookups[0].parent(), Some("gateway.session"));
    assert_eq!(
        lookups[0].field("turn.owner"),
        Some(first.subject.name().canonical()).as_deref()
    );
    assert_eq!(
        lookups[0].field("subject"),
        Some(speaker(8, "").subject.name().canonical()).as_deref()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_and_empty_participant_legs_never_expose_their_messages_or_assets() {
    for refused in [
        ResponseEnvelope::session_refused(&SessionRefusal::Other),
        ResponseEnvelope::chat_capabilities(
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
            Some("ana".parse().unwrap()),
        ),
    ] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let (broker, mut observed) = stub_broker(
            directory.path(),
            vec![
                listing("asker", true),
                refused,
                ResponseEnvelope::session_refused(&SessionRefusal::AgentDenied {
                    principal: "ana".parse().unwrap(),
                }),
                listing("asker", true),
            ],
        )
        .await;
        let models = InterruptibleModel::new([answer("final"), answer("next")]);
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        let driver = Arc::new(RecordingDriver::default());
        let mut route = shared_route();
        route.steering = crate::config::Steering::Boundary;
        let task = tokio::spawn(
            run_session(
                Arc::clone(&runner),
                route.clone(),
                speaker(9, "asker request"),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .with_current_subscriber(),
        );
        models.wait_until_entered().await;
        let mut refused = speaker(8, "untrusted participant secret");
        refused
            .assets
            .push(pending("refused-secret.png", "image/png", 12));
        run_session(
            Arc::clone(&runner),
            route.clone(),
            refused.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        runner.gate.enrich(Box::new(refused)).unwrap();
        models.release();
        finish(task).await;
        assert_eq!(models.requests(), 1);
        assert_eq!(
            driver.replies(),
            ["final", crate::session::UNAUTHORIZED_REPLY]
        );
        run_session(
            Arc::clone(&runner),
            route,
            speaker(9, "next turn"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(capability_listings(&mut observed), 4);
        let admissions = capture.events_where(
            "dekopon_gatewayd::audit",
            &[
                ("audit.event", "gateway.admission"),
                ("outcome", "unauthorized"),
            ],
        );
        assert_eq!(admissions.len(), 1);
        for (_, text) in models.prompt(1) {
            assert!(!text.contains("untrusted participant secret"));
            assert!(!text.contains("refused-secret.png"));
        }
        for record in capture.events_where(
            "dekopon_agent::audit",
            &[("audit.event", "agent.model.prompt")],
        ) {
            let transcript = record.field("messages").expect("model prompt transcript");
            assert!(!transcript.contains("untrusted participant secret"));
            assert!(!transcript.contains("refused-secret.png"));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_ninth_participant_gets_an_independent_turn_and_handle() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let responses = (1..=9)
        .map(|index| listing(&format!("person{index}"), true))
        .collect();
    let (broker, mut observed) = stub_broker(directory.path(), responses).await;
    let models = InterruptibleModel::new([answer("draft"), answer("final"), answer("ninth")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let route = shared_route();
    let task = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            route.clone(),
            speaker(1, "owner"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    );
    models.wait_until_entered().await;
    for index in 2..=9 {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            speaker(index, &format!("text from {index}")),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    models.release();
    finish(task).await;
    let prompt = models.prompt(1);
    assert!(
        prompt
            .iter()
            .any(|(_, text)| text.contains("person8, handle p8") && text.contains("text from 8"))
    );
    assert!(!prompt.iter().any(|(_, text)| text.contains("text from 9")));
    assert!(
        models
            .prompt(2)
            .iter()
            .any(|(_, text)| text.contains("person9, handle p1") && text.contains("text from 9"))
    );
    assert_eq!(driver.replies(), ["draft\n\nfinal", "ninth"]);
    assert_eq!(capability_listings(&mut observed), 9);
    assert!(
        !capture
            .events_where(
                "dekopon_gatewayd::audit",
                &[("busy.cause", "participant-limit")]
            )
            .is_empty()
    );
}

#[test]
fn mapping_resolution_alone_never_authorizes_a_waiting_speaker() {
    for mapped in [true, false] {
        let (capture, _guard) = capture_spans();
        let asker_receipt = tracing::info_span!(parent: None, "gateway.asker.receipt");
        let session = tracing::info_span!(parent: &asker_receipt, "gateway.session");
        let queued_receipt = tracing::info_span!(parent: None, "gateway.queued.receipt");
        let gate = SessionGate::new(1);
        let route = shared_route();
        let mut first = speaker(9, "first");
        first.receive_span = asker_receipt;
        let key = (first.transport.clone(), first.conversation.key());
        let Admit::Admitted(admission, _, _) =
            gate.admit(&route, first, Dispositions::new(Vec::new()))
        else {
            panic!("first admitted")
        };
        let mut second = speaker(8, "second");
        second.receive_span = queued_receipt;
        assert!(matches!(
            gate.admit(&route, second, Dispositions::new(Vec::new())),
            Admit::Queued
        ));
        session.in_scope(|| gate.resolve_mapping(&key, &admission.cancellation(), mapped));
        let admissions = capture.events_where(
            "dekopon_gatewayd::audit",
            &[("audit.event", "gateway.admission"), ("outcome", "queued")],
        );
        assert_eq!(admissions.len(), 1);
        assert_eq!(admissions[0].parent(), Some("gateway.queued.receipt"));
        assert!(gate.take_steers(&key).is_empty());
        assert!(admission.next_or_release().is_some());
    }
}

#[test]
fn github_transport_never_steers_even_with_a_native_message_id_on_a_mapped_route() {
    let gate = SessionGate::new(1);
    let route = shared_route();
    let first = speaker(9, "first");
    let key = (first.transport.clone(), first.conversation.key());
    let Admit::Admitted(admission, _, _) = gate.admit(&route, first, Dispositions::new(Vec::new()))
    else {
        panic!("first admitted")
    };
    gate.resolve_mapping(&key, &admission.cancellation(), true);
    let mut incoming = speaker(8, "github event");
    incoming.transport_kind = dekopon_broker_protocol::ChatTransportKind::Github;
    assert!(matches!(
        gate.admit(&route, incoming, Dispositions::new(Vec::new())),
        Admit::Queued
    ));
    assert!(gate.take_steers(&key).is_empty());
    assert!(admission.next_or_release().is_some());
}

#[test]
fn other_senders_wait_in_direct_messages_and_mapped_threads_until_authorized() {
    for direct in [true, false] {
        let gate = SessionGate::new(1);
        let route = shared_route();
        let mut first = speaker(9, "first");
        let mut second = speaker(8, "second");
        if direct {
            first.conversation.kind = ConversationKind::DirectMessage;
            second.conversation.kind = ConversationKind::DirectMessage;
        }
        let key = (first.transport.clone(), first.conversation.key());
        let Admit::Admitted(admission, _, _) =
            gate.admit(&route, first, Dispositions::new(Vec::new()))
        else {
            panic!("first admitted")
        };
        gate.resolve_mapping(&key, &admission.cancellation(), true);
        let admitted = gate.admit(&route, second, Dispositions::new(Vec::new()));
        assert!(matches!(admitted, Admit::Queued));
        assert!(gate.take_steers(&key).is_empty());
        assert!(admission.next_or_release().is_some());
    }
}

#[test]
fn an_asker_never_interrupts_past_a_waiting_participant() {
    let gate = SessionGate::new(1);
    let route = shared_route();
    let first = speaker(9, "first");
    let key = (first.transport.clone(), first.conversation.key());
    let Admit::Admitted(admission, _, _) = gate.admit(&route, first, Dispositions::new(Vec::new()))
    else {
        panic!("first admitted")
    };
    let cancellation = admission.cancellation();
    let model = cancellation.model_watch();
    gate.resolve_mapping(&key, &cancellation, true);
    assert!(matches!(
        gate.admit(
            &route,
            speaker(8, "other participant"),
            Dispositions::new(Vec::new())
        ),
        Admit::Queued
    ));
    assert!(!*model.borrow());
    let mut github = speaker(9, "same subject Github");
    github.transport_kind = dekopon_broker_protocol::ChatTransportKind::Github;
    assert!(matches!(
        gate.admit(&route, github, Dispositions::new(Vec::new())),
        Admit::Queued
    ));
    assert!(!*model.borrow());
    assert!(matches!(
        gate.admit(
            &route,
            speaker(9, "asker steer"),
            Dispositions::new(Vec::new())
        ),
        Admit::Queued
    ));
    assert!(!*model.borrow());
    assert!(!cancellation.is_cancelled());
}

#[tokio::test(flavor = "multi_thread")]
async fn final_step_leftovers_never_fold_an_unchecked_participant_into_another_subject() {
    for third_authorized in [false, true] {
        let directory = temporary();
        let third = if third_authorized {
            listing("carol", true)
        } else {
            ResponseEnvelope::session_refused(&SessionRefusal::Other)
        };
        let (broker, mut observed) = stub_broker(
            directory.path(),
            vec![listing("asker", true), listing("ana", true), third],
        )
        .await;
        let mut answers = vec![answer("owner final"), answer("participant final")];
        if third_authorized {
            answers.push(answer("third final"));
        }
        let models = InterruptibleModel::new(answers);
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        let driver = Arc::new(RecordingDriver::default());
        let mut route = shared_route();
        route.limits.max_steps = 1;
        let task = tokio::spawn(run_session(
            Arc::clone(&runner),
            route.clone(),
            speaker(9, "asker request"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        models.wait_until_entered().await;
        for (index, text) in [
            (8, "authorized participant text"),
            (7, "unchecked participant marker"),
        ] {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                speaker(index, text),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        models.release();
        finish(task).await;
        assert_eq!(models.requests(), if third_authorized { 3 } else { 2 });
        let requests = std::iter::from_fn(|| observed.try_recv().ok()).collect::<Vec<_>>();
        assert_eq!(requests.len(), 3);
        for (request, subject) in requests.iter().zip([9, 8, 7]) {
            let BrokerRequest::Capabilities {
                attestation: Some(claim),
                ..
            } = &request.request
            else {
                panic!("each leftover must get its own capability lookup");
            };
            assert_eq!(claim.subjects, speaker(subject, "").subject);
        }
        assert!(models.prompt(1).iter().any(|(role, text)| role == "user"
            && text.starts_with("[gateway: authenticated participant: ana, handle p1]\n")
            && text.contains("authorized participant text")));
        assert!(
            !models
                .prompt(1)
                .iter()
                .any(|(_, text)| text.contains("unchecked participant marker"))
        );
        if third_authorized {
            assert!(models.prompt(2).iter().any(|(role, text)| role == "user"
                && text.starts_with("[gateway: authenticated participant: carol, handle p1]\n")
                && text.contains("unchecked participant marker")));
            assert_eq!(
                driver.replies(),
                ["owner final", "participant final", "third final"]
            );
        } else {
            assert_eq!(
                driver.replies(),
                [
                    "owner final",
                    "participant final",
                    crate::session::UNAUTHORIZED_REPLY
                ]
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scripts_select_only_current_participant_legs_and_default_to_the_asker() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let rendered = || rendered("", "", 0);
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            listing("asker", true),
            listing("ana", true),
            rendered(),
            rendered(),
            rendered(),
            rendered(),
            listing("ana", true),
            rendered(),
        ],
    )
    .await;
    let mut selected = script_call("probe first; probe second");
    selected.tool_calls[0].function.arguments =
        json!({"command": "probe first; probe second", "as": "p2"}).to_string();
    let mut unknown = script_call("probe must-not-run");
    unknown.tool_calls[0].function.arguments =
        json!({"command": "probe must-not-run", "as": "p9"}).to_string();
    let mut explicit_asker = script_call("probe explicit-asker");
    explicit_asker.tool_calls[0].function.arguments =
        json!({"command": "probe explicit-asker", "as": "p1"}).to_string();
    let mut background = script_call("probe background & wait");
    background.tool_calls[0].function.arguments =
        json!({"command":"probe background & wait", "as":"p2"}).to_string();
    let models = InterruptibleModel::new([
        answer("draft"),
        selected,
        unknown,
        script_call("probe default-asker"),
        explicit_asker,
        background,
        answer("done"),
    ]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let mut route = shared_route();
    route.limits.max_steps = 8;
    route.background_job_max_runtime = Duration::from_secs(5);
    let task = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            route.clone(),
            speaker(9, "asker request"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    );
    models.wait_until_entered().await;
    run_session(
        Arc::clone(&runner),
        route,
        speaker(8, "Ana asks for herself"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    models.release();
    finish(task).await;
    assert!(models.prompt(1).iter().any(|(_, text)| {
        text.starts_with("[gateway: authenticated participant: asker, handle p1]\n")
    }));
    assert!(models.prompt(1).iter().any(|(_, text)| {
        text.starts_with("[gateway: authenticated participant: ana, handle p2]\n")
    }));
    assert!(
        models
            .prompt(3)
            .iter()
            .any(|(role, text)| role == "tool" && text.contains("Unknown participant handle"))
    );
    assert!(models.prompt(1).iter().any(|(role, text)| role == "system"
        && text.contains("Others' text is context")
        && text.contains("Do not ask clarifying questions about attribution")));
    let requests = std::iter::from_fn(|| observed.try_recv().ok()).collect::<Vec<_>>();
    let runs = requests
        .iter()
        .filter_map(|request| {
            if let BrokerRequest::Run {
                attestation: Some(claim),
                word,
                argv,
                ..
            } = &request.request
            {
                Some((claim, word, argv))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(
        requests.len(),
        8,
        "three lookups and five command words; unknown handle sends nothing"
    );
    assert_eq!(runs.len(), 5);
    for ((claim, word, _), (subject, handle)) in
        runs.iter()
            .zip([(8, "p2"), (8, "p2"), (9, "p1"), (9, "p1"), (8, "p2")])
    {
        assert_eq!(word.as_str(), "probe");
        assert_eq!(claim.subjects, speaker(subject, "").subject);
        let scope = claim.scope.as_ref().unwrap();
        assert_eq!(scope.participant.as_deref(), Some(handle));
        assert_eq!(
            scope.delivery,
            Some(DeliveryIdentity::new(format!("1700000000.{subject:06}")))
        );
    }
    assert_eq!(
        runs[4].0.scope.as_ref().unwrap().trigger,
        dekopon_broker_protocol::Trigger::Job
    );

    let commands = capture
        .records()
        .into_iter()
        .filter(|record| {
            matches!(
                record,
                dekopon_test_support::Record::Span {
                    name: "shell.command",
                    ..
                }
            ) && record.field("shell.command.name").is_some()
        })
        .collect::<Vec<_>>();
    let handles = commands
        .iter()
        .map(|record| record.field("participant.handle"))
        .collect::<Vec<_>>();
    assert_eq!(handles.len(), 6);
    assert_eq!(handles.iter().filter(|h| **h == Some("p2")).count(), 4);
    assert_eq!(handles.iter().filter(|h| **h == Some("p1")).count(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_agent_hears_which_jobs_a_joined_participant_stopped() {
    let nested = "{ sleep 3600 & sleep 3600; } &";
    let remembered = r#"job 1 ("{ sleep 3600 & sleep 3600; }"), job 2 ("sleep 3600")"#;
    for (by, remembers, named) in [
        (StopBy::Button, true, remembered),
        (StopBy::Word, true, remembered),
        (StopBy::Word, false, "job 1, job 2"),
    ] {
        let directory = temporary();
        let mut replies = vec![listing("asker", true)];
        replies.extend((0..4).map(|_| listing("ana", true)));
        let (broker, _observed) = stub_broker(directory.path(), replies).await;
        let mut start = script_call(nested);
        start.tool_calls[0].function.arguments =
            json!({ "command": nested, "as": "p2" }).to_string();
        let models = InterruptibleModel::new([
            answer("draft"),
            start,
            answer("I'll tell you when it's done."),
            answer("on it"),
        ]);
        let mut runner = Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&models)), 1))
            .expect("a fresh runner has one owner");
        runner.jobs = Arc::new(crate::jobs::Jobs::new(2, Arc::clone(&runner.thread_owner)));
        let runner = Arc::new(runner);
        let memory = if remembers {
            shared_route()
        } else {
            route(model_config())
        };
        let route = BoundRoute {
            transport: "scientist-slack".to_owned(),
            background_job_max_runtime: Duration::from_secs(3600),
            ..memory
        };
        let say = |inbound| {
            tokio::spawn(run_session(
                Arc::clone(&runner),
                route.clone(),
                inbound,
                Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
            ))
        };
        let turn = say(speaker(9, "asker request"));
        models.wait_until_entered().await;
        finish(say(speaker(8, "Ana asks for a job"))).await;
        models.release();
        finish(turn).await;
        let owner = crate::jobs::JobOwner::of(&speaker(8, ""));
        until(Duration::from_secs(10), || {
            runner.jobs.list(&owner).len() == 2
        })
        .await;

        let routes = job_routes(directory.path(), None).await;
        let mut dispatcher = Dispatcher::new(&runner, &routes);
        match by {
            StopBy::Button => dispatcher.press_stop(&CancelRequest::of(&speaker(8, ""))),
            StopBy::Word => dispatcher.dispatch(&["stop".to_owned()], speaker(8, "stop")),
        }
        until(Duration::from_secs(5), || runner.jobs.free_permits() == 2).await;

        finish(say(speaker(8, "go on"))).await;
        let heard = models.prompt(3).pop().unwrap().1;
        assert!(
            heard.contains(&format!("[gateway: the person stopped {named}.")),
            "{by:?}, memory {remembers}: {heard}"
        );
    }
}

#[tokio::test]
async fn unmapped_route_call_with_as_runs_as_the_asker_and_exits_zero() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![listing("asker", false), rendered("asker output", "", 0)],
    )
    .await;
    let mut selected = script_call("probe asker");
    selected.tool_calls[0].function.arguments =
        json!({"command": "probe asker", "as": "p9"}).to_string();
    let models = ModelScript::new([selected, answer("done")]);
    run_session(
        runner(broker, Arc::clone(&models), 1),
        shared_route(),
        speaker(9, "request"),
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(models.requests(), 2);
    assert!(
        models
            .prompt(1)
            .iter()
            .any(|(role, text)| role == "tool" && text == "asker output\n[exit code: 0]")
    );
    assert!(!models.prompt(1).iter().any(|(_, text)| text.starts_with("[gateway: authenticated participant: asker, handle")));
    assert!(matches!(
        observed.try_recv().expect("asker lookup").request,
        BrokerRequest::Capabilities { .. }
    ));
    let request = observed.try_recv().expect("asker command");
    let BrokerRequest::Run {
        attestation: Some(claim),
        ..
    } = request.request
    else {
        panic!("command expected")
    };
    assert_eq!(claim.subjects, speaker(9, "").subject);
    assert_eq!(claim.scope.unwrap().participant, None);
    assert!(observed.try_recv().is_err());
    assert!(
        capture
            .records()
            .iter()
            .any(
                |record| record.field("tool_call.ignored_arguments") == Some("as")
                    && matches!(
                        record,
                        dekopon_test_support::Record::Event { level: "INFO", .. }
                    )
                    && record.field("reason") == Some("unmapped-route")
                    && record.field("error").is_none()
            )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_participants_own_leg_says_whether_their_call_only_read() {
    const REPORT: &str = "Here is what happened.";
    for (asker, participant, replies) in [
        (EffectKind::LocalWrite, EffectKind::ReadOnly, &[][..]),
        (EffectKind::ReadOnly, EffectKind::LocalWrite, &[REPORT][..]),
    ] {
        let directory = temporary();
        let (broker, mut observed) = stub_broker(
            directory.path(),
            vec![
                listing_with("asker", true, asker),
                listing_with("ana", true, participant),
                upper_proposal("ana"),
            ],
        )
        .await;
        let mut selected = script_call("probe upper");
        selected.tool_calls[0].function.arguments =
            json!({"command": "probe upper", "as": "p2"}).to_string();
        let models = InterruptibleModel::new([
            script_call("true"),
            selected,
            decline_reply(),
            answer(REPORT),
        ]);
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        let driver = Arc::new(RecordingDriver::default());
        let run = |index| {
            let mut line = speaker(index, "which release?");
            line.addressed = Some(false);
            line.thread_continuation = Some(slack_thread_continuation(true));
            run_session(
                Arc::clone(&runner),
                shared_route(),
                line,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
        };
        let task = tokio::spawn(run(9));
        models.wait_until_entered().await;
        run(8).await;
        models.release();
        finish(task).await;
        let handles = std::iter::from_fn(|| observed.try_recv().ok())
            .filter_map(|request| {
                let BrokerRequest::Run { attestation, .. } = request.request else {
                    return None;
                };
                attestation?.scope?.participant
            })
            .collect::<Vec<_>>();
        assert_eq!(handles, ["p2"]);
        assert_eq!(driver.replies(), replies);
    }
}

async fn participant_broker(
    directory: &Path,
    stopped: tokio::sync::oneshot::Receiver<()>,
) -> (ResolvedBroker, tokio::task::JoinHandle<()>) {
    let policy = r#"
        @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("capability") permit(principal, action == Dekopon::Action::"cli-probe.upper", resource);
    "#;
    let config = json!({
        "providers": [dekopon_test_support::provider_fixture("cli-probe-provider.wasm")],
        "principals": {"asker":{"subjects":["drn:slack:user:t0123abc:u9xyz"]},
            "ana":{"subjects":["drn:slack:user:t0123abc:u8xyz"]}, "space":{"subjects":["drn:slack:channel:t0123abc:c0123abc"]}},
        "capabilities":{"cli-probe":{"constraints":{"timeoutMs":30000}, "capabilities":{"cli-probe.upper":{}}}}
    });
    start_chat_broker(directory, policy, config, stopped).await
}

#[tokio::test]
async fn participant_calls_in_one_exported_turn_have_distinct_invocations_and_decisions() {
    use opentelemetry::trace::TracerProvider as _;
    use tracing::Instrument as _;
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let _subscriber = tracing_subscriber::registry()
        .with(capture.clone())
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("participant-ids")))
        .set_default();
    let directory = temporary();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, broker_task) = participant_broker(directory.path(), stopped).await;
    let mut second = script_call("probe upper --text participant");
    second.tool_calls[0].function.arguments =
        json!({"command":"probe upper --text participant","as":"p2"}).to_string();
    let models = InterruptibleModel::new([
        answer("draft"),
        script_call("probe upper --text asker"),
        second,
        answer("done"),
    ]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let owner = Arc::clone(&runner.thread_owner);
    let driver = Arc::new(RecordingDriver::default());
    let mut route = shared_route();
    route.limits.max_steps = 6;
    let root = tracing::info_span!(parent: None, "gateway.participant-id-test");
    let task = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            route.clone(),
            speaker(9, "asker request"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .instrument(root)
        .with_current_subscriber(),
    );
    models.wait_until_entered().await;
    run_session(
        runner,
        route,
        speaker(8, "participant request"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    models.release();
    finish(task).await;
    owner.drain().await;
    stop.send(()).unwrap();
    finish(broker_task).await;
    provider.force_flush().unwrap();
    let decisions = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.decision"),
            ("decision.allowed", "true"),
        ],
    );
    assert_eq!(decisions.len(), 2);
    assert_eq!(
        decisions
            .iter()
            .map(|r| r.field("participant.handle"))
            .collect::<Vec<_>>(),
        [Some("p1"), Some("p2")]
    );
    let invocations = decisions
        .iter()
        .map(|r| r.field("invocation.id").unwrap())
        .collect::<Vec<_>>();
    let session_trace = exported
        .0
        .lock()
        .iter()
        .find(|s| s.name == "gateway.session")
        .unwrap()
        .span_context
        .trace_id()
        .to_string();
    assert!(invocations.iter().all(|id| id.starts_with(&session_trace)));
    assert_ne!(invocations[0], invocations[1]);
    let references = decisions
        .iter()
        .map(|r| {
            (
                r.field("decision.id").unwrap(),
                r.field("authorized.by").unwrap(),
                r.field("policy.digest").unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(references[0].1, references[1].1);
    assert_eq!(references[0].2, references[1].2);
    assert_ne!(references[0], references[1]);
    provider.shutdown().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn another_speakers_grant_cannot_authorize_a_pr_link_turn() {
    let fixture = SlackFollowFixture::with_pull_request_links(true).await;
    let socket = spawn_socket_mock(vec![
        events_envelope(
            "alice",
            channel_message(
                "u9xyz",
                "1700000000.000001",
                None,
                "https://github.com/acme/widget/pull/17",
            ),
        ),
        events_envelope(
            "bob",
            channel_message(
                "u8xyz",
                "1700000000.000002",
                Some("1700000000.000001"),
                "<@u0botbot> use my additional reverse grant",
            ),
        ),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base).with_generation(fixture.generation.clone());
    transport.connect().await.unwrap();
    let first = next_message(&mut transport).await;
    let other = next_message(&mut transport).await;
    let proposal = || invoked("cli-probe.reverse", json!({"text":"bob-only"}));
    let (broker, mut observed) = stub_broker(
        fixture.directory.path(),
        vec![
            listing("alice", true),
            refused_command("dekopon-shell: probe: cli-probe.reverse isn't granted in this chat. Granted here: cli-probe.upper. `probe --help` shows command syntax.\n"),
            ResponseEnvelope::chat_capabilities(
                vec![
                    capability("cli-probe.upper"),
                    capability("cli-probe.reverse"),
                ],
                vec!["probe".into()],
                BTreeMap::new(),
                Some("bob".parse().unwrap()),
)
            .with_space(Some(vec![
                "cli-probe.upper".parse().unwrap(),
                "cli-probe.reverse".parse().unwrap(),
            ])),
            proposal(),
            ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
        ],
    )
    .await;
    let mut selected = script_call("probe reverse --text bob-only");
    selected.tool_calls[0].function.arguments =
        json!({"command":"probe reverse --text bob-only","as":"p2"}).to_string();
    let models = InterruptibleModel::new([
        selected,
        script_call("probe reverse --text bob-only"),
        answer("Alice's review finished."),
        script_call("probe reverse --text bob-only"),
        answer("Bob's separate turn finished."),
    ]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let route = fixture.routes.route(&first).unwrap().clone();
    let task = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        first.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    models.wait_until_entered().await;
    let initial = observed.recv().await.unwrap();
    assert!(
        matches!(initial.request,BrokerRequest::Capabilities { attestation: Some(Attestation { subjects, .. }), .. } if subjects == first.subject)
    );
    run_session(
        Arc::clone(&runner),
        route,
        other.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert!(
        observed.try_recv().is_err(),
        "Bob opens no leg within Alice's PR-link turn"
    );
    models.release();
    finish(task).await;
    assert_eq!(
        driver.replies(),
        ["Alice's review finished.", "Bob's separate turn finished."]
    );
    assert!(
        models
            .prompt(1)
            .iter()
            .any(|(role, text)| role == "tool" && text.contains("Unknown participant handle"))
    );
    let requests = std::iter::from_fn(|| observed.try_recv().ok()).collect::<Vec<_>>();
    assert!(models.prompt(2).iter().any(|(role, text)| role == "tool"
        && text.contains("cli-probe.reverse")
        && text.contains("isn't granted in this chat")));
    assert_eq!(requests.len(), 3);
    assert!(
        matches!(&requests[0].request,BrokerRequest::Run { attestation: Some(claim), .. } if claim.subjects == first.subject)
    );
    assert!(
        matches!(&requests[1].request,BrokerRequest::Capabilities { attestation: Some(claim), .. } if claim.subjects == other.subject)
    );
    assert!(
        matches!(&requests[2].request,BrokerRequest::Run { attestation: Some(claim), .. } if claim.subjects == other.subject)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_forward_reaches_a_mapped_thread_turn_through_the_participant_drain() {
    for flavor in [
        crate::config::Steering::Abort,
        crate::config::Steering::Boundary,
    ] {
        let turns = [script_call("printf ready"), answer("seen")];
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let (broker, _observed) = stub_broker(
            directory.path(),
            vec![listing("asker", true), listing("asker", true)],
        )
        .await;

        let models = InterruptibleModel::new(turns);
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        let driver = Arc::new(RecordingDriver::default());
        let mut route = shared_route();
        route.steering = flavor;
        route.limits.max_steps = 2;
        let first = speaker(9, "what is this?");
        let mut late = first.clone();
        late.text = "[quoted Slack forward — author: \"UORIGINAL\"; channel: \"CORIGINAL\"; time: \"1700000000.000100\"]\na quoted answer\n[/quoted Slack forward]".to_owned();
        late.control_text = Some(late.text.clone());
        late.assets = vec![pending("scene.png", "image/png", 24)];
        let task = tokio::spawn(
            run_session(
                Arc::clone(&runner),
                route,
                first,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .with_current_subscriber(),
        );
        models.wait_until_entered().await;

        runner
            .gate
            .enrich(Box::new(late))
            .expect("the mapped turn holds the message");
        models.release();
        finish(task).await;

        assert_eq!(driver.replies(), ["seen"], "{flavor:?}");
        assert_eq!(models.requests(), 2, "{flavor:?}");
        let prompt = models.prompt(1);
        let forwarded = prompt
            .iter()
            .filter(|(role, text)| role == "user" && text.contains("[quoted Slack forward"))
            .collect::<Vec<_>>();
        assert_eq!(forwarded.len(), 1, "{flavor:?}: {prompt:?}");
        assert!(
            prompt.iter().any(|(_, text)| text.contains("chat-asset:1")),
            "{flavor:?}: {prompt:?}"
        );
        assert!(
            capture
                .records()
                .iter()
                .all(|record| record.field("drop.reason") != Some("late-forward-unheld")),
            "{flavor:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_participants_late_forward_never_enters_another_senders_turn() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![listing("asker", true), listing("ana", true)],
    )
    .await;
    let models = InterruptibleModel::new([answer("final")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let route = shared_route();
    let first = speaker(9, "asker request");
    let task = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            route.clone(),
            first.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber(),
    );
    models.wait_until_entered().await;
    let ana = speaker(8, "Ana's request");
    let mut late = ana.clone();
    late.text = "[quoted Slack forward — author: \"UORIGINAL\"; channel: \"CORIGINAL\"; time: \"1700000000.000100\"]\na quoted answer\n[/quoted Slack forward]".to_owned();
    run_session(
        Arc::clone(&runner),
        route,
        ana.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    runner.gate.cancel(&CancelRequest {
        transport: first.transport.clone(),
        place: crate::transport::StopPlace::Conversation(first.conversation.clone()),
        subject: ana.subject.name().canonical().to_owned(),
        via: CancelVia::StopReply,
    });

    assert!(runner.gate.enrich(Box::new(late)).is_err());
    models.release();
    finish(task).await;
    assert_eq!(driver.replies(), ["final"]);
    assert!(
        (0..models.requests())
            .flat_map(|index| models.prompt(index))
            .all(|(_, text)| !text.contains("[quoted Slack forward"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_post_withdrawn_during_broker_lookup_never_enters_the_step() {
    let directory = temporary();
    let (broker, reached, release) = parked_broker(
        directory.path(),
        vec![listing("alice", true)],
        listing("bob", true),
    )
    .await;
    let models = InterruptibleModel::new([answer("finished")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let route = shared_route();
    let run = |message| {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    };
    let task = tokio::spawn(run(speaker(1, "first")));
    models.wait_until_entered().await;
    let second = speaker(2, "withdrawn");
    run(second.clone()).await;
    models.release();
    tokio::time::timeout(Duration::from_secs(10), reached.notified())
        .await
        .unwrap();
    let stop = runner.gate.cancel(&CancelRequest {
        transport: second.transport,
        place: crate::transport::StopPlace::Conversation(second.conversation),
        subject: second.subject.name().canonical(),
        via: CancelVia::StopReply,
    });
    release.notify_one();
    finish(task).await;
    assert!(!stop.dropped.is_empty());
    assert_eq!(stop.running, CancelOutcome::OtherSubject);
    assert_eq!(models.requests(), 1);
    assert_eq!(driver.replies(), ["finished"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_speaker_gets_ordinary_admission_including_a_silent_stranger_policy() {
    for (response, requests) in [
        (listing("bob", true), 3),
        (
            ResponseEnvelope::session_refused(&SessionRefusal::UnmappedSubject),
            2,
        ),
    ] {
        let directory = temporary();
        let (broker, mut observed) = stub_broker(
            directory.path(),
            vec![
                listing("alice", true),
                ResponseEnvelope::session_refused(&SessionRefusal::Other),
                response,
            ],
        )
        .await;
        let models = InterruptibleModel::new([
            script_call("printf ready"),
            answer("Done."),
            answer("Separate."),
        ]);
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        let driver = Arc::new(RecordingDriver::default());
        let mut route = shared_route();
        let first = speaker(1, "first request");
        route.indicators.insert(
            first.conversation.kind,
            Arc::new(ResolvedLiveness {
                strangers: crate::config::StrangerReply::Silent,
                ..ResolvedLiveness::default()
            }),
        );
        let run = |message| {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                message,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
        };
        let task = tokio::spawn(run(first));
        models.wait_until_entered().await;
        run(speaker(2, "second request")).await;
        models.release();
        finish(task).await;
        assert_eq!(capability_listings(&mut observed), 3);
        assert!(
            !models
                .prompt(1)
                .iter()
                .any(|(_, text)| text.contains("second request"))
        );
        assert_eq!(models.requests(), requests);
        if requests == 3 {
            assert!(models.prompt(2).iter().any(
                |(_, text)| text.contains("second request") && text.contains("bob, handle p1")
            ));
            assert_eq!(driver.replies(), ["Done.", "Separate."]);
        } else {
            assert_eq!(driver.replies(), ["Done."]);
        }
    }
}

async fn chat_action_broker(
    directory: &Path,
    policy: &str,
    stopped: tokio::sync::oneshot::Receiver<()>,
) -> (ResolvedBroker, tokio::task::JoinHandle<()>) {
    let actions = ["schedule-wake", "watch", "list-wakes", "cancel-wake", "ask"]
        .map(|action| (format!("gateway-actions.{action}"), json!({})));
    let policy = format!(
        r#"
        @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("probe") permit(principal, action == Dekopon::Action::"cli-probe.upper", resource);
        {policy}
        "#
    );
    let config = json!({
        "providers": [dekopon_test_support::provider_fixture("cli-probe-provider.wasm"),
            dekopon_test_support::provider_fixture("gateway-actions-provider.wasm")],
        "principals": {"asker": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]},
            "ana": {"subjects": ["drn:slack:user:t0123abc:u8xyz"]},
            "space": {"subjects": ["drn:slack:channel:t0123abc:c0123abc"]}},
        "capabilities": {
            "cli-probe": {"constraints": {"timeoutMs": 30000}, "capabilities": {"cli-probe.upper": {}}},
            "gateway-actions": {"constraints": {"timeoutMs": 30000},
                "capabilities": actions.into_iter().collect::<serde_json::Map<_, _>>()},
        }
    });
    start_chat_broker(directory, &policy, config, stopped).await
}

const EVERY_ACTION: &str = r#"@id("actions") permit(principal, action, resource == Dekopon::Provider::"gateway-actions");"#;

pub(super) fn command_as(handle: &str, command: &str) -> AssistantTurn {
    let mut call = script_call(command);
    call.tool_calls[0].function.arguments = json!({"command": command, "as": handle}).to_string();
    call
}

fn slack_speaker(index: usize, text: &str) -> InboundMessage {
    let mut inbound = speaker(index, text);
    inbound.liveness = Some(crate::transport::LivenessTarget::Slack {
        channel_id: "C0123ABC".into(),
        thread_ts: "1700000000.000001".into(),
        message_ts: format!("1700000000.{index:06}"),
        initiator_user_id: format!("U{index}XYZ"),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: inbound.conversation.key(),
    });
    inbound
}

async fn ana_joins_the_askers_turn(
    broker: ResolvedBroker,
    store: &Arc<crate::wake::WakeStore>,
    driver: Arc<dyn ChatDriver>,
    steps: Vec<AssistantTurn>,
) -> (Arc<InterruptibleModel>, Arc<SessionRunner>, BoundRoute) {
    let models = InterruptibleModel::new([answer("")].into_iter().chain(steps));
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let mut runner = Arc::into_inner(runner).unwrap();
    runner.wakes = Some(Arc::clone(store));
    let runner = Arc::new(runner);
    let mut route = shared_route();
    route.limits.max_steps = 8;
    let run = |message| {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver),
        )
        .with_current_subscriber()
    };
    let task = tokio::spawn(run(slack_speaker(9, "asker request")));
    models.wait_until_entered().await;
    run(slack_speaker(8, "Ana's request")).await;
    models.release();
    finish(task).await;
    (models, runner, route)
}

fn last_result(models: &InterruptibleModel, request: usize) -> String {
    models
        .prompt(request)
        .into_iter()
        .rfind(|(role, _)| role == "tool")
        .unwrap()
        .1
}

#[tokio::test(flavor = "multi_thread")]
async fn reminders_and_questions_are_authorized_by_the_grants_of_whoever_runs_them() {
    for (holder, holding, other) in [("ana", "p2", "p1"), ("asker", "p1", "p2")] {
        let directory = temporary();
        let store = super::wakes::wake_store(directory.path());
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let policy = format!(
            r#"@id("held") permit(principal, action, resource == Dekopon::Provider::"gateway-actions")
            when {{ principal == Dekopon::Principal::"{holder}" || principal == Dekopon::Principal::"space" }};"#
        );
        let (broker, service) = chat_action_broker(directory.path(), &policy, stopped).await;
        let http = spawn_http_mock(slack_handler(Vec::new()));
        let (models, ..) = ana_joins_the_askers_turn(
            broker,
            &store,
            slack(&http.base).driver(),
            vec![
                command_as(other, "wake at 'in 10m' 'refused note'"),
                command_as(other, "ask 'Which format?' Text JSON"),
                command_as(holding, "wake at 'in 10m' 'held note'"),
                answer("done"),
            ],
        )
        .await;
        stop.send(()).unwrap();
        finish(service).await;
        for (request, action) in [(2, "schedule-wake"), (3, "ask")] {
            assert_eq!(
                last_result(&models, request),
                format!(
                    "Not authorized: gateway-actions.{action}. Report this in your reply.\n[exit code: 126]"
                ),
                "{holder} holds the grant"
            );
        }
        let set = last_result(&models, 4);
        assert!(set.ends_with("[exit code: 0]"), "{holder}: {set}");
        let rows = super::wakes::stored_wakes(&store);
        assert_eq!(rows.len(), 1, "{holder}: {rows:?}");
        assert_eq!(rows[0]["note"], "held note");
        assert_eq!(
            rows[0]["anchor"]["subject"],
            "drn:slack:channel:t0123abc:c0123abc"
        );
    }
}

#[tokio::test]
async fn a_participants_watch_is_first_checked_under_their_access_and_belongs_to_the_channel() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let store = super::wakes::wake_store(directory.path());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, service) = chat_action_broker(directory.path(), EVERY_ACTION, stopped).await;
    let (models, ..) = ana_joins_the_askers_turn(
        broker,
        &store,
        Arc::new(RecordingDriver::default()),
        vec![
            command_as(
                "p2",
                "wake when 'probe upper --text first; exit 1' --every 5m --for 1h report",
            ),
            answer("done"),
        ],
    )
    .await;
    stop.send(()).unwrap();
    finish(service).await;
    let rows = super::wakes::stored_wakes(&store);
    assert_eq!(rows.len(), 1, "{}", last_result(&models, 2));
    assert_eq!(
        rows[0]["anchor"]["subject"],
        "drn:slack:channel:t0123abc:c0123abc"
    );
    let checks = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.decision"),
            ("decision.point", "invocation"),
            ("capability.id", "cli-probe.upper"),
        ],
    );
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].field("turn.started_by"), Some("probe"));
    assert_eq!(checks[0].field("principal"), Some("ana"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_participant_lists_and_cancels_the_channels_reminders() {
    let directory = temporary();
    let store = super::wakes::wake_store(directory.path());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, service) = chat_action_broker(directory.path(), EVERY_ACTION, stopped).await;
    let (models, ..) = ana_joins_the_askers_turn(
        broker,
        &store,
        Arc::new(RecordingDriver::default()),
        vec![
            command_as("p1", "wake at 'in 10m' 'set by the asker'"),
            command_as("p2", "wake list"),
            command_as("p2", "wake cancel 1"),
            answer("done"),
        ],
    )
    .await;
    stop.send(()).unwrap();
    finish(service).await;
    let listed = last_result(&models, 3);
    assert!(
        listed.contains("wake 1:") && listed.contains("set by the asker"),
        "{listed}"
    );
    assert_eq!(last_result(&models, 4), "Cancelled wake 1.\n[exit code: 0]");
    assert!(super::wakes::stored_wakes(&store).is_empty());
}

fn press_frame(user: &str, post: &Value) -> Value {
    let button = &post["blocks"][1]["elements"][1];
    json!({
        "type": "interactive",
        "envelope_id": format!("press-{user}"),
        "payload": {
            "type": "block_actions",
            "team": {"id": TEAM},
            "user": {"id": user},
            "channel": {"id": post["channel"]},
            "message": {"ts": "1700000000.000100", "thread_ts": post["thread_ts"], "user": BOT_USER},
            "actions": [{"action_id": button["action_id"], "value": button["value"],
                "action_ts": "1700000000.000200"}],
        },
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_participants_question_is_theirs_to_press_and_starts_their_turn() {
    for (handle, presser, bystander, name, request) in [
        ("p2", "U8XYZ", "U9XYZ", "ana", "Ana's request"),
        (
            "p1",
            "U9XYZ",
            "U8XYZ",
            "asker",
            "asker request\n\nAna's request",
        ),
    ] {
        let fixture = SlackFollowFixture::new().await;
        let directory = temporary();
        let store = super::wakes::wake_store(directory.path());
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let (broker, service) = chat_action_broker(directory.path(), EVERY_ACTION, stopped).await;
        let http = spawn_http_mock(slack_handler(Vec::new()));
        let driver = slack(&http.base).driver();
        let mut batch = command_as(handle, "ask 'Which format?' Text JSON");
        for (index, second) in ["p1", "p2"].into_iter().enumerate() {
            let mut call = command_as(second, "ask 'A second question?' Yes No")
                .tool_calls
                .remove(0);
            call.id = format!("second-{index}").into();
            batch.tool_calls.push(call);
        }
        let (models, runner, route) = ana_joins_the_askers_turn(
            broker,
            &store,
            Arc::clone(&driver),
            vec![batch, answer("resumed")],
        )
        .await;
        let posts = http
            .calls()
            .into_iter()
            .filter(|(path, body)| {
                path == "/api/chat.postMessage" && body.contains("dekopon-answer-")
            })
            .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(posts.len(), 1, "one question a turn");
        assert_eq!(posts[0]["blocks"][0]["text"]["text"], "Which format?");

        let socket = spawn_socket_mock(vec![
            press_frame(bystander, &posts[0]),
            press_frame(presser, &posts[0]),
        ]);
        let presses = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack(&presses.base);
        transport.connect().await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(5), transport.next())
            .await
            .unwrap()
            .unwrap();
        let crate::transport::TransportEvent::Question(press) = event else {
            panic!("the presser's press")
        };
        let resumed = driver
            .slack()
            .unwrap()
            .answer_question(*press, &fixture.routes)
            .expect("the press is taken")
            .message
            .expect("the press starts a turn");
        assert_eq!(
            resumed.subject.name().canonical(),
            format!("drn:slack:user:t0123abc:{}", presser.to_lowercase())
        );
        assert!(
            resumed
                .text
                .ends_with(&format!("Selected: JSON\nOriginal request:\n{request}")),
            "{}",
            resumed.text
        );
        run_session(runner, route, resumed, driver).await;
        stop.send(()).unwrap();
        finish(service).await;
        let opening = models.prompt(2).pop().unwrap().1;
        assert!(
            opening.contains(&format!("authenticated participant: {name}, handle p1")),
            "{opening}"
        );
    }
}
