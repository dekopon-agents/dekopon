use super::*;
use crate::{collection::Dispositions, session::Admit};

const PR: &str = "https://github.com/acme/widget/pull/17";

#[tokio::test(start_paused = true)]
async fn an_unmapped_posters_ambient_pr_link_is_traced_silently_and_leaves_the_mention_reply_slot()
{
    native_join(refused_ambient_link_then_mention(
        dekopon_broker_protocol::SessionRefusal::UnmappedSubject,
        "unmapped-subject",
        crate::session::DEFAULT_STRANGER_REPLY,
    ))
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_agent_denied_posters_ambient_pr_link_is_traced_silently_but_its_mention_is_answered() {
    native_join(refused_ambient_link_then_mention(
        dekopon_broker_protocol::SessionRefusal::AgentDenied {
            principal: "simon".parse().unwrap(),
        },
        "agent-denied",
        "You don't have access to this agent. Rules are rules, and I don't write them.",
    ))
    .await;
}

async fn refused_ambient_link_then_mention(
    refusal: dekopon_broker_protocol::SessionRefusal,
    reason: &str,
    reply: &str,
) {
    for experience in [SlackExperience::Classic, SlackExperience::Agent] {
        let (capture, _guard) = capture_spans();
        let fixture = SlackFollowFixture::with_pull_request_links(true).await;
        let socket = spawn_socket_mock(vec![
            events_envelope(
                "ambient",
                channel_message("u9xyz", "1700000000.000001", None, PR),
            ),
            events_envelope(
                "mention",
                channel_message(
                    "u9xyz",
                    "1700000000.000002",
                    None,
                    &format!("<@{BOT_USER}> {PR}"),
                ),
            ),
        ]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack_with(&http.base, experience, LivenessConfig::default())
            .with_generation(fixture.generation.clone());
        transport.connect().await.unwrap();
        let ambient = next_message(&mut transport).await;
        let mentioned = next_message(&mut transport).await;
        assert!(ambient.trigger_instructions.is_some());
        assert!(mentioned.trigger_instructions.is_none());
        assert_eq!(ambient.subject, mentioned.subject);
        let (broker, mut observed) = stub_broker(
            fixture.directory.path(),
            vec![
                ResponseEnvelope::session_refused(&refusal),
                ResponseEnvelope::session_refused(&refusal),
            ],
        )
        .await;
        let models = ModelScript::forbidden();
        let running = runner(broker, Arc::clone(&models), 4);
        let driver = transport.driver();
        let before = http.calls();
        let turn_started = tokio::time::Instant::now();
        run_session(
            Arc::clone(&running),
            fixture.routes.route(&ambient).unwrap().clone(),
            ambient,
            Arc::clone(&driver),
        )
        .await;
        assert_eq!(http.calls(), before);
        let rejections =
            capture.events_where("dekopon_gatewayd", &[("event", "gateway_session_rejected")]);
        assert_eq!(rejections.len(), 1);
        assert_eq!(
            rejections[0].field("message"),
            Some("gateway.session.rejected")
        );
        assert_eq!(rejections[0].field("reason"), Some(reason));
        assert_eq!(
            rejections[0].field("admission.trigger"),
            Some("message-trigger")
        );
        assert_eq!(
            rejections[0].field("audit.event"),
            (reason == "unmapped-subject").then_some("gateway.session.rejected")
        );
        run_session(
            running,
            fixture.routes.route(&mentioned).unwrap().clone(),
            mentioned,
            driver,
        )
        .await;
        assert_eq!(tokio::time::Instant::now(), turn_started);
        let posts: Vec<Value> = http
            .calls()
            .iter()
            .filter(|(path, _)| path == "/api/chat.postMessage")
            .map(|(_, body)| serde_json::from_str(body).unwrap())
            .collect();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0]["thread_ts"], "1700000000.000002");
        assert_eq!(posts[0]["text"], reply);
        let rejections =
            capture.events_where("dekopon_gatewayd", &[("event", "gateway_session_rejected")]);
        assert_eq!(rejections.len(), 2);
        assert_eq!(rejections[1].field("admission.trigger"), None);
        assert_eq!(models.requests(), 0);
        for _ in 0..2 {
            assert!(matches!(
                observed.try_recv().unwrap().request,
                BrokerRequest::Capabilities { .. }
            ));
        }
        assert!(observed.try_recv().is_err());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_configured_unaddressed_human_channel_matches_are_admitted() {
    for keyed in [false, true] {
        for experience in [SlackExperience::Classic, SlackExperience::Agent] {
            let fixture = SlackFollowFixture::with_pull_request_links(keyed).await;
            let mut bot = channel_message("u9xyz", "1700000000.000002", None, PR);
            bot["bot_id"] = json!("BOTHER");
            let mut edit = channel_message("u9xyz", "1700000000.000003", None, PR);
            edit["subtype"] = json!("message_changed");
            let mut dm = channel_message("u9xyz", "1700000000.000006", None, PR);
            dm["channel_type"] = json!("im");
            dm["channel"] = json!("d0123abc");
            let mut frames = vec![
                bot,
                edit,
                channel_message("u9xyz", "1700000000.000004", Some("1700000000.000001"), PR),
                channel_message(
                    "u9xyz",
                    "1700000000.000005",
                    None,
                    "https://github.com/acme/widget/issues/17",
                ),
                channel_message(
                    "u9xyz",
                    "1700000000.000009",
                    None,
                    "<https://github.com/acme/widget/issues/17|ordinary label>",
                ),
                dm,
            ];
            if !keyed {
                frames.push(channel_message("u9xyz", "1700000000.000007", None, PR));
            }
            frames.push(channel_message(
                "u9xyz",
                "1700000000.000008",
                None,
                &format!("<@{BOT_USER}> {PR}"),
            ));
            let socket = spawn_socket_mock(
                frames
                    .into_iter()
                    .enumerate()
                    .map(|(i, event)| events_envelope(&i.to_string(), event))
                    .collect(),
            );
            let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
            let mut transport = slack_with(&http.base, experience, LivenessConfig::default())
                .with_generation(fixture.generation.clone());
            transport.connect().await.unwrap();
            let reply = next_message(&mut transport).await;
            assert_eq!(
                reply.message_id,
                MessageId::Native("1700000000.000004".into())
            );
            assert_eq!(reply.addressed, Some(false));
            assert!(reply.trigger_instructions.is_none());
            let direct = next_message(&mut transport).await;
            assert_eq!(
                direct.message_id,
                MessageId::Native("1700000000.000006".into())
            );
            assert_eq!(direct.conversation.kind, ConversationKind::DirectMessage);
            assert!(direct.trigger_instructions.is_none());
            let mentioned = next_message(&mut transport).await;
            assert_eq!(
                mentioned.message_id,
                MessageId::Native("1700000000.000008".into())
            );
            assert_eq!(mentioned.addressed, Some(true));
            assert!(mentioned.trigger_instructions.is_none());
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ambient_pr_link_gains_no_forward_from_a_late_unfurl() {
    let fixture = SlackFollowFixture::with_pull_request_links(true).await;
    let mut unfurled = channel_message("u9xyz", "1700000000.000001", None, PR);
    unfurled["attachments"] = json!([{
        "is_msg_unfurl": true,
        "from_url": "https://example.slack.com/archives/CORIGINAL/p1700000000000100",
        "author_id": "UORIGINAL", "channel_id": "CORIGINAL", "ts": "1700000000.000100",
        "text": "a quoted answer",
    }]);
    let late = json!({
        "type": "message", "subtype": "message_changed",
        "channel": unfurled["channel"].clone(), "channel_type": "channel",
        "ts": "1700000000.000009", "message": unfurled,
    });
    let socket = spawn_socket_mock(vec![
        events_envelope(
            "ambient",
            channel_message("u9xyz", "1700000000.000001", None, PR),
        ),
        events_envelope("unfurl", late),
        events_envelope(
            "mention",
            channel_message(
                "u9xyz",
                "1700000000.000002",
                None,
                &format!("<@{BOT_USER}> {PR}"),
            ),
        ),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack_with(
        &http.base,
        SlackExperience::Agent,
        LivenessConfig::default(),
    )
    .with_generation(fixture.generation.clone());
    transport.connect().await.unwrap();
    let ambient = next_message(&mut transport).await;
    assert!(ambient.trigger_instructions.is_some());
    let next = next_message(&mut transport).await;
    assert_eq!(
        next.message_id,
        MessageId::Native("1700000000.000002".into())
    );
}

const STAY: &str = "dekopon-provider-follow.stay";

fn follow_listing() -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        vec![capability(STAY)],
        vec!["follow".into()],
        BTreeMap::new(),
        Some("poster".parse().unwrap()),
    )
}

#[tokio::test]
async fn trigger_starts_one_poster_authorized_turn_that_can_choose_to_follow() {
    for mapped in [false, true] {
        for experience in [SlackExperience::Classic, SlackExperience::Agent] {
            let (capture, _guard) = capture_spans();
            let fixture = SlackFollowFixture::with_pull_request_links(true).await;
            let event = channel_message(
                "u9xyz",
                "1700000000.000001",
                Some("1700000000.000001"),
                &format!("<{PR}|https://github.com/other/repo/pull/18> {PR}"),
            );
            let socket = spawn_socket_mock(vec![
                events_envelope("start", event.clone()),
                events_envelope("duplicate", event),
            ]);
            let fallback = slack_handler(vec![socket.url.clone()]);
            let http = spawn_http_mock(move |path, body| {
                if path == "/api/chat.postMessage" {
                    let posted: Value = serde_json::from_str(body).unwrap();
                    return json!({"ok": true, "channel": posted["channel"], "ts": "1700000000.000100"});
                }
                fallback(path, body)
            });
            let mut transport = slack_with(&http.base, experience, LivenessConfig::default())
                .with_generation(fixture.generation.clone());
            transport.connect().await.unwrap();
            let inbound = next_message(&mut transport).await;
            assert_eq!(inbound.addressed, Some(false));
            assert_eq!(
                inbound.subject,
                dekopon_core::AttestedSubject::one(Subject::slack_user(TEAM, "u9xyz").unwrap())
                    .expect("one-form subject")
            );
            assert!(
                inbound
                    .trigger_instructions
                    .as_ref()
                    .unwrap()
                    .instructions()
                    .contains("Review the linked PR.")
            );
            assert!(
                matches!(&inbound.reply, ReplyTarget::Slack { thread_ts: Some(root), .. } if root == "1700000000.000001")
            );
            let mut broker = dekopon_test_support::BrokerFixture::answering(
                fixture.directory.path(),
                [
                    follow_listing().with_space(mapped.then(|| vec![STAY.parse().unwrap()])),
                    invoked(STAY, json!({})),
                    ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
                ],
            );
            let models = ModelScript::new([
                script_call("follow stay"),
                answer("Reviewed: https://github.com/acme/widget/pull/17#pullrequestreview-1"),
            ]);
            let mut running = Arc::into_inner(runner(
                ResolvedBroker {
                    socket_path: broker.socket().to_path_buf(),
                    server_uid: crate::current_uid(),
                    frame: FrameLimits::default(),
                    connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
                },
                Arc::clone(&models),
                4,
            ))
            .unwrap();
            running.follow = Some(Arc::clone(&fixture.table));
            let driver = transport.driver();
            let gateway = crate::gateway::Gateway::new(
                Arc::new(running),
                Arc::clone(&fixture.routes),
                Arc::default(),
                Arc::new(BTreeMap::from([("scientist-slack".into(), driver)])),
                Arc::default(),
            );
            let mut sessions = tokio::task::JoinSet::new();
            gateway.dispatch(&mut sessions, inbound.clone());
            assert_eq!(sessions.len(), 1);
            tokio::time::timeout(Duration::from_secs(10), async {
                while let Some(result) = sessions.join_next().await {
                    result.unwrap();
                }
            })
            .await
            .unwrap();
            assert_eq!(models.requests(), 2);
            assert!(models.prompt(0).iter().any(|(role, text)| role == "system"
                && text.contains("message matched a route trigger")
                && text.contains("Review the linked PR.")));
            assert!(matches!(
                fixture.table.ticket(&fixture.key, SystemTime::now()),
                crate::follow::FollowTicket::Active { .. }
            ));
            let posts: Vec<Value> = {
                let calls = http.calls.lock();
                calls
                    .iter()
                    .filter(|(path, _)| path == "/api/chat.postMessage")
                    .map(|(_, body)| serde_json::from_str(body).unwrap())
                    .collect()
            };
            assert_eq!(posts.len(), 1);
            assert_eq!(posts[0]["thread_ts"], "1700000000.000001");
            assert_eq!(
                capture
                    .events_where(
                        "dekopon_gatewayd::audit",
                        &[
                            ("audit.event", "gateway.admission"),
                            ("admission.trigger", "message-trigger"),
                            ("outcome", "started")
                        ]
                    )
                    .len(),
                1
            );
            let request = broker.request().await;
            assert!(
                matches!(request.request, BrokerRequest::Capabilities { attestation: Some(Attestation { subjects, scope: Some(ref scope), .. }), .. } if subjects == inbound.subject && scope.trigger == dekopon_broker_protocol::Trigger::Message)
            );
            let runs = broker
                .recorded()
                .into_iter()
                .filter(|request| matches!(request.request, BrokerRequest::Run { .. }))
                .collect::<Vec<_>>();
            assert_eq!(runs.len(), 1);
            let BrokerRequest::Run {
                word,
                argv,
                attestation: Some(claim),
                ..
            } = &runs[0].request
            else {
                panic!("follow command expected")
            };
            assert_eq!(word, "follow");
            assert_eq!(argv, &[dekopon_broker_protocol::Arg::Text("stay".into())]);
            assert_eq!(claim.subjects, inbound.subject);
            assert_eq!(
                claim.scope.as_ref().unwrap().participant.as_deref(),
                mapped.then_some("p1")
            );
        }
    }
}

#[test]
fn other_speakers_stay_queued_before_and_after_trigger_mapping_resolves() {
    use crate::transport::slack::SlackTrigger;

    for resolved_first in [false, true] {
        for trigger in [
            SlackTrigger::Message("trigger".to_owned()),
            SlackTrigger::ThumbsUp("reviewer".parse().unwrap()),
        ] {
            let gate = SessionGate::new(1);
            let route = persistent_route(model_config(), window());
            let mut first = owned_slack_message(PR, false);
            first.trigger_instructions = Some(trigger);
            let key = (first.transport.clone(), first.conversation.key());
            let Admit::Admitted(admission, _, _) =
                gate.admit(&route, first, Dispositions::new(vec![]))
            else {
                panic!("expected a trigger turn")
            };
            if resolved_first {
                gate.resolve_mapping(&key, &admission.cancellation(), true);
            }
            let mut other = owned_slack_message("Bob asks", false);
            other.subject =
                dekopon_core::AttestedSubject::one(Subject::slack_user(TEAM, "u8other").unwrap())
                    .expect("one-form subject");
            assert!(matches!(
                gate.admit(&route, other.clone(), Dispositions::new(vec![])),
                Admit::Queued
            ));
            if !resolved_first {
                gate.resolve_mapping(&key, &admission.cancellation(), true);
            }
            assert!(gate.take_steers(&key).is_empty());
            let (_, next) = admission.next_or_release().unwrap();
            assert_eq!(next.message.subject, other.subject);
            assert!(next.message.trigger_instructions.is_none());
        }
    }
}
