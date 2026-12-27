use super::*;
use crate::routes::BoundRoute;
use crate::{
    collection::Dispositions,
    config::Steering,
    session::{Admit, MAILBOX_CAPACITY, MAX_INTERRUPTS, SessionAdmission},
};
use dekopon_agent::prompt::CancellationProbe;

fn admit(gate: &SessionGate, route: &BoundRoute, message: InboundMessage) -> Admit {
    let receipts = Dispositions::new(vec![message.receive_span.clone()]);
    gate.admit(route, message, receipts)
}

fn held(gate: &SessionGate, route: &BoundRoute) -> SessionAdmission {
    let Admit::Admitted(admission, _, receipts) = admit(gate, route, message("first")) else {
        panic!("first message must be admitted");
    };
    receipts.finish(crate::session::MessageOutcome::Answered);
    admission
}

#[test]
fn same_conversation_steers_even_when_every_permit_is_taken() {
    let gate = SessionGate::new(1);
    let mut route = route(model_config());
    for flavor in [Steering::Abort, Steering::Boundary] {
        route.steering = flavor;
        let admission = held(&gate, &route);
        let cancellation = admission.cancellation();
        let model = cancellation.model_watch();
        let session = cancellation.signal().watch();
        assert!(matches!(
            admit(&gate, &route, message("steer")),
            Admit::Steered
        ));
        assert_eq!(*model.borrow(), flavor == Steering::Abort);
        assert!(!*session.borrow(), "steering never cancels the broker leg");
        let key = (message("").transport, message("").conversation.key());
        assert_eq!(gate.take_steers(&key)[0].message().text, "steer");
        assert!(!*model.borrow(), "the drain rearms the model");
        assert!(matches!(
            admit(&gate, &route, message("stop drops this")),
            Admit::Steered
        ));
        let stopped = gate.cancel(&cancel(SUBJECT, CancelVia::StopReply));
        assert!(!stopped.dropped.is_empty());
        assert_eq!(stopped.running, CancelOutcome::Cancelled);
        assert!(gate.take_steers(&key).is_empty());
        assert!(*model.borrow(), "draining never clears a stop");
        assert!(*session.borrow());
        assert!(admission.next_or_release().is_none());
    }
}

#[test]
fn drained_steers_exhaust_the_abort_budget_but_a_followup_gets_a_fresh_budget() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let admission = held(&gate, &route);
    let cancellation = admission.cancellation();
    let model = cancellation.model_watch();
    let key = (message("").transport, message("").conversation.key());

    for index in 0..MAX_INTERRUPTS + 2 {
        assert!(matches!(
            admit(&gate, &route, message("steer")),
            Admit::Steered
        ));
        assert_eq!(*model.borrow(), index < MAX_INTERRUPTS);
        assert!(!cancellation.is_cancelled());
        assert_eq!(gate.take_steers(&key)[0].message().text, "steer");
        assert!(!*model.borrow());
    }

    assert!(matches!(
        admit(
            &gate,
            &route,
            message_from("drn:tel:number::999", "followup")
        ),
        Admit::Queued
    ));
    let (admission, _) = admission.next_or_release().expect("queued followup");
    let model = admission.cancellation().model_watch();
    assert!(matches!(
        admit(
            &gate,
            &route,
            message_from("drn:tel:number::999", "new steer")
        ),
        Admit::Steered
    ));
    assert!(*model.borrow());
    assert_eq!(gate.take_steers(&key)[0].message().text, "new steer");
    assert!(admission.next_or_release().is_none());
}

#[test]
fn the_item_past_capacity_is_full_counting_steers_and_followups_together() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let _held = held(&gate, &route);
    for index in 0..MAILBOX_CAPACITY {
        let result = if index % 2 == 0 {
            admit(&gate, &route, message("steer"))
        } else {
            admit(
                &gate,
                &route,
                message_from("drn:tel:number::999", "followup"),
            )
        };
        assert!(matches!(result, Admit::Steered | Admit::Queued));
    }
    assert!(matches!(
        admit(&gate, &route, message("overflow")),
        Admit::Full(_, _)
    ));
}

#[test]
fn stopping_a_queued_subject_preserves_the_holder_and_other_subjects() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let admission = held(&gate, &route);
    assert!(matches!(
        admit(
            &gate,
            &route,
            message_from("drn:tel:number::999", "discard")
        ),
        Admit::Queued
    ));
    assert!(matches!(
        admit(&gate, &route, message_from("drn:tel:number::888", "keep")),
        Admit::Queued
    ));
    let stopped = gate.cancel(&cancel("drn:tel:number::999", CancelVia::StopReply));
    assert!(!stopped.dropped.is_empty());
    assert_eq!(stopped.running, CancelOutcome::OtherSubject);
    assert!(!admission.cancellation().is_cancelled());
    let (admission, followup) = admission.next_or_release().expect("other sender survives");
    assert_eq!(
        followup.message.subject.name().canonical(),
        "drn:tel:number::888"
    );
    assert!(admission.next_or_release().is_none());
}

#[test]
fn a_followup_gets_fresh_cancellation_and_is_stopped_as_its_own_subject() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let admission = held(&gate, &route);
    assert!(matches!(
        admit(&gate, &route, message_from("drn:tel:number::999", "next")),
        Admit::Queued
    ));
    assert_eq!(
        gate.cancel(&cancel(SUBJECT, CancelVia::StopReply)).running,
        CancelOutcome::Cancelled
    );
    let (admission, followup) = admission.next_or_release().expect("followup");
    assert_eq!(followup.message.text, "next");
    assert!(!admission.cancellation().is_cancelled());
    assert!(!*admission.cancellation().model_watch().borrow());
    assert_eq!(
        gate.cancel(&cancel("drn:tel:number::999", CancelVia::StopReply))
            .running,
        CancelOutcome::Cancelled
    );
    assert!(admission.cancellation().is_cancelled());
    assert!(admission.next_or_release().is_none());
    drop(held(&gate, &route));
}

#[tokio::test(flavor = "multi_thread")]
async fn steers_and_queued_senders_are_acknowledged_only_on_their_own_targets() {
    for (seen, master_off, subject, post) in [
        (true, false, SUBJECT, Some(2)),
        (true, false, "drn:tel:number::999", Some(3)),
        (true, false, SUBJECT, None),
        (false, false, SUBJECT, Some(2)),
        (true, true, SUBJECT, Some(2)),
    ] {
        let directory = temporary();
        let listings = if subject == SUBJECT { 1 } else { 2 };
        let (broker, _observed) = stub_broker(
            directory.path(),
            (0..listings)
                .map(|_| {
                    ResponseEnvelope::capabilities(
                        vec![capability("cli-probe.upper")],
                        Vec::new(),
                        BTreeMap::new(),
                    )
                })
                .collect(),
        )
        .await;
        let model = BlockedModel::new("finished");
        let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 4);
        let driver = Arc::new(if seen && !master_off {
            RecordingDriver::default().with_steer_ack()
        } else {
            RecordingDriver::default().with_steer_ack().with_reaction()
        });
        let mut route = route(model_config());
        route.steering = Steering::Boundary;
        if !master_off {
            let mut config = document(directory.path());
            if seen {
                config["routes"][0]["indicators"] =
                    json!({"mode": "native", "reaction": {"seen": "on"}});
            }
            let config = load(directory.path(), &config)
                .await
                .expect("default gateway config resolves");
            let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning")))
                .expect("default route binds");
            route = routes
                .route(&message("first"))
                .expect("default route matches")
                .clone();
            route.steering = Steering::Boundary;
            let defaults = &route.indicators[&ConversationKind::DirectMessage].settings;
            if !seen {
                assert_eq!(defaults.mode, LivenessMode::Off);
                assert_eq!(defaults.working, WorkingReaction::Off);
                assert_eq!(defaults.seen, SeenReaction::Off);
            }
        }
        if master_off {
            let indicators = route
                .indicators
                .get_mut(&ConversationKind::DirectMessage)
                .expect("native fixture");
            let mut settings = indicators.settings;
            settings.mode = LivenessMode::Off;
            *indicators = Arc::new(ResolvedLiveness {
                settings,
                ..ResolvedLiveness::default()
            });
        }
        let mut first = message("first");
        first.liveness = Some(pretend_target(1));
        let held = tokio::spawn(run_session(
            Arc::clone(&runner),
            route.clone(),
            first,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        model.wait_until_entered().await;
        let mut next = message_from(subject, "next");
        next.liveness = post.map(pretend_target);
        run_session(
            runner,
            route,
            next,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        let expected = post
            .filter(|_| seen && !master_off)
            .map(|post| DriverCall::Seen {
                target: format!("fauxlack:acme:dev:None:m{post}"),
            })
            .into_iter()
            .collect::<Vec<_>>();
        assert_eq!(driver.calls(), expected);
        model.release();
        held.await.expect("holder and any follow-up finish");
    }
}

#[test]
fn leftover_steers_never_become_another_subjects_input() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let admission = held(&gate, &route);
    assert!(matches!(
        admit(&gate, &route, message("leftover")),
        Admit::Steered
    ));
    assert!(matches!(
        admit(&gate, &route, message_from("drn:tel:number::999", "other")),
        Admit::Queued
    ));
    let (admission, followup) = admission
        .next_or_release()
        .expect("original sender's leftover");
    assert_eq!(followup.message.subject.name().canonical(), SUBJECT);
    assert!(followup.message.text.contains("leftover"));
    assert!(!followup.message.text.contains("other"));
    let (admission, followup) = admission.next_or_release().expect("other sender next");
    assert_eq!(
        followup.message.subject.name().canonical(),
        "drn:tel:number::999"
    );
    assert_eq!(followup.message.text, "other");
    assert!(admission.next_or_release().is_none());
}

#[test]
fn running_turn_keeps_its_old_steering_after_route_publication() {
    let gate = SessionGate::new(1);
    let mut old = route(model_config());
    old.steering = Steering::Boundary;
    let admission = held(&gate, &old);
    let mut new_route = old.clone();
    new_route.steering = Steering::Abort;
    assert!(matches!(
        admit(&gate, &new_route, message("steer")),
        Admit::Steered
    ));
    assert!(
        !*admission.cancellation().model_watch().borrow(),
        "the old turn keeps boundary steering"
    );
    let key = (message("").transport, message("").conversation.key());
    assert_eq!(gate.take_steers(&key)[0].message().text, "steer");
}

#[test]
fn dequeued_speaker_uses_the_current_route_and_not_the_queued_route() {
    let gate = SessionGate::new(1);
    let old = route(model_config());
    let admission = held(&gate, &old);
    assert!(matches!(
        admit(&gate, &old, message_from("drn:tel:number::999", "next")),
        Admit::Queued
    ));
    let mut changed = old.clone();
    changed.steering = Steering::Abort;
    changed.route_index += 1;
    let (admission, followup) = admission
        .next_or_release_resolving(|_, _queued| Some(changed.clone()))
        .expect("queued turn is admitted under the new route");
    assert_eq!(followup.route.route_index, changed.route_index);
    assert_eq!(followup.route.steering, Steering::Abort);
    assert!(matches!(
        admit(
            &gate,
            &changed,
            message_from("drn:tel:number::999", "steer")
        ),
        Admit::Steered
    ));
    assert!(*admission.cancellation().model_watch().borrow());
}

#[test]
fn a_deleted_queued_route_disposes_its_receipt_without_starting_a_turn() {
    let (capture, _guard) = capture_spans();
    let gate = SessionGate::new(1);
    let old = route(model_config());
    let admission = held(&gate, &old);
    let queued = message_from("drn:tel:number::999", "orphan");
    assert!(matches!(admit(&gate, &old, queued), Admit::Queued));
    assert!(
        admission
            .next_or_release_resolving(|_, _queued| None)
            .is_none()
    );
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("event", "gateway_input_disposition"),
                    ("outcome", "route-lost")
                ]
            )
            .len(),
        1
    );
}

#[test]
fn folded_leftover_steers_carry_every_grouped_message_id() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let admission = held(&gate, &route);
    for id in ["n2", "n3", "n4"] {
        let steer = InboundMessage {
            message_id: MessageId::Native(id.to_owned()),
            ..message(id)
        };
        assert!(matches!(admit(&gate, &route, steer), Admit::Steered));
    }

    let (admission, followup) = admission.next_or_release().expect("the leftover steers");

    assert_eq!(
        followup.message.message_id,
        MessageId::Native("n2".to_owned())
    );
    let key = (message("").transport, message("").conversation.key());
    assert_eq!(gate.take_steers(&key).len(), 2);
    assert_eq!(gate.turn_ids_for_test(&key), ["n2", "n3", "n4"]);
    assert!(admission.next_or_release().is_none());
}

#[test]
fn thread_replies_and_their_late_forwards_steer_a_channel_opener() {
    let route = route(model_config());
    for user in ["u9xyz", "u2"] {
        let gate = SessionGate::new(1);
        let mut opener = owned_slack_message("first", false);
        opener.conversation.kind = ConversationKind::Channel;
        opener.message_id = MessageId::Native(opener.conversation.thread.clone().unwrap());
        let key = (opener.transport.clone(), opener.conversation.key());
        let Admit::Admitted(holder, _, _) = admit(&gate, &route, opener) else {
            panic!("channel opener admitted")
        };
        gate.resolve_mapping(&key, &holder.cancellation(), true);
        let mut reply = owned_slack_message("correction", false);
        reply.subject =
            dekopon_core::AttestedSubject::one(Subject::slack_user(TEAM, user).unwrap()).unwrap();
        let result = admit(&gate, &route, reply.clone());
        if user == "u2" {
            assert!(matches!(result, Admit::Queued));
            assert!(gate.take_steers(&key).is_empty());
            reply.text = "forward".into();
            gate.enrich(Box::new(reply)).unwrap();
            let (_admission, next) = holder.next_or_release().unwrap();
            assert_eq!(next.message.text, "correction");
            assert_eq!(gate.take_steers(&key)[0].message().text, "forward");
            continue;
        }
        assert!(matches!(result, Admit::Steered));
        assert_eq!(
            gate.take_steers(&key)[0].message().message_id,
            reply.message_id
        );
        reply.text = "forward".into();
        assert!(gate.enrich(Box::new(reply)).is_ok());
        assert_eq!(gate.take_steers(&key)[0].message().text, "forward");
        assert!(holder.next_or_release().is_none());
    }
}

#[test]
fn a_job_from_a_channel_opener_steers_its_thread() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let reply = owned_slack_message("reply", false);
    let key = (reply.transport.clone(), reply.conversation.key());
    let Admit::Admitted(holder, _, _) = admit(&gate, &route, reply) else {
        panic!("thread reply admitted")
    };
    let mut job = owned_slack_message("finished", false);
    job.conversation.kind = ConversationKind::Channel;
    job.message_id = MessageId::Job {
        withdrawn: dekopon_process::CancelSignal::never(),
        origin: crate::session::JobOrigin::live(&route, &job),
        receipt: None,
        id: dekopon_process::JobId::new(1),
        agent: route.agent.clone(),
        ended: SystemTime::now(),
        owed: crate::wake::Owed::Turn,
    };
    assert!(matches!(admit(&gate, &route, job), Admit::Steered));
    assert_eq!(gate.take_steers(&key)[0].message().text, "finished");
    assert!(holder.next_or_release().is_none());
}

#[test]
fn a_job_notice_joins_only_a_turn_in_its_own_kind_of_conversation() {
    use ConversationKind::{Channel, DirectMessage};
    let route = route(model_config());
    for (turn, notice, joins) in [
        (DirectMessage, Channel, false),
        (Channel, DirectMessage, false),
        (DirectMessage, DirectMessage, true),
        (Channel, Channel, true),
    ] {
        let gate = SessionGate::new(1);
        let ops = |kind, text: &str| {
            let mut ops = message(text);
            ops.conversation.kind = kind;
            ops.conversation.id = "ops".into();
            ops
        };
        let first = ops(turn, "first");
        let key = (first.transport.clone(), first.conversation.key());
        let Admit::Admitted(holder, _, _) = admit(&gate, &route, first) else {
            panic!("first message admitted")
        };
        let mut job = ops(notice, "finished");
        job.message_id = MessageId::Job {
            withdrawn: dekopon_process::CancelSignal::never(),
            origin: crate::session::JobOrigin::live(&route, &job),
            receipt: None,
            id: dekopon_process::JobId::new(1),
            agent: route.agent.clone(),
            ended: SystemTime::now(),
            owed: crate::wake::Owed::Turn,
        };
        let admitted = admit(&gate, &route, job);
        let joined = gate.take_steers(&key);
        if joins {
            assert!(matches!(admitted, Admit::Steered), "{notice:?} in {turn:?}");
            assert_eq!(joined[0].message().text, "finished");
            assert!(holder.next_or_release().is_none());
        } else {
            assert!(matches!(admitted, Admit::Queued), "{notice:?} in {turn:?}");
            assert!(joined.is_empty(), "{notice:?} in {turn:?}");
            let (next, queued) = holder.next_or_release().unwrap();
            assert_eq!(queued.message.conversation.kind, notice);
            assert!(next.next_or_release().is_none());
        }
    }
}

#[test]
fn queue_keeps_each_request_separate_even_when_participants_are_mapped() {
    let gate = SessionGate::new(1);
    let mut route = route(model_config());
    route.steering = Steering::Queue;
    let first = owned_slack_message("first", false);
    let key = (first.transport.clone(), first.conversation.key());
    let Admit::Admitted(mut holder, _, _) = admit(&gate, &route, first) else {
        panic!("first admitted")
    };
    let mut other = owned_slack_message("pending", false);
    other.subject =
        dekopon_core::AttestedSubject::one(Subject::slack_user(TEAM, "u2").unwrap()).unwrap();
    assert!(matches!(admit(&gate, &route, other.clone()), Admit::Queued));
    gate.resolve_mapping(&key, &holder.cancellation(), true);
    other.text = "mapped".into();
    assert!(matches!(admit(&gate, &route, other), Admit::Queued));
    for text in ["correction", "another correction"] {
        assert!(matches!(
            admit(&gate, &route, owned_slack_message(text, false)),
            Admit::Queued
        ));
    }
    assert!(gate.take_steers(&key).is_empty());
    for text in ["pending", "mapped", "correction", "another correction"] {
        let (next, queued) = holder.next_or_release().unwrap();
        assert_eq!(queued.message.text, text);
        holder = next;
    }
    assert!(holder.next_or_release().is_none());
}

#[test]
fn private_thread_steering_keeps_the_speaker_route_and_invitation() {
    let gate = SessionGate::new(1);
    let mut route = route(model_config());
    route.follow = true;
    let mut first = owned_slack_message("first", false);
    first.slack_private_follow = true;
    first.message_id = MessageId::Follow("first".into(), 7);
    let key = (first.transport.clone(), first.conversation.key());
    let Admit::Admitted(holder, _, _) = admit(&gate, &route, first.clone()) else {
        panic!("first admitted")
    };
    let mut correction = first.clone();
    correction.message_id = MessageId::Follow("correction".into(), 7);
    assert!(matches!(
        admit(&gate, &route, correction.clone()),
        Admit::Steered
    ));
    assert_eq!(
        gate.take_steers(&key)[0].message().message_id,
        correction.message_id
    );
    assert!(holder.next_or_release().is_none());

    let mut other = first.clone();
    other.subject =
        dekopon_core::AttestedSubject::one(Subject::slack_user(TEAM, "u2").unwrap()).unwrap();
    let mut renewed = first.clone();
    renewed.message_id = MessageId::Follow("renewed".into(), 8);
    let mut explicit = first.clone();
    explicit.message_id = MessageId::Native("addressed".into());
    let mut changed = route.clone();
    changed.route_index += 1;
    let mut replacement = route.clone();
    replacement.agent = "replacement".parse().unwrap();
    let waiting = [
        (&route, other),
        (&route, renewed),
        (&route, explicit),
        (&changed, first.clone()),
        (&replacement, first.clone()),
    ];
    for (incoming, msg) in waiting {
        let Admit::Admitted(holder, _, _) = admit(&gate, &route, first.clone()) else {
            panic!("first admitted")
        };
        assert!(gate.take_steers(&key).is_empty());
        assert!(matches!(admit(&gate, incoming, msg.clone()), Admit::Queued));
        gate.resolve_mapping(&key, &holder.cancellation(), true);
        assert!(gate.take_steers(&key).is_empty());
        let (next, queued) = holder.next_or_release().unwrap();
        assert_eq!(queued.message.subject, msg.subject);
        assert_eq!(queued.message.message_id, msg.message_id);
        assert_eq!(queued.route.route_index, incoming.route_index);
        assert_eq!(queued.route.agent, incoming.agent);
        assert!(next.next_or_release().is_none());
    }
}

#[tokio::test]
async fn a_running_followed_turn_takes_its_speakers_next_lines_without_their_quiet_time() {
    let fixture = SlackFollowFixture::new().await;
    let now = SystemTime::now();
    fixture
        .table
        .stay_and_write(&fixture.key, crate::follow::FollowHome::Memory, now)
        .unwrap();
    let invitation = fixture
        .table
        .ticket(&fixture.key, now)
        .invitation()
        .unwrap();
    let (broker, _) = stub_broker(fixture.directory.path(), vec![]).await;
    let mut running = runner(broker, ModelScript::forbidden(), 1);
    Arc::get_mut(&mut running).unwrap().follow = Some(Arc::clone(&fixture.table));
    let mut first = owned_slack_message("first", true);
    let key = (first.transport.clone(), first.conversation.key());
    let route = fixture.routes.route(&first).unwrap();
    first.message_id = MessageId::Follow("first".into(), invitation);
    let Admit::Admitted(holder, _, _) = admit(&running.gate, route, first.clone()) else {
        panic!("first admitted")
    };
    let mut dispatcher =
        Dispatcher::new(&running, &fixture.routes).with_drivers(BTreeMap::from([(
            first.transport,
            Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
        )]));
    for text in ["second", "third"] {
        let mut incoming = owned_slack_message(text, false);
        incoming.addressed = Some(false);
        incoming.message_id = MessageId::Native(text.into());
        dispatcher.dispatch(NO_STOP_WORDS, incoming);
    }
    while let Some(task) = dispatcher.sessions.join_next().await {
        task.unwrap();
    }
    assert!(!*holder.cancellation().model_watch().borrow());
    let messages = running.gate.take_steers(&key);
    assert_eq!(messages.len(), 2);
    for (queued, text) in messages.iter().zip(["second", "third"]) {
        let msg = queued.message();
        assert_eq!(msg.text, text);
        assert_eq!(msg.message_id, MessageId::Follow(text.into(), invitation));
    }
    assert!(holder.next_or_release().is_none());
}

#[test]
fn unread_native_group_steers_keep_their_own_messages_and_files_after_sealing() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let first = group_turn("u1", "first");
    let Admit::Admitted(holder, _, _) = admit(&gate, &route, first.clone()) else {
        panic!("first admitted")
    };
    let replies = ["second", "third"].map(|id| {
        let mut reply = group_turn("u1", id);
        reply.conversation.clone_from(&first.conversation);
        reply.reply.clone_from(&first.reply);
        reply
    });
    for msg in &replies {
        assert!(matches!(admit(&gate, &route, msg.clone()), Admit::Steered));
    }
    let key = (
        first.transport,
        crate::transport::slack::group_scope(
            first.conversation.container.as_deref().unwrap(),
            &first.conversation.id,
        ),
    );
    assert_eq!(
        gate.seal(&key, &holder.cancellation()),
        dekopon_agent::prompt::Seal::Sealed { leftover: 2 }
    );
    let (holder, queued) = holder.next_or_release().unwrap();
    let rest = gate.take_steers(&key);
    assert_eq!(rest.len(), 1);
    for (actual, expected) in [&queued.message, rest[0].message()]
        .into_iter()
        .zip(replies)
    {
        assert_eq!(actual.text, expected.text);
        assert_eq!(actual.message_id, expected.message_id);
        assert_eq!(actual.assets, expected.assets);
    }
    assert!(holder.next_or_release().is_none());
}

#[test]
fn shutdown_takes_unread_requests_before_requeue_and_cuts_a_job_notices_turn() {
    let gate = SessionGate::new(1);
    let mut route = route(model_config());
    route.steering = Steering::Boundary;
    let active = held(&gate, &route);
    assert!(matches!(
        admit(&gate, &route, message("waiting")),
        Admit::Steered
    ));
    let mut job = message("finished");
    job.message_id = MessageId::Job {
        withdrawn: dekopon_process::CancelSignal::never(),
        origin: crate::session::JobOrigin::live(&route, &job),
        receipt: None,
        id: dekopon_process::JobId::new(1),
        agent: route.agent.clone(),
        ended: SystemTime::now(),
        owed: crate::wake::Owed::Turn,
    };
    assert!(matches!(admit(&gate, &route, job), Admit::Steered));
    let stopped = gate.stop_for_shutdown();
    assert_eq!(
        active.cancellation().source(),
        Some(dekopon_agent::CancelSource::Restart)
    );
    assert_eq!(stopped.len(), 1);
    assert_eq!(stopped[0].message.text, "waiting");
    let (notice, queued) = active.next_or_release().unwrap();
    assert_eq!(queued.message.text, "finished");
    assert!(gate.stop_for_shutdown().is_empty());
    assert_eq!(
        notice.cancellation().source(),
        Some(dekopon_agent::CancelSource::Restart)
    );
    assert!(notice.next_or_release().is_none());
}

#[test]
fn no_post_overtakes_another_speakers_post_but_a_result_can() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let active = held(&gate, &route);
    let key = (message("").transport, message("").conversation.key());
    let other = message_from("drn:tel:number::999", "use the other repo");
    assert!(matches!(admit(&gate, &route, other), Admit::Queued));
    assert!(matches!(
        admit(&gate, &route, message("yes, do that")),
        Admit::Queued
    ));
    let job = jobs_e2e::notice_for(&message(""), 1);
    assert!(matches!(admit(&gate, &route, job.clone()), Admit::Steered));
    assert!(!*active.cancellation().model_watch().borrow());
    let shown = gate.take_steers(&key);
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0].message().text, job.text);
    let (active, first) = active.next_or_release().unwrap();
    assert_eq!(first.message.text, "use the other repo");
    assert!(gate.take_steers(&key).is_empty());
    let (active, last) = active.next_or_release().unwrap();
    assert_eq!(last.message.text, "yes, do that");
    assert!(active.next_or_release().is_none());
}

#[test]
fn stop_takes_back_only_the_stoppers_posts() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let active = held(&gate, &route);
    let notice = jobs_e2e::notice_for(&message(""), 1);
    for entry in [
        message("never mind"),
        notice.clone(),
        message_from("drn:tel:number::999", "mine"),
    ] {
        assert!(matches!(
            admit(&gate, &route, entry),
            Admit::Steered | Admit::Queued
        ));
    }
    let stop = gate.cancel(&cancel(SUBJECT, CancelVia::StopReply));
    assert!(!stop.dropped.is_empty());
    assert_eq!(stop.running, CancelOutcome::Cancelled);
    let (active, next) = active.next_or_release().unwrap();
    assert_eq!(next.message.message_id, notice.message_id);
    let (active, next) = active.next_or_release().unwrap();
    assert_eq!(next.message.text, "mine");
    assert!(active.next_or_release().is_none());
}

fn question(from: &InboundMessage, job: u64) -> InboundMessage {
    question_until(from, job, CancelSignal::never())
}

fn question_until(from: &InboundMessage, job: u64, stopped: CancelSignal) -> InboundMessage {
    let anchor = crate::wake::Anchor::for_job(from, &journal_route()).unwrap();
    anchor.question_inbound(
        dekopon_process::SubagentId::new(dekopon_process::JobId::new(job), 1),
        "which release?".to_owned(),
        None,
        None,
        stopped,
    )
}

#[test]
fn a_question_joins_its_persons_turn_or_waits_behind_a_scheduled_one() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let key = (message("").transport, message("").conversation.key());
    let active = held(&gate, &route);
    let asked = question(&message(""), 3);
    assert!(matches!(
        admit(&gate, &route, asked.clone()),
        Admit::Steered
    ));
    assert!(!*active.cancellation().model_watch().borrow());
    assert_eq!(gate.take_steers(&key).len(), 1);
    assert!(active.next_or_release().is_none());

    let opened = "[message from your subagent in job 3; answer with `dekopon agent message 3.1 \"...\"`]\nwhich release?";
    let mut check = message("scheduled");
    check.message_id = MessageId::Wake {
        due: std::time::SystemTime::now(),
        id: dekopon_agent::wake::WakeId(1),
        notice: String::new(),
        origin: crate::wake::WakeOrigin::Repeat(Some(crate::store::CheckState::Ready)),
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
    };
    let Admit::Admitted(active, ..) = admit(&gate, &route, check) else {
        panic!("check admitted")
    };
    assert!(matches!(admit(&gate, &route, asked.clone()), Admit::Queued));
    let (active, next) = active.next_or_release().unwrap();
    assert_eq!(next.message.text, opened);
    assert!(active.next_or_release().is_none());

    let Admit::Admitted(active, started, _) = admit(&gate, &route, asked) else {
        panic!("question admitted")
    };
    assert_eq!(started.text, opened);
    assert!(active.next_or_release().is_none());
}

#[test]
fn a_withdrawn_question_starts_no_turn_and_the_message_behind_it_does() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let mut check = message("scheduled");
    check.message_id = MessageId::Wake {
        due: std::time::SystemTime::now(),
        id: dekopon_agent::wake::WakeId(1),
        notice: String::new(),
        origin: crate::wake::WakeOrigin::Repeat(Some(crate::store::CheckState::Ready)),
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
    };
    let Admit::Admitted(active, ..) = admit(&gate, &route, check) else {
        panic!("check admitted")
    };
    let (end, ended) = CancelSignal::pair();
    for entry in [
        question_until(&message(""), 3, ended),
        message_from("drn:tel:number::999", "mine"),
    ] {
        assert!(matches!(admit(&gate, &route, entry), Admit::Queued));
    }
    end.cancel();
    let (active, next) = active.next_or_release().unwrap();
    assert_eq!(next.message.text, "mine");
    assert!(active.next_or_release().is_none());
}

#[tokio::test]
async fn a_stopped_jobs_question_reaches_no_turn() {
    let (capture, _guard) = capture_spans();
    let gate = SessionGate::new(1);
    let bound = route(model_config());
    let key = (message("").transport, message("").conversation.key());
    let active = held(&gate, &bound);
    let (kill, stopped) = CancelSignal::pair();
    let asked = question_until(&message(""), 3, stopped);
    assert!(matches!(
        admit(&gate, &bound, asked.clone()),
        Admit::Steered
    ));
    kill.cancel();
    let outcomes = || {
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("event", "gateway_input_disposition")],
            )
            .iter()
            .filter_map(|event| event.field("outcome").map(str::to_owned))
            .collect::<Vec<_>>()
    };
    let before = outcomes().len();
    assert!(matches!(
        gate.seal_or_take(&key, &active.cancellation()),
        crate::session::Taken::Sealed(dekopon_agent::prompt::Seal::Sealed { leftover: 0 })
    ));
    assert!(active.next_or_release().is_none());
    assert_eq!(outcomes()[before..], ["stopped"]);

    let directory = temporary();
    let (broker, mut observed) = stub_broker(directory.path(), Vec::new()).await;
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner(broker, ModelScript::forbidden(), 1),
        bound,
        asked,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert!(observed.try_recv().is_err());
    assert!(driver.replies().is_empty());
}

#[test]
fn a_stop_takes_back_only_the_stoppers_questions() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let active = held(&gate, &route);
    let other = message_from("drn:tel:number::999", "");
    for asked in [question(&message(""), 1), question(&other, 2)] {
        assert!(matches!(
            admit(&gate, &route, asked),
            Admit::Steered | Admit::Queued
        ));
    }
    let stop = gate.cancel(&cancel(SUBJECT, CancelVia::StopReply));
    assert!(!stop.dropped.is_empty());
    let (active, next) = active.next_or_release().unwrap();
    assert!(matches!(
        &next.message.message_id,
        MessageId::Subagent { asker, .. } if asker.job().get() == 2
    ));
    assert!(active.next_or_release().is_none());
}

#[test]
fn a_check_shares_its_turn_with_nothing() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let active = held(&gate, &route);
    let key = (message("").transport, message("").conversation.key());
    for id in [1, 2] {
        let mut check = message("scheduled");
        check.message_id = MessageId::Wake {
            due: std::time::SystemTime::now(),
            id: dekopon_agent::wake::WakeId(id),
            notice: String::new(),
            origin: crate::wake::WakeOrigin::Repeat(Some(crate::store::CheckState::Ready)),
            owed: crate::wake::Owed::Turn,
            turn: crate::wake::WakeTurn::default(),
        };
        assert!(matches!(admit(&gate, &route, check), Admit::Queued));
    }
    let (active, _) = active.next_or_release().unwrap();
    assert!(matches!(
        admit(&gate, &route, message("hello")),
        Admit::Queued
    ));
    assert!(gate.take_steers(&key).is_empty());
    let (active, next) = active.next_or_release().unwrap();
    assert_eq!(next.message.text, "scheduled");
    assert!(gate.take_steers(&key).is_empty());
    let (active, next) = active.next_or_release().unwrap();
    assert_eq!(next.message.text, "hello");
    assert!(active.next_or_release().is_none());
}

#[test]
fn a_job_result_without_an_invitation_cannot_join_an_overheard_post() {
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let mut followed = message("overheard");
    let key = (followed.transport.clone(), followed.conversation.key());
    followed.message_id = MessageId::Follow("thread".into(), 7);
    let Admit::Admitted(active, ..) = admit(&gate, &route, followed) else {
        panic!("follow admitted")
    };
    let result = jobs_e2e::notice_for(&message(""), 1);
    assert!(matches!(
        admit(&gate, &route, result.clone()),
        Admit::Queued
    ));
    assert!(gate.take_steers(&key).is_empty());
    let (active, queued) = active.next_or_release().unwrap();
    assert_eq!(queued.message.message_id, result.message_id);
    assert!(active.next_or_release().is_none());
}

#[test]
fn a_live_result_joins_its_webhook_follow_private_or_trigger_turn() {
    let route = journal_route();
    let mut webhook = message("");
    webhook.transport_kind = dekopon_broker_protocol::ChatTransportKind::Github;
    webhook.message_id = MessageId::Github(Box::new(dekopon_core::github::GithubBatch::new(
        serde_json::from_value(json!({
            "delivery":"delivery-1", "event":"push",
            "repository":{"id":10,"fullName":"owner/repo"},
            "actor":{"id":1}, "kind":"none", "authorSet":{"actorLogin":"author"}
        }))
        .unwrap(),
    )));
    let mut followed = owned_slack_message("follow", false);
    followed.message_id = MessageId::Follow("thread".into(), 7);
    let mut private = owned_slack_message("private", false);
    private.slack_private_follow = true;
    let mut trigger = owned_slack_message("trigger", false);
    trigger.trigger_instructions = Some(crate::transport::slack::SlackTrigger::Message(
        "trigger".into(),
    ));
    for opening in [webhook, followed, private, trigger] {
        let gate = SessionGate::new(1);
        let key = (opening.transport.clone(), opening.conversation.key());
        let result = jobs_e2e::notice_for(&opening, 1);
        let mut ordinary = opening.clone();
        ordinary.message_id = MessageId::Native("addressed".into());
        ordinary.trigger_instructions = None;
        ordinary.slack_private_follow = false;
        let other = jobs_e2e::notice_for(&ordinary, 2);
        let Admit::Admitted(active, ..) = admit(&gate, &route, opening) else {
            panic!("opening admitted")
        };
        assert!(matches!(
            admit(&gate, &route, result.clone()),
            Admit::Steered
        ));
        assert!(matches!(admit(&gate, &route, other.clone()), Admit::Queued));
        assert!(!*active.cancellation().model_watch().borrow());
        let [taken] = gate
            .take_steers(&key)
            .try_into()
            .unwrap_or_else(|_| panic!("one result"));
        assert_eq!(taken.message().message_id, result.message_id);
        let (active, queued) = active.next_or_release().unwrap();
        assert_eq!(queued.message.message_id, other.message_id);
        assert!(active.next_or_release().is_none());
    }
}
