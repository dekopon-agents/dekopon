use super::*;

#[test]
fn a_group_job_completion_from_another_root_queues_with_its_native_target() {
    let gate = SessionGate::new(2);
    let route = route(model_config());
    let admit = |msg| {
        gate.admit(
            &route,
            msg,
            crate::collection::Dispositions::new(Vec::new()),
        )
    };
    let crate::session::Admit::Admitted(first, _, _) = admit(group_turn("u1", "b")) else {
        panic!("running group turn");
    };
    let mut job = group_turn("u1", "a");
    job.message_id = MessageId::Job {
        withdrawn: dekopon_process::CancelSignal::never(),
        origin: crate::session::JobOrigin::live(&route, &job),
        receipt: None,
        id: dekopon_process::JobId::new(1),
        agent: route.agent.clone(),
        ended: SystemTime::now(),
        owed: crate::wake::Owed::Turn,
    };
    let original = job.conversation.clone();
    assert!(matches!(admit(job), crate::session::Admit::Queued));
    assert_eq!(
        first.next_or_release().unwrap().1.message.conversation,
        original
    );
}

#[test]
fn a_job_completion_on_the_same_root_waits_for_its_own_agent() {
    let gate = SessionGate::new(1);
    let owner = route(model_config());
    let mut other = owner.clone();
    other.agent = "replacement".parse().unwrap();
    let admit =
        |route, msg| gate.admit(route, msg, crate::collection::Dispositions::new(Vec::new()));
    let crate::session::Admit::Admitted(holder, _, _) = admit(&other, group_turn("u1", "same"))
    else {
        panic!("replacement is running");
    };
    let mut job = group_turn("u1", "same");
    job.message_id = MessageId::Job {
        withdrawn: dekopon_process::CancelSignal::never(),
        origin: crate::session::JobOrigin::live(&owner, &job),
        receipt: None,
        id: dekopon_process::JobId::new(1),
        agent: owner.agent.clone(),
        ended: SystemTime::now(),
        owed: crate::wake::Owed::Turn,
    };
    assert!(matches!(admit(&owner, job), crate::session::Admit::Queued));
    assert!(
        holder
            .next_or_release_resolving(|_, _| Some(owner.clone()))
            .is_some()
    );
}

#[test]
fn a_queued_group_job_or_wake_cannot_be_rebound_by_a_reload() {
    let original = route(model_config());
    let mut changed = original.clone();
    changed.agent = "replacement".parse().unwrap();
    for resolved in [Some(changed), None] {
        let gate = SessionGate::new(1);
        let admit = |message| {
            gate.admit(
                &original,
                message,
                crate::collection::Dispositions::new(Vec::new()),
            )
        };
        let crate::session::Admit::Admitted(holder, _, _) = admit(group_turn("u1", "first")) else {
            panic!("first turn admitted");
        };
        let mut job = group_turn("u2", "later");
        job.message_id = MessageId::Job {
            withdrawn: dekopon_process::CancelSignal::never(),
            origin: crate::session::JobOrigin::live(&original, &job),
            receipt: None,
            id: dekopon_process::JobId::new(1),
            agent: original.agent.clone(),
            ended: SystemTime::now(),
            owed: crate::wake::Owed::Turn,
        };
        assert!(matches!(admit(job), crate::session::Admit::Queued));
        let mut wake = group_turn("u2", "another");
        wake.message_id = MessageId::Wake {
            due: std::time::SystemTime::now(),
            id: dekopon_agent::wake::WakeId(1),
            notice: String::new(),
            origin: crate::wake::WakeOrigin::Scheduled,
            owed: crate::wake::Owed::Turn,
            turn: crate::wake::WakeTurn::default(),
        };
        assert!(matches!(admit(wake), crate::session::Admit::Queued));
        assert!(
            holder
                .next_or_release_resolving(|_, _| resolved.clone())
                .is_none()
        );
    }
}

#[test]
fn a_room_has_one_holder_across_agent_changes_and_stop_keeps_its_native_scope() {
    let gate = SessionGate::new(2);
    let old = route(model_config());
    let mut new = route(model_config());
    new.agent = "replacement".parse().unwrap();
    let admit =
        |route, msg| gate.admit(route, msg, crate::collection::Dispositions::new(Vec::new()));
    let crate::session::Admit::Admitted(first, _, _) = admit(&old, group_turn("u1", "a")) else {
        panic!("old agent running");
    };
    assert!(matches!(
        admit(&new, group_turn("u2", "b")),
        crate::session::Admit::Queued
    ));
    let target = group_turn("u1", "a");
    let stop = crate::transport::CancelRequest {
        transport: target.transport.clone(),
        place: crate::transport::StopPlace::Conversation(target.conversation.clone()),
        subject: target.subject.name().canonical(),
        via: dekopon_agent::CancelVia::StopReply,
    };
    assert!(matches!(admit(&new, target), crate::session::Admit::Queued));
    let outcome = gate.cancel(&stop);
    assert_eq!(outcome.running, crate::session::CancelOutcome::Cancelled);
    assert!(!outcome.dropped.is_empty());
    let (second, queued) = first.next_or_release().unwrap();
    assert_eq!(queued.route.agent, new.agent);
    assert_eq!(
        queued.message.conversation,
        group_turn("u2", "b").conversation
    );
    assert!(second.next_or_release().is_none());
}

#[test]
fn a_slack_group_admits_each_native_message_as_its_own_ordered_turn() {
    let gate = SessionGate::new(2);
    let route = route(model_config());
    let admit = |msg| {
        gate.admit(
            &route,
            msg,
            crate::collection::Dispositions::new(Vec::new()),
        )
    };
    let crate::session::Admit::Admitted(mut admission, _, _) = admit(group_turn("u1", "1")) else {
        panic!("first turn admitted");
    };
    let arrivals = [("u1", "2"), ("u2", "3"), ("u2", "4"), ("u1", "5")];
    for (user, ts) in arrivals {
        assert!(matches!(
            admit(group_turn(user, ts)),
            crate::session::Admit::Queued
        ));
    }
    let mut other_room = group_turn("u1", "1");
    other_room.conversation.id = "other-room".into();
    assert!(matches!(
        admit(other_room),
        crate::session::Admit::Admitted(..)
    ));
    let stopped = group_turn("u1", "cancelled");
    let request = crate::transport::CancelRequest {
        transport: stopped.transport.clone(),
        place: crate::transport::StopPlace::Conversation(stopped.conversation.clone()),
        subject: stopped.subject.name().canonical(),
        via: dekopon_agent::CancelVia::StopReply,
    };
    assert!(matches!(admit(stopped), crate::session::Admit::Queued));
    assert!(!gate.cancel(&request).dropped.is_empty());
    let mut late = group_turn("u2", "3");
    late.assets = vec![pending("late", "image/png", 16)];
    late.text = "late attachment".into();
    gate.enrich(Box::new(late)).unwrap();
    for (user, ts) in arrivals {
        let (next, queued) = admission.next_or_release().unwrap();
        let expected = group_turn(user, ts);
        assert_eq!(queued.message.subject, expected.subject);
        assert_eq!(queued.message.message_id, expected.message_id);
        assert_eq!(queued.message.text, expected.text);
        assert_eq!(queued.message.assets, expected.assets);
        if ts == "3" {
            let key = (
                expected.transport.clone(),
                crate::transport::slack::group_scope(
                    expected.conversation.container.as_deref().unwrap(),
                    &expected.conversation.id,
                ),
            );
            let parts = gate.take_steers(&key);
            assert_eq!(parts.len(), 1);
            assert_eq!(parts[0].message().text, "late attachment");
            assert_eq!(
                parts[0].message().assets,
                [pending("late", "image/png", 16)]
            );
        }
        assert_eq!(queued.message.reply, expected.reply);
        assert_eq!(queued.message.conversation, expected.conversation);
        admission = next;
    }
    assert!(admission.next_or_release().is_none());
}

#[test]
fn a_fired_follow_from_the_running_speaker_queues_without_interruption() {
    let gate = SessionGate::new(2);
    let route = route(model_config());
    let first = gate.admit(
        &route,
        message("addressed"),
        crate::collection::Dispositions::new(vec![]),
    );
    let crate::session::Admit::Admitted(admission, _, _) = first else {
        panic!("first turn admitted")
    };
    let key = ("dev".into(), "dev".into());
    assert!(gate.take_steers(&key).is_empty());
    let mut follow = message("ambient");
    follow.message_id = MessageId::Follow("next".into(), 0);
    assert!(matches!(
        gate.admit(&route, follow, crate::collection::Dispositions::new(vec![])),
        crate::session::Admit::Queued
    ));
    assert!(
        gate.take_steers(&key).is_empty(),
        "follow never joins the active turn's steer queue"
    );
    drop(admission);
}

fn followed_line(index: usize, text: &str) -> InboundMessage {
    let mut line = message(text);
    line.message_id = MessageId::Follow(index.to_string(), 0);
    line
}

fn wait_quietly(gate: &SessionGate, line: InboundMessage) {
    assert!(matches!(
        gate.admit_due(
            &route(model_config()),
            line,
            crate::collection::Dispositions::new(Vec::new()),
            crate::session::Due::WhenQuiet,
        ),
        crate::session::Admit::Queued
    ));
}

#[tokio::test(start_paused = true)]
async fn an_untagged_line_is_due_after_thirty_quiet_seconds_and_two_minutes_at_the_latest() {
    let gate = SessionGate::new(1);
    let first = tokio::time::Instant::now();
    let since = |instant: tokio::time::Instant| instant.duration_since(first).as_secs();
    wait_quietly(&gate, followed_line(0, "first"));
    tokio::time::advance(Duration::from_secs(20)).await;
    wait_quietly(&gate, followed_line(1, "second"));
    gate.untagged_due().await;
    assert_eq!(since(tokio::time::Instant::now()), 50);
    assert_eq!(gate.ready_untagged(tokio::time::Instant::now()).len(), 1);

    let gate = SessionGate::new(1);
    let first = tokio::time::Instant::now();
    let since = |instant: tokio::time::Instant| instant.duration_since(first).as_secs();
    for index in 0..5 {
        wait_quietly(&gate, followed_line(index, "chatter"));
        tokio::time::advance(Duration::from_secs(29)).await;
    }
    assert!(
        gate.ready_untagged(first + Duration::from_secs(119))
            .is_empty()
    );
    assert_eq!(
        gate.ready_untagged(first + Duration::from_secs(120)).len(),
        1
    );
    assert_eq!(since(tokio::time::Instant::now()), 145);
}

#[test]
fn the_oldest_of_too_many_untagged_lines_goes_and_a_request_still_fits() {
    let (capture, _guard) = capture_spans();
    let gate = SessionGate::new(1);
    let route = route(model_config());
    let admit = |inbound| {
        gate.admit(
            &route,
            inbound,
            crate::collection::Dispositions::new(Vec::new()),
        )
    };
    let crate::session::Admit::Admitted(running, ..) = admit(message("a long turn")) else {
        panic!("the first turn starts");
    };
    for index in 0..=crate::session::MAILBOX_CAPACITY {
        wait_quietly(&gate, followed_line(index, &format!("line {index}")));
    }
    assert_eq!(gate.untagged_for_test(), crate::session::MAILBOX_CAPACITY);
    let dropped = [
        ("message", "gateway.untagged_line.dropped"),
        ("reason", "too-many"),
    ];
    assert_eq!(capture.events_where("dekopon_gatewayd", &dropped).len(), 1);
    assert!(matches!(
        admit(message("a request")),
        crate::session::Admit::Steered
    ));
    let taken: Vec<_> = gate
        .take_steers(&("dev".into(), "dev".into()))
        .iter()
        .map(|part| part.message().text.clone())
        .collect();
    let expected: Vec<_> = (1..=crate::session::MAILBOX_CAPACITY)
        .map(|index| format!("line {index}"))
        .chain(["a request".to_owned()])
        .collect();
    assert_eq!(taken, expected);
    drop(running);
}

#[test]
fn a_line_is_read_with_its_files_first_and_cut_on_its_own() {
    let mut long = message(&"🟣".repeat(5000));
    long.assets.push(pending("chart.png", "image/png", 3));
    let line = dekopon_agent::arrival::companion(crate::follow::Overheard(&long)).unwrap();
    assert!(line.len() <= crate::transport::MAX_INBOUND_TEXT_BYTES);
    assert!(line.contains("\n[posted a file: chart.png"));
    assert!(line.ends_with("[message truncated by the gateway]"));
}
