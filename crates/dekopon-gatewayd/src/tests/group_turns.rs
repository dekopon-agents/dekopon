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
        };
        assert!(matches!(admit(job), crate::session::Admit::Queued));
        let mut wake = group_turn("u2", "another");
        wake.message_id = MessageId::Wake {
            id: dekopon_agent::wake::WakeId(1),
            notice: String::new(),
            origin: crate::wake::WakeOrigin::Scheduled,
            owed: crate::wake::Owed::Turn,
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
    let mut follow = message("ambient");
    follow.message_id = MessageId::Follow("next".into(), 0);
    assert!(matches!(
        gate.admit(&route, follow, crate::collection::Dispositions::new(vec![])),
        crate::session::Admit::Queued
    ));
    assert!(
        gate.take_steers(&("dev".into(), "dev".into())).is_empty(),
        "follow never joins the active turn's steer queue"
    );
    drop(admission);
}

#[test]
fn a_follow_batch_keeps_every_speakers_text_and_runs_as_the_newest_with_both_time_bounds() {
    let mut pending = crate::follow::Debounce::default();
    let first = tokio::time::Instant::now();
    let mut earlier = message("first");
    earlier.subject =
        dekopon_core::AttestedSubject::one(Subject::discord_user("123456789012345678").unwrap())
            .expect("one-form subject");
    let later = message("newest");
    assert!(pending.offer("key".into(), 0, earlier, first));
    assert!(pending.offer(
        "key".into(),
        0,
        later.clone(),
        first + Duration::from_secs(20)
    ));
    assert!(pending.due(first + Duration::from_secs(49)).is_empty());
    let [fired] = pending
        .due(first + Duration::from_secs(50))
        .try_into()
        .unwrap();
    assert_eq!(fired.subject, later.subject);
    assert_eq!(fired.earlier, ["[message from 123456789012345678]\nfirst"]);
    assert_eq!(fired.text, "newest");
    assert!(pending.offer("key".into(), 0, later.clone(), first));
    for second in [29, 58, 87, 116] {
        assert!(pending.offer(
            "key".into(),
            0,
            later.clone(),
            first + Duration::from_secs(second)
        ));
    }
    assert_eq!(pending.due(first + Duration::from_secs(119)).len(), 0);
    assert_eq!(pending.due(first + Duration::from_secs(120)).len(), 1);
    assert!(pending.offer("key".into(), 0, later.clone(), first));
    let ticket = crate::follow::FollowTicket::Active {
        until_ms: 0,
        invitation: 0,
    };
    pending.lend("key", ticket, &mut later.clone());
    pending.remove("key");
    assert!(pending.deadline().is_none());
    for index in 0..1024 {
        assert!(pending.offer(index.to_string(), 0, later.clone(), first));
    }
    assert!(!pending.offer("overflow".into(), 0, later, first));
}

#[test]
fn a_follow_batch_bounds_each_speaker_separately_and_refuses_the_first_excess_post() {
    let mut batch = crate::follow::Debounce::default();
    let now = tokio::time::Instant::now();
    let texts = [
        "a".repeat(9000),
        "b".repeat(9000),
        "third".into(),
        "🟣".repeat(5000),
    ];
    for text in &texts {
        let mut post = message(text);
        if text.len() > crate::transport::MAX_INBOUND_TEXT_BYTES {
            post.assets.push(pending("chart.png", "image/png", 3));
        }
        assert!(batch.offer("key".into(), 1, post, now));
    }
    for index in texts.len()..crate::session::MAILBOX_CAPACITY {
        assert!(batch.offer("key".into(), 1, message(&index.to_string()), now));
    }
    assert!(!batch.offer("key".into(), 1, message("overflow"), now));
    let [fired] = batch.due(now + Duration::from_secs(30)).try_into().unwrap();
    assert_eq!(fired.text, "99");
    assert_eq!(fired.earlier.len(), 99);
    for (line, text) in fired.earlier.iter().zip(&texts[..3]) {
        assert!(line.ends_with(text));
    }
    assert!(fired.earlier[3].len() <= crate::transport::MAX_INBOUND_TEXT_BYTES);
    assert!(fired.earlier[3].contains("\n[posted a file: chart.png"));
    assert!(fired.earlier[3].ends_with("[message truncated by the gateway]"));
}

#[test]
fn a_batch_held_after_another_reply_keeps_its_own_lines_in_order() {
    let mut batch = crate::follow::Debounce::default();
    let now = tokio::time::Instant::now();
    for text in ["two", "three"] {
        assert!(batch.offer("key".into(), 1, message(text), now));
    }
    let [later] = batch.due(now + Duration::from_secs(30)).try_into().unwrap();
    assert!(batch.offer("key".into(), 1, message("one"), now));
    assert!(batch.offer("key".into(), 1, later, now));
    let [fired] = batch.due(now + Duration::from_secs(30)).try_into().unwrap();
    assert_eq!(fired.text, "three");
    assert_eq!(fired.earlier.len(), 2);
    assert!(fired.earlier[0].ends_with("\none"));
    assert!(fired.earlier[1].ends_with("\ntwo"));
}

#[test]
fn a_mention_after_a_full_batch_drops_only_the_oldest_line() {
    let mut batch = crate::follow::Debounce::default();
    let now = tokio::time::Instant::now();
    for index in 0..crate::session::MAILBOX_CAPACITY {
        assert!(batch.offer("key".into(), 1, message(&format!("line {index}")), now));
    }
    let mut mention = message("mention");
    let ticket = crate::follow::FollowTicket::Active {
        until_ms: 0,
        invitation: 1,
    };
    batch.lend("key", ticket, &mut mention);
    assert_eq!(mention.text, "mention");
    assert_eq!(mention.earlier.len(), crate::session::MAILBOX_CAPACITY - 1);
    for (index, line) in mention.earlier.iter().enumerate() {
        assert!(line.ends_with(&format!("\nline {}", index + 1)));
    }
    let waiting = mention.waiting.unwrap();
    assert_eq!(waiting.text, "line 99");
    assert_eq!(waiting.earlier.len(), crate::session::MAILBOX_CAPACITY - 1);
    assert!(waiting.earlier[0].ends_with("\nline 0"));
}
