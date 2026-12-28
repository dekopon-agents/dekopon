use super::world::{
    Arrival, Delivery, Draft, KEPT_BYTES, KEPT_MESSAGES, Progress, Publication, Step, Watch,
};
use super::*;
use crate::{
    message_status::Tracking,
    progress::ProgressText,
    transport::{ChatTransport, LivenessTarget, OutboundReply},
};
use std::{sync::Arc, time::Duration};

const TEAM: &str = include_str!("../../tests/gateway/team.yaml");

#[test]
fn manifest_reports_all_semantic_conflicts_and_preserves_authority_errors() {
    let error = Fauxlack::from_manifest(
        r#"
servers:
  - id: acme
    users:
      - { id: ualice, name: Alice }
      - { id: ualice, name: Duplicate }
      - { id: cperson, name: Space }
      - { id: up-per, name: Bad }
    channels:
      - { id: notspace, name: Bad, members: [missing] }
      - { id: b-ad, name: Invalid, members: [] }
    directMessages:
      - { id: dbad, members: [missing, missing] }
      - { id: dsmall, members: [ualice] }
    files:
      - { name: zero }
      - { name: double, canvas: a, snippet: b }
      - { name: invalid, image: { mime: image/png, base64: '?' } }
      - { name: zero, snippet: duplicate }
  - { id: acme }
"#,
    )
    .expect_err("invalid manifest");
    let ManifestError::Invalid { problems } = error else {
        panic!("semantic problems");
    };
    assert!(problems.iter().any(|p| matches!(p, ManifestProblem::Subject { source, .. } if source == &dekopon_core::Subject::fauxlack_user("acme", "up-per").unwrap_err())));
    let categories = problems
        .iter()
        .map(|problem| match problem {
            ManifestProblem::Subject { .. } => "subject",
            ManifestProblem::Conversation { .. } => "conversation",
            ManifestProblem::DuplicateServer { .. } => "server",
            ManifestProblem::DuplicateId { .. } => "id",
            ManifestProblem::DuplicateFile { .. } => "file",
            ManifestProblem::UnknownMember { .. } => "unknown-member",
            ManifestProblem::RepeatedMember { .. } => "repeated-member",
            ManifestProblem::DirectMessageSize { .. } => "dm-size",
            ManifestProblem::FileContent { .. } => "file-content",
            ManifestProblem::Base64 { .. } => "base64",
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        categories,
        std::collections::BTreeSet::from([
            "subject",
            "conversation",
            "server",
            "id",
            "file",
            "unknown-member",
            "repeated-member",
            "dm-size",
            "file-content",
            "base64"
        ])
    );
}

#[test]
fn manifest_rejects_unknown_fields_at_each_authored_level() {
    for document in [
        "servers: []\noops: 1",
        "servers: [{id: acme, oops: 1}]",
        "servers: [{id: acme, users: [{id: ua, name: A, oops: 1}]}]",
        "servers: [{id: acme, channels: [{id: ca, name: A, members: [], oops: 1}]}]",
        "servers: [{id: acme, directMessages: [{id: da, members: [], oops: 1}]}]",
        "servers: [{id: acme, files: [{name: a, snippet: a, oops: 1}]}]",
        "servers: [{id: acme, files: [{name: a, image: {mime: image/png, base64: '', oops: 1}}]}]",
    ] {
        assert!(
            matches!(
                Fauxlack::from_manifest(document),
                Err(ManifestError::Decode(_))
            ),
            "{document}"
        );
    }
    Fauxlack::from_manifest("servers: [{id: acme, users: [{id: ua, name: A}, {id: ub, name: B}], directMessages: [{id: da, members: [ua, ub]}, {id: db, members: [ua, ub]}]}]").expect("distinct DMs may share members");
}

#[tokio::test(start_paused = true)]
async fn a_missing_bot_returns_the_attachment_timeout() {
    let chat = Fauxlack::from_manifest(TEAM).unwrap();
    let _: tokio::time::error::Elapsed =
        chat.server("acme").attached("udekopon").await.unwrap_err();
}

#[tokio::test]
async fn completed_answers_follow_completion_order_and_progress_is_not_a_transcript_entry() {
    let chat = Fauxlack::from_manifest(TEAM).unwrap();
    let server = chat.server("acme");
    assert_eq!(server.channel_name("cteam"), Some("team"));
    let root = server.user("ualice").post("cteam", "start").await.unwrap();
    let thread = root.thread();
    let progress = server
        .publish(Draft {
            author: "udekopon",
            container: "cteam",
            thread: Some(root.id()),
            text: "working",
            context: None,
            files: Vec::new(),
            answers: None,
            publication: Publication::Progress,
        })
        .await
        .unwrap();
    assert_eq!(thread.transcript().authors(), ["ualice"]);
    assert!(server.progress(progress.id(), "edited", Progress::Edit));
    let second = server
        .publish(Draft {
            author: "udekopon",
            container: "cteam",
            thread: Some(root.id()),
            text: "first completed",
            context: None,
            files: Vec::new(),
            answers: None,
            publication: Publication::Final,
        })
        .await
        .unwrap();
    assert_eq!(
        thread
            .next_from("udekopon", Duration::from_secs(1))
            .await
            .id,
        second.id()
    );
    assert!(server.progress(
        progress.id(),
        "second completed",
        Progress::Finalize {
            files: Vec::new(),
            context: None
        }
    ));
    assert_eq!(
        thread
            .next_from("udekopon", Duration::from_secs(1))
            .await
            .id,
        progress.id()
    );
    assert!(!server.progress(
        progress.id(),
        "duplicate",
        Progress::Finalize {
            files: Vec::new(),
            context: None
        }
    ));
    let deleted = server
        .publish(Draft {
            author: "udekopon",
            container: "cteam",
            thread: Some(root.id()),
            text: "never completed",
            context: None,
            files: Vec::new(),
            answers: None,
            publication: Publication::Progress,
        })
        .await
        .unwrap();
    assert!(server.progress(deleted.id(), "", Progress::Delete));
    assert_eq!(
        thread
            .transcript()
            .messages
            .iter()
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>(),
        ["start", "second completed", "first completed"]
    );
    assert!(matches!(
        server.user("ucarol").post("dalice", "no").await,
        Err(PostError::NotAMember)
    ));
    assert!(matches!(
        server.user("ualice").post("missing", "no").await,
        Err(PostError::UnknownContainer)
    ));
    assert!(matches!(
        server
            .user("ualice")
            .post_with("cteam", "no", &["missing"])
            .await,
        Err(PostError::UnknownFile)
    ));
}

#[tokio::test]
async fn delivery_backpressures_at_64_and_preserves_post_order() {
    let chat = Fauxlack::from_manifest(TEAM).unwrap();
    let server = chat.server("acme");
    let (_, mut receiver) = server.attach("udekopon").unwrap();
    let alice = server.user("ualice");
    for number in 0..64 {
        alice.post("cteam", &number.to_string()).await.unwrap();
    }
    let mut blocked = std::pin::pin!(alice.post("cteam", "64"));
    assert!(futures_util::poll!(&mut blocked).is_pending());
    let mut next = async || match receiver.recv().await.unwrap() {
        Delivery::Posted { message, .. } | Delivery::Stopped(message) => message.text,
    };
    assert_eq!(next().await, "0");
    blocked.await.unwrap();
    for number in 1..65 {
        assert_eq!(next().await, number.to_string());
    }
}

#[tokio::test]
async fn progress_driver_and_reply_observe_completed_answers_and_generated_files() {
    let chat = Fauxlack::from_manifest(TEAM).unwrap();
    let server = chat.server("acme");
    let root = server.user("ualice").post("cteam", "start").await.unwrap();
    let thread = root.thread();
    let mut transport = crate::transport::fauxlack::FauxlackTransport::new(
        "chat".into(),
        server.clone(),
        "udekopon".into(),
    );
    transport.connect().await.unwrap();
    let driver = transport.driver();
    let progress = driver.progress().unwrap();
    let target = LivenessTarget::Fauxlack {
        server: "acme".into(),
        container: "cteam".into(),
        thread: Some(root.id().into()),
        asked: root.id().into(),
    };
    let message = progress
        .post(&target, &ProgressText::for_test("working"), false)
        .await
        .unwrap();
    assert_eq!(thread.transcript().authors(), ["ualice"]);
    let bytes = b"\x89PNG\r\n\x1a\nkitty pixels";
    progress
        .finalize(&message, &OutboundReply::text("progress done"))
        .await
        .unwrap();
    let error = progress
        .finalize(&message, &OutboundReply::text("already final"))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        crate::transport::TransportError::Misaddressed
    ));
    assert_eq!(
        thread
            .next_from("udekopon", Duration::from_secs(1))
            .await
            .text,
        "progress done"
    );
    driver
        .reply(
            &crate::transport::ReplyTarget::Fauxlack {
                server: "acme".into(),
                container: "cteam".into(),
                thread: Some(root.id().into()),
                asked: root.id().into(),
            },
            OutboundReply::with_images(
                "done",
                vec![dekopon_agent::attachment::GeneratedImage::from_png(bytes.to_vec()).unwrap()],
            ),
        )
        .await
        .unwrap();
    let answer = thread.next_from("udekopon", Duration::from_secs(1)).await;
    assert_eq!(answer.files[0].bytes, bytes);
    assert_eq!(answer.files[0].mime, "image/png");
    assert!(
        progress
            .post(
                &LivenessTarget::WhatsApp {
                    recipient: "1".into(),
                    inbound_message_id: "2".into()
                },
                &ProgressText::for_test("no"),
                false
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn fauxlack_carries_ten_attachments_held_in_memory() {
    let chat = Fauxlack::from_manifest(TEAM).unwrap();
    let transport = crate::transport::fauxlack::FauxlackTransport::new(
        "chat".into(),
        chat.server("acme"),
        "udekopon".into(),
    );
    assert_eq!(
        transport.driver().attachments_per_reply(),
        dekopon_agent::attachment::AttachmentLimit::new(
            10,
            dekopon_agent::attachment::Holding::AllAtOnce { bytes: KEPT_BYTES }
        )
    );
}

#[tokio::test]
async fn the_oldest_messages_and_their_files_make_room_for_new_ones() {
    let chat = Fauxlack::from_manifest(TEAM).unwrap();
    let server = chat.server("acme");
    let alice = server.user("ualice");
    let send = async |bytes: usize| {
        let files = server.new_files(vec![("big".into(), "text/plain".into(), vec![0; bytes])]);
        let id = files[0].id.clone();
        let posted = server
            .publish(Draft {
                author: "ualice",
                container: "dalice",
                thread: None,
                text: "",
                context: None,
                files,
                answers: None,
                publication: Publication::Posted,
            })
            .await
            .unwrap();
        (posted.id().to_owned(), id)
    };
    let (_, first) = send(KEPT_BYTES / 2).await;
    let (second, kept) = send(KEPT_BYTES / 2).await;
    assert!(server.read_file(&first).is_some());
    let (third, _) = send(1).await;
    assert!(server.read_file(&first).is_none());
    assert!(server.read_file(&kept).is_some());
    let ids = |server: &Server| -> Vec<String> {
        let messages = server.transcript().messages;
        messages.into_iter().map(|message| message.id).collect()
    };
    assert_eq!(ids(&server), [second, third]);
    let mut last = String::new();
    for _ in 0..KEPT_MESSAGES {
        last = alice.post("crandom", "hi").await.unwrap().id().to_owned();
    }
    let ids = ids(&server);
    assert_eq!(ids.len(), KEPT_MESSAGES);
    assert_eq!(ids.last(), Some(&last));
    assert!(server.read_file(&kept).is_none());
}

fn draft<'a>(files: Vec<std::sync::Arc<File>>, publication: Publication) -> Draft<'a> {
    Draft {
        author: "ualice",
        container: "dalice",
        thread: None,
        text: "",
        context: None,
        files,
        answers: None,
        publication,
    }
}

#[tokio::test]
async fn a_running_turn_keeps_its_steps_its_answer_and_the_files_that_joined_it() {
    let chat = Fauxlack::from_manifest(TEAM).unwrap();
    let server = chat.server("acme");
    let (_, _receiver) = server.attach("udekopon").unwrap();
    let alice = server.user("ualice");
    let half = || {
        server.new_files(vec![(
            "big".into(),
            "text/plain".into(),
            vec![0; KEPT_BYTES / 2],
        )])
    };
    let post = async |steps, tracking: &Tracking, asked| {
        let files = half();
        let file = files[0].id.clone();
        let arrival = Arrival {
            received: tracing::Span::none(),
            tracking: tracking.clone(),
        };
        let watch = Watch {
            arrivals: [("udekopon".to_owned(), arrival)].into(),
            steps,
            asked,
        };
        let posted = server
            .publish_watched(draft(files, Publication::Posted), watch)
            .await
            .unwrap();
        (posted.id().to_owned(), file)
    };
    let (sender, mut steps) = dekopon_concurrency::Queue::refusing("test.steps", 1);
    let turns = std::sync::Arc::new(dekopon_concurrency::Semaphore::refusing("test.turns", 2));
    let track = || {
        let post = Arc::new(());
        let asked = Arc::downgrade(&post);
        let (answer, _ended) = tokio::sync::oneshot::channel();
        let held = turns.try_acquire().unwrap();
        (
            Tracking::watched(
                crate::message_status::TurnWatch { answer, held },
                Some(post),
            ),
            asked,
        )
    };
    let (running, first) = track();
    let (joining, second) = track();
    let (asked, kept) = post(Some(sender), &running, first).await;
    let (_, joined) = post(None, &joining, second).await;
    running.absorb(joining);
    assert!(matches!(
        server.publish(draft(half(), Publication::Posted)).await,
        Err(PostError::Full)
    ));
    let progress = server
        .publish(Draft {
            author: "udekopon",
            answers: Some(&asked),
            ..draft(Vec::new(), Publication::Progress)
        })
        .await
        .unwrap();
    for _ in 0..=KEPT_MESSAGES {
        alice.post("crandom", "hi").await.unwrap();
    }
    assert!(server.read_file(&kept).is_some());
    assert!(server.read_file(&joined).is_some());
    server.step(
        &asked,
        "udekopon",
        &crate::transport::CallLine::Started {
            id: 1,
            command: "ls",
        },
    );
    assert!(matches!(steps.try_recv(), Ok(Step { agent, .. }) if agent == "udekopon"));
    let finalize = Progress::Finalize {
        files: Vec::new(),
        context: None,
    };
    assert!(server.progress(progress.id(), "done", finalize));
    assert_eq!(server.answers(&asked, 0)[0].1.text, "done");

    running.finished(crate::session::MessageOutcome::Answered);
    server
        .publish(draft(half(), Publication::Posted))
        .await
        .unwrap();
    assert!(server.read_file(&kept).is_none());
    assert!(server.read_file(&joined).is_none());
}

#[tokio::test]
async fn an_answer_finished_after_its_turn_was_let_go_is_not_evicted_by_its_own_arrival() {
    let chat = Fauxlack::from_manifest(TEAM).unwrap();
    let server = chat.server("acme");
    let progress = server
        .publish(Draft {
            author: "udekopon",
            ..draft(Vec::new(), Publication::Progress)
        })
        .await
        .unwrap();
    for _ in 0..KEPT_MESSAGES {
        server.user("ualice").post("crandom", "hi").await.unwrap();
    }
    let finalize = Progress::Finalize {
        files: Vec::new(),
        context: None,
    };
    assert!(server.progress(progress.id(), "done", finalize));
    let messages = server.transcript().messages;
    assert!(messages.iter().any(|message| message.text == "done"));
}

#[test]
fn a_person_is_found_whatever_the_case_of_their_id_and_ids_differ_by_more_than_case() {
    let manifest = |second: &str| {
        format!(
            "servers:\n  - id: acme\n    users:\n      - {{ id: uAlice, name: One }}\n      - {{ id: {second}, name: Two }}\n    channels:\n      - {{ id: cteam, name: team, members: [uAlice] }}\n"
        )
    };
    let chat = Fauxlack::from_manifest(&manifest("ubob")).unwrap();
    for asked in ["uAlice", "ualice"] {
        let post = wire::Post {
            from: Some(asked.to_owned()),
            place: wire::Place {
                server: None,
                id: Some("team".to_owned()),
                thread: None,
            },
            text: "hi".to_owned(),
            files: Vec::new(),
            contents: false,
        };
        assert!(request::post(&chat, post).is_ok(), "{asked}");
    }
    let Err(ManifestError::Invalid { problems }) = Fauxlack::from_manifest(&manifest("ualice"))
    else {
        panic!("one person under two ids");
    };
    assert!(matches!(
        problems[..],
        [ManifestProblem::DuplicateId { .. }]
    ));
}
